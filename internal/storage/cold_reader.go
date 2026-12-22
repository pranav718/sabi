package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"sync"
	"sync/atomic"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

type ColdSegmentReader struct {
	store       objstore.Store
	manifestSeg ManifestSegment

	refs          atomic.Int64
	mu            sync.Mutex
	onRelease     func()
	meta          *SegmentMeta
	spanIdx       *index.SegmentIndex
	spanIdxLoaded bool
	logIdx        *index.SegmentIndex
	logIdxLoaded  bool
}

func NewColdSegmentReader(store objstore.Store, ms ManifestSegment) *ColdSegmentReader {
	cr := &ColdSegmentReader{
		store:       store,
		manifestSeg: ms,
	}
	cr.refs.Store(1)
	return cr
}

func (cr *ColdSegmentReader) IncRef() bool {
	for {
		cur := cr.refs.Load()
		if cur <= 0 {
			return false
		}
		if cr.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (cr *ColdSegmentReader) DecRef() {
	if cr.refs.Add(-1) > 0 {
		return
	}
	cr.mu.Lock()
	fn := cr.onRelease
	cr.onRelease = nil
	cr.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// ReleaseForDelete drops the manager's reference, returning true if no reader remains
// and the caller should delete immediately, or deferring fn to the last reader's DecRef.
func (cr *ColdSegmentReader) ReleaseForDelete(fn func()) bool {
	cr.mu.Lock()
	cr.onRelease = fn
	cr.mu.Unlock()
	if cr.refs.Add(-1) > 0 {
		return false
	}
	cr.mu.Lock()
	cr.onRelease = nil
	cr.mu.Unlock()
	return true
}

func (cr *ColdSegmentReader) SizeBytes() int64 {
	return cr.manifestSeg.SizeBytes
}

func (cr *ColdSegmentReader) loadMeta(ctx context.Context) (*SegmentMeta, error) {
	cr.mu.Lock()
	if cr.meta != nil {
		m := cr.meta
		cr.mu.Unlock()
		return m, nil
	}
	cr.mu.Unlock()

	size := cr.manifestSeg.SizeBytes
	if size <= 0 {
		st, err := cr.store.Stat(ctx, cr.manifestSeg.ObjectKey)
		if err != nil {
			return nil, err
		}
		size = st.Size
	}
	if size < int64(len(segmentHeaderMagic)+segmentTrailerSize) {
		return nil, fmt.Errorf("%w: cold segment too small (%d bytes)", ErrCorruptSegment, size)
	}

	trailer, err := cr.store.GetRange(ctx, cr.manifestSeg.ObjectKey, size-segmentTrailerSize, segmentTrailerSize)
	if err != nil {
		return nil, err
	}
	if len(trailer) != segmentTrailerSize {
		return nil, fmt.Errorf("%w: short cold trailer", ErrCorruptSegment)
	}
	if string(trailer[8:16]) != segmentFooterMagic {
		return nil, fmt.Errorf("%w: invalid cold footer magic", ErrCorruptSegment)
	}
	footerLen := binary.LittleEndian.Uint32(trailer[0:4])
	footerCRC := binary.LittleEndian.Uint32(trailer[4:8])
	if footerLen == 0 || footerLen > maxFooterSize {
		return nil, fmt.Errorf("%w: invalid cold footer length", ErrCorruptSegment)
	}
	footerStart := size - segmentTrailerSize - int64(footerLen)
	if footerStart < int64(len(segmentHeaderMagic)) {
		return nil, fmt.Errorf("%w: cold footer overlaps header", ErrCorruptSegment)
	}

	footerBytes, err := cr.store.GetRange(ctx, cr.manifestSeg.ObjectKey, footerStart, int64(footerLen))
	if err != nil {
		return nil, err
	}
	if len(footerBytes) != int(footerLen) {
		return nil, fmt.Errorf("%w: short cold footer", ErrCorruptSegment)
	}
	if crc32.Checksum(footerBytes, segCastagnoli) != footerCRC {
		return nil, fmt.Errorf("%w: cold footer checksum mismatch", ErrCorruptSegment)
	}

	var meta SegmentMeta
	if err := json.Unmarshal(footerBytes, &meta); err != nil {
		return nil, fmt.Errorf("%w: invalid cold footer json", ErrCorruptSegment)
	}
	if msg := validateSegmentBlocks(&meta, footerStart); msg != "" {
		return nil, fmt.Errorf("%w: cold %s", ErrCorruptSegment, msg)
	}

	cr.mu.Lock()
	if cr.meta == nil {
		cr.meta = &meta
	}
	m := cr.meta
	cr.mu.Unlock()
	return m, nil
}

func (cr *ColdSegmentReader) readBlock(ctx context.Context, meta *SegmentMeta, name string, scratch *[]byte) ([]byte, error) {
	br, ok := meta.Blocks[name]
	if !ok {
		return nil, fmt.Errorf("%w: missing cold block %s", ErrCorruptSegment, name)
	}
	comp, err := cr.store.GetRange(ctx, cr.manifestSeg.ObjectKey, int64(br.Offset), int64(br.Length))
	if err != nil {
		return nil, err
	}
	return decodeColdBlock(name, br, comp, scratch)
}

func decodeColdBlock(name string, br BlockRange, comp []byte, scratch *[]byte) ([]byte, error) {
	if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
		return nil, fmt.Errorf("%w: cold block %s uncompressed size exceeds limit", ErrCorruptSegment, name)
	}
	if uint64(len(comp)) != br.Length {
		return nil, fmt.Errorf("%w: short cold block %s", ErrCorruptSegment, name)
	}
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, fmt.Errorf("%w: checksum mismatch in cold block %s", ErrCorruptSegment, name)
	}
	var dst []byte
	if scratch != nil {
		dst = (*scratch)[:0]
	}
	raw, err := encoding.DecompressBlock(dst, comp, int(br.UncompressedLen))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress cold %s: %v", ErrCorruptSegment, name, err)
	}
	if uint64(len(raw)) != br.UncompressedLen {
		return nil, fmt.Errorf("%w: length mismatch in cold block %s", ErrCorruptSegment, name)
	}
	if scratch != nil {
		*scratch = raw
	}
	return raw, nil
}

func (cr *ColdSegmentReader) SpanIndex(ctx context.Context) (*index.SegmentIndex, error) {
	return cr.loadIndex(ctx, cr.manifestSeg.SpanCount, colSpanIndex, &cr.spanIdxLoaded, &cr.spanIdx)
}

func (cr *ColdSegmentReader) LogIndex(ctx context.Context) (*index.SegmentIndex, error) {
	return cr.loadIndex(ctx, cr.manifestSeg.LogCount, colLogIndex, &cr.logIdxLoaded, &cr.logIdx)
}

func (cr *ColdSegmentReader) loadIndex(ctx context.Context, count uint32, blockName string, loaded *bool, dst **index.SegmentIndex) (*index.SegmentIndex, error) {
	if count == 0 {
		return nil, nil
	}
	cr.mu.Lock()
	if *loaded {
		idx := *dst
		cr.mu.Unlock()
		return idx, nil
	}
	cr.mu.Unlock()

	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	if _, ok := meta.Blocks[blockName]; !ok {
		cr.mu.Lock()
		*loaded = true
		cr.mu.Unlock()
		return nil, nil
	}
	raw, err := cr.readBlock(ctx, meta, blockName, nil)
	if err != nil {
		return nil, err
	}
	idx, err := index.UnmarshalSegmentIndex(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptSegment, err)
	}

	cr.mu.Lock()
	if !*loaded {
		*dst = idx
		*loaded = true
	} else {
		idx = *dst
	}
	cr.mu.Unlock()
	return idx, nil
}

func (cr *ColdSegmentReader) spanGranuleInfo(meta *SegmentMeta) (int, int) {
	if meta.SpanGranules > 0 && meta.SpanGranuleRows > 0 {
		return int(meta.SpanGranules), int(meta.SpanGranuleRows)
	}
	if meta.SpanCount == 0 {
		return 0, 0
	}
	return 1, int(meta.SpanCount)
}

func (cr *ColdSegmentReader) spanGranuleRowCount(meta *SegmentMeta, g int) int {
	numGranules, granuleRows := cr.spanGranuleInfo(meta)
	if g < 0 || g >= numGranules {
		return 0
	}
	start := g * granuleRows
	rem := int(meta.SpanCount) - start
	if rem > granuleRows {
		return granuleRows
	}
	return rem
}

func (cr *ColdSegmentReader) spanColBlockName(meta *SegmentMeta, col string, g int) string {
	if meta.SpanGranules > 0 {
		return granuleBlockName(col, g)
	}
	return col
}

func (cr *ColdSegmentReader) FindSpansByTraceID(ctx context.Context, traceID model.TraceID) ([]model.Span, error) {
	if cr.manifestSeg.SpanCount == 0 {
		return nil, nil
	}
	idx, err := cr.SpanIndex(ctx)
	if err != nil {
		return nil, err
	}
	if idx != nil && !idx.MayContainTraceID(traceID) {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}

	numGranules, _ := cr.spanGranuleInfo(meta)
	var candidates []int
	for g := range numGranules {
		if idx == nil || idx.MayContainTraceIDInGranule(g, traceID) {
			candidates = append(candidates, g)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	results := make([][]model.Span, len(candidates))
	err = parallelDo(ctx, maxColdReadWorkers, len(candidates), func(gctx context.Context, k int) error {
		g := candidates[k]
		gRows := cr.spanGranuleRowCount(meta, g)
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)

		traceIDs, err := cr.readBlock(gctx, meta, cr.spanColBlockName(meta, colSpanTraceID, g), scratch)
		if err != nil {
			return err
		}
		if len(traceIDs) != gRows*16 {
			return fmt.Errorf("%w: bad cold span trace ids", ErrCorruptSegment)
		}
		var localRows []uint32
		for i := range gRows {
			off := i * 16
			if *(*[16]byte)(traceIDs[off : off+16]) == traceID {
				localRows = append(localRows, uint32(i))
			}
		}
		if len(localRows) == 0 {
			return nil
		}
		matched, err := cr.readSpanGranuleRows(gctx, meta, g, localRows, &traceID, scratch)
		if err != nil {
			return err
		}
		results[k] = matched
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []model.Span
	for _, matched := range results {
		out = append(out, matched...)
	}
	return out, nil
}

func (cr *ColdSegmentReader) QuerySpans(ctx context.Context, minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	if cr.manifestSeg.SpanCount == 0 {
		return nil, nil
	}
	if minTime != 0 && cr.manifestSeg.MaxTime < minTime {
		return nil, nil
	}
	if maxTime != 0 && cr.manifestSeg.MinTime > maxTime {
		return nil, nil
	}

	needTimeFilter := (minTime != 0 && cr.manifestSeg.MinTime < minTime) || (maxTime != 0 && cr.manifestSeg.MaxTime > maxTime)

	if expr == nil {
		all, err := cr.ReadSpans(ctx)
		if err != nil || !needTimeFilter {
			return all, err
		}
		return filterSpansByTime(all, minTime, maxTime), nil
	}

	idx, err := cr.SpanIndex(ctx)
	if err != nil {
		return nil, err
	}
	if idx == nil {
		all, err := cr.ReadSpans(ctx)
		if err != nil {
			return nil, err
		}
		return filterSpans(all, minTime, maxTime, expr), nil
	}

	rows, exact := idx.EvalRows(*expr)
	if len(rows) == 0 {
		return nil, nil
	}
	spans, err := cr.ReadSpansByRows(ctx, rows)
	if err != nil {
		return nil, err
	}
	if exact && !needTimeFilter {
		return spans, nil
	}
	if exact {
		return filterSpansByTime(spans, minTime, maxTime), nil
	}
	return filterSpans(spans, minTime, maxTime, expr), nil
}

func (cr *ColdSegmentReader) ReadSpansByRows(ctx context.Context, rows []uint32) ([]model.Span, error) {
	if cr.manifestSeg.SpanCount == 0 || len(rows) == 0 {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	n := int(meta.SpanCount)
	for _, r := range rows {
		if int(r) >= n {
			return nil, fmt.Errorf("%w: cold row index %d out of range %d", ErrCorruptSegment, r, n)
		}
	}

	sortedRows, remap := normalizeRowLookup(rows)
	_, granuleRows := cr.spanGranuleInfo(meta)
	type rowGranuleTask struct {
		g    int
		rows []uint32
	}
	var tasks []rowGranuleTask
	for i := 0; i < len(sortedRows); {
		g := int(sortedRows[i]) / granuleRows
		base := uint32(g * granuleRows)
		var localRows []uint32
		for i < len(sortedRows) && int(sortedRows[i])/granuleRows == g {
			localRows = append(localRows, sortedRows[i]-base)
			i++
		}
		tasks = append(tasks, rowGranuleTask{g: g, rows: localRows})
	}
	results := make([][]model.Span, len(tasks))
	if err := parallelDo(ctx, maxColdReadWorkers, len(tasks), func(gctx context.Context, k int) error {
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		matched, err := cr.readSpanGranuleRows(gctx, meta, tasks[k].g, tasks[k].rows, nil, scratch)
		if err != nil {
			return err
		}
		results[k] = matched
		return nil
	}); err != nil {
		return nil, err
	}
	out := make([]model.Span, 0, len(sortedRows))
	for _, matched := range results {
		out = append(out, matched...)
	}
	return reorderSelectedSpans(out, remap), nil
}

func (cr *ColdSegmentReader) spanBlocks(ctx context.Context, meta *SegmentMeta, g int, knownTrace bool, scratch *[]byte) (func(string) ([]byte, error), error) {
	suffix := cr.spanColBlockName(meta, "", g)
	cols := make([]string, 0, 12)
	if knownTrace {
		cols = append(cols, colSpanStartTS, colSpanDuration, colSpanSpanID, colSpanParentID, colSpanService, colSpanName, colSpanStatusMsg, colSpanKindStatus, colSpanAttrs)
	} else if meta.Blocks[colSpanTraceID+suffix].Offset > meta.Blocks[colSpanStartTS+suffix].Offset {
		cols = append(cols, colSpanStartTS, colSpanDuration, colSpanTraceID, colSpanSpanID, colSpanParentID, colSpanService, colSpanName, colSpanStatusMsg, colSpanKindStatus, colSpanAttrs)
	} else {
		cols = append(cols, colSpanTraceID, colSpanStartTS, colSpanDuration, colSpanSpanID, colSpanParentID, colSpanService, colSpanName, colSpanStatusMsg, colSpanKindStatus, colSpanAttrs)
	}
	if _, ok := meta.Blocks[colSpanEvents+suffix]; ok {
		cols = append(cols, colSpanEvents)
	}
	if _, ok := meta.Blocks[colSpanLinks+suffix]; ok {
		cols = append(cols, colSpanLinks)
	}
	return cr.columnReader(ctx, meta, scratch, suffix, cols...)
}

func (cr *ColdSegmentReader) columnReader(ctx context.Context, meta *SegmentMeta, scratch *[]byte, suffix string, cols ...string) (func(string) ([]byte, error), error) {
	const maxBatch = 4 << 20
	var buffered uint64
	type batch struct {
		offset, end uint64
		data        []byte
	}
	var ranges []batch
	for _, col := range cols {
		name := col + suffix
		br, ok := meta.Blocks[name]
		if !ok {
			return nil, fmt.Errorf("%w: missing cold block %s", ErrCorruptSegment, name)
		}
		end := br.Offset + br.Length
		if br.Length > maxBatch-buffered {
			continue
		}
		buffered += br.Length
		if n := len(ranges); n != 0 && ranges[n-1].end == br.Offset {
			ranges[n-1].end = end
		} else {
			ranges = append(ranges, batch{offset: br.Offset, end: end})
		}
	}
	if err := parallelDo(ctx, maxColdReadWorkers, len(ranges), func(gctx context.Context, i int) error {
		r := &ranges[i]
		size := r.end - r.offset
		data, err := cr.store.GetRange(gctx, cr.manifestSeg.ObjectKey, int64(r.offset), int64(size))
		if err != nil {
			return err
		}
		if uint64(len(data)) != size {
			return fmt.Errorf("%w: short cold column range", ErrCorruptSegment)
		}
		r.data = data
		return nil
	}); err != nil {
		return nil, err
	}
	return func(col string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := col + suffix
		br := meta.Blocks[name]
		for _, r := range ranges {
			if br.Offset >= r.offset && br.Offset+br.Length <= r.end {
				start := br.Offset - r.offset
				return decodeColdBlock(name, br, r.data[start:start+br.Length], scratch)
			}
		}
		return cr.readBlock(ctx, meta, name, scratch)
	}, nil
}

func (cr *ColdSegmentReader) readSpanGranuleRows(ctx context.Context, meta *SegmentMeta, g int, rows []uint32, knownTraceID *model.TraceID, scratch *[]byte) ([]model.Span, error) {
	n := cr.spanGranuleRowCount(meta, g)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}

	read, err := cr.spanBlocks(ctx, meta, g, knownTraceID != nil, scratch)
	if err != nil {
		return nil, err
	}
	rawStart, err := read(colSpanStartTS)
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestampsAt(rawStart, rows)
	if err != nil || len(starts) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := read(colSpanDuration)
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestampsAt(rawDur, rows)
	if err != nil || len(durs) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span durations", ErrCorruptSegment)
	}

	rawSvc, err := read(colSpanService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDictAt(rawSvc, rows)
	if err != nil || len(services) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span services", ErrCorruptSegment)
	}

	rawName, err := read(colSpanName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDictAt(rawName, rows)
	if err != nil || len(names) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span names", ErrCorruptSegment)
	}

	rawMsg, err := read(colSpanStatusMsg)
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDictAt(rawMsg, rows)
	if err != nil || len(msgs) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span status msgs", ErrCorruptSegment)
	}

	rawAttrs, err := read(colSpanAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumnSelected(rawAttrs, n, rows)
	if err != nil {
		return nil, err
	}

	out := make([]model.Span, len(rows))
	for k := range rows {
		s := &out[k]
		s.StartTime = starts[k]
		s.EndTime = int64(uint64(starts[k]) + uint64(durs[k]))
		s.ServiceName = services[k]
		s.Name = names[k]
		s.StatusMsg = msgs[k]
		s.Attributes = attrs[k]
	}

	if knownTraceID != nil {
		for k := range rows {
			out[k].TraceID = *knownTraceID
		}
	} else {
		traceIDs, err := read(colSpanTraceID)
		if err != nil {
			return nil, err
		}
		if len(traceIDs) != n*16 {
			return nil, fmt.Errorf("%w: bad cold span trace ids", ErrCorruptSegment)
		}
		for k, r := range rows {
			i := int(r)
			copy(out[k].TraceID[:], traceIDs[i*16:(i+1)*16])
		}
	}

	spanIDs, err := read(colSpanSpanID)
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad cold span ids", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		copy(out[k].SpanID[:], spanIDs[i*8:(i+1)*8])
	}

	parentIDs, err := read(colSpanParentID)
	if err != nil {
		return nil, err
	}
	if len(parentIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad cold span parent ids", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		copy(out[k].ParentSpanID[:], parentIDs[i*8:(i+1)*8])
	}

	kindStatus, err := read(colSpanKindStatus)
	if err != nil {
		return nil, err
	}
	if len(kindStatus) != n*2 {
		return nil, fmt.Errorf("%w: bad cold span kind/status", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		out[k].Kind = model.SpanKind(kindStatus[i*2])
		out[k].Status = model.StatusCode(kindStatus[i*2+1])
	}

	if err := readSpanExtras(meta, cr.spanColBlockName(meta, "", g), read, out, n, rows); err != nil {
		return nil, err
	}
	return out, nil
}

func (cr *ColdSegmentReader) ReadSpans(ctx context.Context) ([]model.Span, error) {
	if cr.manifestSeg.SpanCount == 0 {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	numGranules, granuleRows := cr.spanGranuleInfo(meta)
	out := make([]model.Span, meta.SpanCount)
	if err := parallelDo(ctx, maxColdReadWorkers, numGranules, func(gctx context.Context, g int) error {
		n := cr.spanGranuleRowCount(meta, g)
		if n == 0 {
			return nil
		}
		base := g * granuleRows
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		return cr.readSpanGranuleInto(gctx, meta, g, out[base:base+n], scratch)
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (cr *ColdSegmentReader) readSpanGranuleInto(ctx context.Context, meta *SegmentMeta, g int, dst []model.Span, scratch *[]byte) error {
	n := len(dst)
	read, err := cr.spanBlocks(ctx, meta, g, false, scratch)
	if err != nil {
		return err
	}
	rawStart, err := read(colSpanStartTS)
	if err != nil {
		return err
	}
	starts, err := encoding.DecodeTimestamps(rawStart)
	if err != nil || len(starts) != n {
		return fmt.Errorf("%w: bad cold span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := read(colSpanDuration)
	if err != nil {
		return err
	}
	durs, err := encoding.DecodeTimestamps(rawDur)
	if err != nil || len(durs) != n {
		return fmt.Errorf("%w: bad cold span durations", ErrCorruptSegment)
	}

	rawSvc, err := read(colSpanService)
	if err != nil {
		return err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return fmt.Errorf("%w: bad cold span services", ErrCorruptSegment)
	}

	rawName, err := read(colSpanName)
	if err != nil {
		return err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return fmt.Errorf("%w: bad cold span names", ErrCorruptSegment)
	}

	rawMsg, err := read(colSpanStatusMsg)
	if err != nil {
		return err
	}
	msgs, err := encoding.DecodeDict(rawMsg)
	if err != nil || len(msgs) != n {
		return fmt.Errorf("%w: bad cold span status msgs", ErrCorruptSegment)
	}

	rawAttrs, err := read(colSpanAttrs)
	if err != nil {
		return err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return err
	}

	if err := readSpanIDsAndStatus(read, dst); err != nil {
		return err
	}
	for i := range dst {
		s := &dst[i]
		s.StartTime = starts[i]
		s.EndTime = int64(uint64(starts[i]) + uint64(durs[i]))
		s.ServiceName = services[i]
		s.Name = names[i]
		s.StatusMsg = msgs[i]
		s.Attributes = attrs[i]
	}
	return readSpanExtras(meta, cr.spanColBlockName(meta, "", g), read, dst, n, nil)
}

func readSpanIDsAndStatus(read func(string) ([]byte, error), out []model.Span) error {
	n := len(out)
	traceIDs, err := read(colSpanTraceID)
	if err != nil {
		return err
	}
	if len(traceIDs) != n*16 {
		return fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(out[i].TraceID[:], traceIDs[i*16:(i+1)*16])
	}
	spanIDs, err := read(colSpanSpanID)
	if err != nil {
		return err
	}
	if len(spanIDs) != n*8 {
		return fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(out[i].SpanID[:], spanIDs[i*8:(i+1)*8])
	}
	parentIDs, err := read(colSpanParentID)
	if err != nil {
		return err
	}
	if len(parentIDs) != n*8 {
		return fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(out[i].ParentSpanID[:], parentIDs[i*8:(i+1)*8])
	}
	kindStatus, err := read(colSpanKindStatus)
	if err != nil {
		return err
	}
	if len(kindStatus) != n*2 {
		return fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}

	for i := range out {
		out[i].Kind = model.SpanKind(kindStatus[i*2])
		out[i].Status = model.StatusCode(kindStatus[i*2+1])
	}
	return nil
}

func (cr *ColdSegmentReader) ReadLogs(ctx context.Context) ([]model.LogRecord, error) {
	if cr.manifestSeg.LogCount == 0 {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	n := int(meta.LogCount)
	scratch := encoding.GetScratchBuf(0)
	defer encoding.PutScratchBuf(scratch)
	read, err := cr.columnReader(ctx, meta, scratch, "", colLogTS, colLogObsTS, colLogTraceID, colLogSpanID, colLogService, colLogSevText, colLogBody, colLogSeverity, colLogAttrs)
	if err != nil {
		return nil, err
	}

	rawTS, err := read(colLogTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad cold log timestamps", ErrCorruptSegment)
	}

	rawObs, err := read(colLogObsTS)
	if err != nil {
		return nil, err
	}
	obs, err := encoding.DecodeTimestamps(rawObs)
	if err != nil || len(obs) != n {
		return nil, fmt.Errorf("%w: bad cold log observed timestamps", ErrCorruptSegment)
	}

	traceIDs, err := read(colLogTraceID)
	if err != nil {
		return nil, err
	}
	if len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad cold log trace ids", ErrCorruptSegment)
	}
	out := make([]model.LogRecord, n)
	for i := range out {
		copy(out[i].TraceID[:], traceIDs[i*16:(i+1)*16])
	}
	spanIDs, err := read(colLogSpanID)
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad cold log span ids", ErrCorruptSegment)
	}

	for i := range out {
		copy(out[i].SpanID[:], spanIDs[i*8:(i+1)*8])
	}
	rawSvc, err := read(colLogService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad cold log services", ErrCorruptSegment)
	}

	rawSevText, err := read(colLogSevText)
	if err != nil {
		return nil, err
	}
	sevTexts, err := encoding.DecodeDict(rawSevText)
	if err != nil || len(sevTexts) != n {
		return nil, fmt.Errorf("%w: bad cold log severity text", ErrCorruptSegment)
	}

	rawBody, err := read(colLogBody)
	if err != nil {
		return nil, err
	}
	bodies, err := encoding.DecodeDict(rawBody)
	if err != nil || len(bodies) != n {
		return nil, fmt.Errorf("%w: bad cold log bodies", ErrCorruptSegment)
	}

	rawAttrs, err := read(colLogAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return nil, err
	}

	sevs, err := read(colLogSeverity)
	if err != nil {
		return nil, err
	}
	if len(sevs) != n {
		return nil, fmt.Errorf("%w: bad cold log severity", ErrCorruptSegment)
	}

	for i := 0; i < n; i++ {
		l := &out[i]
		l.Timestamp = ts[i]
		l.ObservedTime = obs[i]
		l.ServiceName = services[i]
		l.SeverityText = sevTexts[i]
		l.Body = bodies[i]
		l.Severity = model.Severity(sevs[i])
		l.Attributes = attrs[i]
	}
	return out, nil
}

func (cr *ColdSegmentReader) ReadMetrics(ctx context.Context) ([]model.MetricPoint, error) {
	if cr.manifestSeg.MetricCount == 0 {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	n := int(meta.MetricCount)
	scratch := encoding.GetScratchBuf(0)
	defer encoding.PutScratchBuf(scratch)
	read, err := cr.columnReader(ctx, meta, scratch, "", colMetricTS, colMetricVal, colMetricName, colMetricService, colMetricType, colMetricAttrs)
	if err != nil {
		return nil, err
	}

	rawTS, err := read(colMetricTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad cold metric timestamps", ErrCorruptSegment)
	}

	rawVal, err := read(colMetricVal)
	if err != nil {
		return nil, err
	}
	vals, err := encoding.DecodeFloats(rawVal)
	if err != nil || len(vals) != n {
		return nil, fmt.Errorf("%w: bad cold metric values", ErrCorruptSegment)
	}

	rawName, err := read(colMetricName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad cold metric names", ErrCorruptSegment)
	}

	rawSvc, err := read(colMetricService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad cold metric services", ErrCorruptSegment)
	}

	rawAttrs, err := read(colMetricAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return nil, err
	}

	types, err := read(colMetricType)
	if err != nil {
		return nil, err
	}
	if len(types) != n {
		return nil, fmt.Errorf("%w: bad cold metric types", ErrCorruptSegment)
	}

	out := make([]model.MetricPoint, n)
	for i := 0; i < n; i++ {
		m := &out[i]
		m.Timestamp = ts[i]
		m.Value = vals[i]
		m.Name = names[i]
		m.ServiceName = services[i]
		m.Type = model.MetricType(types[i])
		m.Attributes = attrs[i]
	}
	return out, nil
}
