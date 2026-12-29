package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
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

	refs        atomic.Int64
	mu          sync.Mutex
	onRelease   func()
	meta        *SegmentMeta
	metaLoad    coldLoad
	footerBytes int64
	spanIdx     *index.SegmentIndex
	spanLoad    coldLoad
	logIdx      *index.SegmentIndex
	logLoad     coldLoad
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

func (cr *ColdSegmentReader) checkAccess() error {
	if checker, ok := cr.store.(storeAccessChecker); ok {
		return checker.checkAccess()
	}
	return nil
}

func (cr *ColdSegmentReader) verifyArchiveMeta(ctx context.Context) error {
	if _, isArchive := cr.store.(*archiveCatalogStore); isArchive {
		_, err := cr.loadMeta(ctx)
		return err
	}
	return nil
}

func (cr *ColdSegmentReader) SizeBytes() int64 {
	return cr.manifestSeg.SizeBytes
}

func (cr *ColdSegmentReader) Meta(ctx context.Context) (SegmentMeta, error) {
	m, err := cr.loadMeta(ctx)
	if err != nil {
		return SegmentMeta{}, err
	}
	cp := *m
	cp.Blocks = maps.Clone(m.Blocks)
	return cp, nil
}

func (cr *ColdSegmentReader) FooterBytes(ctx context.Context) (int64, error) {
	if _, err := cr.loadMeta(ctx); err != nil {
		return 0, err
	}
	return cr.footerBytes, nil
}

type coldLoad struct {
	loaded  bool
	pending *coldRequest
}

type coldRequest struct {
	done chan struct{}
	err  error
}

// Share concurrent misses without holding the reader lock across I/O. A
// canceled loader must not cancel other queries waiting on the same object.
func cachedColdRead[T any](ctx context.Context, cr *ColdSegmentReader, state *coldLoad, dst **T, fetch func() (*T, error)) (*T, error) {
	for {
		if err := cr.checkAccess(); err != nil {
			return nil, err
		}
		cr.mu.Lock()
		if state.loaded {
			v := *dst
			cr.mu.Unlock()
			return v, nil
		}
		if req := state.pending; req != nil {
			cr.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-req.done:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if req.err != nil && !errors.Is(req.err, context.Canceled) && !errors.Is(req.err, context.DeadlineExceeded) {
					return nil, req.err
				}
				continue
			}
		}
		req := &coldRequest{done: make(chan struct{})}
		state.pending = req
		cr.mu.Unlock()

		v, err := fetch()
		cr.mu.Lock()
		if err == nil {
			*dst = v
			state.loaded = true
		}
		state.pending = nil
		req.err = err
		close(req.done)
		cr.mu.Unlock()
		return v, err
	}
}

func (cr *ColdSegmentReader) loadMeta(ctx context.Context) (*SegmentMeta, error) {
	return cachedColdRead(ctx, cr, &cr.metaLoad, &cr.meta, func() (*SegmentMeta, error) {
		return cr.readMeta(ctx)
	})
}

func (cr *ColdSegmentReader) getRange(ctx context.Context, offset, length int64) ([]byte, error) {
	if slots, ok := ctx.Value(coldRangeBudgetKey{}).(chan struct{}); ok {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return cr.store.GetRange(ctx, cr.manifestSeg.ObjectKey, offset, length)
}

func (cr *ColdSegmentReader) readMeta(ctx context.Context) (*SegmentMeta, error) {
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

	// Only the trailer is authoritative. Bound the speculative read, including
	// the trailer, to the same size as a standalone footer.
	tailSize := int64(segmentTrailerSize)
	if hint := int64(cr.manifestSeg.FooterLen); hint <= maxFooterSize-segmentTrailerSize && hint <= size-tailSize-int64(len(segmentHeaderMagic)) {
		tailSize += hint
	}
	tail, err := cr.getRange(ctx, size-tailSize, tailSize)
	if err != nil {
		return nil, err
	}
	if int64(len(tail)) != tailSize {
		return nil, fmt.Errorf("%w: short cold trailer", ErrCorruptSegment)
	}
	trailer := tail[len(tail)-segmentTrailerSize:]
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

	footerBytes := tail[:len(tail)-segmentTrailerSize]
	if len(footerBytes) >= int(footerLen) {
		footerBytes = footerBytes[len(footerBytes)-int(footerLen):]
	} else {
		footerBytes, err = cr.getRange(ctx, footerStart, int64(footerLen))
		if err != nil {
			return nil, err
		}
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
	if cr.manifestSeg.ID != 0 && meta.ID != cr.manifestSeg.ID {
		return nil, fmt.Errorf("%w: cold segment %d has mismatched footer ID %d", ErrCorruptSegment, cr.manifestSeg.ID, meta.ID)
	}
	if _, isArchive := cr.store.(*archiveCatalogStore); isArchive {
		if meta.SpanCount != cr.manifestSeg.SpanCount || meta.LogCount != cr.manifestSeg.LogCount || meta.MetricCount != cr.manifestSeg.MetricCount {
			return nil, fmt.Errorf("%w: catalog/footer count mismatch (spans %d!=%d, logs %d!=%d, metrics %d!=%d)",
				ErrCorruptSegment, cr.manifestSeg.SpanCount, meta.SpanCount, cr.manifestSeg.LogCount, meta.LogCount, cr.manifestSeg.MetricCount, meta.MetricCount)
		}
	}

	cr.footerBytes = int64(footerLen) + segmentTrailerSize
	return &meta, nil
}

func (cr *ColdSegmentReader) readBlock(ctx context.Context, meta *SegmentMeta, name string, scratch *[]byte) ([]byte, error) {
	br, ok := meta.Blocks[name]
	if !ok {
		return nil, fmt.Errorf("%w: missing cold block %s", ErrCorruptSegment, name)
	}
	comp, err := cr.getRange(ctx, int64(br.Offset), int64(br.Length))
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
	return cr.loadIndex(ctx, cr.manifestSeg.SpanCount, colSpanIndex, func(m *SegmentMeta) uint32 { return m.SpanCount }, &cr.spanLoad, &cr.spanIdx)
}

func (cr *ColdSegmentReader) LogIndex(ctx context.Context) (*index.SegmentIndex, error) {
	return cr.loadIndex(ctx, cr.manifestSeg.LogCount, colLogIndex, func(m *SegmentMeta) uint32 { return m.LogCount }, &cr.logLoad, &cr.logIdx)
}

func (cr *ColdSegmentReader) loadIndex(ctx context.Context, count uint32, blockName string, metaCount func(*SegmentMeta) uint32, state *coldLoad, dst **index.SegmentIndex) (*index.SegmentIndex, error) {
	if count == 0 {
		if err := cr.checkAccess(); err != nil {
			return nil, err
		}
		return nil, cr.verifyArchiveMeta(ctx)
	}
	return cachedColdRead(ctx, cr, state, dst, func() (*index.SegmentIndex, error) {
		return cr.readIndex(ctx, count, blockName, metaCount)
	})
}

func (cr *ColdSegmentReader) readIndex(ctx context.Context, count uint32, blockName string, metaCount func(*SegmentMeta) uint32) (*index.SegmentIndex, error) {
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	wantCount := metaCount(meta)
	if wantCount != count {
		return nil, fmt.Errorf("%w: manifest/footer count mismatch %d != %d", ErrCorruptSegment, count, wantCount)
	}
	if _, ok := meta.Blocks[blockName]; !ok {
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
	if idx.RowCount != wantCount {
		return nil, fmt.Errorf("%w: index row count %d != %d", ErrCorruptSegment, idx.RowCount, wantCount)
	}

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
	if rem <= 0 {
		return 0
	}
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
	return cr.findSpansByTraceID(ctx, traceID, nil)
}

func (cr *ColdSegmentReader) findSpansByTraceID(ctx context.Context, traceID model.TraceID, remaining *atomic.Int64) ([]model.Span, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.SpanCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
	}
	idx, err := cr.SpanIndex(ctx)
	if err != nil {
		return nil, err
	}
	if idx != nil && !traceID.IsZero() && !idx.MayContainTraceID(traceID) {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}

	numGranules, _ := cr.spanGranuleInfo(meta)
	var candidates []int
	for g := range numGranules {
		if idx == nil || traceID.IsZero() || idx.MayContainTraceIDInGranule(g, traceID) {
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
		if remaining != nil && remaining.Add(-int64(len(localRows))) < 0 {
			return ErrTraceLimit
		}
		matched, err := cr.readSpanGranuleRows(gctx, meta, g, localRows, []model.TraceID{traceID}, scratch)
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
	spans, _, err := cr.QuerySpansLimit(ctx, minTime, maxTime, expr, -1)
	return spans, err
}

func (cr *ColdSegmentReader) ReadSpansByRows(ctx context.Context, rows []uint32) ([]model.Span, error) {
	return cr.readSpansByRows(ctx, rows, nil)
}

// knownIDs, when present, came from the checked trace column and correspond
// one-to-one with strictly increasing rows.
func (cr *ColdSegmentReader) readSpansByRows(ctx context.Context, rows []uint32, knownIDs []model.TraceID) ([]model.Span, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.SpanCount == 0 || len(rows) == 0 {
		if cr.manifestSeg.SpanCount == 0 {
			return nil, cr.verifyArchiveMeta(ctx)
		}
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
	if knownIDs != nil && (len(knownIDs) != len(rows) || remap != nil) {
		return nil, ErrCorruptSegment
	}
	_, granuleRows := cr.spanGranuleInfo(meta)
	type rowGranuleTask struct {
		g, start int
		rows     []uint32
	}
	var tasks []rowGranuleTask
	for i := 0; i < len(sortedRows); {
		start := i
		g := int(sortedRows[i]) / granuleRows
		base := uint32(g * granuleRows)
		var localRows []uint32
		for i < len(sortedRows) && int(sortedRows[i])/granuleRows == g {
			localRows = append(localRows, sortedRows[i]-base)
			i++
		}
		tasks = append(tasks, rowGranuleTask{g: g, start: start, rows: localRows})
	}
	results := make([][]model.Span, len(tasks))
	if err := parallelDo(ctx, maxColdReadWorkers, len(tasks), func(gctx context.Context, k int) error {
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		t := tasks[k]
		var ids []model.TraceID
		if knownIDs != nil {
			ids = knownIDs[t.start : t.start+len(t.rows)]
		}
		matched, err := cr.readSpanGranuleRows(gctx, meta, t.g, t.rows, ids, scratch)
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
		data, err := cr.getRange(gctx, int64(r.offset), int64(size))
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

func (cr *ColdSegmentReader) readSpanGranuleRows(ctx context.Context, meta *SegmentMeta, g int, rows []uint32, knownTraceIDs []model.TraceID, scratch *[]byte) ([]model.Span, error) {
	n := cr.spanGranuleRowCount(meta, g)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}
	read, err := cr.spanBlocks(ctx, meta, g, knownTraceIDs != nil, scratch)
	if err != nil {
		return nil, err
	}
	return decodeSpanGranuleRows(read, meta, cr.spanColBlockName(meta, "", g), n, rows, knownTraceIDs)
}

func (cr *ColdSegmentReader) ReadSpans(ctx context.Context) ([]model.Span, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.SpanCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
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
	read, err := cr.spanBlocks(ctx, meta, g, false, scratch)
	if err != nil {
		return err
	}
	return decodeSpanGranuleInto(read, meta, cr.spanColBlockName(meta, "", g), dst)
}
