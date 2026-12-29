package storage

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"golang.org/x/sys/unix"
)

type SegmentReader struct {
	dir               string
	meta              SegmentMeta
	data              []byte
	footerLen         uint32
	refs              atomic.Int32
	closed            atomic.Bool
	deleteOnRelease   atomic.Bool
	compactionLimited bool // protected by Engine.mu
	traceCache        *traceGranuleCache
	windowCheck       atomic.Pointer[windowValidation]

	mu       sync.Mutex
	unmapped bool

	idxMu         sync.Mutex
	spanIdx       *index.SegmentIndex
	spanIdxLoaded bool
	logIdx        *index.SegmentIndex
	logIdxLoaded  bool
}

func OpenSegment(dir string) (*SegmentReader, error) {
	dataPath := filepath.Join(dir, segmentDataFile)
	f, err := os.Open(dataPath)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	if size < int64(len(segmentHeaderMagic)+segmentTrailerSize) {
		f.Close()
		return nil, fmt.Errorf("%w: file too small (%d bytes)", ErrCorruptSegment, size)
	}

	mapped, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ, unix.MAP_SHARED)
	closeErr := f.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		_ = unix.Munmap(mapped)
		return nil, closeErr
	}

	fail := func(reason string) (*SegmentReader, error) {
		_ = unix.Munmap(mapped)
		return nil, fmt.Errorf("%w: %s", ErrCorruptSegment, reason)
	}

	if string(mapped[:len(segmentHeaderMagic)]) != segmentHeaderMagic {
		return fail("invalid header magic")
	}

	trailer := mapped[size-segmentTrailerSize:]
	if string(trailer[8:16]) != segmentFooterMagic {
		return fail("invalid footer magic")
	}
	footerLen := binary.LittleEndian.Uint32(trailer[0:4])
	footerCRC := binary.LittleEndian.Uint32(trailer[4:8])
	if footerLen == 0 || footerLen > maxFooterSize {
		return fail("invalid footer length")
	}
	footerStart := size - segmentTrailerSize - int64(footerLen)
	if footerStart < int64(len(segmentHeaderMagic)) {
		return fail("footer overlaps header")
	}

	footerBytes := mapped[footerStart : size-segmentTrailerSize]
	if crc32.Checksum(footerBytes, segCastagnoli) != footerCRC {
		return fail("footer checksum mismatch")
	}

	var meta SegmentMeta
	if err := json.Unmarshal(footerBytes, &meta); err != nil {
		return fail("invalid footer json")
	}

	if msg := validateSegmentBlocks(&meta, footerStart); msg != "" {
		return fail(msg)
	}

	sr := &SegmentReader{
		dir:       dir,
		meta:      meta,
		data:      mapped,
		footerLen: footerLen,
	}
	sr.refs.Store(1)
	return sr, nil
}

func validateSegmentBlocks(meta *SegmentMeta, footerStart int64) string {
	type byteSpan struct{ start, end uint64 }
	spans := make([]byteSpan, 0, len(meta.Blocks))
	for name, br := range meta.Blocks {
		if br.Offset < uint64(len(segmentHeaderMagic)) || br.Offset+br.Length > uint64(footerStart) || br.Offset+br.Length < br.Offset {
			return "block out of bounds: " + name
		}
		if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
			return "block uncompressed size exceeds limit: " + name
		}
		spans = append(spans, byteSpan{start: br.Offset, end: br.Offset + br.Length})
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end < spans[j].end
	})
	for i := 1; i < len(spans); i++ {
		if spans[i].start < spans[i-1].end {
			return "overlapping block ranges"
		}
	}
	if msg := validateGranules(meta, meta.SpanCount, meta.SpanGranules, meta.SpanGranuleRows, colSpanTraceID, 16); msg != "" {
		return msg
	}
	if msg := validateGranules(meta, meta.LogCount, meta.LogGranules, meta.LogGranuleRows, colLogTraceID, 16); msg != "" {
		return msg
	}
	return validateGranules(meta, meta.MetricCount, meta.MetricGranules, meta.MetricGranuleRows, colMetricType, 1)
}

func validateGranules(meta *SegmentMeta, count, granules, rows uint32, col string, width uint64) string {
	if granules == 0 {
		if rows != 0 {
			return "unexpected granule rows for legacy layout: " + col
		}
		if count > encoding.MaxEncodedCount {
			return "legacy row count exceeds limit: " + col
		}
	} else if count == 0 || rows == 0 || rows > encoding.MaxEncodedCount || granules != (count-1)/rows+1 {
		return "invalid granule layout: " + col
	}
	layout := newGranuleLayout(count, granules, rows)
	for g := range layout.count {
		name := col + layout.suffix(g)
		br, ok := meta.Blocks[name]
		if !ok || br.UncompressedLen != uint64(layout.size(g))*width {
			return "block row count mismatch: " + name
		}
	}
	return ""
}

func (sr *SegmentReader) Meta() SegmentMeta {
	return sr.meta
}

func (sr *SegmentReader) Dir() string {
	return sr.dir
}

func (sr *SegmentReader) SizeBytes() int64 {
	return int64(len(sr.data))
}

func (sr *SegmentReader) IncRef() bool {
	for {
		cur := sr.refs.Load()
		if cur <= 0 {
			return false
		}
		if sr.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (sr *SegmentReader) MarkDeleteOnRelease() {
	sr.deleteOnRelease.Store(true)
}

func (sr *SegmentReader) DecRef() error {
	if sr.refs.Add(-1) > 0 {
		return nil
	}
	sr.mu.Lock()
	if sr.unmapped {
		sr.mu.Unlock()
		return nil
	}
	sr.unmapped = true
	data := sr.data
	sr.data = nil
	sr.mu.Unlock()
	if sr.traceCache != nil {
		sr.traceCache.remove(sr)
	}

	var unmapErr error
	if data != nil {
		unmapErr = unix.Munmap(data)
	}
	if sr.deleteOnRelease.Load() && sr.dir != "" {
		_ = os.RemoveAll(sr.dir)
	}
	return unmapErr
}

func (sr *SegmentReader) Close() error {
	if sr.closed.Swap(true) {
		return nil
	}
	return sr.DecRef()
}

func (sr *SegmentReader) readBlock(name string) ([]byte, error) {
	return sr.readBlockInto(name, nil)
}

func (sr *SegmentReader) checkedBlock(name string) ([]byte, int, error) {
	br, ok := sr.meta.Blocks[name]
	if !ok {
		return nil, 0, fmt.Errorf("%w: missing block %s", ErrCorruptSegment, name)
	}
	if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
		return nil, 0, fmt.Errorf("%w: block %s uncompressed size exceeds limit", ErrCorruptSegment, name)
	}
	comp := sr.data[br.Offset : br.Offset+br.Length]
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, 0, fmt.Errorf("%w: checksum mismatch in block %s", ErrCorruptSegment, name)
	}
	return comp, int(br.UncompressedLen), nil
}

func (sr *SegmentReader) readBlockInto(name string, dst []byte) ([]byte, error) {
	comp, size, err := sr.checkedBlock(name)
	if err != nil {
		return nil, err
	}
	raw, err := encoding.DecompressBlock(dst[:0], comp, size)
	if err != nil {
		return nil, fmt.Errorf("%w: decompress %s: %v", ErrCorruptSegment, name, err)
	}
	if len(raw) != size {
		return nil, fmt.Errorf("%w: length mismatch in block %s", ErrCorruptSegment, name)
	}
	return raw, nil
}

func (sr *SegmentReader) readBlockPooled(name string) ([]byte, func(), error) {
	comp, size, err := sr.checkedBlock(name)
	if err != nil {
		return nil, nil, err
	}
	p := encoding.GetScratchBuf(size)
	raw, err := encoding.DecompressBlock(*p, comp, size)
	if err != nil {
		encoding.PutScratchBuf(p)
		return nil, nil, fmt.Errorf("%w: decompress %s: %v", ErrCorruptSegment, name, err)
	}
	if len(raw) != size {
		*p = raw
		encoding.PutScratchBuf(p)
		return nil, nil, fmt.Errorf("%w: length mismatch in block %s", ErrCorruptSegment, name)
	}
	*p = raw
	return raw, func() { encoding.PutScratchBuf(p) }, nil
}

func (sr *SegmentReader) spanGranuleInfo() (int, int) {
	if sr.meta.SpanGranules > 0 && sr.meta.SpanGranuleRows > 0 {
		return int(sr.meta.SpanGranules), int(sr.meta.SpanGranuleRows)
	}
	if sr.meta.SpanCount == 0 {
		return 0, 0
	}
	return 1, int(sr.meta.SpanCount)
}

func (sr *SegmentReader) spanGranuleRowCount(g int) int {
	numGranules, granuleRows := sr.spanGranuleInfo()
	if g < 0 || g >= numGranules {
		return 0
	}
	start := g * granuleRows
	rem := int(sr.meta.SpanCount) - start
	if rem <= 0 {
		return 0
	}
	if rem > granuleRows {
		return granuleRows
	}
	return rem
}

func (sr *SegmentReader) spanColBlockName(col string, g int) string {
	if sr.meta.SpanGranules > 0 {
		return granuleBlockName(col, g)
	}
	return col
}

func (sr *SegmentReader) SpanIndex() (*index.SegmentIndex, error) {
	if sr.meta.SpanCount == 0 {
		return nil, nil
	}
	sr.idxMu.Lock()
	defer sr.idxMu.Unlock()
	if sr.spanIdxLoaded {
		return sr.spanIdx, nil
	}
	if _, ok := sr.meta.Blocks[colSpanIndex]; !ok {
		sr.spanIdxLoaded = true
		return nil, nil
	}
	raw, err := sr.readBlock(colSpanIndex)
	if err != nil {
		return nil, err
	}
	idx, err := index.UnmarshalSegmentIndex(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptSegment, err)
	}
	if idx.RowCount != sr.meta.SpanCount {
		return nil, fmt.Errorf("%w: span index row count %d != %d", ErrCorruptSegment, idx.RowCount, sr.meta.SpanCount)
	}
	sr.spanIdx = idx
	sr.spanIdxLoaded = true
	return idx, nil
}

func (sr *SegmentReader) LogIndex() (*index.SegmentIndex, error) {
	if sr.meta.LogCount == 0 {
		return nil, nil
	}
	sr.idxMu.Lock()
	defer sr.idxMu.Unlock()
	if sr.logIdxLoaded {
		return sr.logIdx, nil
	}
	if _, ok := sr.meta.Blocks[colLogIndex]; !ok {
		sr.logIdxLoaded = true
		return nil, nil
	}
	raw, err := sr.readBlock(colLogIndex)
	if err != nil {
		return nil, err
	}
	idx, err := index.UnmarshalSegmentIndex(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptSegment, err)
	}
	if idx.RowCount != sr.meta.LogCount {
		return nil, fmt.Errorf("%w: log index row count %d != %d", ErrCorruptSegment, idx.RowCount, sr.meta.LogCount)
	}
	sr.logIdx = idx
	sr.logIdxLoaded = true
	return idx, nil
}

func (sr *SegmentReader) FindSpansByTraceID(traceID model.TraceID) ([]model.Span, error) {
	return sr.findSpansByTraceID(context.Background(), traceID, nil)
}

func (sr *SegmentReader) findSpansByTraceID(ctx context.Context, traceID model.TraceID, remaining *atomic.Int64) ([]model.Span, error) {
	n := int(sr.meta.SpanCount)
	if n == 0 {
		return nil, nil
	}
	idx, err := sr.SpanIndex()
	if err != nil {
		return nil, err
	}
	if idx != nil && !traceID.IsZero() && !idx.MayContainTraceID(traceID) {
		return nil, nil
	}

	numGranules, _ := sr.spanGranuleInfo()
	var out []model.Span
	var localRows []uint32

	for g := 0; g < numGranules; g++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if idx != nil && !traceID.IsZero() && !idx.MayContainTraceIDInGranule(g, traceID) {
			continue
		}
		var cached *tracePageData
		if sr.traceCache != nil {
			cached = sr.traceCache.lookup(sr, g)
		}
		localRows, err = sr.traceRows(g, traceID, cached, localRows[:0])
		if err != nil {
			return nil, err
		}
		if len(localRows) == 0 {
			continue
		}
		if remaining != nil && remaining.Add(-int64(len(localRows))) < 0 {
			return nil, ErrTraceLimit
		}
		matched, err := sr.readSpanGranuleRows(g, localRows, []model.TraceID{traceID}, cached)
		if err != nil {
			return nil, err
		}
		out = appendSpanBatch(out, matched)
	}
	return out, nil
}

func (sr *SegmentReader) traceRows(g int, id model.TraceID, cached *tracePageData, rows []uint32) ([]uint32, error) {
	name := sr.spanColBlockName(colSpanTraceID, g)
	if cached != nil {
		if _, _, err := sr.checkedBlock(name); err != nil {
			return nil, err
		}
		idx := &cached.index
		for pos := idx.head[idx.bucket(id)]; pos != 0; pos = idx.prev[pos-1] {
			if cached.spans[pos-1].TraceID == id {
				rows = append(rows, uint32(pos-1))
			}
		}
		slices.Reverse(rows)
		return rows, nil
	}

	traceIDs, release, err := sr.readBlockPooled(name)
	if err != nil {
		return nil, err
	}
	defer release()
	n := sr.spanGranuleRowCount(g)
	if len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	for i := range n {
		if model.TraceID(traceIDs[i*16:]) == id {
			rows = append(rows, uint32(i))
		}
	}
	return rows, nil
}

func strictlyIncreasingRows(rows []uint32) bool {
	for i := 1; i < len(rows); i++ {
		if rows[i] <= rows[i-1] {
			return false
		}
	}
	return true
}

func normalizeRowLookup(rows []uint32) ([]uint32, []int) {
	if strictlyIncreasingRows(rows) {
		return rows, nil
	}

	type indexedRow struct {
		row uint32
		pos int
	}
	order := make([]indexedRow, len(rows))
	for i, r := range rows {
		order[i] = indexedRow{row: r, pos: i}
	}
	slices.SortFunc(order, func(a, b indexedRow) int {
		if c := cmp.Compare(a.row, b.row); c != 0 {
			return c
		}
		return cmp.Compare(a.pos, b.pos)
	})

	unique := make([]uint32, 0, len(rows))
	remap := make([]int, len(rows))
	for _, item := range order {
		if len(unique) == 0 || unique[len(unique)-1] != item.row {
			unique = append(unique, item.row)
		}
		remap[item.pos] = len(unique) - 1
	}
	return unique, remap
}

func reorderSelectedSpans(selected []model.Span, remap []int) []model.Span {
	if remap == nil {
		return selected
	}
	out := make([]model.Span, len(remap))
	used := make([]bool, len(selected))
	for callerPos, srcIdx := range remap {
		sp := selected[srcIdx]
		if used[srcIdx] {
			sp.Attributes = slices.Clone(sp.Attributes)
			sp.Events = slices.Clone(sp.Events)
			sp.Links = slices.Clone(sp.Links)
		}
		used[srcIdx] = true
		out[callerPos] = sp
	}
	return out
}

func (sr *SegmentReader) ReadSpansByRows(rows []uint32) ([]model.Span, error) {
	n := int(sr.meta.SpanCount)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}
	for _, r := range rows {
		if int(r) >= n {
			return nil, fmt.Errorf("%w: row index %d out of range %d", ErrCorruptSegment, r, n)
		}
	}

	sortedRows, remap := normalizeRowLookup(rows)
	_, granuleRows := sr.spanGranuleInfo()
	out := make([]model.Span, 0, len(sortedRows))
	var localRows []uint32

	i := 0
	for i < len(sortedRows) {
		g := int(sortedRows[i]) / granuleRows
		base := uint32(g * granuleRows)
		localRows = localRows[:0]
		for i < len(sortedRows) && int(sortedRows[i])/granuleRows == g {
			localRows = append(localRows, sortedRows[i]-base)
			i++
		}
		matched, err := sr.readSpanGranuleRows(g, localRows, nil, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	return reorderSelectedSpans(out, remap), nil
}

func (sr *SegmentReader) localColumnReader(scratch *[]byte, suffix string) func(string) ([]byte, error) {
	return func(col string) ([]byte, error) {
		raw, err := sr.readBlockInto(col+suffix, *scratch)
		if err == nil {
			*scratch = raw
		}
		return raw, err
	}
}

func (sr *SegmentReader) readSpanGranuleRows(g int, rows []uint32, knownTraceIDs []model.TraceID, cached *tracePageData) ([]model.Span, error) {
	n := sr.spanGranuleRowCount(g)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)
	suffix := sr.spanColBlockName("", g)
	read := sr.localColumnReader(scratch, suffix)
	if cached == nil && knownTraceIDs != nil && sr.traceCache != nil {
		cached = sr.traceCache.promote(sr, g, n, read)
	}
	if cached != nil {
		return sr.selectCachedTraceRows(cached.spans, rows, suffix, read)
	}
	return decodeSpanGranuleRows(read, &sr.meta, suffix, n, rows, knownTraceIDs)
}

func (sr *SegmentReader) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	spans, _, err := sr.QuerySpansLimit(minTime, maxTime, expr, -1)
	return spans, err
}

func filterSpansByTime(spans []model.Span, minTime, maxTime int64) []model.Span {
	out := spans[:0]
	for i := range spans {
		if spanInTimeRange(&spans[i], minTime, maxTime) {
			out = append(out, spans[i])
		}
	}
	return out
}

func filterSpans(spans []model.Span, minTime, maxTime int64, expr *index.Expr) []model.Span {
	out := spans[:0]
	for i := range spans {
		if spanInTimeRange(&spans[i], minTime, maxTime) && (expr == nil || index.MatchSpan(&spans[i], *expr)) {
			out = append(out, spans[i])
		}
	}
	return out
}

func spanInTimeRange(s *model.Span, minTime, maxTime int64) bool {
	if minTime != 0 && s.EndTime < minTime && s.StartTime < minTime {
		return false
	}
	if maxTime != 0 && s.StartTime > maxTime {
		return false
	}
	return true
}

func decodeAttrColumnSelected(data []byte, expectedRows int, rows []uint32) ([][]model.Attribute, error) {
	pos := 0
	readU32 := func() (uint32, error) {
		if len(data)-pos < 4 {
			return 0, fmt.Errorf("%w: truncated attr column", ErrCorruptSegment)
		}
		v := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		return v, nil
	}
	readSlice := func() ([]byte, error) {
		n, err := readU32()
		if err != nil {
			return nil, err
		}
		if int(n) > len(data)-pos {
			return nil, fmt.Errorf("%w: truncated attr slice", ErrCorruptSegment)
		}
		s := data[pos : pos+int(n)]
		pos += int(n)
		return s, nil
	}

	rowCount, err := readU32()
	if err != nil {
		return nil, err
	}
	if int(rowCount) != expectedRows {
		return nil, fmt.Errorf("%w: attr row count %d != %d", ErrCorruptSegment, rowCount, expectedRows)
	}

	type attrRange struct {
		outIdx int
		start  uint32
		end    uint32
	}
	wanted := make([]attrRange, 0, len(rows))
	var sumCounts uint64
	ri := 0
	for r := uint32(0); r < rowCount; r++ {
		c, err := readU32()
		if err != nil {
			return nil, err
		}
		for ri < len(rows) && rows[ri] == r {
			if c > 0 {
				wanted = append(wanted, attrRange{
					outIdx: ri,
					start:  uint32(sumCounts),
					end:    uint32(sumCounts) + c,
				})
			}
			ri++
		}
		sumCounts += uint64(c)
	}
	if ri != len(rows) {
		return nil, fmt.Errorf("%w: invalid attr row selection", ErrCorruptSegment)
	}

	totalAttrs, err := readU32()
	if err != nil {
		return nil, err
	}
	if uint64(totalAttrs) != sumCounts {
		return nil, fmt.Errorf("%w: attr total count mismatch", ErrCorruptSegment)
	}

	out := make([][]model.Attribute, len(rows))
	if totalAttrs == 0 || len(wanted) == 0 {
		return out, nil
	}

	numChunks, err := readU32()
	if err != nil {
		return nil, err
	}

	wi := 0
	var globalIdx uint32
	for c := uint32(0); c < numChunks && wi < len(wanted); c++ {
		encKeys, err := readSlice()
		if err != nil {
			return nil, err
		}
		types, err := readSlice()
		if err != nil {
			return nil, err
		}
		encStrs, err := readSlice()
		if err != nil {
			return nil, err
		}
		encInts, err := readSlice()
		if err != nil {
			return nil, err
		}
		encFlts, err := readSlice()
		if err != nil {
			return nil, err
		}
		boolCount, err := readU32()
		if err != nil {
			return nil, err
		}
		encBools, err := readSlice()
		if err != nil {
			return nil, err
		}

		chunkLen := uint32(len(types))
		chunkEnd := globalIdx + chunkLen
		if chunkEnd <= wanted[wi].start {
			globalIdx = chunkEnd
			continue
		}

		maxWanted := wanted[len(wanted)-1].end
		scanLimit := chunkLen
		if globalIdx+scanLimit > maxWanted {
			scanLimit = maxWanted - globalIdx
		}

		type wantedAttr struct {
			outIdx  int
			typ     model.AttrType
			valSlot int
		}
		var needKeys []uint32
		var needStrs []uint32
		var needInts []uint32
		var needFlts []uint32
		var needBools []uint32
		var items []wantedAttr

		var si, ii, fi, bi uint32
		curW := wi
		for i := uint32(0); i < scanLimit; i++ {
			typ := model.AttrType(types[i])
			var typedIdx uint32
			switch typ {
			case model.AttrString:
				typedIdx = si
				si++
			case model.AttrInt:
				typedIdx = ii
				ii++
			case model.AttrFloat:
				typedIdx = fi
				fi++
			case model.AttrBool:
				if bi >= boolCount {
					return nil, fmt.Errorf("%w: attr bool underflow", ErrCorruptSegment)
				}
				typedIdx = bi
				bi++
			default:
				return nil, fmt.Errorf("%w: invalid attr type %d", ErrCorruptSegment, types[i])
			}

			gIdx := globalIdx + i
			for curW < len(wanted) && gIdx >= wanted[curW].end {
				curW++
			}
			if curW < len(wanted) && gIdx >= wanted[curW].start && gIdx < wanted[curW].end {
				needKeys = append(needKeys, i)
				valSlot := 0
				switch typ {
				case model.AttrString:
					valSlot = len(needStrs)
					needStrs = append(needStrs, typedIdx)
				case model.AttrInt:
					valSlot = len(needInts)
					needInts = append(needInts, typedIdx)
				case model.AttrFloat:
					valSlot = len(needFlts)
					needFlts = append(needFlts, typedIdx)
				case model.AttrBool:
					valSlot = len(needBools)
					needBools = append(needBools, typedIdx)
				}
				for j := curW; j < len(wanted) && gIdx >= wanted[j].start && gIdx < wanted[j].end; j++ {
					items = append(items, wantedAttr{
						outIdx:  wanted[j].outIdx,
						typ:     typ,
						valSlot: valSlot,
					})
					if j > curW {
						needKeys = append(needKeys, i)
					}
				}
			}
		}

		keys, err := encoding.DecodeDictAt(encKeys, needKeys)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr keys", ErrCorruptSegment)
		}
		strs, err := encoding.DecodeDictAt(encStrs, needStrs)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr strings", ErrCorruptSegment)
		}
		ints, err := encoding.DecodeTimestampsAt(encInts, needInts)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr ints", ErrCorruptSegment)
		}
		flts, err := encoding.DecodeFloatsAt(encFlts, needFlts)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr floats", ErrCorruptSegment)
		}

		var boolVals []bool
		if len(needBools) > 0 {
			br := encoding.NewBitReader(encBools)
			boolVals = make([]bool, len(needBools))
			for k, bIdx := range needBools {
				if err := br.SeekBit(uint64(bIdx)); err != nil {
					return nil, fmt.Errorf("%w: attr bool seek failed", ErrCorruptSegment)
				}
				b, err := br.ReadBit()
				if err != nil {
					return nil, fmt.Errorf("%w: attr bool read failed", ErrCorruptSegment)
				}
				boolVals[k] = b
			}
		}

		for k, it := range items {
			attr := model.Attribute{
				Key:  keys[k],
				Type: it.typ,
			}
			switch it.typ {
			case model.AttrString:
				attr.StrVal = strs[it.valSlot]
			case model.AttrInt:
				attr.IntVal = ints[it.valSlot]
			case model.AttrFloat:
				attr.FltVal = flts[it.valSlot]
			case model.AttrBool:
				attr.BoolVal = boolVals[it.valSlot]
			}
			out[it.outIdx] = append(out[it.outIdx], attr)
		}

		for wi < len(wanted) && chunkEnd >= wanted[wi].end {
			wi++
		}
		globalIdx = chunkEnd
	}
	if wi != len(wanted) {
		return nil, fmt.Errorf("%w: truncated attr chunks", ErrCorruptSegment)
	}

	return out, nil
}

func (sr *SegmentReader) ReadSpanGranule(g int, dst []model.Span) ([]model.Span, error) {
	n := sr.spanGranuleRowCount(g)
	if n == 0 {
		return dst[:0], nil
	}
	if cap(dst) < n {
		dst = make([]model.Span, n)
	} else {
		dst = dst[:n]
	}

	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)
	suffix := sr.spanColBlockName("", g)
	if err := decodeSpanGranuleInto(sr.localColumnReader(scratch, suffix), &sr.meta, suffix, dst); err != nil {
		return nil, err
	}
	return dst, nil
}

func (sr *SegmentReader) ReadSpans() ([]model.Span, error) {
	total := int(sr.meta.SpanCount)
	if total == 0 {
		return nil, nil
	}

	numGranules, _ := sr.spanGranuleInfo()
	out := make([]model.Span, 0, total)

	for g := 0; g < numGranules; g++ {
		n := sr.spanGranuleRowCount(g)
		if n == 0 {
			continue
		}
		base := len(out)
		if _, err := sr.ReadSpanGranule(g, out[base:base:cap(out)]); err != nil {
			return nil, err
		}
		out = out[:base+n]
	}
	return out, nil
}

// Check encoded counts before decoders allocate arrays from nested headers.
func columnFits(data []byte, limit int) bool {
	return len(data) >= 4 && binary.LittleEndian.Uint32(data) <= uint32(limit)
}

func dictFits(data []byte, limit int) bool {
	return len(data) >= 8 && columnFits(data, limit) &&
		binary.LittleEndian.Uint32(data[4:]) <= binary.LittleEndian.Uint32(data)
}

func decodeAttrColumn(data []byte, expectedRows int) ([][]model.Attribute, error) {
	pos := 0
	readU32 := func() (uint32, error) {
		if len(data)-pos < 4 {
			return 0, fmt.Errorf("%w: truncated attr column", ErrCorruptSegment)
		}
		v := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		return v, nil
	}
	readSlice := func() ([]byte, error) {
		n, err := readU32()
		if err != nil {
			return nil, err
		}
		if int(n) > len(data)-pos {
			return nil, fmt.Errorf("%w: truncated attr slice", ErrCorruptSegment)
		}
		s := data[pos : pos+int(n)]
		pos += int(n)
		return s, nil
	}

	rowCount, err := readU32()
	if err != nil {
		return nil, err
	}
	if int(rowCount) != expectedRows {
		return nil, fmt.Errorf("%w: attr row count %d != %d", ErrCorruptSegment, rowCount, expectedRows)
	}

	counts := make([]uint32, rowCount)
	var sumCounts uint64
	for i := range counts {
		c, err := readU32()
		if err != nil {
			return nil, err
		}
		counts[i] = c
		sumCounts += uint64(c)
	}

	totalAttrs, err := readU32()
	if err != nil {
		return nil, err
	}
	if uint64(totalAttrs) != sumCounts {
		return nil, fmt.Errorf("%w: attr total count mismatch", ErrCorruptSegment)
	}

	rows := make([][]model.Attribute, rowCount)
	if totalAttrs == 0 {
		return rows, nil
	}

	numChunks, err := readU32()
	if err != nil {
		return nil, err
	}
	if uint64(totalAttrs) > uint64(len(data)-pos) {
		return nil, fmt.Errorf("%w: attr count exceeds payload", ErrCorruptSegment)
	}

	flat := make([]model.Attribute, 0, totalAttrs)
	for c := uint32(0); c < numChunks; c++ {
		encKeys, err := readSlice()
		if err != nil {
			return nil, err
		}
		types, err := readSlice()
		if err != nil {
			return nil, err
		}
		encStrs, err := readSlice()
		if err != nil {
			return nil, err
		}
		encInts, err := readSlice()
		if err != nil {
			return nil, err
		}
		encFlts, err := readSlice()
		if err != nil {
			return nil, err
		}
		boolCount, err := readU32()
		if err != nil {
			return nil, err
		}
		encBools, err := readSlice()
		if err != nil {
			return nil, err
		}

		n := len(types)
		if n > int(totalAttrs)-len(flat) || !dictFits(encKeys, n) || !dictFits(encStrs, n) ||
			!columnFits(encInts, n) || !columnFits(encFlts, n) || boolCount > uint32(n) {
			return nil, fmt.Errorf("%w: attr chunk count exceeds payload", ErrCorruptSegment)
		}
		keys, err := encoding.DecodeDict(encKeys)
		if err != nil || len(keys) != len(types) {
			return nil, fmt.Errorf("%w: bad attr keys", ErrCorruptSegment)
		}
		strs, err := encoding.DecodeDict(encStrs)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr strings", ErrCorruptSegment)
		}
		ints, err := encoding.DecodeTimestamps(encInts)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr ints", ErrCorruptSegment)
		}
		flts, err := encoding.DecodeFloats(encFlts)
		if err != nil {
			return nil, fmt.Errorf("%w: bad attr floats", ErrCorruptSegment)
		}
		br := encoding.NewBitReader(encBools)

		si, ii, fi, bi := 0, 0, 0, uint32(0)
		for i := range keys {
			attr := model.Attribute{
				Key:  keys[i],
				Type: model.AttrType(types[i]),
			}
			switch attr.Type {
			case model.AttrString:
				if si >= len(strs) {
					return nil, fmt.Errorf("%w: attr string underflow", ErrCorruptSegment)
				}
				attr.StrVal = strs[si]
				si++
			case model.AttrInt:
				if ii >= len(ints) {
					return nil, fmt.Errorf("%w: attr int underflow", ErrCorruptSegment)
				}
				attr.IntVal = ints[ii]
				ii++
			case model.AttrFloat:
				if fi >= len(flts) {
					return nil, fmt.Errorf("%w: attr float underflow", ErrCorruptSegment)
				}
				attr.FltVal = flts[fi]
				fi++
			case model.AttrBool:
				if bi >= boolCount {
					return nil, fmt.Errorf("%w: attr bool underflow", ErrCorruptSegment)
				}
				b, err := br.ReadBit()
				if err != nil {
					return nil, fmt.Errorf("%w: attr bool read failed", ErrCorruptSegment)
				}
				attr.BoolVal = b
				bi++
			default:
				return nil, fmt.Errorf("%w: invalid attr type %d", ErrCorruptSegment, types[i])
			}
			flat = append(flat, attr)
		}
	}

	if uint32(len(flat)) != totalAttrs {
		return nil, fmt.Errorf("%w: decoded %d attrs, want %d", ErrCorruptSegment, len(flat), totalAttrs)
	}

	cursor := 0
	for i, c := range counts {
		if c == 0 {
			continue
		}
		rows[i] = flat[cursor : cursor+int(c) : cursor+int(c)]
		cursor += int(c)
	}
	return rows, nil
}

type segmentEntry struct {
	id  uint64
	dir string
}

func cleanTmpSegments(segmentsDir string) error {
	entries, err := os.ReadDir(segmentsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	removed := false
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), segmentTmpSuffix) {
			if err := os.RemoveAll(filepath.Join(segmentsDir, e.Name())); err != nil {
				return err
			}
			removed = true
		}
	}
	if removed {
		return syncDir(segmentsDir)
	}
	return nil
}

func listSegmentDirs(segmentsDir string) ([]segmentEntry, error) {
	entries, err := os.ReadDir(segmentsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []segmentEntry
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || !strings.HasPrefix(name, segmentDirPrefix) || strings.HasSuffix(name, segmentTmpSuffix) {
			continue
		}
		idStr := strings.TrimPrefix(name, segmentDirPrefix)
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			continue
		}
		out = append(out, segmentEntry{
			id:  id,
			dir: filepath.Join(segmentsDir, name),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].id < out[j].id
	})
	return out, nil
}
