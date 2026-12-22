package storage

import (
	"cmp"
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
	dir             string
	meta            SegmentMeta
	data            []byte
	refs            atomic.Int32
	closed          atomic.Bool
	deleteOnRelease atomic.Bool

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
		dir:  dir,
		meta: meta,
		data: mapped,
	}
	sr.refs.Store(1)
	return sr, nil
}

func validateSegmentBlocks(meta *SegmentMeta, footerStart int64) string {
	for name, br := range meta.Blocks {
		if br.Offset < uint64(len(segmentHeaderMagic)) || br.Offset+br.Length > uint64(footerStart) || br.Offset+br.Length < br.Offset {
			return "block out of bounds: " + name
		}
		if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
			return "block uncompressed size exceeds limit: " + name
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

func (sr *SegmentReader) readBlockInto(name string, dst []byte) ([]byte, error) {
	br, ok := sr.meta.Blocks[name]
	if !ok {
		return nil, fmt.Errorf("%w: missing block %s", ErrCorruptSegment, name)
	}
	if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
		return nil, fmt.Errorf("%w: block %s uncompressed size exceeds limit", ErrCorruptSegment, name)
	}
	comp := sr.data[br.Offset : br.Offset+br.Length]
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, fmt.Errorf("%w: checksum mismatch in block %s", ErrCorruptSegment, name)
	}
	raw, err := encoding.DecompressBlock(dst[:0], comp, int(br.UncompressedLen))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress %s: %v", ErrCorruptSegment, name, err)
	}
	if uint64(len(raw)) != br.UncompressedLen {
		return nil, fmt.Errorf("%w: length mismatch in block %s", ErrCorruptSegment, name)
	}
	return raw, nil
}

func (sr *SegmentReader) readBlockPooled(name string) ([]byte, func(), error) {
	br, ok := sr.meta.Blocks[name]
	if !ok {
		return nil, nil, fmt.Errorf("%w: missing block %s", ErrCorruptSegment, name)
	}
	if br.UncompressedLen > uint64(encoding.DefaultMaxDecompressSize) {
		return nil, nil, fmt.Errorf("%w: block %s uncompressed size exceeds limit", ErrCorruptSegment, name)
	}
	comp := sr.data[br.Offset : br.Offset+br.Length]
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, nil, fmt.Errorf("%w: checksum mismatch in block %s", ErrCorruptSegment, name)
	}
	p := encoding.GetScratchBuf(int(br.UncompressedLen))
	raw, err := encoding.DecompressBlock(*p, comp, int(br.UncompressedLen))
	if err != nil {
		encoding.PutScratchBuf(p)
		return nil, nil, fmt.Errorf("%w: decompress %s: %v", ErrCorruptSegment, name, err)
	}
	if uint64(len(raw)) != br.UncompressedLen {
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
	sr.logIdx = idx
	sr.logIdxLoaded = true
	return idx, nil
}

func (sr *SegmentReader) FindSpansByTraceID(traceID model.TraceID) ([]model.Span, error) {
	n := int(sr.meta.SpanCount)
	if n == 0 {
		return nil, nil
	}
	idx, err := sr.SpanIndex()
	if err != nil {
		return nil, err
	}
	if idx != nil && !idx.MayContainTraceID(traceID) {
		return nil, nil
	}

	numGranules, _ := sr.spanGranuleInfo()
	var out []model.Span
	var localRows []uint32

	for g := 0; g < numGranules; g++ {
		if idx != nil && !idx.MayContainTraceIDInGranule(g, traceID) {
			continue
		}
		gRows := sr.spanGranuleRowCount(g)
		traceIDs, rel, err := sr.readBlockPooled(sr.spanColBlockName(colSpanTraceID, g))
		if err != nil {
			return nil, err
		}
		if len(traceIDs) != gRows*16 {
			rel()
			return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
		}
		localRows = localRows[:0]
		for i := 0; i < gRows; i++ {
			off := i * 16
			if *(*[16]byte)(traceIDs[off : off+16]) == traceID {
				localRows = append(localRows, uint32(i))
			}
		}
		rel()
		if len(localRows) == 0 {
			continue
		}
		matched, err := sr.readSpanGranuleRows(g, localRows, &traceID)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	return out, nil
}

func normalizeRowLookup(rows []uint32) ([]uint32, []int) {
	if len(rows) <= 1 {
		return rows, nil
	}
	strict := true
	for i := 1; i < len(rows); i++ {
		if rows[i] <= rows[i-1] {
			strict = false
			break
		}
	}
	if strict {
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
		matched, err := sr.readSpanGranuleRows(g, localRows, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	return reorderSelectedSpans(out, remap), nil
}

func (sr *SegmentReader) readSpanGranuleRows(g int, rows []uint32, knownTraceID *model.TraceID) ([]model.Span, error) {
	n := sr.spanGranuleRowCount(g)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}

	rawStart, relStart, err := sr.readBlockPooled(sr.spanColBlockName(colSpanStartTS, g))
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestampsAt(rawStart, rows)
	relStart()
	if err != nil || len(starts) != len(rows) {
		return nil, fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, relDur, err := sr.readBlockPooled(sr.spanColBlockName(colSpanDuration, g))
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestampsAt(rawDur, rows)
	relDur()
	if err != nil || len(durs) != len(rows) {
		return nil, fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	rawSvc, relSvc, err := sr.readBlockPooled(sr.spanColBlockName(colSpanService, g))
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDictAt(rawSvc, rows)
	relSvc()
	if err != nil || len(services) != len(rows) {
		return nil, fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, relName, err := sr.readBlockPooled(sr.spanColBlockName(colSpanName, g))
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDictAt(rawName, rows)
	relName()
	if err != nil || len(names) != len(rows) {
		return nil, fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, relMsg, err := sr.readBlockPooled(sr.spanColBlockName(colSpanStatusMsg, g))
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDictAt(rawMsg, rows)
	relMsg()
	if err != nil || len(msgs) != len(rows) {
		return nil, fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
	}

	rawAttrs, relAttrs, err := sr.readBlockPooled(sr.spanColBlockName(colSpanAttrs, g))
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumnSelected(rawAttrs, n, rows)
	relAttrs()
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
		traceIDs, relTID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanTraceID, g))
		if err != nil {
			return nil, err
		}
		if len(traceIDs) != n*16 {
			relTID()
			return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
		}
		for k, r := range rows {
			i := int(r)
			copy(out[k].TraceID[:], traceIDs[i*16:(i+1)*16])
		}
		relTID()
	}

	spanIDs, relSID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanSpanID, g))
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != n*8 {
		relSID()
		return nil, fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		copy(out[k].SpanID[:], spanIDs[i*8:(i+1)*8])
	}
	relSID()

	parentIDs, relPID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanParentID, g))
	if err != nil {
		return nil, err
	}
	if len(parentIDs) != n*8 {
		relPID()
		return nil, fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		copy(out[k].ParentSpanID[:], parentIDs[i*8:(i+1)*8])
	}
	relPID()

	kindStatus, relKS, err := sr.readBlockPooled(sr.spanColBlockName(colSpanKindStatus, g))
	if err != nil {
		return nil, err
	}
	if len(kindStatus) != n*2 {
		relKS()
		return nil, fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		out[k].Kind = model.SpanKind(kindStatus[i*2])
		out[k].Status = model.StatusCode(kindStatus[i*2+1])
	}
	relKS()

	if err := sr.readLocalSpanExtras(g, out, n, rows); err != nil {
		return nil, err
	}
	return out, nil
}

func (sr *SegmentReader) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	if sr.meta.SpanCount == 0 {
		return nil, nil
	}
	if minTime != 0 && sr.meta.MaxTime < minTime {
		return nil, nil
	}
	if maxTime != 0 && sr.meta.MinTime > maxTime {
		return nil, nil
	}

	needTimeFilter := (minTime != 0 && sr.meta.MinTime < minTime) || (maxTime != 0 && sr.meta.MaxTime > maxTime)

	if expr == nil {
		all, err := sr.ReadSpans()
		if err != nil || !needTimeFilter {
			return all, err
		}
		return filterSpansByTime(all, minTime, maxTime), nil
	}

	idx, err := sr.SpanIndex()
	if err != nil {
		return nil, err
	}
	if idx == nil {
		all, err := sr.ReadSpans()
		if err != nil {
			return nil, err
		}
		return filterSpans(all, minTime, maxTime, expr), nil
	}

	rows, exact := idx.EvalRows(*expr)
	if len(rows) == 0 {
		return nil, nil
	}
	spans, err := sr.ReadSpansByRows(rows)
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

	rawStart, relStart, err := sr.readBlockPooled(sr.spanColBlockName(colSpanStartTS, g))
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestamps(rawStart)
	relStart()
	if err != nil || len(starts) != n {
		return nil, fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, relDur, err := sr.readBlockPooled(sr.spanColBlockName(colSpanDuration, g))
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestamps(rawDur)
	relDur()
	if err != nil || len(durs) != n {
		return nil, fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	rawSvc, relSvc, err := sr.readBlockPooled(sr.spanColBlockName(colSpanService, g))
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	relSvc()
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, relName, err := sr.readBlockPooled(sr.spanColBlockName(colSpanName, g))
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	relName()
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, relMsg, err := sr.readBlockPooled(sr.spanColBlockName(colSpanStatusMsg, g))
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDict(rawMsg)
	relMsg()
	if err != nil || len(msgs) != n {
		return nil, fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
	}

	rawAttrs, relAttrs, err := sr.readBlockPooled(sr.spanColBlockName(colSpanAttrs, g))
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	relAttrs()
	if err != nil {
		return nil, err
	}

	for i := 0; i < n; i++ {
		s := &dst[i]
		s.StartTime = starts[i]
		s.EndTime = int64(uint64(starts[i]) + uint64(durs[i]))
		s.ServiceName = services[i]
		s.Name = names[i]
		s.StatusMsg = msgs[i]
		s.Attributes = attrs[i]
	}

	traceIDs, relTID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanTraceID, g))
	if err != nil {
		return nil, err
	}
	if len(traceIDs) != n*16 {
		relTID()
		return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(dst[i].TraceID[:], traceIDs[i*16:(i+1)*16])
	}
	relTID()

	spanIDs, relSID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanSpanID, g))
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != n*8 {
		relSID()
		return nil, fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(dst[i].SpanID[:], spanIDs[i*8:(i+1)*8])
	}
	relSID()

	parentIDs, relPID, err := sr.readBlockPooled(sr.spanColBlockName(colSpanParentID, g))
	if err != nil {
		return nil, err
	}
	if len(parentIDs) != n*8 {
		relPID()
		return nil, fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		copy(dst[i].ParentSpanID[:], parentIDs[i*8:(i+1)*8])
	}
	relPID()

	kindStatus, relKS, err := sr.readBlockPooled(sr.spanColBlockName(colSpanKindStatus, g))
	if err != nil {
		return nil, err
	}
	if len(kindStatus) != n*2 {
		relKS()
		return nil, fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}
	for i := 0; i < n; i++ {
		dst[i].Kind = model.SpanKind(kindStatus[i*2])
		dst[i].Status = model.StatusCode(kindStatus[i*2+1])
	}
	relKS()

	if err := sr.readLocalSpanExtras(g, dst, n, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

func (sr *SegmentReader) readLocalSpanExtras(g int, out []model.Span, n int, rows []uint32) error {
	suffix := sr.spanColBlockName("", g)
	if !hasSpanExtras(&sr.meta, suffix) {
		clearSpanExtras(out)
		return nil
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)
	read := func(col string) ([]byte, error) {
		raw, err := sr.readBlockInto(col+suffix, *scratch)
		if err == nil {
			*scratch = raw
		}
		return raw, err
	}
	return readSpanExtras(&sr.meta, suffix, read, out, n, rows)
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

func (sr *SegmentReader) ReadLogs() ([]model.LogRecord, error) {
	n := int(sr.meta.LogCount)
	if n == 0 {
		return nil, nil
	}

	rawTS, err := sr.readBlock(colLogTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad log timestamps", ErrCorruptSegment)
	}

	rawObs, err := sr.readBlock(colLogObsTS)
	if err != nil {
		return nil, err
	}
	obs, err := encoding.DecodeTimestamps(rawObs)
	if err != nil || len(obs) != n {
		return nil, fmt.Errorf("%w: bad log observed timestamps", ErrCorruptSegment)
	}

	traceIDs, err := sr.readBlock(colLogTraceID)
	if err != nil || len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad log trace ids", ErrCorruptSegment)
	}
	spanIDs, err := sr.readBlock(colLogSpanID)
	if err != nil || len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad log span ids", ErrCorruptSegment)
	}

	rawSvc, err := sr.readBlock(colLogService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad log services", ErrCorruptSegment)
	}

	rawSevText, err := sr.readBlock(colLogSevText)
	if err != nil {
		return nil, err
	}
	sevTexts, err := encoding.DecodeDict(rawSevText)
	if err != nil || len(sevTexts) != n {
		return nil, fmt.Errorf("%w: bad log severity text", ErrCorruptSegment)
	}

	rawBody, err := sr.readBlock(colLogBody)
	if err != nil {
		return nil, err
	}
	bodies, err := encoding.DecodeDict(rawBody)
	if err != nil || len(bodies) != n {
		return nil, fmt.Errorf("%w: bad log bodies", ErrCorruptSegment)
	}

	sevs, err := sr.readBlock(colLogSeverity)
	if err != nil || len(sevs) != n {
		return nil, fmt.Errorf("%w: bad log severity", ErrCorruptSegment)
	}

	rawAttrs, err := sr.readBlock(colLogAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return nil, err
	}

	out := make([]model.LogRecord, n)
	for i := 0; i < n; i++ {
		l := &out[i]
		l.Timestamp = ts[i]
		l.ObservedTime = obs[i]
		copy(l.TraceID[:], traceIDs[i*16:(i+1)*16])
		copy(l.SpanID[:], spanIDs[i*8:(i+1)*8])
		l.ServiceName = services[i]
		l.SeverityText = sevTexts[i]
		l.Body = bodies[i]
		l.Severity = model.Severity(sevs[i])
		l.Attributes = attrs[i]
	}
	return out, nil
}

func (sr *SegmentReader) ReadMetrics() ([]model.MetricPoint, error) {
	n := int(sr.meta.MetricCount)
	if n == 0 {
		return nil, nil
	}

	rawTS, err := sr.readBlock(colMetricTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad metric timestamps", ErrCorruptSegment)
	}

	rawVal, err := sr.readBlock(colMetricVal)
	if err != nil {
		return nil, err
	}
	vals, err := encoding.DecodeFloats(rawVal)
	if err != nil || len(vals) != n {
		return nil, fmt.Errorf("%w: bad metric values", ErrCorruptSegment)
	}

	rawName, err := sr.readBlock(colMetricName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad metric names", ErrCorruptSegment)
	}

	rawSvc, err := sr.readBlock(colMetricService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad metric services", ErrCorruptSegment)
	}

	types, err := sr.readBlock(colMetricType)
	if err != nil || len(types) != n {
		return nil, fmt.Errorf("%w: bad metric types", ErrCorruptSegment)
	}

	rawAttrs, err := sr.readBlock(colMetricAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return nil, err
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
		rows[i] = flat[cursor : cursor+int(c)]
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
