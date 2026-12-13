package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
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
	dir    string
	meta   SegmentMeta
	data   []byte
	refs   atomic.Int32
	closed atomic.Bool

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

	for name, br := range meta.Blocks {
		if br.Offset < uint64(len(segmentHeaderMagic)) || br.Offset+br.Length > uint64(footerStart) || br.Offset+br.Length < br.Offset {
			return fail("block out of bounds: " + name)
		}
	}

	sr := &SegmentReader{
		dir:  dir,
		meta: meta,
		data: mapped,
	}
	sr.refs.Store(1)
	return sr, nil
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

func (sr *SegmentReader) DecRef() error {
	if sr.refs.Add(-1) > 0 {
		return nil
	}
	sr.mu.Lock()
	defer sr.mu.Unlock()
	if sr.unmapped {
		return nil
	}
	sr.unmapped = true
	data := sr.data
	sr.data = nil
	if data == nil {
		return nil
	}
	return unix.Munmap(data)
}

func (sr *SegmentReader) Close() error {
	if sr.closed.Swap(true) {
		return nil
	}
	return sr.DecRef()
}

func (sr *SegmentReader) readBlock(name string) ([]byte, error) {
	br, ok := sr.meta.Blocks[name]
	if !ok {
		return nil, fmt.Errorf("%w: missing block %s", ErrCorruptSegment, name)
	}
	comp := sr.data[br.Offset : br.Offset+br.Length]
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, fmt.Errorf("%w: checksum mismatch in block %s", ErrCorruptSegment, name)
	}
	raw, err := encoding.DecompressBlock(nil, comp, int(br.UncompressedLen))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress %s: %v", ErrCorruptSegment, name, err)
	}
	if uint64(len(raw)) != br.UncompressedLen {
		return nil, fmt.Errorf("%w: length mismatch in block %s", ErrCorruptSegment, name)
	}
	return raw, nil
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
	traceIDs, err := sr.readBlock(colSpanTraceID)
	if err != nil || len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	var rows []uint32
	for i := 0; i < n; i++ {
		if bytes.Equal(traceIDs[i*16:(i+1)*16], traceID[:]) {
			rows = append(rows, uint32(i))
		}
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return sr.ReadSpansByRows(rows)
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

	rawStart, err := sr.readBlock(colSpanStartTS)
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestamps(rawStart)
	if err != nil || len(starts) != n {
		return nil, fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := sr.readBlock(colSpanDuration)
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestamps(rawDur)
	if err != nil || len(durs) != n {
		return nil, fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	traceIDs, err := sr.readBlock(colSpanTraceID)
	if err != nil || len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	spanIDs, err := sr.readBlock(colSpanSpanID)
	if err != nil || len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
	}
	parentIDs, err := sr.readBlock(colSpanParentID)
	if err != nil || len(parentIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
	}

	rawSvc, err := sr.readBlock(colSpanService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, err := sr.readBlock(colSpanName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, err := sr.readBlock(colSpanStatusMsg)
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDict(rawMsg)
	if err != nil || len(msgs) != n {
		return nil, fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
	}

	kindStatus, err := sr.readBlock(colSpanKindStatus)
	if err != nil || len(kindStatus) != n*2 {
		return nil, fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}

	rawAttrs, err := sr.readBlock(colSpanAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumnSelected(rawAttrs, n, rows)
	if err != nil {
		return nil, err
	}

	out := make([]model.Span, len(rows))
	for k, r := range rows {
		i := int(r)
		s := &out[k]
		s.StartTime = starts[i]
		s.EndTime = int64(uint64(starts[i]) + uint64(durs[i]))
		copy(s.TraceID[:], traceIDs[i*16:(i+1)*16])
		copy(s.SpanID[:], spanIDs[i*8:(i+1)*8])
		copy(s.ParentSpanID[:], parentIDs[i*8:(i+1)*8])
		s.ServiceName = services[i]
		s.Name = names[i]
		s.StatusMsg = msgs[i]
		s.Kind = model.SpanKind(kindStatus[i*2])
		s.Status = model.StatusCode(kindStatus[i*2+1])
		s.Attributes = attrs[k]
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

	bm, exact := idx.Eval(*expr)
	if bm.IsEmpty() {
		return nil, nil
	}
	spans, err := sr.ReadSpansByRows(bm.ToArray())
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
		if globalIdx+chunkLen <= wanted[wi].start {
			globalIdx += chunkLen
			continue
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
			typ := model.AttrType(types[i])
			var strVal string
			var intVal int64
			var fltVal float64
			var boolVal bool

			switch typ {
			case model.AttrString:
				if si >= len(strs) {
					return nil, fmt.Errorf("%w: attr string underflow", ErrCorruptSegment)
				}
				strVal = strs[si]
				si++
			case model.AttrInt:
				if ii >= len(ints) {
					return nil, fmt.Errorf("%w: attr int underflow", ErrCorruptSegment)
				}
				intVal = ints[ii]
				ii++
			case model.AttrFloat:
				if fi >= len(flts) {
					return nil, fmt.Errorf("%w: attr float underflow", ErrCorruptSegment)
				}
				fltVal = flts[fi]
				fi++
			case model.AttrBool:
				if bi >= boolCount {
					return nil, fmt.Errorf("%w: attr bool underflow", ErrCorruptSegment)
				}
				b, err := br.ReadBit()
				if err != nil {
					return nil, fmt.Errorf("%w: attr bool read failed", ErrCorruptSegment)
				}
				boolVal = b
				bi++
			default:
				return nil, fmt.Errorf("%w: invalid attr type %d", ErrCorruptSegment, types[i])
			}

			for wi < len(wanted) && globalIdx >= wanted[wi].end {
				wi++
			}
			if wi < len(wanted) && globalIdx >= wanted[wi].start && globalIdx < wanted[wi].end {
				attr := model.Attribute{
					Key:     keys[i],
					Type:    typ,
					StrVal:  strVal,
					IntVal:  intVal,
					FltVal:  fltVal,
					BoolVal: boolVal,
				}
				for j := wi; j < len(wanted) && globalIdx >= wanted[j].start && globalIdx < wanted[j].end; j++ {
					out[wanted[j].outIdx] = append(out[wanted[j].outIdx], attr)
				}
			}
			globalIdx++
		}
	}

	return out, nil
}

func (sr *SegmentReader) ReadSpans() ([]model.Span, error) {
	n := int(sr.meta.SpanCount)
	if n == 0 {
		return nil, nil
	}

	rawStart, err := sr.readBlock(colSpanStartTS)
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestamps(rawStart)
	if err != nil || len(starts) != n {
		return nil, fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := sr.readBlock(colSpanDuration)
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestamps(rawDur)
	if err != nil || len(durs) != n {
		return nil, fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	traceIDs, err := sr.readBlock(colSpanTraceID)
	if err != nil || len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
	}
	spanIDs, err := sr.readBlock(colSpanSpanID)
	if err != nil || len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
	}
	parentIDs, err := sr.readBlock(colSpanParentID)
	if err != nil || len(parentIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
	}

	rawSvc, err := sr.readBlock(colSpanService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, err := sr.readBlock(colSpanName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, err := sr.readBlock(colSpanStatusMsg)
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDict(rawMsg)
	if err != nil || len(msgs) != n {
		return nil, fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
	}

	kindStatus, err := sr.readBlock(colSpanKindStatus)
	if err != nil || len(kindStatus) != n*2 {
		return nil, fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}

	rawAttrs, err := sr.readBlock(colSpanAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumn(rawAttrs, n)
	if err != nil {
		return nil, err
	}

	out := make([]model.Span, n)
	for i := 0; i < n; i++ {
		s := &out[i]
		s.StartTime = starts[i]
		s.EndTime = int64(uint64(starts[i]) + uint64(durs[i]))
		copy(s.TraceID[:], traceIDs[i*16:(i+1)*16])
		copy(s.SpanID[:], spanIDs[i*8:(i+1)*8])
		copy(s.ParentSpanID[:], parentIDs[i*8:(i+1)*8])
		s.ServiceName = services[i]
		s.Name = names[i]
		s.StatusMsg = msgs[i]
		s.Kind = model.SpanKind(kindStatus[i*2])
		s.Status = model.StatusCode(kindStatus[i*2+1])
		s.Attributes = attrs[i]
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
