package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"sync"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

type ColdSegmentReader struct {
	store       objstore.Store
	manifestSeg ManifestSegment

	mu            sync.Mutex
	meta          *SegmentMeta
	spanIdx       *index.SegmentIndex
	spanIdxLoaded bool
	logIdx        *index.SegmentIndex
	logIdxLoaded  bool
}

func NewColdSegmentReader(store objstore.Store, ms ManifestSegment) *ColdSegmentReader {
	return &ColdSegmentReader{
		store:       store,
		manifestSeg: ms,
	}
}

func (cr *ColdSegmentReader) ManifestSegment() ManifestSegment {
	return cr.manifestSeg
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
	for name, br := range meta.Blocks {
		if br.Offset < uint64(len(segmentHeaderMagic)) || br.Offset+br.Length > uint64(footerStart) || br.Offset+br.Length < br.Offset {
			return nil, fmt.Errorf("%w: cold block out of bounds: %s", ErrCorruptSegment, name)
		}
	}

	cr.mu.Lock()
	if cr.meta == nil {
		cr.meta = &meta
	}
	m := cr.meta
	cr.mu.Unlock()
	return m, nil
}

func (cr *ColdSegmentReader) readBlock(ctx context.Context, meta *SegmentMeta, name string) ([]byte, error) {
	br, ok := meta.Blocks[name]
	if !ok {
		return nil, fmt.Errorf("%w: missing cold block %s", ErrCorruptSegment, name)
	}
	comp, err := cr.store.GetRange(ctx, cr.manifestSeg.ObjectKey, int64(br.Offset), int64(br.Length))
	if err != nil {
		return nil, err
	}
	if uint64(len(comp)) != br.Length {
		return nil, fmt.Errorf("%w: short cold block %s", ErrCorruptSegment, name)
	}
	if crc32.Checksum(comp, segCastagnoli) != br.CRC32 {
		return nil, fmt.Errorf("%w: checksum mismatch in cold block %s", ErrCorruptSegment, name)
	}
	raw, err := encoding.DecompressBlock(nil, comp, int(br.UncompressedLen))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress cold %s: %v", ErrCorruptSegment, name, err)
	}
	if uint64(len(raw)) != br.UncompressedLen {
		return nil, fmt.Errorf("%w: length mismatch in cold block %s", ErrCorruptSegment, name)
	}
	return raw, nil
}

func (cr *ColdSegmentReader) SpanIndex(ctx context.Context) (*index.SegmentIndex, error) {
	if cr.manifestSeg.SpanCount == 0 {
		return nil, nil
	}
	cr.mu.Lock()
	if cr.spanIdxLoaded {
		idx := cr.spanIdx
		cr.mu.Unlock()
		return idx, nil
	}
	cr.mu.Unlock()

	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	if _, ok := meta.Blocks[colSpanIndex]; !ok {
		cr.mu.Lock()
		cr.spanIdxLoaded = true
		cr.mu.Unlock()
		return nil, nil
	}
	raw, err := cr.readBlock(ctx, meta, colSpanIndex)
	if err != nil {
		return nil, err
	}
	idx, err := index.UnmarshalSegmentIndex(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptSegment, err)
	}

	cr.mu.Lock()
	cr.spanIdx = idx
	cr.spanIdxLoaded = true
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
	var out []model.Span
	var localRows []uint32

	for g := 0; g < numGranules; g++ {
		if idx != nil && !idx.MayContainTraceIDInGranule(g, traceID) {
			continue
		}
		gRows := cr.spanGranuleRowCount(meta, g)
		traceIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanTraceID, g))
		if err != nil {
			return nil, err
		}
		if len(traceIDs) != gRows*16 {
			return nil, fmt.Errorf("%w: bad cold span trace ids", ErrCorruptSegment)
		}
		localRows = localRows[:0]
		for i := 0; i < gRows; i++ {
			off := i * 16
			if *(*[16]byte)(traceIDs[off : off+16]) == traceID {
				localRows = append(localRows, uint32(i))
			}
		}
		if len(localRows) == 0 {
			continue
		}
		matched, err := cr.readSpanGranuleRows(ctx, meta, g, localRows, &traceID)
		if err != nil {
			return nil, err
		}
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

	_, granuleRows := cr.spanGranuleInfo(meta)
	out := make([]model.Span, 0, len(rows))
	var localRows []uint32

	i := 0
	for i < len(rows) {
		g := int(rows[i]) / granuleRows
		base := uint32(g * granuleRows)
		localRows = localRows[:0]
		for i < len(rows) && int(rows[i])/granuleRows == g {
			localRows = append(localRows, rows[i]-base)
			i++
		}
		matched, err := cr.readSpanGranuleRows(ctx, meta, g, localRows, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	return out, nil
}

func (cr *ColdSegmentReader) readSpanGranuleRows(ctx context.Context, meta *SegmentMeta, g int, rows []uint32, knownTraceID *model.TraceID) ([]model.Span, error) {
	n := cr.spanGranuleRowCount(meta, g)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}

	rawStart, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanStartTS, g))
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestampsAt(rawStart, rows)
	if err != nil || len(starts) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanDuration, g))
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestampsAt(rawDur, rows)
	if err != nil || len(durs) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span durations", ErrCorruptSegment)
	}

	rawSvc, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanService, g))
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDictAt(rawSvc, rows)
	if err != nil || len(services) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span services", ErrCorruptSegment)
	}

	rawName, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanName, g))
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDictAt(rawName, rows)
	if err != nil || len(names) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span names", ErrCorruptSegment)
	}

	rawMsg, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanStatusMsg, g))
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDictAt(rawMsg, rows)
	if err != nil || len(msgs) != len(rows) {
		return nil, fmt.Errorf("%w: bad cold span status msgs", ErrCorruptSegment)
	}

	rawAttrs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanAttrs, g))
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
		traceIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanTraceID, g))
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

	spanIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanSpanID, g))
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

	parentIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanParentID, g))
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

	kindStatus, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanKindStatus, g))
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
	numGranules, _ := cr.spanGranuleInfo(meta)
	out := make([]model.Span, 0, meta.SpanCount)

	for g := 0; g < numGranules; g++ {
		n := cr.spanGranuleRowCount(meta, g)
		if n == 0 {
			continue
		}
		rawStart, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanStartTS, g))
		if err != nil {
			return nil, err
		}
		starts, err := encoding.DecodeTimestamps(rawStart)
		if err != nil || len(starts) != n {
			return nil, fmt.Errorf("%w: bad cold span start timestamps", ErrCorruptSegment)
		}

		rawDur, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanDuration, g))
		if err != nil {
			return nil, err
		}
		durs, err := encoding.DecodeTimestamps(rawDur)
		if err != nil || len(durs) != n {
			return nil, fmt.Errorf("%w: bad cold span durations", ErrCorruptSegment)
		}

		rawSvc, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanService, g))
		if err != nil {
			return nil, err
		}
		services, err := encoding.DecodeDict(rawSvc)
		if err != nil || len(services) != n {
			return nil, fmt.Errorf("%w: bad cold span services", ErrCorruptSegment)
		}

		rawName, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanName, g))
		if err != nil {
			return nil, err
		}
		names, err := encoding.DecodeDict(rawName)
		if err != nil || len(names) != n {
			return nil, fmt.Errorf("%w: bad cold span names", ErrCorruptSegment)
		}

		rawMsg, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanStatusMsg, g))
		if err != nil {
			return nil, err
		}
		msgs, err := encoding.DecodeDict(rawMsg)
		if err != nil || len(msgs) != n {
			return nil, fmt.Errorf("%w: bad cold span status msgs", ErrCorruptSegment)
		}

		rawAttrs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanAttrs, g))
		if err != nil {
			return nil, err
		}
		attrs, err := decodeAttrColumn(rawAttrs, n)
		if err != nil {
			return nil, err
		}

		traceIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanTraceID, g))
		if err != nil || len(traceIDs) != n*16 {
			return nil, fmt.Errorf("%w: bad cold span trace ids", ErrCorruptSegment)
		}
		spanIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanSpanID, g))
		if err != nil || len(spanIDs) != n*8 {
			return nil, fmt.Errorf("%w: bad cold span ids", ErrCorruptSegment)
		}
		parentIDs, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanParentID, g))
		if err != nil || len(parentIDs) != n*8 {
			return nil, fmt.Errorf("%w: bad cold span parent ids", ErrCorruptSegment)
		}
		kindStatus, err := cr.readBlock(ctx, meta, cr.spanColBlockName(meta, colSpanKindStatus, g))
		if err != nil || len(kindStatus) != n*2 {
			return nil, fmt.Errorf("%w: bad cold span kind/status", ErrCorruptSegment)
		}

		base := len(out)
		out = out[:base+n]
		for i := 0; i < n; i++ {
			s := &out[base+i]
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
	}
	return out, nil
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

	rawTS, err := cr.readBlock(ctx, meta, colLogTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad cold log timestamps", ErrCorruptSegment)
	}

	rawObs, err := cr.readBlock(ctx, meta, colLogObsTS)
	if err != nil {
		return nil, err
	}
	obs, err := encoding.DecodeTimestamps(rawObs)
	if err != nil || len(obs) != n {
		return nil, fmt.Errorf("%w: bad cold log observed timestamps", ErrCorruptSegment)
	}

	traceIDs, err := cr.readBlock(ctx, meta, colLogTraceID)
	if err != nil || len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad cold log trace ids", ErrCorruptSegment)
	}
	spanIDs, err := cr.readBlock(ctx, meta, colLogSpanID)
	if err != nil || len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad cold log span ids", ErrCorruptSegment)
	}

	rawSvc, err := cr.readBlock(ctx, meta, colLogService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad cold log services", ErrCorruptSegment)
	}

	rawSevText, err := cr.readBlock(ctx, meta, colLogSevText)
	if err != nil {
		return nil, err
	}
	sevTexts, err := encoding.DecodeDict(rawSevText)
	if err != nil || len(sevTexts) != n {
		return nil, fmt.Errorf("%w: bad cold log severity text", ErrCorruptSegment)
	}

	rawBody, err := cr.readBlock(ctx, meta, colLogBody)
	if err != nil {
		return nil, err
	}
	bodies, err := encoding.DecodeDict(rawBody)
	if err != nil || len(bodies) != n {
		return nil, fmt.Errorf("%w: bad cold log bodies", ErrCorruptSegment)
	}

	sevs, err := cr.readBlock(ctx, meta, colLogSeverity)
	if err != nil || len(sevs) != n {
		return nil, fmt.Errorf("%w: bad cold log severity", ErrCorruptSegment)
	}

	rawAttrs, err := cr.readBlock(ctx, meta, colLogAttrs)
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

func (cr *ColdSegmentReader) ReadMetrics(ctx context.Context) ([]model.MetricPoint, error) {
	if cr.manifestSeg.MetricCount == 0 {
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	n := int(meta.MetricCount)

	rawTS, err := cr.readBlock(ctx, meta, colMetricTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad cold metric timestamps", ErrCorruptSegment)
	}

	rawVal, err := cr.readBlock(ctx, meta, colMetricVal)
	if err != nil {
		return nil, err
	}
	vals, err := encoding.DecodeFloats(rawVal)
	if err != nil || len(vals) != n {
		return nil, fmt.Errorf("%w: bad cold metric values", ErrCorruptSegment)
	}

	rawName, err := cr.readBlock(ctx, meta, colMetricName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad cold metric names", ErrCorruptSegment)
	}

	rawSvc, err := cr.readBlock(ctx, meta, colMetricService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad cold metric services", ErrCorruptSegment)
	}

	types, err := cr.readBlock(ctx, meta, colMetricType)
	if err != nil || len(types) != n {
		return nil, fmt.Errorf("%w: bad cold metric types", ErrCorruptSegment)
	}

	rawAttrs, err := cr.readBlock(ctx, meta, colMetricAttrs)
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
