package storage

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

const (
	segmentDataFile  = "data.col"
	segmentDirPrefix = "seg-"
	segmentTmpSuffix = ".tmp"
	segmentIDDigits  = 20

	segmentHeaderMagic = "SABISEG\x01"
	segmentFooterMagic = "SABIFTR\x01"
	segmentTrailerSize = 16

	maxFooterSize     = 4 << 20
	attrChunkSize     = 256 << 10
	SpanGranuleRows   = 4096
	LogGranuleRows    = 4096
	MetricGranuleRows = 4096

	colSpanStartTS    = "span.start_ts"
	colSpanDuration   = "span.duration"
	colSpanTraceID    = "span.trace_id"
	colSpanSpanID     = "span.span_id"
	colSpanParentID   = "span.parent_id"
	colSpanService    = "span.service"
	colSpanName       = "span.name"
	colSpanStatusMsg  = "span.status_msg"
	colSpanKindStatus = "span.kind_status"
	colSpanAttrs      = "span.attrs"
	colSpanEvents     = "span.events"
	colSpanLinks      = "span.links"
	colSpanIndex      = "span.index"

	colLogTS       = "log.ts"
	colLogObsTS    = "log.obs_ts"
	colLogTraceID  = "log.trace_id"
	colLogSpanID   = "log.span_id"
	colLogService  = "log.service"
	colLogSevText  = "log.sev_text"
	colLogBody     = "log.body"
	colLogSeverity = "log.severity"
	colLogAttrs    = "log.attrs"
	colLogIndex    = "log.index"

	colMetricTS      = "metric.ts"
	colMetricVal     = "metric.val"
	colMetricName    = "metric.name"
	colMetricService = "metric.service"
	colMetricType    = "metric.type"
	colMetricAttrs   = "metric.attrs"
)

var (
	ErrCorruptSegment = errors.New("storage: corrupt segment")
	segCastagnoli     = crc32.MakeTable(crc32.Castagnoli)
)

type BlockRange struct {
	Offset          uint64 `json:"offset"`
	Length          uint64 `json:"length"`
	UncompressedLen uint64 `json:"uncompressed_len"`
	CRC32           uint32 `json:"crc32"`
}

type SegmentMeta struct {
	ID                uint64                `json:"id"`
	MinLSN            uint64                `json:"min_lsn"`
	MaxLSN            uint64                `json:"max_lsn"`
	MinTime           int64                 `json:"min_time"`
	MaxTime           int64                 `json:"max_time"`
	SpanCount         uint32                `json:"span_count"`
	SpanGranules      uint32                `json:"span_granules,omitempty"`
	SpanGranuleRows   uint32                `json:"span_granule_rows,omitempty"`
	LogCount          uint32                `json:"log_count"`
	LogGranules       uint32                `json:"log_granules,omitempty"`
	LogGranuleRows    uint32                `json:"log_granule_rows,omitempty"`
	MetricCount       uint32                `json:"metric_count"`
	MetricGranules    uint32                `json:"metric_granules,omitempty"`
	MetricGranuleRows uint32                `json:"metric_granule_rows,omitempty"`
	Sorted            bool                  `json:"sorted,omitempty"`
	Blocks            map[string]BlockRange `json:"blocks"`
}

func granuleBlockName(col string, granule int) string {
	return col + ".g" + strconv.Itoa(granule)
}

func segmentDirName(id uint64) string {
	return fmt.Sprintf("%s%0*d", segmentDirPrefix, segmentIDDigits, id)
}

func WriteSegmentData(segmentsDir string, id uint64, spans []model.Span, logs []model.LogRecord, metrics []model.MetricPoint, minLSN, maxLSN uint64) (string, SegmentMeta, error) {
	return writeSegment(segmentsDir, id, memtableSnapshot{
		spans:   spans,
		logs:    logs,
		metrics: metrics,
		minLSN:  minLSN,
		maxLSN:  maxLSN,
	})
}

func writeSegment(segmentsDir string, id uint64, snap memtableSnapshot) (string, SegmentMeta, error) {
	sw, err := newSegmentStreamWriter(segmentsDir, id, snap.minLSN, snap.maxLSN, snap.sorted, len(snap.spans))
	if err != nil {
		return "", SegmentMeta{}, err
	}
	for start := 0; start < len(snap.spans); start += SpanGranuleRows {
		end := min(start+SpanGranuleRows, len(snap.spans))
		if err := sw.writeSpanGranule(snap.spans[start:end]); err != nil {
			sw.abort()
			return "", SegmentMeta{}, err
		}
	}
	if err := sw.finishSpans(); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := sw.writeLogs(snap.logs); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := sw.writeMetrics(snap.metrics); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	return sw.finish()
}

type segmentStreamWriter struct {
	segmentsDir string
	finalDir    string
	tmpDir      string
	f           *os.File
	bw          *bufio.Writer
	meta        SegmentMeta
	hasTime     bool
	offset      uint64
	compBuf     []byte
	colBuf      []byte
	attrScratch attrScratch

	granule    int
	spanIdx    *index.SpanIndexBuilder
	logIdx     *index.LogIndexBuilder
	starts     []int64
	durs       []int64
	traceIDs   []byte
	spanIDs    []byte
	parentIDs  []byte
	services   []string
	names      []string
	statusMsgs []string
	kindStatus []byte
	attrs      [][]model.Attribute
}

func newSegmentStreamWriter(segmentsDir string, id, minLSN, maxLSN uint64, sorted bool, expectedSpans int) (*segmentStreamWriter, error) {
	if err := os.MkdirAll(segmentsDir, 0o755); err != nil {
		return nil, err
	}
	finalDir := filepath.Join(segmentsDir, segmentDirName(id))
	tmpDir := finalDir + segmentTmpSuffix
	if err := os.RemoveAll(tmpDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return nil, err
	}
	dataPath := filepath.Join(tmpDir, segmentDataFile)
	f, err := os.OpenFile(dataPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 64<<10)
	if _, err := bw.WriteString(segmentHeaderMagic); err != nil {
		_ = f.Close()
		_ = os.RemoveAll(tmpDir)
		return nil, err
	}
	var spanIdx *index.SpanIndexBuilder
	if expectedSpans > 0 {
		spanIdx = index.NewSpanIndexBuilder(expectedSpans, index.DefaultMaxFieldCardinality, SpanGranuleRows)
	}
	return &segmentStreamWriter{
		segmentsDir: segmentsDir,
		finalDir:    finalDir,
		tmpDir:      tmpDir,
		f:           f,
		bw:          bw,
		offset:      uint64(len(segmentHeaderMagic)),
		spanIdx:     spanIdx,
		meta: SegmentMeta{
			ID:     id,
			MinLSN: minLSN,
			MaxLSN: maxLSN,
			Sorted: sorted,
			Blocks: make(map[string]BlockRange),
		},
	}, nil
}

func (sw *segmentStreamWriter) abort() {
	if sw.f != nil {
		_ = sw.f.Close()
		sw.f = nil
	}
	if sw.tmpDir != "" {
		_ = os.RemoveAll(sw.tmpDir)
	}
}

func (sw *segmentStreamWriter) recordTime(t int64) {
	if !sw.hasTime {
		sw.meta.MinTime, sw.meta.MaxTime, sw.hasTime = t, t, true
		return
	}
	if t < sw.meta.MinTime {
		sw.meta.MinTime = t
	}
	if t > sw.meta.MaxTime {
		sw.meta.MaxTime = t
	}
}

func (sw *segmentStreamWriter) writeBlock(name string, raw []byte) error {
	if len(raw) > encoding.DefaultMaxDecompressSize {
		return encoding.ErrLimitExceeded
	}
	comp, err := encoding.CompressBlock(sw.compBuf[:0], raw)
	if err != nil {
		return err
	}
	sw.compBuf = comp
	if _, err := sw.bw.Write(comp); err != nil {
		return err
	}
	sw.meta.Blocks[name] = BlockRange{
		Offset:          sw.offset,
		Length:          uint64(len(comp)),
		UncompressedLen: uint64(len(raw)),
		CRC32:           crc32.Checksum(comp, segCastagnoli),
	}
	sw.offset += uint64(len(comp))
	return nil
}

func (sw *segmentStreamWriter) ensureSpanScratch(n int) {
	if cap(sw.starts) >= n {
		return
	}
	sw.starts = make([]int64, n)
	sw.durs = make([]int64, n)
	sw.traceIDs = make([]byte, n*16)
	sw.spanIDs = make([]byte, n*8)
	sw.parentIDs = make([]byte, n*8)
	sw.services = make([]string, n)
	sw.names = make([]string, n)
	sw.statusMsgs = make([]string, n)
	sw.kindStatus = make([]byte, n*2)
	sw.attrs = make([][]model.Attribute, n)
}

func (sw *segmentStreamWriter) writeSpanGranule(chunk []model.Span) error {
	n := len(chunk)
	if n == 0 {
		return nil
	}
	if sw.spanIdx == nil {
		sw.spanIdx = index.NewSpanIndexBuilder(n, index.DefaultMaxFieldCardinality, SpanGranuleRows)
	}
	sw.ensureSpanScratch(n)
	g := sw.granule
	sw.granule++

	for i := range chunk {
		s := &chunk[i]
		sw.recordTime(s.StartTime)
		if s.EndTime > s.StartTime {
			sw.recordTime(s.EndTime)
		}
		sw.starts[i] = s.StartTime
		sw.durs[i] = int64(uint64(s.EndTime) - uint64(s.StartTime))
		copy(sw.traceIDs[i*16:(i+1)*16], s.TraceID[:])
		copy(sw.spanIDs[i*8:(i+1)*8], s.SpanID[:])
		copy(sw.parentIDs[i*8:(i+1)*8], s.ParentSpanID[:])
		sw.services[i] = s.ServiceName
		sw.names[i] = s.Name
		sw.statusMsgs[i] = s.StatusMsg
		sw.kindStatus[i*2] = byte(s.Kind)
		sw.kindStatus[i*2+1] = byte(s.Status)
		sw.attrs[i] = s.Attributes
	}

	if err := sw.writeBlock(granuleBlockName(colSpanTraceID, g), sw.traceIDs[:n*16]); err != nil {
		return err
	}
	var err error
	if sw.colBuf, err = encoding.EncodeTimestamps(sw.colBuf[:0], sw.starts[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanStartTS, g), sw.colBuf); err != nil {
		return err
	}
	if sw.colBuf, err = encoding.EncodeTimestamps(sw.colBuf[:0], sw.durs[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanDuration, g), sw.colBuf); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanSpanID, g), sw.spanIDs[:n*8]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanParentID, g), sw.parentIDs[:n*8]); err != nil {
		return err
	}
	if sw.colBuf, err = encoding.EncodeDict(sw.colBuf[:0], sw.services[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanService, g), sw.colBuf); err != nil {
		return err
	}
	if sw.colBuf, err = encoding.EncodeDict(sw.colBuf[:0], sw.names[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanName, g), sw.colBuf); err != nil {
		return err
	}
	if sw.colBuf, err = encoding.EncodeDict(sw.colBuf[:0], sw.statusMsgs[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanStatusMsg, g), sw.colBuf); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanKindStatus, g), sw.kindStatus[:n*2]); err != nil {
		return err
	}
	if sw.colBuf, err = sw.attrScratch.encode(sw.colBuf[:0], sw.attrs[:n]); err != nil {
		return err
	}
	if err := sw.writeBlock(granuleBlockName(colSpanAttrs, g), sw.colBuf); err != nil {
		return err
	}
	hasEvents, hasLinks := false, false
	for i := range chunk {
		if len(chunk[i].Events) > 0 {
			hasEvents = true
		}
		if len(chunk[i].Links) > 0 {
			hasLinks = true
		}
		if hasEvents && hasLinks {
			break
		}
	}
	if hasEvents {
		if sw.colBuf, err = encodeSpanEventsColumn(sw.colBuf[:0], chunk); err != nil {
			return err
		}
		if err := sw.writeBlock(granuleBlockName(colSpanEvents, g), sw.colBuf); err != nil {
			return err
		}
	}
	if hasLinks {
		if sw.colBuf, err = encodeSpanLinksColumn(sw.colBuf[:0], chunk); err != nil {
			return err
		}
		if err := sw.writeBlock(granuleBlockName(colSpanLinks, g), sw.colBuf); err != nil {
			return err
		}
	}

	sw.spanIdx.AddGranule(chunk)
	sw.meta.SpanCount += uint32(n)
	return nil
}

func (sw *segmentStreamWriter) finishSpans() error {
	if sw.meta.SpanCount == 0 {
		sw.spanIdx = nil
		return nil
	}
	sw.meta.SpanGranules = uint32(sw.granule)
	sw.meta.SpanGranuleRows = SpanGranuleRows
	idxBytes, err := sw.spanIdx.Finish().MarshalBinary()
	sw.spanIdx = nil
	sw.starts = nil
	sw.durs = nil
	sw.traceIDs = nil
	sw.spanIDs = nil
	sw.parentIDs = nil
	sw.services = nil
	sw.names = nil
	sw.statusMsgs = nil
	sw.kindStatus = nil
	sw.attrs = nil
	sw.attrScratch = attrScratch{}
	if err != nil {
		return err
	}
	return sw.writeBlock(colSpanIndex, idxBytes)
}

func (sw *segmentStreamWriter) writeLogs(logs []model.LogRecord) error {
	sw.beginLogs(len(logs), LogGranuleRows)
	for chunk := range slices.Chunk(logs, LogGranuleRows) {
		if err := sw.writeLogGranule(chunk); err != nil {
			return err
		}
	}
	return sw.finishLogs()
}

func (sw *segmentStreamWriter) beginLogs(expected, rows int) {
	if expected > 0 {
		sw.logIdx = index.NewLogIndexBuilder(expected, index.DefaultMaxFieldCardinality, uint32(rows))
		sw.meta.LogGranuleRows = uint32(rows)
	}
}

func (sw *segmentStreamWriter) writeLogGranule(logs []model.LogRecord) error {
	if len(logs) == 0 {
		return nil
	}
	g := int(sw.meta.LogGranules)
	if err := writeLogColumns(logs, func(col string, raw []byte) error {
		return sw.writeBlock(granuleBlockName(col, g), raw)
	}); err != nil {
		return err
	}
	for i := range logs {
		sw.recordTime(logEffectiveTime(logs[i]))
	}
	sw.logIdx.AddGranule(logs)
	sw.meta.LogGranules++
	sw.meta.LogCount += uint32(len(logs))
	return nil
}

func (sw *segmentStreamWriter) finishLogs() error {
	if sw.logIdx == nil {
		return nil
	}
	raw, err := sw.logIdx.Finish().MarshalBinary()
	sw.logIdx = nil
	if err != nil {
		return err
	}
	return sw.writeBlock(colLogIndex, raw)
}

func (sw *segmentStreamWriter) writeMetrics(metrics []model.MetricPoint) error {
	for chunk := range slices.Chunk(metrics, MetricGranuleRows) {
		if err := sw.writeMetricGranule(chunk, MetricGranuleRows); err != nil {
			return err
		}
	}
	return nil
}

func (sw *segmentStreamWriter) writeMetricGranule(metrics []model.MetricPoint, rows int) error {
	if len(metrics) == 0 {
		return nil
	}
	g := int(sw.meta.MetricGranules)
	if err := writeMetricColumns(metrics, func(col string, raw []byte) error {
		return sw.writeBlock(granuleBlockName(col, g), raw)
	}); err != nil {
		return err
	}
	for i := range metrics {
		sw.recordTime(metrics[i].Timestamp)
	}
	sw.meta.MetricGranuleRows = uint32(rows)
	sw.meta.MetricGranules++
	sw.meta.MetricCount += uint32(len(metrics))
	return nil
}

func (sw *segmentStreamWriter) finish() (string, SegmentMeta, error) {
	footerJSON, err := json.Marshal(&sw.meta)
	if err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if len(footerJSON) > maxFooterSize {
		sw.abort()
		return "", SegmentMeta{}, encoding.ErrLimitExceeded
	}
	if _, err := sw.bw.Write(footerJSON); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	var trailer [segmentTrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(len(footerJSON)))
	binary.LittleEndian.PutUint32(trailer[4:8], crc32.Checksum(footerJSON, segCastagnoli))
	copy(trailer[8:16], segmentFooterMagic)
	if _, err := sw.bw.Write(trailer[:]); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := sw.bw.Flush(); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := sw.f.Sync(); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	f := sw.f
	sw.f = nil
	if err := f.Close(); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := syncDir(sw.tmpDir); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	if err := os.Rename(sw.tmpDir, sw.finalDir); err != nil {
		sw.abort()
		return "", SegmentMeta{}, err
	}
	sw.tmpDir = ""
	if err := syncDir(sw.segmentsDir); err != nil {
		return "", SegmentMeta{}, err
	}
	return sw.finalDir, sw.meta, nil
}

func writeLogColumns(logs []model.LogRecord, writeBlock func(string, []byte) error) error {
	n := len(logs)
	if n == 0 {
		return nil
	}

	ts := make([]int64, n)
	obs := make([]int64, n)
	traceIDs := make([]byte, n*16)
	spanIDs := make([]byte, n*8)
	services := make([]string, n)
	sevTexts := make([]string, n)
	bodies := make([]string, n)
	sevs := make([]byte, n)
	attrs := make([][]model.Attribute, n)

	for i := range logs {
		l := &logs[i]
		ts[i] = l.Timestamp
		obs[i] = l.ObservedTime
		copy(traceIDs[i*16:(i+1)*16], l.TraceID[:])
		copy(spanIDs[i*8:(i+1)*8], l.SpanID[:])
		services[i] = l.ServiceName
		sevTexts[i] = l.SeverityText
		bodies[i] = l.Body
		sevs[i] = byte(l.Severity)
		attrs[i] = l.Attributes
	}

	var buf []byte
	var err error
	if buf, err = encoding.EncodeTimestamps(buf[:0], ts); err != nil {
		return err
	}
	if err := writeBlock(colLogTS, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeTimestamps(buf[:0], obs); err != nil {
		return err
	}
	if err := writeBlock(colLogObsTS, buf); err != nil {
		return err
	}
	if err := writeBlock(colLogTraceID, traceIDs); err != nil {
		return err
	}
	if err := writeBlock(colLogSpanID, spanIDs); err != nil {
		return err
	}
	if buf, err = encoding.EncodeDict(buf[:0], services); err != nil {
		return err
	}
	if err := writeBlock(colLogService, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeDict(buf[:0], sevTexts); err != nil {
		return err
	}
	if err := writeBlock(colLogSevText, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeDict(buf[:0], bodies); err != nil {
		return err
	}
	if err := writeBlock(colLogBody, buf); err != nil {
		return err
	}
	if err := writeBlock(colLogSeverity, sevs); err != nil {
		return err
	}
	if buf, err = encodeAttrColumn(buf[:0], attrs); err != nil {
		return err
	}
	return writeBlock(colLogAttrs, buf)
}

func writeMetricColumns(metrics []model.MetricPoint, writeBlock func(string, []byte) error) error {
	n := len(metrics)
	if n == 0 {
		return nil
	}

	ts := make([]int64, n)
	vals := make([]float64, n)
	names := make([]string, n)
	services := make([]string, n)
	types := make([]byte, n)
	attrs := make([][]model.Attribute, n)

	for i := range metrics {
		m := &metrics[i]
		ts[i] = m.Timestamp
		vals[i] = m.Value
		names[i] = m.Name
		services[i] = m.ServiceName
		types[i] = byte(m.Type)
		attrs[i] = m.Attributes
	}

	var buf []byte
	var err error
	if buf, err = encoding.EncodeTimestamps(buf[:0], ts); err != nil {
		return err
	}
	if err := writeBlock(colMetricTS, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeFloats(buf[:0], vals); err != nil {
		return err
	}
	if err := writeBlock(colMetricVal, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeDict(buf[:0], names); err != nil {
		return err
	}
	if err := writeBlock(colMetricName, buf); err != nil {
		return err
	}
	if buf, err = encoding.EncodeDict(buf[:0], services); err != nil {
		return err
	}
	if err := writeBlock(colMetricService, buf); err != nil {
		return err
	}
	if err := writeBlock(colMetricType, types); err != nil {
		return err
	}
	if buf, err = encodeAttrColumn(buf[:0], attrs); err != nil {
		return err
	}
	return writeBlock(colMetricAttrs, buf)
}

// Size the typed slices for this chunk only. A row can straddle the chunk
// boundary, so start with its unconsumed suffix before visiting later rows.
func attrValueCounts(row []model.Attribute, rows [][]model.Attribute, n int) (strs, ints, flts int) {
	for n > 0 {
		for len(row) == 0 {
			row, rows = rows[0], rows[1:]
		}
		part := row[:min(n, len(row))]
		for i := range part {
			switch part[i].Type {
			case model.AttrString:
				strs++
			case model.AttrInt:
				ints++
			case model.AttrFloat:
				flts++
			}
		}
		n -= len(part)
		row = nil
	}
	return
}

func encodeAttrColumn(dst []byte, rows [][]model.Attribute) ([]byte, error) {
	return new(attrScratch).encode(dst, rows)
}

type attrScratch struct {
	keys, strs []string
	types      []byte
	ints       []int64
	flts       []float64
	bools      []byte
}

func resizeAttrs[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	return buf[:n]
}

func appendEncoded[T any](dst []byte, encode func([]byte, []T) ([]byte, error), vals []T) ([]byte, error) {
	off := len(dst)
	out, err := encode(binary.LittleEndian.AppendUint32(dst, 0), vals)
	if err != nil {
		return dst, err
	}
	binary.LittleEndian.PutUint32(out[off:], uint32(len(out)-off-4))
	return out, nil
}

func (s *attrScratch) encode(dst []byte, rows [][]model.Attribute) ([]byte, error) {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rows)))

	var totalAttrs int
	for _, r := range rows {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(r)))
		totalAttrs += len(r)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(totalAttrs))
	if totalAttrs == 0 {
		return dst, nil
	}

	numChunks := (totalAttrs + attrChunkSize - 1) / attrChunkSize
	dst = binary.LittleEndian.AppendUint32(dst, uint32(numChunks))

	var row []model.Attribute
	for start := 0; start < totalAttrs; start += attrChunkSize {
		n := min(attrChunkSize, totalAttrs-start)
		ns, ni, nf := attrValueCounts(row, rows, n)
		s.keys = resizeAttrs(s.keys, n)
		s.types = resizeAttrs(s.types, n)
		s.strs = resizeAttrs(s.strs, ns)
		s.ints = resizeAttrs(s.ints, ni)
		s.flts = resizeAttrs(s.flts, nf)
		keys, types := s.keys, s.types
		strs, ints, flts := s.strs[:0], s.ints[:0], s.flts[:0]
		bw := encoding.NewBitWriter(s.bools[:0])
		var boolCount uint32

		for i := range n {
			for len(row) == 0 {
				row, rows = rows[0], rows[1:]
			}
			a := &row[0]
			row = row[1:]
			keys[i] = a.Key
			types[i] = byte(a.Type)
			switch a.Type {
			case model.AttrString:
				strs = append(strs, a.StrVal)
			case model.AttrInt:
				ints = append(ints, a.IntVal)
			case model.AttrFloat:
				flts = append(flts, a.FltVal)
			case model.AttrBool:
				bw.WriteBit(a.BoolVal)
				boolCount++
			default:
				clear(keys)
				clear(strs)
				return dst, model.ErrInvalidAttrType
			}
		}

		var err error
		dst, err = appendEncoded(dst, encoding.EncodeDict, keys)
		clear(keys)
		if err != nil {
			clear(strs)
			return dst, err
		}
		dst = appendLenPrefixed(dst, types)
		dst, err = appendEncoded(dst, encoding.EncodeDict, strs)
		clear(strs)
		if err != nil {
			return dst, err
		}
		dst, err = appendEncoded(dst, encoding.EncodeTimestamps, ints)
		if err != nil {
			return dst, err
		}
		dst, err = appendEncoded(dst, encoding.EncodeFloats, flts)
		if err != nil {
			return dst, err
		}
		s.bools = bw.Finish()
		dst = binary.LittleEndian.AppendUint32(dst, boolCount)
		dst = appendLenPrefixed(dst, s.bools)
	}
	return dst, nil
}

func appendLenPrefixed(dst, b []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
	return append(dst, b...)
}

func computeTimeRange(spans []model.Span, logs []model.LogRecord, metrics []model.MetricPoint) (int64, int64) {
	var minT, maxT int64
	has := false
	record := func(t int64) {
		if !has {
			minT, maxT, has = t, t, true
			return
		}
		if t < minT {
			minT = t
		}
		if t > maxT {
			maxT = t
		}
	}
	for i := range spans {
		record(spans[i].StartTime)
		if spans[i].EndTime > spans[i].StartTime {
			record(spans[i].EndTime)
		}
	}
	for i := range logs {
		ts := logs[i].Timestamp
		if ts == 0 {
			ts = logs[i].ObservedTime
		}
		record(ts)
	}
	for i := range metrics {
		record(metrics[i].Timestamp)
	}
	return minT, maxT
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
