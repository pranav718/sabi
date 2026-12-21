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

	maxFooterSize   = 4 << 20
	attrChunkSize   = 256 << 10
	SpanGranuleRows = 4096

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
	ID              uint64                `json:"id"`
	MinLSN          uint64                `json:"min_lsn"`
	MaxLSN          uint64                `json:"max_lsn"`
	MinTime         int64                 `json:"min_time"`
	MaxTime         int64                 `json:"max_time"`
	SpanCount       uint32                `json:"span_count"`
	SpanGranules    uint32                `json:"span_granules,omitempty"`
	SpanGranuleRows uint32                `json:"span_granule_rows,omitempty"`
	LogCount        uint32                `json:"log_count"`
	MetricCount     uint32                `json:"metric_count"`
	Blocks          map[string]BlockRange `json:"blocks"`
}

func granuleBlockName(col string, granule int) string {
	return col + ".g" + strconv.Itoa(granule)
}

func segmentDirName(id uint64) string {
	return fmt.Sprintf("%s%0*d", segmentDirPrefix, segmentIDDigits, id)
}

func WriteSegmentData(segmentsDir string, id uint64, spans []model.Span, logs []model.LogRecord, metrics []model.MetricPoint, minLSN, maxLSN uint64) (string, SegmentMeta, error) {
	minTime, maxTime := computeTimeRange(spans, logs, metrics)
	return writeSegment(segmentsDir, id, memtableSnapshot{
		spans:   spans,
		logs:    logs,
		metrics: metrics,
		minLSN:  minLSN,
		maxLSN:  maxLSN,
		minTime: minTime,
		maxTime: maxTime,
	})
}

func writeSegment(segmentsDir string, id uint64, snap memtableSnapshot) (string, SegmentMeta, error) {
	if err := os.MkdirAll(segmentsDir, 0o755); err != nil {
		return "", SegmentMeta{}, err
	}

	finalDir := filepath.Join(segmentsDir, segmentDirName(id))
	tmpDir := finalDir + segmentTmpSuffix
	if err := os.RemoveAll(tmpDir); err != nil {
		return "", SegmentMeta{}, err
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return "", SegmentMeta{}, err
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	dataPath := filepath.Join(tmpDir, segmentDataFile)
	f, err := os.OpenFile(dataPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", SegmentMeta{}, err
	}

	bw := bufio.NewWriterSize(f, 64<<10)
	if _, err := bw.WriteString(segmentHeaderMagic); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}

	spanGranules := uint32(0)
	spanGranuleRows := uint32(0)
	if len(snap.spans) > 0 {
		spanGranuleRows = SpanGranuleRows
		spanGranules = uint32((len(snap.spans) + SpanGranuleRows - 1) / SpanGranuleRows)
	}

	meta := SegmentMeta{
		ID:              id,
		MinLSN:          snap.minLSN,
		MaxLSN:          snap.maxLSN,
		MinTime:         snap.minTime,
		MaxTime:         snap.maxTime,
		SpanCount:       uint32(len(snap.spans)),
		SpanGranules:    spanGranules,
		SpanGranuleRows: spanGranuleRows,
		LogCount:        uint32(len(snap.logs)),
		MetricCount:     uint32(len(snap.metrics)),
		Blocks:          make(map[string]BlockRange),
	}

	offset := uint64(len(segmentHeaderMagic))
	var compBuf []byte

	writeBlock := func(name string, raw []byte) error {
		comp, err := encoding.CompressBlock(compBuf[:0], raw)
		if err != nil {
			return err
		}
		compBuf = comp
		if _, err := bw.Write(comp); err != nil {
			return err
		}
		meta.Blocks[name] = BlockRange{
			Offset:          offset,
			Length:          uint64(len(comp)),
			UncompressedLen: uint64(len(raw)),
			CRC32:           crc32.Checksum(comp, segCastagnoli),
		}
		offset += uint64(len(comp))
		return nil
	}

	if err := writeSpanColumns(snap.spans, writeBlock); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}
	if err := writeLogColumns(snap.logs, writeBlock); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}
	if err := writeMetricColumns(snap.metrics, writeBlock); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}

	footerJSON, err := json.Marshal(&meta)
	if err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}
	if len(footerJSON) > maxFooterSize {
		f.Close()
		return "", SegmentMeta{}, encoding.ErrLimitExceeded
	}
	if _, err := bw.Write(footerJSON); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}

	var trailer [segmentTrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], uint32(len(footerJSON)))
	binary.LittleEndian.PutUint32(trailer[4:8], crc32.Checksum(footerJSON, segCastagnoli))
	copy(trailer[8:16], segmentFooterMagic)
	if _, err := bw.Write(trailer[:]); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}

	if err := bw.Flush(); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return "", SegmentMeta{}, err
	}
	if err := f.Close(); err != nil {
		return "", SegmentMeta{}, err
	}
	if err := syncDir(tmpDir); err != nil {
		return "", SegmentMeta{}, err
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return "", SegmentMeta{}, err
	}
	cleanup = false
	if err := syncDir(segmentsDir); err != nil {
		return "", SegmentMeta{}, err
	}
	return finalDir, meta, nil
}

func writeSpanColumns(spans []model.Span, writeBlock func(string, []byte) error) error {
	total := len(spans)
	if total == 0 {
		return nil
	}

	capRows := min(total, SpanGranuleRows)
	starts := make([]int64, capRows)
	durs := make([]int64, capRows)
	traceIDs := make([]byte, capRows*16)
	spanIDs := make([]byte, capRows*8)
	parentIDs := make([]byte, capRows*8)
	services := make([]string, capRows)
	names := make([]string, capRows)
	statusMsgs := make([]string, capRows)
	kindStatus := make([]byte, capRows*2)
	attrs := make([][]model.Attribute, capRows)
	var buf []byte

	for g, start := 0, 0; start < total; g, start = g+1, start+SpanGranuleRows {
		end := min(start+SpanGranuleRows, total)
		chunk := spans[start:end]
		n := len(chunk)

		for i := range chunk {
			s := &chunk[i]
			starts[i] = s.StartTime
			durs[i] = int64(uint64(s.EndTime) - uint64(s.StartTime))
			copy(traceIDs[i*16:(i+1)*16], s.TraceID[:])
			copy(spanIDs[i*8:(i+1)*8], s.SpanID[:])
			copy(parentIDs[i*8:(i+1)*8], s.ParentSpanID[:])
			services[i] = s.ServiceName
			names[i] = s.Name
			statusMsgs[i] = s.StatusMsg
			kindStatus[i*2] = byte(s.Kind)
			kindStatus[i*2+1] = byte(s.Status)
			attrs[i] = s.Attributes
		}

		if err := writeBlock(granuleBlockName(colSpanTraceID, g), traceIDs[:n*16]); err != nil {
			return err
		}
		var err error
		if buf, err = encoding.EncodeTimestamps(buf[:0], starts[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanStartTS, g), buf); err != nil {
			return err
		}
		if buf, err = encoding.EncodeTimestamps(buf[:0], durs[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanDuration, g), buf); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanSpanID, g), spanIDs[:n*8]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanParentID, g), parentIDs[:n*8]); err != nil {
			return err
		}
		if buf, err = encoding.EncodeDict(buf[:0], services[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanService, g), buf); err != nil {
			return err
		}
		if buf, err = encoding.EncodeDict(buf[:0], names[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanName, g), buf); err != nil {
			return err
		}
		if buf, err = encoding.EncodeDict(buf[:0], statusMsgs[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanStatusMsg, g), buf); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanKindStatus, g), kindStatus[:n*2]); err != nil {
			return err
		}
		if buf, err = encodeAttrColumn(buf[:0], attrs[:n]); err != nil {
			return err
		}
		if err := writeBlock(granuleBlockName(colSpanAttrs, g), buf); err != nil {
			return err
		}
	}

	idxBytes, err := index.BuildSpanIndexWithGranules(spans, index.DefaultMaxFieldCardinality, SpanGranuleRows).MarshalBinary()
	if err != nil {
		return err
	}
	return writeBlock(colSpanIndex, idxBytes)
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
	if err := writeBlock(colLogAttrs, buf); err != nil {
		return err
	}
	idxBytes, err := index.BuildLogIndex(logs, index.DefaultMaxFieldCardinality).MarshalBinary()
	if err != nil {
		return err
	}
	return writeBlock(colLogIndex, idxBytes)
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

func encodeAttrColumn(dst []byte, rows [][]model.Attribute) ([]byte, error) {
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
		keys := make([]string, n)
		types := make([]byte, n)
		var strs []string
		var ints []int64
		var flts []float64
		bw := encoding.NewBitWriter(nil)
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
				return dst, model.ErrInvalidAttrType
			}
		}

		encKeys, err := encoding.EncodeDict(nil, keys)
		if err != nil {
			return dst, err
		}
		encStrs, err := encoding.EncodeDict(nil, strs)
		if err != nil {
			return dst, err
		}
		encInts, err := encoding.EncodeTimestamps(nil, ints)
		if err != nil {
			return dst, err
		}
		encFlts, err := encoding.EncodeFloats(nil, flts)
		if err != nil {
			return dst, err
		}
		encBools := bw.Finish()

		dst = appendLenPrefixed(dst, encKeys)
		dst = appendLenPrefixed(dst, types)
		dst = appendLenPrefixed(dst, encStrs)
		dst = appendLenPrefixed(dst, encInts)
		dst = appendLenPrefixed(dst, encFlts)
		dst = binary.LittleEndian.AppendUint32(dst, boolCount)
		dst = appendLenPrefixed(dst, encBools)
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
