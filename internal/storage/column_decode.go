package storage

import (
	"fmt"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

func decodeSpanGranuleRows(read func(string) ([]byte, error), meta *SegmentMeta, suffix string, n int, rows []uint32, knownTraceID *model.TraceID) ([]model.Span, error) {
	rawStart, err := read(colSpanStartTS)
	if err != nil {
		return nil, err
	}
	starts, err := encoding.DecodeTimestampsAt(rawStart, rows)
	if err != nil || len(starts) != len(rows) {
		return nil, fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := read(colSpanDuration)
	if err != nil {
		return nil, err
	}
	durs, err := encoding.DecodeTimestampsAt(rawDur, rows)
	if err != nil || len(durs) != len(rows) {
		return nil, fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	rawSvc, err := read(colSpanService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDictAt(rawSvc, rows)
	if err != nil || len(services) != len(rows) {
		return nil, fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, err := read(colSpanName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDictAt(rawName, rows)
	if err != nil || len(names) != len(rows) {
		return nil, fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, err := read(colSpanStatusMsg)
	if err != nil {
		return nil, err
	}
	msgs, err := encoding.DecodeDictAt(rawMsg, rows)
	if err != nil || len(msgs) != len(rows) {
		return nil, fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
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
			return nil, fmt.Errorf("%w: bad span trace ids", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad span ids", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad span parent ids", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad span kind/status", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		out[k].Kind = model.SpanKind(kindStatus[i*2])
		out[k].Status = model.StatusCode(kindStatus[i*2+1])
	}

	if err := readSpanExtras(meta, suffix, read, out, n, rows); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeSpanGranuleInto(read func(string) ([]byte, error), meta *SegmentMeta, suffix string, dst []model.Span) error {
	n := len(dst)
	rawStart, err := read(colSpanStartTS)
	if err != nil {
		return err
	}
	starts, err := encoding.DecodeTimestamps(rawStart)
	if err != nil || len(starts) != n {
		return fmt.Errorf("%w: bad span start timestamps", ErrCorruptSegment)
	}

	rawDur, err := read(colSpanDuration)
	if err != nil {
		return err
	}
	durs, err := encoding.DecodeTimestamps(rawDur)
	if err != nil || len(durs) != n {
		return fmt.Errorf("%w: bad span durations", ErrCorruptSegment)
	}

	rawSvc, err := read(colSpanService)
	if err != nil {
		return err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return fmt.Errorf("%w: bad span services", ErrCorruptSegment)
	}

	rawName, err := read(colSpanName)
	if err != nil {
		return err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return fmt.Errorf("%w: bad span names", ErrCorruptSegment)
	}

	rawMsg, err := read(colSpanStatusMsg)
	if err != nil {
		return err
	}
	msgs, err := encoding.DecodeDict(rawMsg)
	if err != nil || len(msgs) != n {
		return fmt.Errorf("%w: bad span status msgs", ErrCorruptSegment)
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
	return readSpanExtras(meta, suffix, read, dst, n, nil)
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

func decodeLogRecords(read func(string) ([]byte, error), n int) ([]model.LogRecord, error) {
	rawTS, err := read(colLogTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad log timestamps", ErrCorruptSegment)
	}

	rawObs, err := read(colLogObsTS)
	if err != nil {
		return nil, err
	}
	obs, err := encoding.DecodeTimestamps(rawObs)
	if err != nil || len(obs) != n {
		return nil, fmt.Errorf("%w: bad log observed timestamps", ErrCorruptSegment)
	}

	traceIDs, err := read(colLogTraceID)
	if err != nil {
		return nil, err
	}
	if len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad log trace ids", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad log span ids", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad log services", ErrCorruptSegment)
	}

	rawSevText, err := read(colLogSevText)
	if err != nil {
		return nil, err
	}
	sevTexts, err := encoding.DecodeDict(rawSevText)
	if err != nil || len(sevTexts) != n {
		return nil, fmt.Errorf("%w: bad log severity text", ErrCorruptSegment)
	}

	rawBody, err := read(colLogBody)
	if err != nil {
		return nil, err
	}
	bodies, err := encoding.DecodeDict(rawBody)
	if err != nil || len(bodies) != n {
		return nil, fmt.Errorf("%w: bad log bodies", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad log severity", ErrCorruptSegment)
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

func decodeMetricPoints(read func(string) ([]byte, error), n int) ([]model.MetricPoint, error) {
	rawTS, err := read(colMetricTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestamps(rawTS)
	if err != nil || len(ts) != n {
		return nil, fmt.Errorf("%w: bad metric timestamps", ErrCorruptSegment)
	}

	rawVal, err := read(colMetricVal)
	if err != nil {
		return nil, err
	}
	vals, err := encoding.DecodeFloats(rawVal)
	if err != nil || len(vals) != n {
		return nil, fmt.Errorf("%w: bad metric values", ErrCorruptSegment)
	}

	rawName, err := read(colMetricName)
	if err != nil {
		return nil, err
	}
	names, err := encoding.DecodeDict(rawName)
	if err != nil || len(names) != n {
		return nil, fmt.Errorf("%w: bad metric names", ErrCorruptSegment)
	}

	rawSvc, err := read(colMetricService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDict(rawSvc)
	if err != nil || len(services) != n {
		return nil, fmt.Errorf("%w: bad metric services", ErrCorruptSegment)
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
		return nil, fmt.Errorf("%w: bad metric types", ErrCorruptSegment)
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
