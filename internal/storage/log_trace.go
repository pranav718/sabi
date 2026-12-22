package storage

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

var logAllCols = []string{
	colLogTS,
	colLogObsTS,
	colLogTraceID,
	colLogSpanID,
	colLogService,
	colLogSevText,
	colLogBody,
	colLogSeverity,
	colLogAttrs,
}

var logTraceValueCols = []string{
	colLogTS,
	colLogObsTS,
	colLogSpanID,
	colLogService,
	colLogSevText,
	colLogBody,
	colLogSeverity,
	colLogAttrs,
}

func (sr *SegmentReader) FindLogsByTraceID(traceID model.TraceID) ([]model.LogRecord, error) {
	if sr.meta.LogCount == 0 || traceID.IsZero() {
		return nil, nil
	}
	idx, err := sr.LogIndex()
	if err != nil {
		return nil, err
	}
	if idx != nil && !idx.MayContainTraceID(traceID) {
		return nil, nil
	}

	logs, _, err := traceLogs(context.Background(), logReader(&sr.meta, sr.columnReader, 1), idx, traceID, -1)
	return logs, err
}

func (cr *ColdSegmentReader) FindLogsByTraceID(ctx context.Context, traceID model.TraceID) ([]model.LogRecord, error) {
	if cr.manifestSeg.LogCount == 0 || traceID.IsZero() {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx, err := cr.LogIndex(ctx)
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
	logs, _, err := traceLogs(ctx, logReader(meta, cr.columnReader, maxColdReadWorkers), idx, traceID, -1)
	return logs, err
}

// Count matches from trace IDs alone. Fetch value columns only for the
// requested rows, in segment order even when cold reads complete out of order.
func traceLogs(ctx context.Context, r granuleReader[model.LogRecord], idx *index.SegmentIndex, id model.TraceID, limit int) ([]model.LogRecord, int, error) {
	matches := make([][]uint32, r.count)
	err := parallelDo(ctx, r.workers, r.count, func(ctx context.Context, g int) error {
		if idx != nil && !r.legacy && int(idx.GranuleRows) == r.rows && !idx.MayContainTraceIDInGranule(g, id) {
			return nil
		}
		scratch := encoding.GetScratchBuf(4096)
		defer encoding.PutScratchBuf(scratch)
		read, err := r.open(ctx, r.meta, scratch, r.suffix(g), colLogTraceID)
		if err != nil {
			return err
		}
		ids, err := read(colLogTraceID)
		if err != nil {
			return err
		}
		matches[g], err = matchLogTraceRows(r.size(g), ids, id)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	matched := 0
	var rows []uint32
	for g, local := range matches {
		matched += len(local)
		for _, row := range local {
			if limit >= 0 && len(rows) >= limit {
				break
			}
			rows = append(rows, uint32(g*r.rows)+row)
		}
	}
	out, err := readLogRows(ctx, r, rows, &id)
	return out, matched, err
}

func (e *Engine) FindTraceLogs(traceID model.TraceID) ([]model.LogRecord, error) {
	return e.FindTraceLogsContext(context.Background(), traceID)
}

func (e *Engine) FindTraceLogsContext(ctx context.Context, traceID model.TraceID) ([]model.LogRecord, error) {
	if traceID.IsZero() {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	var out []model.LogRecord
	if out, err = appendMemtableTraceLogs(ctx, out, flushing, traceID); err != nil {
		return nil, err
	}
	if out, err = appendMemtableTraceLogs(ctx, out, active, traceID); err != nil {
		return nil, err
	}
	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		found, err := sr.FindLogsByTraceID(traceID)
		if err != nil {
			return nil, err
		}
		out = append(out, found...)
	}

	if len(coldSegs) > 0 {
		coldResults := make([][]model.LogRecord, len(coldSegs))
		if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(ctx context.Context, i int) error {
			found, err := coldSegs[i].FindLogsByTraceID(ctx, traceID)
			if err != nil {
				return err
			}
			coldResults[i] = found
			return nil
		}); err != nil {
			return nil, err
		}
		for _, found := range coldResults {
			out = append(out, found...)
		}
	}

	sortTraceLogs(out)
	return out, nil
}

func appendMemtableTraceLogs(ctx context.Context, dst []model.LogRecord, m *Memtable, traceID model.TraceID) ([]model.LogRecord, error) {
	if m == nil {
		return dst, nil
	}
	var err error
	m.ScanLogs(func(l model.LogRecord) bool {
		if err = ctx.Err(); err != nil {
			return false
		}
		if l.TraceID == traceID {
			l.Attributes = slices.Clone(l.Attributes)
			dst = append(dst, l)
		}
		return true
	})
	return dst, err
}

func matchLogTraceRows(n int, traceIDs []byte, traceID model.TraceID) ([]uint32, error) {
	if len(traceIDs) != n*16 {
		return nil, fmt.Errorf("%w: bad log trace ids", ErrCorruptSegment)
	}
	var rows []uint32
	for i := range n {
		if bytes.Equal(traceIDs[i*16:(i+1)*16], traceID[:]) {
			rows = append(rows, uint32(i))
		}
	}
	return rows, nil
}

func readMatchedLogRows(read func(string) ([]byte, error), n int, rows []uint32, knownTraceID *model.TraceID) ([]model.LogRecord, error) {
	out := make([]model.LogRecord, len(rows))

	if knownTraceID != nil {
		for k := range rows {
			out[k].TraceID = *knownTraceID
		}
	} else {
		traceIDs, err := read(colLogTraceID)
		if err != nil {
			return nil, err
		}
		if len(traceIDs) != n*16 {
			return nil, fmt.Errorf("%w: bad log trace ids", ErrCorruptSegment)
		}
		for k, r := range rows {
			i := int(r)
			copy(out[k].TraceID[:], traceIDs[i*16:(i+1)*16])
		}
	}

	rawTS, err := read(colLogTS)
	if err != nil {
		return nil, err
	}
	ts, err := encoding.DecodeTimestampsAt(rawTS, rows)
	if err != nil || len(ts) != len(rows) {
		return nil, fmt.Errorf("%w: bad log timestamps", ErrCorruptSegment)
	}

	rawObs, err := read(colLogObsTS)
	if err != nil {
		return nil, err
	}
	obs, err := encoding.DecodeTimestampsAt(rawObs, rows)
	if err != nil || len(obs) != len(rows) {
		return nil, fmt.Errorf("%w: bad log observed timestamps", ErrCorruptSegment)
	}

	spanIDs, err := read(colLogSpanID)
	if err != nil {
		return nil, err
	}
	if len(spanIDs) != n*8 {
		return nil, fmt.Errorf("%w: bad log span ids", ErrCorruptSegment)
	}
	for k, r := range rows {
		i := int(r)
		copy(out[k].SpanID[:], spanIDs[i*8:(i+1)*8])
	}

	rawSvc, err := read(colLogService)
	if err != nil {
		return nil, err
	}
	services, err := encoding.DecodeDictAt(rawSvc, rows)
	if err != nil || len(services) != len(rows) {
		return nil, fmt.Errorf("%w: bad log services", ErrCorruptSegment)
	}

	rawSevText, err := read(colLogSevText)
	if err != nil {
		return nil, err
	}
	sevTexts, err := encoding.DecodeDictAt(rawSevText, rows)
	if err != nil || len(sevTexts) != len(rows) {
		return nil, fmt.Errorf("%w: bad log severity text", ErrCorruptSegment)
	}

	rawBody, err := read(colLogBody)
	if err != nil {
		return nil, err
	}
	bodies, err := encoding.DecodeDictAt(rawBody, rows)
	if err != nil || len(bodies) != len(rows) {
		return nil, fmt.Errorf("%w: bad log bodies", ErrCorruptSegment)
	}

	sevs, err := read(colLogSeverity)
	if err != nil {
		return nil, err
	}
	if len(sevs) != n {
		return nil, fmt.Errorf("%w: bad log severities", ErrCorruptSegment)
	}
	for k, r := range rows {
		out[k].Severity = model.Severity(sevs[r])
	}

	rawAttrs, err := read(colLogAttrs)
	if err != nil {
		return nil, err
	}
	attrs, err := decodeAttrColumnSelected(rawAttrs, n, rows)
	if err != nil {
		return nil, err
	}

	for k := range rows {
		l := &out[k]
		l.Timestamp = ts[k]
		l.ObservedTime = obs[k]
		l.ServiceName = services[k]
		l.SeverityText = sevTexts[k]
		l.Body = bodies[k]
		l.Attributes = attrs[k]
	}
	return out, nil
}

func sortTraceLogs(logs []model.LogRecord) {
	slices.SortFunc(logs, func(a, b model.LogRecord) int {
		if c := cmp.Compare(logEffectiveTime(a), logEffectiveTime(b)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ObservedTime, b.ObservedTime); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ServiceName, b.ServiceName); c != 0 {
			return c
		}
		if c := bytes.Compare(a.SpanID[:], b.SpanID[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.Body, b.Body)
	})
}

func logEffectiveTime(l model.LogRecord) int64 {
	if l.Timestamp != 0 {
		return l.Timestamp
	}
	return l.ObservedTime
}
