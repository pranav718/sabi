package storage

import (
	"bytes"
	"cmp"
	"context"
	"errors"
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

	logs, _, err := traceLogs(context.Background(), logReader(&sr.meta, sr.columnReader, 1), idx, LogQuery{TraceID: traceID}, -1)
	return logs, err
}

func (cr *ColdSegmentReader) FindLogsByTraceID(ctx context.Context, traceID model.TraceID) ([]model.LogRecord, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.LogCount == 0 || traceID.IsZero() {
		if cr.manifestSeg.LogCount == 0 {
			return nil, cr.verifyArchiveMeta(ctx)
		}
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
	logs, _, err := traceLogs(ctx, logReader(meta, cr.columnReader, maxColdReadWorkers), idx, LogQuery{TraceID: traceID}, -1)
	return logs, err
}

func (e *Engine) QueryTraceLogs(ids []model.TraceID, limit int) ([]model.LogRecord, int, error) {
	return e.QueryTraceLogsContext(context.Background(), ids, limit)
}

func (e *Engine) QueryTraceLogsContext(ctx context.Context, ids []model.TraceID, limit int) ([]model.LogRecord, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if limit <= 0 || limit > 1000 {
		return nil, 0, fmt.Errorf("storage: trace log limit must be between 1 and 1000")
	}
	q := LogQuery{Limit: limit, traceIDs: make(map[model.TraceID]bool)}
	for _, id := range ids {
		if !id.IsZero() {
			q.traceIDs[id] = true
			if len(q.traceIDs) > 100 {
				return nil, 0, fmt.Errorf("storage: trace log query supports at most 100 trace ids")
			}
		}
	}
	if len(q.traceIDs) == 0 {
		return nil, 0, nil
	}
	if len(q.traceIDs) == 1 {
		for id := range q.traceIDs {
			q.TraceID = id
		}
		q.traceIDs = nil
	}
	return e.QueryLogsLimitContext(ctx, q)
}

func (q *LogQuery) anyTrace(match func(model.TraceID) bool) bool {
	if q.traceIDs == nil {
		return match(q.TraceID)
	}
	for id := range q.traceIDs {
		if match(id) {
			return true
		}
	}
	return false
}

type traceRows struct {
	rows  []uint32
	ids   []model.TraceID
	count int
}

// Count matches from trace IDs alone. Fetch value columns only for the
// requested rows, in segment order even when cold reads complete out of order.
func traceLogs(ctx context.Context, r granuleReader[model.LogRecord], idx *index.SegmentIndex, q LogQuery, limit int) ([]model.LogRecord, int, error) {
	var selected traceRows
	for start := 0; start < r.count; start += r.workers {
		n := min(r.workers, r.count-start)
		batch := make([]traceRows, n)
		remaining := limit
		if limit >= 0 {
			remaining -= len(selected.rows)
		}
		err := parallelDo(ctx, r.workers, n, func(ctx context.Context, i int) error {
			g := start + i
			if idx != nil && !r.legacy && int(idx.GranuleRows) == r.rows && !q.anyTrace(func(id model.TraceID) bool {
				return idx.MayContainTraceIDInGranule(g, id)
			}) {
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
			batch[i], err = matchLogTraceRows(r.size(g), ids, q, remaining)
			return err
		})
		if err != nil {
			return nil, 0, err
		}
		for i, matches := range batch {
			selected.count += matches.count
			for j, row := range matches.rows {
				if limit >= 0 && len(selected.rows) == limit {
					break
				}
				selected.rows = append(selected.rows, uint32((start+i)*r.rows)+row)
				if q.traceIDs != nil {
					selected.ids = append(selected.ids, matches.ids[j])
				}
			}
		}
	}
	if q.traceIDs == nil {
		selected.ids = []model.TraceID{q.TraceID}
	}
	out, err := readLogRows(ctx, r, selected.rows, selected.ids)
	return out, selected.count, err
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
	if len(out) == 0 && e.archiveSummary != nil && e.archiveSummary.HasDroppedLogs {
		omitted, uncertain := e.archiveSummary.TraceStatus(traceID)
		if omitted {
			return nil, ErrTraceSummarized
		}
		if uncertain {
			spans, fErr := e.FindTraceLimitContext(ctx, traceID, 1)
			if fErr != nil && !errors.Is(fErr, ErrTraceLimit) {
				return nil, fErr
			}
			if errors.Is(fErr, ErrTraceLimit) || len(spans) > 0 {
				return nil, nil
			}
			return nil, ErrTraceUncertainInSummary
		}
	}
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

func matchLogTraceRows(n int, traceIDs []byte, q LogQuery, limit int) (traceRows, error) {
	var matches traceRows
	if len(traceIDs) != n*16 {
		return matches, fmt.Errorf("%w: bad log trace ids", ErrCorruptSegment)
	}
	for i := range n {
		id := model.TraceID(traceIDs[i*16 : (i+1)*16])
		if !q.matchesTrace(id) {
			continue
		}
		matches.count++
		if limit < 0 || len(matches.rows) < limit {
			matches.rows = append(matches.rows, uint32(i))
			if q.traceIDs != nil {
				matches.ids = append(matches.ids, id)
			}
		}
	}
	return matches, nil
}

func readMatchedLogRows(read func(string) ([]byte, error), n int, rows []uint32, known []model.TraceID) ([]model.LogRecord, error) {
	out := make([]model.LogRecord, len(rows))

	if len(known) == 1 {
		for k := range rows {
			out[k].TraceID = known[0]
		}
	} else if len(known) > 1 {
		for k := range rows {
			out[k].TraceID = known[k]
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
