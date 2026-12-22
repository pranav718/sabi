package storage

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type LogQuery struct {
	MinTime  int64
	MaxTime  int64
	Service  string
	Severity string
	Body     string
	TraceID  model.TraceID
	Limit    int // <0: all matching logs; 0: count only; >0: cap returned logs
}

func (q LogQuery) indexExpr() *index.Expr {
	var parts []index.Expr
	if svc := strings.TrimSpace(q.Service); svc != "" {
		parts = append(parts, index.Eq("service", svc))
	}
	if sev := strings.TrimSpace(q.Severity); sev != "" {
		parts = append(parts, index.Eq("severity", sev))
	}
	if q.Body != "" {
		parts = append(parts, index.Contains("body", q.Body))
	}
	if len(parts) == 0 {
		return nil
	}
	if len(parts) == 1 {
		return &parts[0]
	}
	combined := index.AndExpr(parts...)
	return &combined
}

func (sr *SegmentReader) ReadLogsByRows(rows []uint32) ([]model.LogRecord, error) {
	n := int(sr.meta.LogCount)
	if n == 0 || len(rows) == 0 {
		return nil, nil
	}
	sortedRows, remap := normalizeRowLookup(rows)
	if sortedRows[len(sortedRows)-1] >= uint32(n) {
		return nil, fmt.Errorf("%w: log row index %d out of range [0, %d)", ErrCorruptSegment, sortedRows[len(sortedRows)-1], n)
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)

	read, err := sr.columnReader(context.Background(), &sr.meta, scratch, "")
	if err != nil {
		return nil, err
	}
	out, err := readMatchedLogRows(read, n, sortedRows, nil)
	if err != nil {
		return nil, err
	}
	return reorderSelectedLogs(out, remap), nil
}

func (cr *ColdSegmentReader) ReadLogsByRows(ctx context.Context, rows []uint32) ([]model.LogRecord, error) {
	if cr.manifestSeg.LogCount == 0 || len(rows) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	n := int(meta.LogCount)
	sortedRows, remap := normalizeRowLookup(rows)
	if sortedRows[len(sortedRows)-1] >= uint32(n) {
		return nil, fmt.Errorf("%w: log row index %d out of range [0, %d)", ErrCorruptSegment, sortedRows[len(sortedRows)-1], n)
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)

	read, err := cr.columnReader(ctx, meta, scratch, "", logAllCols...)
	if err != nil {
		return nil, err
	}
	out, err := readMatchedLogRows(read, n, sortedRows, nil)
	if err != nil {
		return nil, err
	}
	return reorderSelectedLogs(out, remap), nil
}

func reorderSelectedLogs(selected []model.LogRecord, remap []int) []model.LogRecord {
	if remap == nil {
		return selected
	}
	out := make([]model.LogRecord, len(remap))
	used := make([]bool, len(selected))
	for callerPos, srcIdx := range remap {
		rec := selected[srcIdx]
		if used[srcIdx] {
			rec.Attributes = slices.Clone(rec.Attributes)
		}
		used[srcIdx] = true
		out[callerPos] = rec
	}
	return out
}

type logQueryTarget struct {
	logCount    uint32
	segMinTime  int64
	segMaxTime  int64
	logIndex    func() (*index.SegmentIndex, error)
	findByTrace func(model.TraceID) ([]model.LogRecord, error)
	readAll     func() ([]model.LogRecord, error)
	readByRows  func([]uint32) ([]model.LogRecord, error)
}

func querySegmentLogs(t logQueryTarget, q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	if t.logCount == 0 {
		return nil, 0, nil
	}
	if q.MinTime != 0 && t.segMaxTime < q.MinTime {
		return nil, 0, nil
	}
	if q.MaxTime != 0 && t.segMinTime > q.MaxTime {
		return nil, 0, nil
	}

	idx, err := t.logIndex()
	if err != nil {
		return nil, 0, err
	}
	if idx != nil {
		if !idx.OverlapsTimeRange(q.MinTime, q.MaxTime) {
			return nil, 0, nil
		}
		if !q.TraceID.IsZero() && !idx.MayContainTraceID(q.TraceID) {
			return nil, 0, nil
		}
	}

	needTimeFilter := q.MinTime != 0 || q.MaxTime != 0
	if idx != nil {
		needTimeFilter = (q.MinTime != 0 && idx.MinTime < q.MinTime) || (q.MaxTime != 0 && idx.MaxTime > q.MaxTime)
	}

	if expr == nil {
		if !q.TraceID.IsZero() {
			found, err := t.findByTrace(q.TraceID)
			if err != nil {
				return nil, 0, err
			}
			if needTimeFilter {
				found = filterLogs(found, q, nil)
			}
			return capLogSlice(found, limit), len(found), nil
		}
		if !needTimeFilter {
			matched := int(t.logCount)
			if limit == 0 {
				return nil, matched, nil
			}
			if limit > 0 && limit < matched {
				rows := make([]uint32, limit)
				for i := range rows {
					rows[i] = uint32(i)
				}
				logs, err := t.readByRows(rows)
				return logs, matched, err
			}
			all, err := t.readAll()
			return all, len(all), err
		}
		all, err := t.readAll()
		if err != nil {
			return nil, 0, err
		}
		filtered := filterLogs(all, q, nil)
		return capLogSlice(filtered, limit), len(filtered), nil
	}

	if idx == nil {
		all, err := t.readAll()
		if err != nil {
			return nil, 0, err
		}
		filtered := filterLogs(all, q, expr)
		return capLogSlice(filtered, limit), len(filtered), nil
	}

	rows, exact := idx.EvalRows(*expr)
	if len(rows) == 0 {
		return nil, 0, nil
	}
	if exact && !needTimeFilter && q.TraceID.IsZero() {
		matched := len(rows)
		if limit == 0 {
			return nil, matched, nil
		}
		if limit > 0 && limit < matched {
			rows = rows[:limit]
		}
		logs, err := t.readByRows(rows)
		return logs, matched, err
	}

	logs, err := t.readByRows(rows)
	if err != nil {
		return nil, 0, err
	}
	filtered := filterLogs(logs, q, expr)
	return capLogSlice(filtered, limit), len(filtered), nil
}

func logMatches(l *model.LogRecord, q LogQuery, expr *index.Expr) bool {
	ts := logEffectiveTime(*l)
	if q.MinTime != 0 && ts < q.MinTime {
		return false
	}
	if q.MaxTime != 0 && ts > q.MaxTime {
		return false
	}
	if !q.TraceID.IsZero() && l.TraceID != q.TraceID {
		return false
	}
	return expr == nil || index.MatchLog(l, *expr)
}

func filterLogs(logs []model.LogRecord, q LogQuery, expr *index.Expr) []model.LogRecord {
	out := logs[:0]
	for i := range logs {
		if logMatches(&logs[i], q, expr) {
			out = append(out, logs[i])
		}
	}
	return out
}

func capLogSlice(logs []model.LogRecord, limit int) []model.LogRecord {
	if limit < 0 || len(logs) <= limit {
		return logs
	}
	if limit == 0 {
		return nil
	}
	return logs[:limit]
}

func (sr *SegmentReader) QueryLogsLimit(q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	return querySegmentLogs(logQueryTarget{
		logCount:    sr.meta.LogCount,
		segMinTime:  sr.meta.MinTime,
		segMaxTime:  sr.meta.MaxTime,
		logIndex:    sr.LogIndex,
		findByTrace: sr.FindLogsByTraceID,
		readAll:     sr.ReadLogs,
		readByRows:  sr.ReadLogsByRows,
	}, q, expr, limit)
}

func (cr *ColdSegmentReader) QueryLogsLimit(ctx context.Context, q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	return querySegmentLogs(logQueryTarget{
		logCount:    cr.manifestSeg.LogCount,
		segMinTime:  cr.manifestSeg.MinTime,
		segMaxTime:  cr.manifestSeg.MaxTime,
		logIndex:    func() (*index.SegmentIndex, error) { return cr.LogIndex(ctx) },
		findByTrace: func(id model.TraceID) ([]model.LogRecord, error) { return cr.FindLogsByTraceID(ctx, id) },
		readAll:     func() ([]model.LogRecord, error) { return cr.ReadLogs(ctx) },
		readByRows:  func(rows []uint32) ([]model.LogRecord, error) { return cr.ReadLogsByRows(ctx, rows) },
	}, q, expr, limit)
}

func (e *Engine) QueryLogsLimitContext(ctx context.Context, q LogQuery) ([]model.LogRecord, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, 0, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	expr := q.indexExpr()
	limit := q.Limit
	var out []model.LogRecord
	matched := 0

	scanMem := func(m *Memtable) {
		if m == nil {
			return
		}
		m.ScanLogs(func(l model.LogRecord) bool {
			if ctx.Err() != nil {
				return false
			}
			if logMatches(&l, q, expr) {
				matched++
				if limit < 0 || len(out) < limit {
					l.Attributes = slices.Clone(l.Attributes)
					out = append(out, l)
				}
			}
			return true
		})
	}
	scanMem(active)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	scanMem(flushing)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rem := -1
		if limit >= 0 {
			rem = max(0, limit-len(out))
		}
		batch, segMatched, err := sr.QueryLogsLimit(q, expr, rem)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, batch...)
		matched += segMatched
	}

	if limit < 0 {
		if len(coldSegs) > 0 {
			coldResults := make([][]model.LogRecord, len(coldSegs))
			coldCounts := make([]int, len(coldSegs))
			if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(gctx context.Context, k int) error {
				batch, segMatched, err := coldSegs[k].QueryLogsLimit(gctx, q, expr, -1)
				coldResults[k] = batch
				coldCounts[k] = segMatched
				return err
			}); err != nil {
				return nil, 0, err
			}
			for k, batch := range coldResults {
				out = append(out, batch...)
				matched += coldCounts[k]
			}
		}
	} else {
		i := 0
		for i < len(coldSegs) && len(out) < limit {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			rem := limit - len(out)
			batch, segMatched, err := coldSegs[i].QueryLogsLimit(ctx, q, expr, rem)
			if err != nil {
				return nil, 0, err
			}
			out = append(out, batch...)
			matched += segMatched
			i++
		}
		if i < len(coldSegs) {
			tail := coldSegs[i:]
			counts := make([]int, len(tail))
			if err := parallelDo(ctx, maxColdReadWorkers, len(tail), func(gctx context.Context, k int) error {
				_, segMatched, err := tail[k].QueryLogsLimit(gctx, q, expr, 0)
				counts[k] = segMatched
				return err
			}); err != nil {
				return nil, 0, err
			}
			for _, c := range counts {
				matched += c
			}
		}
	}

	sortTraceLogs(out)
	return out, matched, ctx.Err()
}

type MetricQuery struct {
	MinTime int64
	MaxTime int64
	Name    string
	Service string
	Limit   int // <0: all matching points; 0: count only; >0: cap returned points
}

func metricMatches(m *model.MetricPoint, minTime, maxTime int64, wantName, wantSvc string) bool {
	if minTime != 0 && m.Timestamp < minTime {
		return false
	}
	if maxTime != 0 && m.Timestamp > maxTime {
		return false
	}
	if wantName != "" && m.Name != wantName {
		return false
	}
	if wantSvc != "" && index.NormalizeTerm(m.ServiceName) != wantSvc {
		return false
	}
	return true
}

func querySegmentMetrics(metricCount uint32, segMinTime, segMaxTime int64, readAll func() ([]model.MetricPoint, error), q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	if metricCount == 0 {
		return nil, 0, nil
	}
	if q.MinTime != 0 && segMaxTime < q.MinTime {
		return nil, 0, nil
	}
	if q.MaxTime != 0 && segMinTime > q.MaxTime {
		return nil, 0, nil
	}

	wantName := strings.TrimSpace(q.Name)
	wantSvc := index.NormalizeTerm(q.Service)
	if limit == 0 && wantName == "" && wantSvc == "" && q.MinTime == 0 && q.MaxTime == 0 {
		return nil, int(metricCount), nil
	}

	all, err := readAll()
	if err != nil {
		return nil, 0, err
	}
	out := all[:0]
	for i := range all {
		if metricMatches(&all[i], q.MinTime, q.MaxTime, wantName, wantSvc) {
			out = append(out, all[i])
		}
	}
	matched := len(out)
	if limit >= 0 && len(out) > limit {
		if limit == 0 {
			out = nil
		} else {
			out = out[:limit]
		}
	}
	return out, matched, nil
}

func sortMetricPoints(metrics []model.MetricPoint) {
	slices.SortFunc(metrics, func(a, b model.MetricPoint) int {
		if c := cmp.Compare(a.Timestamp, b.Timestamp); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ServiceName, b.ServiceName); c != 0 {
			return c
		}
		return cmp.Compare(a.Type, b.Type)
	})
}

func (e *Engine) QueryMetricsLimitContext(ctx context.Context, q MetricQuery) ([]model.MetricPoint, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, 0, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	wantName := strings.TrimSpace(q.Name)
	wantSvc := index.NormalizeTerm(q.Service)
	limit := q.Limit
	var out []model.MetricPoint
	matched := 0

	scanMem := func(m *Memtable) {
		if m == nil {
			return
		}
		m.ScanMetrics(func(pt model.MetricPoint) bool {
			if ctx.Err() != nil {
				return false
			}
			if metricMatches(&pt, q.MinTime, q.MaxTime, wantName, wantSvc) {
				matched++
				if limit < 0 || len(out) < limit {
					pt.Attributes = slices.Clone(pt.Attributes)
					out = append(out, pt)
				}
			}
			return true
		})
	}
	scanMem(active)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	scanMem(flushing)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rem := -1
		if limit >= 0 {
			rem = max(0, limit-len(out))
		}
		batch, segMatched, err := sr.QueryMetricsLimit(q, rem)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, batch...)
		matched += segMatched
	}

	if limit < 0 {
		if len(coldSegs) > 0 {
			coldResults := make([][]model.MetricPoint, len(coldSegs))
			coldCounts := make([]int, len(coldSegs))
			if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(gctx context.Context, k int) error {
				batch, segMatched, err := coldSegs[k].QueryMetricsLimit(gctx, q, -1)
				coldResults[k] = batch
				coldCounts[k] = segMatched
				return err
			}); err != nil {
				return nil, 0, err
			}
			for k, batch := range coldResults {
				out = append(out, batch...)
				matched += coldCounts[k]
			}
		}
	} else {
		i := 0
		for i < len(coldSegs) && len(out) < limit {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			rem := limit - len(out)
			batch, segMatched, err := coldSegs[i].QueryMetricsLimit(ctx, q, rem)
			if err != nil {
				return nil, 0, err
			}
			out = append(out, batch...)
			matched += segMatched
			i++
		}
		if i < len(coldSegs) {
			tail := coldSegs[i:]
			counts := make([]int, len(tail))
			if err := parallelDo(ctx, maxColdReadWorkers, len(tail), func(gctx context.Context, k int) error {
				_, segMatched, err := tail[k].QueryMetricsLimit(gctx, q, 0)
				counts[k] = segMatched
				return err
			}); err != nil {
				return nil, 0, err
			}
			for _, c := range counts {
				matched += c
			}
		}
	}

	sortMetricPoints(out)
	return out, matched, ctx.Err()
}

func (sr *SegmentReader) QueryMetricsLimit(q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	return querySegmentMetrics(sr.meta.MetricCount, sr.meta.MinTime, sr.meta.MaxTime, sr.ReadMetrics, q, limit)
}

func (cr *ColdSegmentReader) QueryMetricsLimit(ctx context.Context, q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	return querySegmentMetrics(cr.manifestSeg.MetricCount, cr.manifestSeg.MinTime, cr.manifestSeg.MaxTime, func() ([]model.MetricPoint, error) {
		return cr.ReadMetrics(ctx)
	}, q, limit)
}
