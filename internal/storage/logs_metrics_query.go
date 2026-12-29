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
	traceIDs map[model.TraceID]bool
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
	return readLogRows(context.Background(), logReader(&sr.meta, sr.columnReader, 1), rows, nil)
}

func (cr *ColdSegmentReader) ReadLogsByRows(ctx context.Context, rows []uint32) ([]model.LogRecord, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.LogCount == 0 || len(rows) == 0 {
		if cr.manifestSeg.LogCount == 0 {
			return nil, cr.verifyArchiveMeta(ctx)
		}
		return nil, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	return readLogRows(ctx, logReader(meta, cr.columnReader, maxColdReadWorkers), rows, nil)
}

func readLogRows(ctx context.Context, r granuleReader[model.LogRecord], rows []uint32, knownTrace []model.TraceID) ([]model.LogRecord, error) {
	if r.total == 0 || len(rows) == 0 {
		return nil, nil
	}
	sorted, remap := normalizeRowLookup(rows)
	if last := sorted[len(sorted)-1]; int(last) >= r.total {
		return nil, fmt.Errorf("%w: log row index %d out of range [0, %d)", ErrCorruptSegment, last, r.total)
	}
	type task struct{ g, start, end int }
	var tasks []task
	for start := 0; start < len(sorted); {
		g := int(sorted[start]) / r.rows
		end := start + 1
		for end < len(sorted) && int(sorted[end])/r.rows == g {
			end++
		}
		tasks = append(tasks, task{g, start, end})
		start = end
	}
	cols := logAllCols
	if knownTrace != nil {
		cols = logTraceValueCols
	}
	out := make([]model.LogRecord, len(sorted))
	err := parallelDo(ctx, r.workers, len(tasks), func(ctx context.Context, k int) error {
		t := tasks[k]
		local := make([]uint32, t.end-t.start)
		for i, row := range sorted[t.start:t.end] {
			local[i] = row - uint32(t.g*r.rows)
		}
		scratch := encoding.GetScratchBuf(4096)
		defer encoding.PutScratchBuf(scratch)
		read, err := r.open(ctx, r.meta, scratch, r.suffix(t.g), cols...)
		if err != nil {
			return err
		}
		known := knownTrace
		if len(known) > 1 {
			known = known[t.start:t.end]
		}
		logs, err := readMatchedLogRows(read, r.size(t.g), local, known)
		if err != nil {
			return err
		}
		copy(out[t.start:t.end], logs)
		return nil
	})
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

func querySegmentLogs(ctx context.Context, r granuleReader[model.LogRecord], idx *index.SegmentIndex, q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	if r.total == 0 {
		return nil, 0, nil
	}
	hasTrace := q.traceIDs != nil || !q.TraceID.IsZero()
	minTime, maxTime := r.meta.MinTime, r.meta.MaxTime
	if idx != nil {
		if !idx.OverlapsTimeRange(q.MinTime, q.MaxTime) || hasTrace && !q.anyTrace(idx.MayContainTraceID) {
			return nil, 0, nil
		}
		minTime, maxTime = idx.MinTime, idx.MaxTime
	}
	filterTime := q.MinTime != 0 && q.MinTime > minTime || q.MaxTime != 0 && q.MaxTime < maxTime
	var rows []uint32
	exact := expr == nil
	if expr != nil && idx != nil {
		rows, exact = idx.EvalRows(*expr)
		if len(rows) == 0 {
			return nil, 0, nil
		}
	}
	if expr == nil && hasTrace {
		if !filterTime {
			return traceLogs(ctx, r, idx, q, limit)
		}
		logs, _, err := traceLogs(ctx, r, idx, q, -1)
		if err != nil {
			return nil, 0, err
		}
		var out []model.LogRecord
		matched := 0
		for i := range logs {
			if !logMatches(&logs[i], q, nil) {
				continue
			}
			matched++
			if limit < 0 || len(out) < limit {
				out = append(out, logs[i])
			}
		}
		return out, matched, nil
	}
	if exact && !filterTime && !hasTrace {
		if expr == nil {
			if limit < 0 || limit >= r.total {
				logs, err := r.prefix(ctx, -1)
				return logs, r.total, err
			}
			rows = make([]uint32, limit)
			for i := range rows {
				rows[i] = uint32(i)
			}
			logs, err := readLogRows(ctx, r, rows, nil)
			return logs, r.total, err
		}
		matched := len(rows)
		if limit >= 0 {
			rows = rows[:min(limit, matched)]
		}
		logs, err := readLogRows(ctx, r, rows, nil)
		return logs, matched, err
	}
	return filterGranules(ctx, r, limit, func(l *model.LogRecord) bool { return logMatches(l, q, expr) }, rows)
}

func (q *LogQuery) matchesTrace(id model.TraceID) bool {
	if q.traceIDs != nil {
		return q.traceIDs[id]
	}
	return q.TraceID.IsZero() || id == q.TraceID
}

func logMatches(l *model.LogRecord, q LogQuery, expr *index.Expr) bool {
	ts := logEffectiveTime(*l)
	if q.MinTime != 0 && ts < q.MinTime {
		return false
	}
	if q.MaxTime != 0 && ts > q.MaxTime {
		return false
	}
	if !q.matchesTrace(l.TraceID) {
		return false
	}
	return expr == nil || index.MatchLog(l, *expr)
}

func (sr *SegmentReader) QueryLogsLimit(q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	return sr.queryLogsLimit(context.Background(), q, expr, limit)
}

func (sr *SegmentReader) queryLogsLimit(ctx context.Context, q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	if outsideTimeWindow(sr.meta.LogCount, sr.meta.MinTime, sr.meta.MaxTime, q.MinTime, q.MaxTime) {
		return nil, 0, nil
	}
	idx, err := sr.LogIndex()
	if err != nil {
		return nil, 0, err
	}
	return querySegmentLogs(ctx, logReader(&sr.meta, sr.columnReader, 1), idx, q, expr, limit)
}

func (cr *ColdSegmentReader) QueryLogsLimit(ctx context.Context, q LogQuery, expr *index.Expr, limit int) ([]model.LogRecord, int, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, 0, err
	}
	m := cr.manifestSeg
	if m.LogCount == 0 {
		if err := cr.verifyArchiveMeta(ctx); err != nil {
			return nil, 0, err
		}
	}
	if outsideTimeWindow(m.LogCount, m.MinTime, m.MaxTime, q.MinTime, q.MaxTime) {
		return nil, 0, nil
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, 0, err
	}
	if meta.LogCount != m.LogCount {
		return nil, 0, fmt.Errorf("%w: manifest/footer count mismatch %d != %d", ErrCorruptSegment, m.LogCount, meta.LogCount)
	}
	var idx *index.SegmentIndex
	if expr != nil || !q.TraceID.IsZero() || q.traceIDs != nil || q.MinTime != 0 || q.MaxTime != 0 {
		idx, err = cr.LogIndex(ctx)
		if err != nil {
			return nil, 0, err
		}
	}
	return querySegmentLogs(ctx, logReader(meta, cr.columnReader, maxColdReadWorkers), idx, q, expr, limit)
}

func (e *Engine) QueryLogsLimitContext(ctx context.Context, q LogQuery) ([]model.LogRecord, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	segs, coldSegs, flushing, active, err := e.acquireQueryView(batchTagLogs, q.MinTime, q.MaxTime)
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

	out, matched, err = collectTieredLimit(ctx, segs, coldSegs, limit, out, matched,
		func(sr *SegmentReader, rem int) ([]model.LogRecord, int, error) {
			return sr.queryLogsLimit(ctx, q, expr, rem)
		},
		func(gctx context.Context, cr *ColdSegmentReader, rem int) ([]model.LogRecord, int, error) {
			return cr.QueryLogsLimit(gctx, q, expr, rem)
		},
	)
	if err != nil {
		return nil, 0, err
	}

	sortTraceLogs(out)
	return out, matched, ctx.Err()
}

func collectTieredLimit[T any](
	ctx context.Context,
	segs []*SegmentReader,
	coldSegs []*ColdSegmentReader,
	limit int,
	out []T,
	matched int,
	queryLocal func(*SegmentReader, int) ([]T, int, error),
	queryCold func(context.Context, *ColdSegmentReader, int) ([]T, int, error),
) ([]T, int, error) {
	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rem := -1
		if limit >= 0 {
			rem = max(0, limit-len(out))
		}
		batch, segMatched, err := queryLocal(sr, rem)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, batch...)
		matched += segMatched
	}

	if limit < 0 {
		if len(coldSegs) > 0 {
			coldResults := make([][]T, len(coldSegs))
			coldCounts := make([]int, len(coldSegs))
			if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(gctx context.Context, k int) error {
				batch, segMatched, err := queryCold(gctx, coldSegs[k], -1)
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
		return out, matched, nil
	}

	i := 0
	for i < len(coldSegs) && len(out) < limit {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rem := limit - len(out)
		batch, segMatched, err := queryCold(ctx, coldSegs[i], rem)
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
			_, segMatched, err := queryCold(gctx, tail[k], 0)
			counts[k] = segMatched
			return err
		}); err != nil {
			return nil, 0, err
		}
		for _, c := range counts {
			matched += c
		}
	}
	return out, matched, nil
}

type MetricQuery struct {
	MinTime  int64
	MaxTime  int64
	Name     string
	Service  string
	Services map[string]bool
	Limit    int // <0: all matching points; 0: count only; >0: cap returned points
}

func (q MetricQuery) matches(m *model.MetricPoint, wantName, wantSvc string) bool {
	if q.MinTime != 0 && m.Timestamp < q.MinTime {
		return false
	}
	if q.MaxTime != 0 && m.Timestamp > q.MaxTime {
		return false
	}
	if wantName != "" && m.Name != wantName {
		return false
	}
	if wantSvc != "" && index.NormalizeTerm(m.ServiceName) != wantSvc {
		return false
	}
	return q.Services == nil || q.Services[index.NormalizeTerm(m.ServiceName)]
}

func querySegmentMetrics(ctx context.Context, r granuleReader[model.MetricPoint], q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	wantName, wantSvc := strings.TrimSpace(q.Name), index.NormalizeTerm(q.Service)
	if q.Services == nil && wantName == "" && wantSvc == "" && q.MinTime == 0 && q.MaxTime == 0 {
		out, err := r.prefix(ctx, limit)
		return out, r.total, err
	}
	if wantName != "" {
		r.decode = metricDecoder(wantName)
	}
	return filterGranules(ctx, r, limit, func(m *model.MetricPoint) bool { return q.matches(m, wantName, wantSvc) }, nil)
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

	segs, coldSegs, flushing, active, err := e.acquireQueryView(batchTagMetrics, q.MinTime, q.MaxTime)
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
			if q.matches(&pt, wantName, wantSvc) {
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

	out, matched, err = collectTieredLimit(ctx, segs, coldSegs, limit, out, matched,
		func(sr *SegmentReader, rem int) ([]model.MetricPoint, int, error) {
			return sr.QueryMetricsLimit(q, rem)
		},
		func(gctx context.Context, cr *ColdSegmentReader, rem int) ([]model.MetricPoint, int, error) {
			return cr.QueryMetricsLimit(gctx, q, rem)
		},
	)
	if err != nil {
		return nil, 0, err
	}

	sortMetricPoints(out)
	return out, matched, ctx.Err()
}

func (sr *SegmentReader) QueryMetricsLimit(q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	if outsideTimeWindow(sr.meta.MetricCount, sr.meta.MinTime, sr.meta.MaxTime, q.MinTime, q.MaxTime) {
		return nil, 0, nil
	}
	return querySegmentMetrics(context.Background(), metricReader(&sr.meta, sr.columnReader, 1), q, limit)
}

func (cr *ColdSegmentReader) QueryMetricsLimit(ctx context.Context, q MetricQuery, limit int) ([]model.MetricPoint, int, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, 0, err
	}
	m := cr.manifestSeg
	if m.MetricCount == 0 {
		if err := cr.verifyArchiveMeta(ctx); err != nil {
			return nil, 0, err
		}
	}
	if outsideTimeWindow(m.MetricCount, m.MinTime, m.MaxTime, q.MinTime, q.MaxTime) {
		return nil, 0, nil
	}
	if limit == 0 && q.Services == nil && q.MinTime == 0 && q.MaxTime == 0 && strings.TrimSpace(q.Name) == "" && index.NormalizeTerm(q.Service) == "" {
		if _, isArchive := cr.store.(*archiveCatalogStore); !isArchive {
			return nil, int(m.MetricCount), nil
		}
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, 0, err
	}
	if limit == 0 && q.Services == nil && q.MinTime == 0 && q.MaxTime == 0 && strings.TrimSpace(q.Name) == "" && index.NormalizeTerm(q.Service) == "" {
		return nil, int(meta.MetricCount), nil
	}
	return querySegmentMetrics(ctx, metricReader(meta, cr.columnReader, maxColdReadWorkers), q, limit)
}
