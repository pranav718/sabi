package storage

import (
	"context"
	"maps"
	"slices"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type spanQueryTarget struct {
	timeWindow func([]uint32, int64, int64, int) ([]model.Span, int, error)
	spanCount  uint32
	minTime    int64
	maxTime    int64
	spanIndex  func() (*index.SegmentIndex, error)
	readAll    func() ([]model.Span, error)
	readByRows func([]uint32) ([]model.Span, error)
}

func querySegmentSpans(t spanQueryTarget, minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	if t.spanCount == 0 {
		return nil, 0, nil
	}
	if minTime != 0 && t.maxTime < minTime {
		return nil, 0, nil
	}
	if maxTime != 0 && t.minTime > maxTime {
		return nil, 0, nil
	}

	needTimeFilter := (minTime != 0 && t.minTime < minTime) || (maxTime != 0 && t.maxTime > maxTime)

	// Keep dense pages on the original decoder. Selective attribute reads
	// cost more than full-column decoding when returning most rows.
	if expr == nil {
		if needTimeFilter && t.timeWindow != nil && limit >= 0 && limit <= int(t.spanCount)/16 {
			return t.timeWindow(nil, minTime, maxTime, limit)
		}
		if limit == 0 && !needTimeFilter {
			return nil, int(t.spanCount), nil
		}
		if limit > 0 && !needTimeFilter {
			matched := int(t.spanCount)
			take := min(limit, matched)
			rows := make([]uint32, take)
			for i := range rows {
				rows[i] = uint32(i)
			}
			spans, err := t.readByRows(rows)
			return spans, matched, err
		}
		all, err := t.readAll()
		if err != nil {
			return nil, 0, err
		}
		if needTimeFilter {
			all = filterSpansByTime(all, minTime, maxTime)
		}
		return capSpanSlice(all, limit), len(all), nil
	}

	idx, err := t.spanIndex()
	if err != nil {
		return nil, 0, err
	}
	if idx == nil {
		all, err := t.readAll()
		if err != nil {
			return nil, 0, err
		}
		filtered := filterSpans(all, minTime, maxTime, expr)
		return capSpanSlice(filtered, limit), len(filtered), nil
	}

	rows, exact := idx.EvalRows(*expr)
	if len(rows) == 0 {
		return nil, 0, nil
	}
	if exact && needTimeFilter && t.timeWindow != nil && limit >= 0 && limit <= len(rows)/16 {
		return t.timeWindow(rows, minTime, maxTime, limit)
	}
	if exact && !needTimeFilter {
		matched := len(rows)
		if limit == 0 {
			return nil, matched, nil
		}
		if limit > 0 && limit < len(rows) {
			rows = rows[:limit]
		}
		spans, err := t.readByRows(rows)
		return spans, matched, err
	}

	spans, err := t.readByRows(rows)
	if err != nil {
		return nil, 0, err
	}
	if exact {
		spans = filterSpansByTime(spans, minTime, maxTime)
	} else {
		spans = filterSpans(spans, minTime, maxTime, expr)
	}
	return capSpanSlice(spans, limit), len(spans), nil
}

func capSpanSlice(spans []model.Span, limit int) []model.Span {
	if limit < 0 || len(spans) <= limit {
		return spans
	}
	if limit == 0 {
		return nil
	}
	return spans[:limit]
}

func (sr *SegmentReader) QuerySpansLimit(minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	return querySegmentSpans(spanQueryTarget{
		spanCount:  sr.meta.SpanCount,
		minTime:    sr.meta.MinTime,
		maxTime:    sr.meta.MaxTime,
		spanIndex:  sr.SpanIndex,
		readAll:    sr.ReadSpans,
		timeWindow: sr.timeWindow,
		readByRows: sr.ReadSpansByRows,
	}, minTime, maxTime, expr, limit)
}

func (cr *ColdSegmentReader) QuerySpansLimit(ctx context.Context, minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, 0, err
	}
	m := cr.manifestSeg
	if m.SpanCount == 0 {
		return nil, 0, cr.verifyArchiveMeta(ctx)
	}
	if outsideTimeWindow(m.SpanCount, m.MinTime, m.MaxTime, minTime, maxTime) {
		return nil, 0, nil
	}
	filterTime := minTime != 0 && minTime > m.MinTime || maxTime != 0 && maxTime < m.MaxTime
	if limit == 0 && filterTime {
		count, handled, err := cr.countSpansInWindow(ctx, minTime, maxTime, expr)
		if err != nil || handled {
			return nil, count, err
		}
	} else if err := cr.verifyArchiveMeta(ctx); err != nil {
		return nil, 0, err
	}
	return querySegmentSpans(spanQueryTarget{
		spanCount: m.SpanCount,
		minTime:   m.MinTime,
		maxTime:   m.MaxTime,
		spanIndex: func() (*index.SegmentIndex, error) { return cr.SpanIndex(ctx) },
		readAll:   func() ([]model.Span, error) { return cr.ReadSpans(ctx) },
		readByRows: func(rows []uint32) ([]model.Span, error) {
			return cr.ReadSpansByRows(ctx, rows)
		},
	}, minTime, maxTime, expr, limit)
}

func (cr *ColdSegmentReader) countSpansInWindow(ctx context.Context, start, end int64, expr *index.Expr) (int, bool, error) {
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return 0, false, err
	}
	// Use the regular scan if the projection would use different time bounds.
	m := cr.manifestSeg
	if meta.MinTime != m.MinTime || meta.MaxTime != m.MaxTime || meta.SpanCount != m.SpanCount {
		return 0, false, nil
	}
	var idx *index.SegmentIndex
	if expr != nil {
		idx, err = cr.SpanIndex(ctx)
		if err != nil {
			return 0, false, err
		}
	}
	p := projectedSpans{kind: projectCount}
	handled, err := p.segment(ctx, meta, start, end, expr, idx, cr.columnReader, true)
	if err != nil {
		return 0, false, err
	}
	return p.count, handled, nil
}

func (e *Engine) QuerySpansLimit(minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	return e.QuerySpansLimitContext(context.Background(), minTime, maxTime, expr, limit)
}

func (e *Engine) QuerySpansLimitContext(ctx context.Context, minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	if limit < 0 {
		spans, err := e.QuerySpansContext(ctx, minTime, maxTime, expr)
		return spans, len(spans), err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	segs, coldSegs, flushing, active, err := e.acquireQueryView(batchTagSpans, minTime, maxTime)
	if err != nil {
		return nil, 0, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	var out []model.Span
	matched := 0
	scanMem := func(m *Memtable) {
		if m == nil {
			return
		}
		m.ScanSpans(func(s model.Span) bool {
			if ctx.Err() != nil {
				return false
			}
			if spanInTimeRange(&s, minTime, maxTime) && (expr == nil || index.MatchSpan(&s, *expr)) {
				matched++
				if len(out) < limit {
					out = append(out, s)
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
		rem := max(0, limit-len(out))
		batch, segMatched, err := sr.QuerySpansLimit(minTime, maxTime, expr, rem)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, batch...)
		matched += segMatched
	}

	i := 0
	for i < len(coldSegs) && len(out) < limit {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		rem := limit - len(out)
		batch, segMatched, err := coldSegs[i].QuerySpansLimit(ctx, minTime, maxTime, expr, rem)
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
			_, segMatched, err := tail[k].QuerySpansLimit(gctx, minTime, maxTime, expr, 0)
			counts[k] = segMatched
			return err
		}); err != nil {
			return nil, 0, err
		}
		for _, c := range counts {
			matched += c
		}
	}

	return out, matched, ctx.Err()
}

// A projected page must report corruption even in rows beyond the limit.
// Remember one successful decode per immutable reader. A full scan covers
// every selector. Otherwise only reuse validation for the same indexed rows.
type windowValidation struct {
	blocks map[string]BlockRange
	rows   []uint32
}

// Project times for exact local selectors. Preserve the full count even
// after filling the requested page. Indexed rows are owned by EvalRows.
func (sr *SegmentReader) timeWindow(rows []uint32, start, end int64, limit int) ([]model.Span, int, error) {
	if len(rows) > 0 && rows[len(rows)-1] >= sr.meta.SpanCount {
		return nil, 0, ErrCorruptSegment
	}
	// Granule partitioning requires ordered, unique row IDs. Let the
	// regular decoder validate and reorder any irregular postings.
	ordered := strictlyIncreasingRows(rows)
	check := sr.windowCheck.Load()
	if !ordered || check == nil || (check.rows != nil && !slices.Equal(check.rows, rows)) ||
		!maps.Equal(check.blocks, sr.meta.Blocks) {
		var spans []model.Span
		var err error
		if rows == nil {
			spans, err = sr.ReadSpans()
		} else {
			spans, err = sr.ReadSpansByRows(rows)
		}
		if err != nil {
			return nil, 0, err
		}
		// Limit retained row IDs and block metadata on large segments.
		// A concurrent indexed scan must not displace a full scan.
		if ordered && len(rows) <= 64<<10 && len(sr.meta.Blocks) <= 4096 {
			sr.windowCheck.CompareAndSwap(check, &windowValidation{blocks: maps.Clone(sr.meta.Blocks), rows: rows})
		}
		spans = filterSpansByTime(spans, start, end)
		return capSpanSlice(spans, limit), len(spans), nil
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)
	layout := newGranuleLayout(sr.meta.SpanCount, sr.meta.SpanGranules, sr.meta.SpanGranuleRows)
	selected := make([]uint32, 0, limit)
	matched := 0
	for g := 0; g < layout.count; g++ {
		base, n := g*layout.rows, layout.size(g)
		var local []uint32
		if rows != nil {
			if len(rows) == 0 {
				break
			}
			i := 0
			for i < len(rows) && int(rows[i]) < base+n {
				rows[i] -= uint32(base)
				i++
			}
			if i == 0 {
				continue
			}
			local, rows = rows[:i], rows[i:]
		}
		suffix := layout.suffix(g)
		read := sr.localColumnReader(scratch, suffix)
		starts, err := readTimes(read, colSpanStartTS, n, local)
		if err != nil {
			return nil, 0, err
		}
		durations, err := readTimes(read, colSpanDuration, n, local)
		if err != nil {
			return nil, 0, err
		}
		before := len(selected)
		for i, ts := range starts {
			s := model.Span{StartTime: ts, EndTime: ts + durations[i]}
			if !spanInTimeRange(&s, start, end) {
				continue
			}
			matched++
			if len(selected) < limit {
				row := uint32(i)
				if local != nil {
					row = local[i]
				}
				selected = append(selected, uint32(base)+row)
			}
		}
		if before == len(selected) {
			// The same blocks already decoded successfully. Recheck mapped
			// bytes before skipping the non-time columns outside the page.
			for _, col := range [...]string{
				colSpanTraceID, colSpanSpanID, colSpanParentID, colSpanService, colSpanName,
				colSpanStatusMsg, colSpanKindStatus, colSpanAttrs, colSpanEvents, colSpanLinks,
			} {
				if col == colSpanEvents || col == colSpanLinks {
					if _, ok := sr.meta.Blocks[col+suffix]; !ok {
						continue
					}
				}
				if _, _, err := sr.checkedBlock(col + suffix); err != nil {
					return nil, 0, err
				}
			}
		}
	}
	spans, err := sr.ReadSpansByRows(selected)
	if err != nil {
		return nil, 0, err
	}
	return spans, matched, nil
}
