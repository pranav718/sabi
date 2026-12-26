package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type baselineCandidates map[model.TraceID]*baselineCandidate

type baselineCandidate struct {
	id    model.TraceID
	count atomic.Int64
	slots []model.Span
}

type candidateRow struct {
	trace *baselineCandidate
	row   uint32
}

// FindTraceCandidatesContext returns complete traces in priority order. A
// rejected trace consumes its allowance, just as a bounded single lookup does.
// Count cold rows first, then load local spans and reserve space for the cold
// prefix. Decode cold values only for traces that fit both limits.
func (e *Engine) FindTraceCandidatesContext(ctx context.Context, ids []model.TraceID, perTrace, remaining int) ([][]model.Span, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(ids) == 0 {
		return nil, false, nil
	}
	if perTrace <= 0 || remaining <= 0 {
		return nil, true, nil
	}
	perTrace = min(perTrace, remaining)
	candidates := make(baselineCandidates, len(ids))
	for _, id := range ids {
		if id.IsZero() || candidates[id] != nil {
			return nil, false, fmt.Errorf("storage: expected distinct nonzero trace IDs")
		}
		candidates[id] = &baselineCandidate{id: id}
	}
	local, cold, flushing, active, err := e.acquireQueryView(batchTagSpans, 0, 0)
	if err != nil {
		return nil, false, err
	}
	defer releaseSegments(local)
	defer releaseColdSegments(cold)

	// Keep the same order as FindTraceLimitContext, independent of worker order.
	rows := make([][]candidateRow, len(cold))
	if err := parallelDo(ctx, maxColdReadWorkers, len(cold), func(ctx context.Context, i int) error {
		cr := cold[i]
		idx, err := cr.SpanIndex(ctx)
		if err != nil || cr.manifestSeg.SpanCount == 0 {
			return err
		}
		meta, err := cr.loadMeta(ctx)
		if err != nil {
			return err
		}
		// Divide the probe budget across concurrently read segments.
		workers := max(1, maxColdReadWorkers/len(cold))
		rows[i], err = candidates.rows(ctx, meta, cr.columnReader, idx, perTrace, workers)
		return err
	}); err != nil {
		return nil, false, err
	}

	view := localTraceView{local, flushing, active, e.archiveSummary}
	limited := false
	var out [][]model.Span
	for _, id := range ids {
		if remaining == 0 {
			limited = true
			break
		}
		c := candidates[id]
		limit := min(remaining, perTrace)
		n := int(c.count.Load())
		if n <= limit {
			var prefix []model.Span
			if n > 0 {
				prefix = make([]model.Span, n)
			}
			var budget atomic.Int64
			budget.Store(int64(limit - n))
			spans, err := view.appendTrace(ctx, prefix, id, limit, &budget)
			if err == nil {
				// Appending local spans may have moved the backing array.
				c.slots = spans[:n]
				out = append(out, spans)
				remaining -= len(spans)
				continue
			}
			if !errors.Is(err, ErrTraceLimit) {
				return nil, false, err
			}
		}
		limited = true
		remaining -= limit
	}
	if err := candidates.fillCold(ctx, rows, cold); err != nil {
		return nil, false, err
	}
	return out, limited, ctx.Err()
}

func (candidates baselineCandidates) fillCold(ctx context.Context, rows [][]candidateRow, cold []*ColdSegmentReader) error {
	batches := make([][]model.Span, len(cold))
	if err := parallelDo(ctx, maxColdReadWorkers, len(cold), func(ctx context.Context, i int) error {
		var selected []uint32
		var ids []model.TraceID
		for _, r := range rows[i] {
			if len(r.trace.slots) > 0 {
				selected = append(selected, r.row)
				ids = append(ids, r.trace.id)
			}
		}
		if len(selected) == 0 {
			return nil
		}
		batch, err := cold[i].readSpansByRows(ctx, selected, ids)
		batches[i] = batch
		return err
	}); err != nil {
		return err
	}
	for _, batch := range batches {
		for _, span := range batch {
			c := candidates[span.TraceID]
			if c == nil || len(c.slots) == 0 {
				return ErrCorruptSegment
			}
			c.slots[0] = span
			c.slots = c.slots[1:]
		}
	}
	for _, c := range candidates {
		if len(c.slots) != 0 {
			return ErrCorruptSegment
		}
	}
	return nil
}

func (candidates baselineCandidates) rows(ctx context.Context, meta *SegmentMeta, open columnReader, idx *index.SegmentIndex, limit, workers int) ([]candidateRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	anyMatch := func(match func(model.TraceID) bool) bool {
		for id := range candidates {
			if match(id) {
				return true
			}
		}
		return false
	}
	if !anyMatch(idx.MayContainTraceID) {
		return nil, nil
	}
	layout := newGranuleLayout(meta.SpanCount, meta.SpanGranules, meta.SpanGranuleRows)
	var groups []int
	for g := range layout.count {
		if anyMatch(func(id model.TraceID) bool { return idx.MayContainTraceIDInGranule(g, id) }) {
			groups = append(groups, g)
		}
	}
	// A trace that exceeds the limit is rejected in full. For all accepted
	// traces retain every match, in granule order regardless of completion time.
	batches := make([][]candidateRow, len(groups))
	err := parallelDo(ctx, workers, len(groups), func(ctx context.Context, k int) error {
		g := groups[k]
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		read, err := open(ctx, meta, scratch, layout.suffix(g), colSpanTraceID)
		if err != nil {
			return err
		}
		raw, err := read(colSpanTraceID)
		if err != nil {
			return err
		}
		if len(raw) != layout.size(g)*16 {
			return ErrCorruptSegment
		}
		for i := range layout.size(g) {
			id := model.TraceID(raw[i*16 : i*16+16])
			if c := candidates[id]; c != nil && c.count.Add(1) <= int64(limit) {
				batches[k] = append(batches[k], candidateRow{c, uint32(g*layout.rows + i)})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Concat(batches...), nil
}
