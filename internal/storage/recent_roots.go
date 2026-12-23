package storage

import (
	"bytes"
	"cmp"
	"context"
	"slices"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

// RecentTraceIDsContext samples roots only. Fetch the full traces before judging
// their health because a failed child may be stored in another segment.
func (e *Engine) RecentTraceIDsContext(ctx context.Context, root model.Span, since int64, limit int) ([]model.TraceID, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	local, cold, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, false, err
	}
	defer releaseSegments(local)
	defer releaseColdSegments(cold)

	latest := make(map[model.TraceID]int64)
	consider := func(id model.TraceID, start int64, service, name string) {
		if start < since || start >= root.StartTime || id.IsZero() || id == root.TraceID || service != root.ServiceName || name != root.Name {
			return
		}
		if prev, ok := latest[id]; !ok || start > prev {
			latest[id] = start
		}
	}

	limited := false
	for _, mem := range []*Memtable{active, flushing} {
		if mem == nil {
			continue
		}
		spans := mem.snapshot().spans
		if len(spans) > 8*SpanGranuleRows {
			limited = true
			spans = spans[len(spans)-8*SpanGranuleRows:]
		}
		for i := range spans {
			s := &spans[i]
			if s.ParentSpanID.IsZero() {
				consider(s.TraceID, s.StartTime, s.ServiceName, s.Name)
			}
		}
	}

	scratch := encoding.GetScratchBuf(0)
	defer encoding.PutScratchBuf(scratch)
	groups := 16
	scan := func(meta *SegmentMeta, open columnReader) error {
		layout := newGranuleLayout(meta.SpanCount, meta.SpanGranules, meta.SpanGranuleRows)
		for g := layout.count - 1; g >= 0; g-- {
			if groups == 0 {
				limited = true
				break
			}
			groups--
			n := layout.size(g)
			if n > SpanGranuleRows {
				limited = true
				continue
			}
			read, err := open(ctx, meta, scratch, layout.suffix(g), colSpanTraceID, colSpanStartTS, colSpanParentID, colSpanService, colSpanName)
			if err != nil {
				return err
			}
			if err := readRoots(read, n, consider); err != nil {
				return err
			}
		}
		return nil
	}
	for _, sr := range slices.Backward(local) {
		m := &sr.meta
		if outsideTimeWindow(m.SpanCount, m.MinTime, m.MaxTime, since, root.StartTime) {
			continue
		}
		if groups == 0 {
			limited = true
			break
		}
		if err := scan(m, sr.columnReader); err != nil {
			return nil, false, err
		}
	}
	for _, cr := range slices.Backward(cold) {
		m := cr.manifestSeg
		if outsideTimeWindow(m.SpanCount, m.MinTime, m.MaxTime, since, root.StartTime) {
			continue
		}
		if groups == 0 {
			limited = true
			break
		}
		meta, err := cr.loadMeta(ctx)
		if err != nil {
			return nil, false, err
		}
		if err := scan(meta, cr.columnReader); err != nil {
			return nil, false, err
		}
	}
	ids := make([]model.TraceID, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b model.TraceID) int {
		return cmp.Or(cmp.Compare(latest[b], latest[a]), bytes.Compare(a[:], b[:]))
	})
	return ids[:min(len(ids), max(limit, 0))], limited || len(ids) > limit, ctx.Err()
}

func readRoots(read func(string) ([]byte, error), n int, consider func(model.TraceID, int64, string, string)) error {
	parents, err := read(colSpanParentID)
	if err != nil {
		return err
	}
	if len(parents) != n*8 {
		return ErrCorruptSegment
	}
	var rows []uint32
	for i := range n {
		if model.SpanID(parents[i*8 : i*8+8]).IsZero() {
			rows = append(rows, uint32(i))
		}
	}
	if len(rows) == 0 {
		return nil
	}
	starts, err := readTimes(read, colSpanStartTS, n, rows)
	if err != nil {
		return err
	}
	values := func(col string) ([]string, error) {
		raw, err := read(col)
		if err != nil {
			return nil, err
		}
		v, err := encoding.DecodeDictAt(raw, rows)
		if err != nil || len(v) != len(rows) {
			return nil, ErrCorruptSegment
		}
		return v, nil
	}
	services, err := values(colSpanService)
	if err != nil {
		return err
	}
	names, err := values(colSpanName)
	if err != nil {
		return err
	}
	ids, err := read(colSpanTraceID)
	if err != nil {
		return err
	}
	if len(ids) != n*16 {
		return ErrCorruptSegment
	}
	for i, r := range rows {
		consider(model.TraceID(ids[r*16:r*16+16]), starts[i], services[i], names[i])
	}
	return nil
}
