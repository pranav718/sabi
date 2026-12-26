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

	type source struct {
		id      uint64
		maxTime int64
		meta    *SegmentMeta
		cold    *ColdSegmentReader
		open    columnReader
	}
	var sources []source
	for _, sr := range local {
		m := &sr.meta
		if m.SpanCount > 0 && m.MinTime < root.StartTime && m.MaxTime >= since {
			sources = append(sources, source{id: m.ID, maxTime: m.MaxTime, meta: m, open: sr.columnReader})
		}
	}
	for _, cr := range cold {
		m := cr.manifestSeg
		if m.SpanCount == 0 {
			if err := cr.verifyArchiveMeta(ctx); err != nil {
				return nil, false, err
			}
			continue
		}
		if m.SpanCount > 0 && m.MinTime < root.StartTime && m.MaxTime >= since {
			sources = append(sources, source{id: m.ID, maxTime: m.MaxTime, cold: cr, open: cr.columnReader})
		}
	}
	slices.SortFunc(sources, func(a, b source) int {
		return cmp.Or(cmp.Compare(b.maxTime, a.maxTime), cmp.Compare(b.id, a.id))
	})

	scratch := encoding.GetScratchBuf(0)
	defer encoding.PutScratchBuf(scratch)
	groups := 16
	for _, src := range sources {
		if groups == 0 {
			limited = true
			break
		}
		meta := src.meta
		if src.cold != nil {
			meta, err = src.cold.loadMeta(ctx)
			if err != nil {
				return nil, false, err
			}
		}
		layout := newGranuleLayout(meta.SpanCount, meta.SpanGranules, meta.SpanGranuleRows)
		if layout.rows > SpanGranuleRows {
			limited = true
			groups--
			continue
		}
		end := layout.count
		// Timestamp probes share the same read budget as full root groups.
		if meta.Sorted && meta.MaxTime >= root.StartTime && end > 1 {
			for lo := 0; lo < end && groups > 0; {
				mid := lo + (end-lo)/2
				groups--
				read, err := src.open(ctx, meta, scratch, layout.suffix(mid), colSpanStartTS)
				if err != nil {
					return nil, false, err
				}
				first, err := readTimes(read, colSpanStartTS, layout.size(mid), []uint32{0})
				if err != nil {
					return nil, false, err
				}
				if first[0] < root.StartTime {
					lo = mid + 1
				} else {
					end = mid
				}
			}
		}
		for g := end - 1; g >= 0; g-- {
			if groups == 0 {
				limited = true
				break
			}
			groups--
			read, err := src.open(ctx, meta, scratch, layout.suffix(g), colSpanTraceID, colSpanStartTS, colSpanParentID, colSpanService, colSpanName)
			if err != nil {
				return nil, false, err
			}
			starts, err := readTimes(read, colSpanStartTS, layout.size(g), nil)
			if err != nil {
				return nil, false, err
			}
			if err := readRoots(read, starts, consider); err != nil {
				return nil, false, err
			}
			if meta.Sorted && starts[0] < since {
				break
			}
		}
	}
	return newestRoots(latest, limit), limited || len(latest) > limit, ctx.Err()
}

func newestRoots(latest map[model.TraceID]int64, limit int) []model.TraceID {
	order := func(a, b model.TraceID) int {
		if c := cmp.Compare(latest[b], latest[a]); c != 0 {
			return c
		}
		return bytes.Compare(a[:], b[:])
	}
	if limit <= 0 {
		return []model.TraceID{}
	}
	// Explain needs only twenty roots. Keep a sorted prefix for small limits
	// and avoid quadratic insertion costs for larger callers.
	if limit <= 64 && len(latest) > 2*limit {
		ids := make([]model.TraceID, 0, limit+1)
		for id, start := range latest {
			if len(ids) == limit && start < latest[ids[limit-1]] {
				continue
			}
			pos, _ := slices.BinarySearchFunc(ids, id, order)
			ids = slices.Insert(ids, pos, id)
			if len(ids) > limit {
				ids = ids[:limit]
			}
		}
		return ids
	}
	ids := make([]model.TraceID, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, order)
	return ids[:min(limit, len(ids))]
}

func readRoots(read func(string) ([]byte, error), starts []int64, consider func(model.TraceID, int64, string, string)) error {
	n := len(starts)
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
		consider(model.TraceID(ids[r*16:r*16+16]), starts[r], services[i], names[i])
	}
	return nil
}
