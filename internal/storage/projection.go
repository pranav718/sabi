package storage

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type spanProjection uint8

const (
	projectCount spanProjection = iota
	projectDurations
	projectServices
	projectTopology
)

type projectedSpans struct {
	kind      spanProjection
	count     int
	durations []float64
	services  map[string]struct{}
	topology  []model.Span
}

func (e *Engine) CountSpans(start, end int64, expr *index.Expr) (int, error) {
	return e.CountSpansContext(context.Background(), start, end, expr)
}

func (e *Engine) CountSpansContext(ctx context.Context, start, end int64, expr *index.Expr) (int, error) {
	p := projectedSpans{kind: projectCount}
	if err := e.projectSpans(ctx, start, end, expr, &p); err != nil {
		return 0, err
	}
	return p.count, nil
}

func (e *Engine) SpanDurations(start, end int64, expr *index.Expr) ([]float64, error) {
	return e.SpanDurationsContext(context.Background(), start, end, expr)
}

func (e *Engine) SpanDurationsContext(ctx context.Context, start, end int64, expr *index.Expr) ([]float64, error) {
	p := projectedSpans{kind: projectDurations}
	if err := e.projectSpans(ctx, start, end, expr, &p); err != nil {
		return nil, err
	}
	return p.durations, nil
}

func (e *Engine) ServiceNamesContext(ctx context.Context, start, end int64) ([]string, error) {
	p := projectedSpans{kind: projectServices, services: make(map[string]struct{})}
	if err := e.projectSpans(ctx, start, end, nil, &p); err != nil {
		return nil, err
	}
	if e.archiveSummary != nil && e.archiveSummary.DroppedTraces > 0 {
		for i := range e.archiveSummary.Buckets {
			b := &e.archiveSummary.Buckets[i]
			if b.Service == "" || b.SpanCount == 0 {
				continue
			}
			bStart := max(b.MinuteNS, e.archiveSummary.WindowStart)
			bEnd := min(b.MinuteNS+int64(time.Minute)-1, e.archiveSummary.WindowEnd)
			if (start == 0 || bEnd >= start) && (end == 0 || bStart <= end) {
				p.services[b.Service] = struct{}{}
			}
		}
	}
	names := make([]string, 0, len(p.services))
	for name := range p.services {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func (e *Engine) TopologySpansContext(ctx context.Context, start, end int64) ([]model.Span, error) {
	if e.archiveSummary != nil && e.archiveSummary.DroppedTraces > 0 &&
		(start == 0 || start <= e.archiveSummary.WindowEnd) && (end == 0 || end >= e.archiveSummary.WindowStart) {
		return nil, ErrSummaryQueryUnsupported
	}
	p := projectedSpans{kind: projectTopology}
	if err := e.projectSpans(ctx, start, end, nil, &p); err != nil {
		return nil, err
	}
	return p.topology, nil
}

func (p *projectedSpans) add(s *model.Span) {
	switch p.kind {
	case projectCount:
		p.count++
	case projectDurations:
		p.durations = append(p.durations, float64(s.DurationNanos()))
	case projectServices:
		if s.ServiceName != "" {
			p.services[s.ServiceName] = struct{}{}
		}
	case projectTopology:
		p.topology = append(p.topology, model.Span{
			TraceID: s.TraceID, SpanID: s.SpanID, ParentSpanID: s.ParentSpanID,
			ServiceName: s.ServiceName, StartTime: s.StartTime, EndTime: s.EndTime, Kind: s.Kind, Status: s.Status,
		})
	}
}

func (p *projectedSpans) addBatch(spans []model.Span, err error) error {
	if err != nil {
		return err
	}
	for i := range spans {
		p.add(&spans[i])
	}
	return nil
}

func (p *projectedSpans) newSlot() projectedSpans {
	slot := projectedSpans{kind: p.kind}
	if p.kind == projectServices {
		slot.services = make(map[string]struct{})
	}
	return slot
}

func (p *projectedSpans) merge(src *projectedSpans) {
	switch p.kind {
	case projectCount:
		p.count += src.count
	case projectDurations:
		p.durations = append(p.durations, src.durations...)
	case projectServices:
		for name := range src.services {
			p.services[name] = struct{}{}
		}
	case projectTopology:
		p.topology = append(p.topology, src.topology...)
	}
}

func (e *Engine) projectSpans(ctx context.Context, start, end int64, expr *index.Expr, p *projectedSpans) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	local, cold, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(local)
	defer releaseColdSegments(cold)
	var activeCold []*ColdSegmentReader
	for _, cr := range cold {
		ms := cr.manifestSeg
		if ms.SpanCount == 0 {
			if err := cr.verifyArchiveMeta(ctx); err != nil {
				return err
			}
			continue
		}
		if !outsideTimeWindow(ms.SpanCount, ms.MinTime, ms.MaxTime, start, end) {
			activeCold = append(activeCold, cr)
		}
	}
	runCold := func(gctx context.Context, cr *ColdSegmentReader, dst *projectedSpans, parallelGranules bool) error {
		meta, err := cr.loadMeta(gctx)
		if err != nil {
			return err
		}
		var idx *index.SegmentIndex
		if expr != nil {
			idx, err = cr.SpanIndex(gctx)
			if err != nil {
				return err
			}
		}
		handled, err := dst.segment(gctx, meta, start, end, expr, idx, cr.columnReader, parallelGranules)
		if err != nil {
			return err
		}
		if !handled {
			return dst.addBatch(cr.QuerySpans(gctx, start, end, expr))
		}
		return nil
	}
	if len(activeCold) == 1 {
		if err := runCold(ctx, activeCold[0], p, true); err != nil {
			return err
		}
	} else if len(activeCold) > 1 {
		slots := make([]projectedSpans, len(activeCold))
		for i := range slots {
			slots[i] = p.newSlot()
		}
		if err := parallelDo(ctx, maxColdReadWorkers, len(activeCold), func(gctx context.Context, i int) error {
			return runCold(gctx, activeCold[i], &slots[i], true)
		}); err != nil {
			return err
		}
		for i := range slots {
			p.merge(&slots[i])
		}
	}
	for _, sr := range local {
		if err := ctx.Err(); err != nil {
			return err
		}
		meta := &sr.meta
		if outsideTimeWindow(meta.SpanCount, meta.MinTime, meta.MaxTime, start, end) {
			continue
		}
		var idx *index.SegmentIndex
		if expr != nil {
			idx, err = sr.SpanIndex()
			if err != nil {
				return err
			}
		}
		handled, err := p.segment(ctx, meta, start, end, expr, idx, sr.columnReader, false)
		if err != nil {
			return err
		}
		if !handled {
			if err := p.addBatch(sr.QuerySpans(start, end, expr)); err != nil {
				return err
			}
		}
	}
	for _, mem := range []*Memtable{flushing, active} {
		if mem == nil {
			continue
		}
		spans := mem.snapshot().spans
		if p.kind == projectCount && expr == nil && start == 0 && end == 0 {
			p.count += len(spans)
			continue
		}
		for i := range spans {
			if err := ctx.Err(); err != nil {
				return err
			}
			s := &spans[i]
			if spanInTimeRange(s, start, end) && (expr == nil || index.MatchSpan(s, *expr)) {
				p.add(s)
			}
		}
	}
	return ctx.Err()
}

func outsideTimeWindow(n uint32, minTime, maxTime, start, end int64) bool {
	return n == 0 || start != 0 && maxTime < start || end != 0 && minTime > end
}

type columnReader func(context.Context, *SegmentMeta, *[]byte, string, ...string) (func(string) ([]byte, error), error)

func (sr *SegmentReader) columnReader(ctx context.Context, _ *SegmentMeta, scratch *[]byte, suffix string, _ ...string) (func(string) ([]byte, error), error) {
	return func(col string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := sr.readBlockInto(col+suffix, *scratch)
		if err == nil {
			*scratch = raw
		}
		return raw, err
	}, nil
}

func (p *projectedSpans) segment(ctx context.Context, meta *SegmentMeta, start, end int64, expr *index.Expr, idx *index.SegmentIndex, open columnReader, parallel bool) (bool, error) {
	filterTime := start != 0 && start > meta.MinTime || end != 0 && end < meta.MaxTime
	countOnly := p.kind == projectCount && !filterTime
	var rows []uint32
	if expr != nil {
		if idx == nil {
			return false, nil
		}
		if idx.RowCount != meta.SpanCount {
			return false, ErrCorruptSegment
		}
		bm, exact := idx.Eval(*expr)
		if !exact {
			return false, nil
		}
		if bm.IsEmpty() {
			return true, nil
		}
		if bm.Maximum() >= meta.SpanCount {
			return false, ErrCorruptSegment
		}
		if countOnly {
			p.count += int(bm.GetCardinality())
			return true, nil
		}
		rows = bm.ToArray()
	} else if countOnly {
		p.count += int(meta.SpanCount)
		return true, nil
	}
	size := int(meta.SpanGranuleRows)
	if meta.SpanGranules == 0 {
		size = int(meta.SpanCount)
	}
	if size <= 0 || meta.SpanGranules > 0 && int(meta.SpanGranules) != (int(meta.SpanCount)-1)/size+1 {
		return false, ErrCorruptSegment
	}
	if !filterTime {
		switch p.kind {
		case projectTopology:
			p.topology = slices.Grow(p.topology, int(meta.SpanCount))
		case projectDurations:
			n := int(meta.SpanCount)
			if rows != nil {
				n = len(rows)
			}
			p.durations = slices.Grow(p.durations, n)
		}
	}
	type granuleTask struct {
		g        int
		n        int
		selected []uint32
		suffix   string
		cols     []string
	}
	var tasks []granuleTask
	for g, base := 0, 0; base < int(meta.SpanCount); g, base = g+1, base+size {
		n := min(size, int(meta.SpanCount)-base)
		var selected []uint32
		if expr != nil {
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
			selected, rows = rows[:i], rows[i:]
		}
		suffix := ""
		if meta.SpanGranules != 0 {
			suffix = granuleBlockName("", g)
		}
		tasks = append(tasks, granuleTask{
			g:        g,
			n:        n,
			selected: selected,
			suffix:   suffix,
			cols:     p.columns(meta, suffix, filterTime),
		})
	}
	if !parallel || len(tasks) <= 1 {
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		for _, t := range tasks {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			read, err := open(ctx, meta, scratch, t.suffix, t.cols...)
			if err != nil {
				return false, err
			}
			if err := p.granule(read, t.n, t.selected, start, end, meta.MaxTime, filterTime); err != nil {
				return false, err
			}
		}
		return true, nil
	}

	slots := make([]projectedSpans, len(tasks))
	for i := range slots {
		slots[i] = p.newSlot()
	}
	if err := parallelDo(ctx, maxColdReadWorkers, len(tasks), func(gctx context.Context, i int) error {
		t := tasks[i]
		scratch := encoding.GetScratchBuf(0)
		defer encoding.PutScratchBuf(scratch)
		read, err := open(gctx, meta, scratch, t.suffix, t.cols...)
		if err != nil {
			return err
		}
		return slots[i].granule(read, t.n, t.selected, start, end, meta.MaxTime, filterTime)
	}); err != nil {
		return false, err
	}
	for i := range slots {
		p.merge(&slots[i])
	}
	return true, nil
}

func (p *projectedSpans) columns(meta *SegmentMeta, suffix string, filterTime bool) []string {
	switch p.kind {
	case projectTopology:
		cols := []string{colSpanTraceID, colSpanStartTS, colSpanDuration, colSpanSpanID, colSpanParentID, colSpanService}
		if meta.Blocks[colSpanTraceID+suffix].Offset > meta.Blocks[colSpanStartTS+suffix].Offset {
			cols[0], cols[1], cols[2] = colSpanStartTS, colSpanDuration, colSpanTraceID
		}
		// Read across small gaps to avoid a second object request. Neither column is decoded.
		if meta.Blocks[colSpanName+suffix].Length+meta.Blocks[colSpanStatusMsg+suffix].Length <= 4<<10 {
			cols = append(cols, colSpanName, colSpanStatusMsg)
		}
		return append(cols, colSpanKindStatus)
	case projectServices:
		if !filterTime {
			return []string{colSpanService}
		}
		return []string{colSpanStartTS, colSpanDuration, colSpanService}
	case projectDurations:
		if !filterTime {
			return []string{colSpanDuration}
		}
	}
	return []string{colSpanStartTS, colSpanDuration}
}

func readTimes(read func(string) ([]byte, error), col string, n int, rows []uint32) ([]int64, error) {
	raw, err := read(col)
	if err != nil {
		return nil, err
	}
	var vals []int64
	if rows == nil {
		vals, err = encoding.DecodeTimestamps(raw)
	} else {
		vals, err = encoding.DecodeTimestampsAt(raw, rows)
		n = len(rows)
	}
	if err != nil || len(vals) != n {
		return nil, fmt.Errorf("%w: invalid %s", ErrCorruptSegment, col)
	}
	return vals, nil
}

func (p *projectedSpans) granule(read func(string) ([]byte, error), n int, rows []uint32, start, end, maxTime int64, filterTime bool) error {
	var starts, durations []int64
	var services []string
	var err error
	if filterTime || p.kind == projectTopology {
		starts, err = readTimes(read, colSpanStartTS, n, rows)
		if err != nil {
			return err
		}
	}
	if starts != nil || p.kind == projectDurations {
		durations, err = readTimes(read, colSpanDuration, n, rows)
		if err != nil {
			return err
		}
	}
	// A wrapped difference needs the original start to reproduce DurationNanos.
	if starts == nil && slices.ContainsFunc(durations, func(d int64) bool { return d < 0 || maxTime > math.MaxInt64-d }) {
		starts, err = readTimes(read, colSpanStartTS, n, rows)
		if err != nil {
			return err
		}
	}
	if p.kind == projectServices || p.kind == projectTopology {
		raw, err := read(colSpanService)
		if err != nil {
			return err
		}
		services, err = encoding.DecodeDict(raw)
		if err != nil || len(services) != n {
			return fmt.Errorf("%w: invalid service column", ErrCorruptSegment)
		}
	}
	if p.kind == projectTopology {
		base := len(p.topology)
		p.topology = append(p.topology, make([]model.Span, n)...)
		batch := p.topology[base:]
		if err := readSpanIDsAndStatus(read, batch); err != nil {
			return err
		}
		for i := range batch {
			batch[i].StartTime = starts[i]
			batch[i].EndTime = starts[i] + durations[i]
			batch[i].ServiceName = services[i]
		}
		if filterTime {
			p.topology = p.topology[:base+len(filterSpansByTime(batch, start, end))]
		}
		return nil
	}
	if rows != nil {
		n = len(rows)
	}
	for i := range n {
		var s model.Span
		if starts != nil {
			s.StartTime = starts[i]
		}
		if durations != nil {
			s.EndTime = s.StartTime + durations[i]
		}
		if filterTime && !spanInTimeRange(&s, start, end) {
			continue
		}
		if services != nil {
			s.ServiceName = services[i]
		}
		p.add(&s)
	}
	return nil
}
