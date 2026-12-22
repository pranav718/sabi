package storage

import (
	"bytes"
	"cmp"
	"container/heap"
	"os"
	"sort"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

const (
	DefaultCompactionMinSegments = 4
	DefaultCompactionMaxBatch    = 8
	DefaultCompactionMaxLevel    = 3
	DefaultMaintenanceInterval   = 30 * time.Second
)

type compactionPlan struct {
	level       int
	targetLevel int
	newID       uint64
	inputs      []*SegmentReader
	inputIDs    map[uint64]bool
}

func (e *Engine) pickCompactionPlan() (*compactionPlan, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrEngineClosed
	}

	byLevel := make(map[int][]*SegmentReader)
	for _, sr := range e.segments {
		id := sr.Meta().ID
		if e.compacting[id] {
			continue
		}
		lvl := e.segLevels[id]
		byLevel[lvl] = append(byLevel[lvl], sr)
	}

	minSegs := e.opts.CompactionMinSegments
	maxBatch := e.opts.CompactionMaxBatch
	maxLevel := e.opts.CompactionMaxLevel

	for lvl := 0; lvl < maxLevel; lvl++ {
		cands := byLevel[lvl]
		if len(cands) < minSegs {
			continue
		}
		sort.Slice(cands, func(i, j int) bool {
			return cands[i].Meta().ID < cands[j].Meta().ID
		})
		if len(cands) > maxBatch {
			cands = cands[:maxBatch]
		}

		inputs := make([]*SegmentReader, 0, len(cands))
		inputIDs := make(map[uint64]bool, len(cands))
		for _, sr := range cands {
			if sr.IncRef() {
				inputs = append(inputs, sr)
				inputIDs[sr.Meta().ID] = true
			}
		}
		if len(inputs) < minSegs {
			releaseSegments(inputs)
			continue
		}
		for id := range inputIDs {
			e.compacting[id] = true
		}
		newID := e.nextSegID
		e.nextSegID++
		return &compactionPlan{
			level:       lvl,
			targetLevel: lvl + 1,
			newID:       newID,
			inputs:      inputs,
			inputIDs:    inputIDs,
		}, nil
	}
	return nil, nil
}

func (e *Engine) abortCompactionPlan(plan *compactionPlan) {
	e.mu.Lock()
	for id := range plan.inputIDs {
		delete(e.compacting, id)
	}
	e.mu.Unlock()
	releaseSegments(plan.inputs)
}

type mergeCursor[T any] struct {
	sr          *SegmentReader
	order       int
	nextGranule int
	buf         []T
	pos         int
}

type mergeHeap[T any] struct {
	cursors []*mergeCursor[T]
	compare func(*T, *T) int
}

func (h mergeHeap[T]) Len() int { return len(h.cursors) }
func (h mergeHeap[T]) Less(i, j int) bool {
	a, b := h.cursors[i], h.cursors[j]
	if c := h.compare(&a.buf[a.pos], &b.buf[b.pos]); c != 0 {
		return c < 0
	}
	return a.order < b.order
}
func (h mergeHeap[T]) Swap(i, j int) { h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i] }
func (h *mergeHeap[T]) Push(x any)   { h.cursors = append(h.cursors, x.(*mergeCursor[T])) }
func (h *mergeHeap[T]) Pop() any {
	n := h.Len() - 1
	item := h.cursors[n]
	h.cursors[n] = nil
	h.cursors = h.cursors[:n]
	return item
}

// Sorted inputs keep one reusable granule per cursor. Direct segment writes
// and older unsorted segments need a stable sort before entering the heap.
func mergeGranules[T any](inputs []*SegmentReader, rows int, compare func(*T, *T) int,
	read func(*SegmentReader, int, []T) ([]T, error), readAll func(*SegmentReader) ([]T, error),
	keep func(*T) bool, write func([]T) error) error {
	h := mergeHeap[T]{compare: compare}
	for i, sr := range inputs {
		var buf []T
		var err error
		if sr.meta.Sorted {
			buf, err = read(sr, 0, nil)
		} else {
			buf, err = readAll(sr)
			if err == nil {
				sort.SliceStable(buf, func(i, j int) bool { return compare(&buf[i], &buf[j]) < 0 })
			}
		}
		if err != nil {
			return err
		}
		if len(buf) > 0 {
			h.cursors = append(h.cursors, &mergeCursor[T]{sr: sr, order: i, nextGranule: 1, buf: buf})
		}
	}
	if h.Len() == 0 {
		return nil
	}
	heap.Init(&h)
	out := make([]T, 0, rows)
	for h.Len() > 0 {
		c := h.cursors[0]
		row := &c.buf[c.pos]
		if keep == nil || keep(row) {
			out = append(out, *row)
			if len(out) == rows {
				if err := write(out); err != nil {
					return err
				}
				clear(out)
				out = out[:0]
			}
		}
		c.pos++
		if c.pos == len(c.buf) {
			if !c.sr.meta.Sorted {
				heap.Pop(&h)
				continue
			}
			clear(c.buf)
			next, err := read(c.sr, c.nextGranule, c.buf[:0])
			if err != nil {
				return err
			}
			if len(next) == 0 {
				heap.Pop(&h)
				continue
			}
			c.buf = next
			c.nextGranule++
			c.pos = 0
		}
		heap.Fix(&h, 0)
	}
	if len(out) > 0 {
		return write(out)
	}
	return nil
}

func cmpSpanKey(a, b *model.Span) int {
	if a.StartTime != b.StartTime {
		return cmp.Compare(a.StartTime, b.StartTime)
	}
	if c := bytes.Compare(a.TraceID[:], b.TraceID[:]); c != 0 {
		return c
	}
	return bytes.Compare(a.SpanID[:], b.SpanID[:])
}

func streamCompactSpans(inputs []*SegmentReader, sw *segmentStreamWriter) error {
	type spanKey struct {
		traceID model.TraceID
		spanID  model.SpanID
	}
	var zeroTrace model.TraceID
	var zeroSpan model.SpanID
	var lastKey spanKey
	hasLastKey := false
	seen := make(map[spanKey]struct{})
	keep := func(s *model.Span) bool {
		if s.TraceID != zeroTrace && s.SpanID != zeroSpan {
			k := spanKey{traceID: s.TraceID, spanID: s.SpanID}
			if hasLastKey && k == lastKey {
				return false
			}
			if _, dup := seen[k]; dup {
				return false
			}
			seen[k] = struct{}{}
			lastKey = k
			hasLastKey = true
		}

		return true
	}
	if err := mergeGranules(inputs, SpanGranuleRows, cmpSpanKey, (*SegmentReader).ReadSpanGranule, (*SegmentReader).ReadSpans, keep, sw.writeSpanGranule); err != nil {
		return err
	}
	return sw.finishSpans()
}

func (e *Engine) CompactOnce() (bool, error) {
	plan, err := e.pickCompactionPlan()
	if err != nil || plan == nil {
		return false, err
	}

	var minLSN, maxLSN uint64
	var expectedSpans, expectedLogs int
	for _, sr := range plan.inputs {
		meta := sr.Meta()
		if meta.MinLSN > 0 && (minLSN == 0 || meta.MinLSN < minLSN) {
			minLSN = meta.MinLSN
		}
		if meta.MaxLSN > maxLSN {
			maxLSN = meta.MaxLSN
		}
		expectedSpans += int(meta.SpanCount)
		expectedLogs += int(meta.LogCount)
	}

	sw, err := newSegmentStreamWriter(e.segmentsDir, plan.newID, minLSN, maxLSN, true, expectedSpans)
	if err != nil {
		e.abortCompactionPlan(plan)
		return false, err
	}
	if err := streamCompactSpans(plan.inputs, sw); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}

	sw.beginLogs(expectedLogs)
	if err := mergeGranules(plan.inputs, LogGranuleRows, cmpLogKey, (*SegmentReader).ReadLogGranule, (*SegmentReader).ReadLogs, nil, sw.writeLogGranule); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}
	if err := sw.finishLogs(); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}
	if err := mergeGranules(plan.inputs, MetricGranuleRows, cmpMetricKey, (*SegmentReader).ReadMetricGranule, (*SegmentReader).ReadMetrics, nil, sw.writeMetricGranule); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}

	newDir, _, err := sw.finish()
	if err != nil {
		e.abortCompactionPlan(plan)
		return false, err
	}
	newSR, err := OpenSegment(newDir)
	if err != nil {
		_ = os.RemoveAll(newDir)
		e.abortCompactionPlan(plan)
		return false, err
	}

	e.manifestMu.Lock()
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		e.manifestMu.Unlock()
		newSR.MarkDeleteOnRelease()
		_ = newSR.Close()
		e.abortCompactionPlan(plan)
		return false, ErrEngineClosed
	}

	candidate := e.manifest.clone()
	kept := candidate.Segments[:0]
	for _, ms := range candidate.Segments {
		if !plan.inputIDs[ms.ID] {
			kept = append(kept, ms)
		}
	}
	candidate.Segments = append(kept, manifestSegmentFromReader(newSR, plan.targetLevel))
	if plan.newID+1 > candidate.NextSegID {
		candidate.NextSegID = plan.newID + 1
	}
	if maxLSN > candidate.MaxLSN {
		candidate.MaxLSN = maxLSN
	}
	syncErr := saveManifest(e.dir, candidate)
	if syncErr != nil && !isManifestSyncError(syncErr) {
		e.manifestMu.Unlock()
		newSR.MarkDeleteOnRelease()
		_ = newSR.Close()
		e.abortCompactionPlan(plan)
		return false, syncErr
	}
	e.manifestDirDirty.Store(syncErr != nil)

	e.manifest = candidate
	e.mu.Lock()
	nextSegs := make([]*SegmentReader, 0, len(e.segments)-len(plan.inputs)+1)
	for _, sr := range e.segments {
		if !plan.inputIDs[sr.Meta().ID] {
			nextSegs = append(nextSegs, sr)
		}
	}
	nextSegs = append(nextSegs, newSR)
	sort.Slice(nextSegs, func(i, j int) bool {
		return nextSegs[i].Meta().ID < nextSegs[j].Meta().ID
	})
	e.segments = nextSegs
	for id := range plan.inputIDs {
		delete(e.segLevels, id)
		delete(e.compacting, id)
	}
	e.segLevels[plan.newID] = plan.targetLevel
	e.compactions.Add(1)
	if syncErr == nil && isManifestSyncError(e.flushErr) {
		e.flushErr = nil
	}
	e.mu.Unlock()
	e.manifestMu.Unlock()

	for _, sr := range plan.inputs {
		if syncErr == nil {
			sr.MarkDeleteOnRelease()
		}
		_ = sr.Close()
		_ = sr.DecRef()
	}
	if syncErr != nil {
		e.compactionErrors.Add(1)
		e.recordError("manifest_sync", syncErr)
		return true, syncErr
	}
	return true, nil
}

func (e *Engine) CompactAll() error {
	for {
		did, err := e.CompactOnce()
		if err != nil {
			return err
		}
		if !did {
			return nil
		}
	}
}

func sortAndDedupSpans(spans []model.Span) []model.Span {
	if len(spans) <= 1 {
		return spans
	}
	sort.SliceStable(spans, func(i, j int) bool {
		return cmpSpanKey(&spans[i], &spans[j]) < 0
	})

	type spanKey struct {
		traceID model.TraceID
		spanID  model.SpanID
	}
	var zeroTrace model.TraceID
	var zeroSpan model.SpanID
	seen := make(map[spanKey]struct{}, len(spans))
	out := spans[:0]
	for i := range spans {
		s := &spans[i]
		if s.TraceID != zeroTrace && s.SpanID != zeroSpan {
			k := spanKey{traceID: s.TraceID, spanID: s.SpanID}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
		}
		out = append(out, *s)
	}
	return out
}

func cmpLogKey(a, b *model.LogRecord) int {
	return cmp.Compare(logEffectiveTime(*a), logEffectiveTime(*b))
}

func cmpMetricKey(a, b *model.MetricPoint) int {
	if c := cmp.Compare(a.Name, b.Name); c != 0 {
		return c
	}
	if c := cmp.Compare(a.ServiceName, b.ServiceName); c != 0 {
		return c
	}
	return cmp.Compare(a.Timestamp, b.Timestamp)
}

func sortLogsForCompaction(logs []model.LogRecord) {
	sort.SliceStable(logs, func(i, j int) bool { return cmpLogKey(&logs[i], &logs[j]) < 0 })
}

func sortMetricsForCompaction(metrics []model.MetricPoint) {
	sort.SliceStable(metrics, func(i, j int) bool { return cmpMetricKey(&metrics[i], &metrics[j]) < 0 })
}
