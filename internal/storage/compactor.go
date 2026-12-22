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

type spanCursor struct {
	sr          *SegmentReader
	order       int
	sorted      bool
	numGranules int
	nextGranule int
	buf         []model.Span
	pos         int
}

func newSpanCursor(sr *SegmentReader, order int) (*spanCursor, error) {
	meta := sr.Meta()
	if meta.SpanCount == 0 {
		return nil, nil
	}
	numGranules, _ := sr.spanGranuleInfo()
	c := &spanCursor{
		sr:          sr,
		order:       order,
		sorted:      meta.Sorted,
		numGranules: numGranules,
		pos:         -1,
	}
	if !c.sorted {
		all, err := sr.ReadSpans()
		if err != nil {
			return nil, err
		}
		c.buf = sortAndDedupSpans(all)
		c.pos = 0
		return c, nil
	}
	if err := c.advance(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *spanCursor) current() *model.Span {
	return &c.buf[c.pos]
}

func (c *spanCursor) advance() error {
	c.pos++
	if c.pos < len(c.buf) {
		return nil
	}
	if !c.sorted {
		c.buf = nil
		return nil
	}
	for c.nextGranule < c.numGranules {
		g := c.nextGranule
		c.nextGranule++
		rows, err := c.sr.ReadSpanGranule(g, c.buf[:0])
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			c.buf = rows
			c.pos = 0
			return nil
		}
	}
	c.buf = nil
	return nil
}

func (c *spanCursor) exhausted() bool {
	return c.pos >= len(c.buf)
}

type spanMergeHeap []*spanCursor

func (h spanMergeHeap) Len() int { return len(h) }
func (h spanMergeHeap) Less(i, j int) bool {
	a, b := h[i].current(), h[j].current()
	if c := cmpSpanKey(a, b); c != 0 {
		return c < 0
	}
	return h[i].order < h[j].order
}
func (h spanMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *spanMergeHeap) Push(x any)   { *h = append(*h, x.(*spanCursor)) }
func (h *spanMergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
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
	var h spanMergeHeap
	for i, sr := range inputs {
		c, err := newSpanCursor(sr, i)
		if err != nil {
			return err
		}
		if c != nil && !c.exhausted() {
			h = append(h, c)
		}
	}
	if len(h) == 0 {
		return sw.finishSpans()
	}
	heap.Init(&h)

	type spanKey struct {
		traceID model.TraceID
		spanID  model.SpanID
	}
	var zeroTrace model.TraceID
	var zeroSpan model.SpanID
	var lastKey spanKey
	hasLastKey := false
	seen := make(map[spanKey]struct{})
	out := make([]model.Span, 0, SpanGranuleRows)

	for len(h) > 0 {
		top := h[0]
		s := *top.current()
		if err := top.advance(); err != nil {
			return err
		}
		if top.exhausted() {
			heap.Pop(&h)
		} else {
			heap.Fix(&h, 0)
		}

		if s.TraceID != zeroTrace && s.SpanID != zeroSpan {
			k := spanKey{traceID: s.TraceID, spanID: s.SpanID}
			if hasLastKey && k == lastKey {
				continue
			}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			lastKey = k
			hasLastKey = true
		}

		out = append(out, s)
		if len(out) == SpanGranuleRows {
			if err := sw.writeSpanGranule(out); err != nil {
				return err
			}
			out = out[:0]
		}
	}
	if len(out) > 0 {
		if err := sw.writeSpanGranule(out); err != nil {
			return err
		}
	}
	return sw.finishSpans()
}

func (e *Engine) CompactOnce() (bool, error) {
	plan, err := e.pickCompactionPlan()
	if err != nil || plan == nil {
		return false, err
	}

	var minLSN, maxLSN uint64
	var expectedSpans int
	for _, sr := range plan.inputs {
		meta := sr.Meta()
		if meta.MinLSN > 0 && (minLSN == 0 || meta.MinLSN < minLSN) {
			minLSN = meta.MinLSN
		}
		if meta.MaxLSN > maxLSN {
			maxLSN = meta.MaxLSN
		}
		expectedSpans += int(meta.SpanCount)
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

	var allLogs []model.LogRecord
	for _, sr := range plan.inputs {
		logs, err := sr.ReadLogs()
		if err != nil {
			sw.abort()
			e.abortCompactionPlan(plan)
			return false, err
		}
		allLogs = append(allLogs, logs...)
	}
	sortLogsForCompaction(allLogs)
	if err := sw.writeLogs(allLogs); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}
	allLogs = nil

	var allMetrics []model.MetricPoint
	for _, sr := range plan.inputs {
		metrics, err := sr.ReadMetrics()
		if err != nil {
			sw.abort()
			e.abortCompactionPlan(plan)
			return false, err
		}
		allMetrics = append(allMetrics, metrics...)
	}
	sortMetricsForCompaction(allMetrics)
	if err := sw.writeMetrics(allMetrics); err != nil {
		sw.abort()
		e.abortCompactionPlan(plan)
		return false, err
	}
	allMetrics = nil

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

func sortLogsForCompaction(logs []model.LogRecord) {
	if len(logs) <= 1 {
		return
	}
	sort.SliceStable(logs, func(i, j int) bool {
		ti := logs[i].Timestamp
		if ti == 0 {
			ti = logs[i].ObservedTime
		}
		tj := logs[j].Timestamp
		if tj == 0 {
			tj = logs[j].ObservedTime
		}
		return ti < tj
	})
}

func sortMetricsForCompaction(metrics []model.MetricPoint) {
	if len(metrics) <= 1 {
		return
	}
	sort.SliceStable(metrics, func(i, j int) bool {
		if c := cmp.Compare(metrics[i].Name, metrics[j].Name); c != 0 {
			return c < 0
		}
		if c := cmp.Compare(metrics[i].ServiceName, metrics[j].ServiceName); c != 0 {
			return c < 0
		}
		return metrics[i].Timestamp < metrics[j].Timestamp
	})
}
