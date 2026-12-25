package storage

import (
	"bytes"
	"cmp"
	"container/heap"
	"errors"
	"os"
	"sort"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

const (
	DefaultCompactionMinSegments   = 4
	DefaultCompactionMaxBatch      = 8
	DefaultCompactionMaxInputBytes = 128 << 20
	DefaultCompactionMaxInputRows  = 4 << 20
	DefaultCompactionMaxLevel      = 3
	DefaultMaintenanceInterval     = 30 * time.Second
)

type compactionPlan struct {
	level       int
	targetLevel int
	newID       uint64
	inputs      []*SegmentReader
	inputIDs    map[uint64]bool
}

// Charge at least 32 bytes per row so highly compressible inputs also
// respect the row budget for indexes, deduplication and footer growth.
func compactionCost(sr *SegmentReader) int64 {
	m := &sr.meta
	rows := int64(m.SpanCount) + int64(m.LogCount) + int64(m.MetricCount)
	return max(sr.SizeBytes(), rows*(DefaultCompactionMaxInputBytes/DefaultCompactionMaxInputRows))
}

// Prefer the oldest runs. If a large early run prevents a full minimum
// batch, try the smallest runs and restore ID order for stable tie breaking.
func boundedBatch(cands []*SegmentReader, minSegs, maxBatch int) []*SegmentReader {
	byID := func(i, j int) bool { return cands[i].meta.ID < cands[j].meta.ID }
	sort.Slice(cands, byID)
	inputs := make([]*SegmentReader, 0, min(len(cands), maxBatch))
	for pass := range 2 {
		if pass == 1 {
			sort.SliceStable(cands, func(i, j int) bool { return compactionCost(cands[i]) < compactionCost(cands[j]) })
			inputs = inputs[:0]
		}
		remaining := int64(DefaultCompactionMaxInputBytes)
		for _, sr := range cands {
			cost := compactionCost(sr)
			if cost > remaining {
				continue
			}
			inputs = append(inputs, sr)
			remaining -= cost
			if len(inputs) == maxBatch {
				break
			}
		}
		if len(inputs) >= minSegs {
			if pass == 1 {
				sort.Slice(inputs, func(i, j int) bool { return inputs[i].meta.ID < inputs[j].meta.ID })
			}
			return inputs
		}
	}
	return nil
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
		if e.compacting[id] || sr.compactionLimited || compactionCost(sr) > DefaultCompactionMaxInputBytes {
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
		cands = boundedBatch(cands, minSegs, maxBatch)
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
	err := mergeGranules(inputs, SpanGranuleRows, cmpSpanKey,
		(*SegmentReader).ReadSpanGranule, (*SegmentReader).ReadSpans, keep, sw.writeSpanGranule)
	if err != nil {
		return err
	}
	return sw.finishSpans()
}

// Reduce the output stride only on a write limit, never on an input error.
// Use the actual chunk length in case even a short final granule was too big.
func mergeSignal[T any](inputs []*SegmentReader, rows *int, compare func(*T, *T) int,
	read func(*SegmentReader, int, []T) ([]T, error), readAll func(*SegmentReader) ([]T, error),
	write func([]T) error) (retry bool, err error) {
	err = mergeGranules(inputs, *rows, compare, read, readAll, nil, func(chunk []T) error {
		err := write(chunk)
		if errors.Is(err, encoding.ErrLimitExceeded) && len(chunk) > 1 {
			*rows = len(chunk) / 2
			retry = true
		}
		return err
	})
	return retry, err
}

// A small compressed input may still produce a dense output granule over
// the codec limit. Retry with fewer rows only for the affected signal. The
// row stride is fixed in the footer, so each retry starts a fresh temp file.
func (e *Engine) writeCompaction(plan *compactionPlan, minLSN, maxLSN uint64) (string, error) {
	var expectedSpans, expectedLogs, expectedMetrics int
	for _, sr := range plan.inputs {
		expectedSpans += int(sr.meta.SpanCount)
		expectedLogs += int(sr.meta.LogCount)
		expectedMetrics += int(sr.meta.MetricCount)
	}
	logRows, metricRows := LogGranuleRows, MetricGranuleRows
	for {
		// Even a minimal JSON block entry takes over 64 bytes. Stop before
		// building a huge block map if a reduced stride cannot fit the footer.
		blocks := ((expectedLogs+logRows-1)/logRows)*len(logAllCols) +
			((expectedMetrics+metricRows-1)/metricRows)*len(metricAllCols)
		if blocks > maxFooterSize/64 {
			return "", encoding.ErrLimitExceeded
		}
		sw, err := newSegmentStreamWriter(e.segmentsDir, plan.newID, minLSN, maxLSN, true, expectedSpans)
		if err != nil {
			return "", err
		}
		if err := streamCompactSpans(plan.inputs, sw); err != nil {
			sw.abort()
			return "", err
		}
		sw.beginLogs(expectedLogs, logRows)
		retry, err := mergeSignal(plan.inputs, &logRows, cmpLogKey,
			(*SegmentReader).ReadLogGranule, (*SegmentReader).ReadLogs, sw.writeLogGranule)
		if err != nil {
			sw.abort()
			if retry {
				continue
			}
			return "", err
		}
		if err := sw.finishLogs(); err != nil {
			sw.abort()
			return "", err
		}
		retry, err = mergeSignal(plan.inputs, &metricRows, cmpMetricKey,
			(*SegmentReader).ReadMetricGranule, (*SegmentReader).ReadMetrics,
			func(chunk []model.MetricPoint) error { return sw.writeMetricGranule(chunk, metricRows) })
		if err != nil {
			sw.abort()
			if retry {
				continue
			}
			return "", err
		}
		dir, _, err := sw.finish()
		return dir, err
	}
}

func (e *Engine) CompactOnce() (bool, error) {
	if e.readOnly {
		return false, ErrArchiveReadOnly
	}
	plan, err := e.pickCompactionPlan()
	if err != nil || plan == nil {
		return false, err
	}

	var minLSN, maxLSN uint64
	for _, sr := range plan.inputs {
		meta := sr.Meta()
		if meta.MinLSN > 0 && (minLSN == 0 || meta.MinLSN < minLSN) {
			minLSN = meta.MinLSN
		}
		if meta.MaxLSN > maxLSN {
			maxLSN = meta.MaxLSN
		}
	}

	newDir, err := e.writeCompaction(plan, minLSN, maxLSN)
	if err != nil {
		if errors.Is(err, encoding.ErrLimitExceeded) {
			// An indivisible block (for example, the segment index) cannot
			// be fixed by re-running the same merge every maintenance tick.
			// Leave the largest run readable and eligible for retention/tiering.
			largest := plan.inputs[0]
			for _, sr := range plan.inputs[1:] {
				if compactionCost(sr) > compactionCost(largest) {
					largest = sr
				}
			}
			e.mu.Lock()
			largest.compactionLimited = true
			e.mu.Unlock()
		}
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
	newSR.traceCache = &e.traceCache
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
