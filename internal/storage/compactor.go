package storage

import (
	"bytes"
	"cmp"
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

func (e *Engine) CompactOnce() (bool, error) {
	plan, err := e.pickCompactionPlan()
	if err != nil || plan == nil {
		return false, err
	}

	var allSpans []model.Span
	var allLogs []model.LogRecord
	var allMetrics []model.MetricPoint
	var minLSN, maxLSN uint64

	for _, sr := range plan.inputs {
		meta := sr.Meta()
		if meta.MinLSN > 0 && (minLSN == 0 || meta.MinLSN < minLSN) {
			minLSN = meta.MinLSN
		}
		if meta.MaxLSN > maxLSN {
			maxLSN = meta.MaxLSN
		}
		spans, err := sr.ReadSpans()
		if err != nil {
			e.abortCompactionPlan(plan)
			return false, err
		}
		allSpans = append(allSpans, spans...)

		logs, err := sr.ReadLogs()
		if err != nil {
			e.abortCompactionPlan(plan)
			return false, err
		}
		allLogs = append(allLogs, logs...)

		metrics, err := sr.ReadMetrics()
		if err != nil {
			e.abortCompactionPlan(plan)
			return false, err
		}
		allMetrics = append(allMetrics, metrics...)
	}

	allSpans = sortAndDedupSpans(allSpans)
	sortLogsForCompaction(allLogs)
	sortMetricsForCompaction(allMetrics)

	newDir, _, err := WriteSegmentData(e.segmentsDir, plan.newID, allSpans, allLogs, allMetrics, minLSN, maxLSN)
	if err != nil {
		e.abortCompactionPlan(plan)
		return false, err
	}
	newSR, err := OpenSegment(newDir)
	if err != nil {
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
	e.manifestDirDirty = syncErr != nil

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
		if spans[i].StartTime != spans[j].StartTime {
			return spans[i].StartTime < spans[j].StartTime
		}
		if c := bytes.Compare(spans[i].TraceID[:], spans[j].TraceID[:]); c != 0 {
			return c < 0
		}
		return bytes.Compare(spans[i].SpanID[:], spans[j].SpanID[:]) < 0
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
