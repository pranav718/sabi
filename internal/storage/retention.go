package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

func coldObjectKey(segID uint64) string {
	return fmt.Sprintf("segments/%s/%s", segmentDirName(segID), segmentDataFile)
}

func (e *Engine) TierColdSegments(ctx context.Context, now time.Time) (int, error) {
	if e.opts.ObjStore == nil || e.opts.ColdTierAfter <= 0 {
		return 0, nil
	}
	cutoff := now.Add(-e.opts.ColdTierAfter).UnixNano()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrEngineClosed
	}
	var cands []*SegmentReader
	for _, sr := range e.segments {
		meta := sr.Meta()
		if e.compacting[meta.ID] {
			continue
		}
		if meta.MaxTime > 0 && meta.MaxTime < cutoff {
			if sr.IncRef() {
				e.compacting[meta.ID] = true
				cands = append(cands, sr)
			}
		}
	}
	e.mu.Unlock()

	if len(cands) == 0 {
		return 0, nil
	}

	tiered := 0
	var firstErr error
	for _, sr := range cands {
		id := sr.Meta().ID
		objKey := coldObjectKey(id)

		dataPath := filepath.Join(sr.Dir(), segmentDataFile)
		f, err := os.Open(dataPath)
		if err != nil {
			e.releaseCompactingRef(sr)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		putErr := e.opts.ObjStore.Put(ctx, objKey, f, sr.SizeBytes())
		_ = f.Close()
		if putErr != nil {
			e.releaseCompactingRef(sr)
			if firstErr == nil {
				firstErr = putErr
			}
			continue
		}

		e.manifestMu.Lock()
		e.mu.RLock()
		closed := e.closed
		e.mu.RUnlock()
		if closed {
			e.manifestMu.Unlock()
			e.releaseCompactingRef(sr)
			return tiered, ErrEngineClosed
		}

		candidate := e.manifest.clone()
		var coldEntry ManifestSegment
		found := false
		for i := range candidate.Segments {
			if candidate.Segments[i].ID == id {
				candidate.Segments[i].Tier = TierCold
				candidate.Segments[i].ObjectKey = objKey
				coldEntry = candidate.Segments[i]
				found = true
				break
			}
		}
		if !found {
			e.manifestMu.Unlock()
			e.releaseCompactingRef(sr)
			continue
		}
		if err := saveManifest(e.dir, candidate); err != nil {
			e.manifestMu.Unlock()
			e.releaseCompactingRef(sr)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		e.manifest = candidate
		coldReader := NewColdSegmentReader(e.opts.ObjStore, coldEntry)

		e.mu.Lock()
		kept := make([]*SegmentReader, 0, len(e.segments))
		for _, cur := range e.segments {
			if cur.Meta().ID != id {
				kept = append(kept, cur)
			}
		}
		e.segments = kept
		e.coldSegments = append(e.coldSegments, coldReader)
		sort.Slice(e.coldSegments, func(i, j int) bool {
			return e.coldSegments[i].manifestSeg.ID < e.coldSegments[j].manifestSeg.ID
		})
		delete(e.segLevels, id)
		delete(e.compacting, id)
		e.tieredSegments.Add(1)
		e.mu.Unlock()
		e.manifestMu.Unlock()

		sr.MarkDeleteOnRelease()
		_ = sr.Close()
		_ = sr.DecRef()
		tiered++
	}

	return tiered, firstErr
}

func (e *Engine) releaseCompactingRef(sr *SegmentReader) {
	e.mu.Lock()
	delete(e.compacting, sr.Meta().ID)
	e.mu.Unlock()
	_ = sr.DecRef()
}

func (e *Engine) EnforceRetention(now time.Time) (int, error) {
	if e.opts.RetentionDuration <= 0 && e.opts.MaxDiskBytes <= 0 {
		return 0, nil
	}

	e.manifestMu.Lock()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.manifestMu.Unlock()
		return 0, ErrEngineClosed
	}

	dropLocal := make(map[uint64]*SegmentReader)
	dropCold := make(map[uint64]*ColdSegmentReader)

	if e.opts.RetentionDuration > 0 {
		cutoff := now.Add(-e.opts.RetentionDuration).UnixNano()
		for _, sr := range e.segments {
			meta := sr.Meta()
			if e.compacting[meta.ID] {
				continue
			}
			if meta.MaxTime > 0 && meta.MaxTime < cutoff {
				dropLocal[meta.ID] = sr
			}
		}
		for _, cr := range e.coldSegments {
			ms := cr.manifestSeg
			if ms.MaxTime > 0 && ms.MaxTime < cutoff {
				dropCold[ms.ID] = cr
			}
		}
	}

	if e.opts.MaxDiskBytes > 0 {
		var remaining []*SegmentReader
		var totalBytes int64
		for _, sr := range e.segments {
			id := sr.Meta().ID
			if _, dropped := dropLocal[id]; dropped {
				continue
			}
			totalBytes += sr.SizeBytes()
			if !e.compacting[id] {
				remaining = append(remaining, sr)
			}
		}
		if totalBytes > e.opts.MaxDiskBytes {
			sort.Slice(remaining, func(i, j int) bool {
				mi, mj := remaining[i].Meta(), remaining[j].Meta()
				if mi.MaxTime != mj.MaxTime {
					return mi.MaxTime < mj.MaxTime
				}
				return mi.ID < mj.ID
			})
			for _, sr := range remaining {
				if totalBytes <= e.opts.MaxDiskBytes {
					break
				}
				dropLocal[sr.Meta().ID] = sr
				totalBytes -= sr.SizeBytes()
			}
		}
	}

	if len(dropLocal) == 0 && len(dropCold) == 0 {
		e.mu.Unlock()
		e.manifestMu.Unlock()
		return 0, nil
	}

	for id := range dropLocal {
		e.compacting[id] = true
	}
	e.mu.Unlock()

	candidate := e.manifest.clone()
	keptMeta := candidate.Segments[:0]
	for _, ms := range candidate.Segments {
		if _, ok := dropLocal[ms.ID]; ok {
			continue
		}
		if _, ok := dropCold[ms.ID]; ok {
			continue
		}
		keptMeta = append(keptMeta, ms)
	}
	candidate.Segments = keptMeta

	if err := saveManifest(e.dir, candidate); err != nil {
		e.mu.Lock()
		for id := range dropLocal {
			delete(e.compacting, id)
		}
		e.mu.Unlock()
		e.manifestMu.Unlock()
		return 0, err
	}

	e.manifest = candidate
	e.mu.Lock()
	nextLocal := make([]*SegmentReader, 0, len(e.segments))
	for _, sr := range e.segments {
		id := sr.Meta().ID
		if _, dropped := dropLocal[id]; dropped {
			delete(e.segLevels, id)
			delete(e.compacting, id)
			continue
		}
		nextLocal = append(nextLocal, sr)
	}
	e.segments = nextLocal

	nextCold := make([]*ColdSegmentReader, 0, len(e.coldSegments))
	for _, cr := range e.coldSegments {
		if _, dropped := dropCold[cr.manifestSeg.ID]; dropped {
			continue
		}
		nextCold = append(nextCold, cr)
	}
	e.coldSegments = nextCold

	removedCount := len(dropLocal) + len(dropCold)
	e.expiredSegments.Add(uint64(removedCount))
	e.mu.Unlock()
	e.manifestMu.Unlock()

	for _, sr := range dropLocal {
		sr.MarkDeleteOnRelease()
		_ = sr.Close()
	}
	if e.opts.ObjStore != nil {
		ctx := context.Background()
		for _, cr := range dropCold {
			_ = e.opts.ObjStore.Delete(ctx, cr.manifestSeg.ObjectKey)
		}
	}
	return removedCount, nil
}
