package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/pranav718/sabi/internal/objstore"
)

type coldDeleteError struct {
	err error
}

func (e *coldDeleteError) Error() string {
	return e.err.Error()
}

func (e *coldDeleteError) Unwrap() error {
	return e.err
}

func isColdDeleteError(err error) bool {
	var delErr *coldDeleteError
	return errors.As(err, &delErr)
}

func coldObjectKey(storeID string, segID uint64) string {
	if storeID == "" {
		return fmt.Sprintf("segments/%s/%s", segmentDirName(segID), segmentDataFile)
	}
	return fmt.Sprintf("stores/%s/segments/%s/%s", storeID, segmentDirName(segID), segmentDataFile)
}

func coldObjectKeyWithHash(storeID string, segID uint64, hashPrefix string) string {
	if storeID == "" {
		return fmt.Sprintf("segments/%s/data-%s.col", segmentDirName(segID), hashPrefix)
	}
	return fmt.Sprintf("stores/%s/segments/%s/data-%s.col", storeID, segmentDirName(segID), hashPrefix)
}

func summaryColdObjectKey(storeID string, gen, segID uint64) string {
	if storeID == "" {
		return fmt.Sprintf("summary-segments/v-%020d/%s/%s", gen, segmentDirName(segID), segmentDataFile)
	}
	return fmt.Sprintf("stores/%s/summary-segments/v-%020d/%s/%s", storeID, gen, segmentDirName(segID), segmentDataFile)
}

func localFileMatchesColdObject(ctx context.Context, store objstore.Store, key string, localPath string, localSize int64) (bool, string, error) {
	localFile, err := os.Open(localPath)
	if err != nil {
		return false, "", err
	}
	defer localFile.Close()

	h := sha256.New()
	if _, err := io.Copy(h, localFile); err != nil {
		return false, "", err
	}
	localHash := hex.EncodeToString(h.Sum(nil))

	st, err := store.Stat(ctx, key)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return false, localHash, nil
		}
		return false, localHash, err
	}
	if st.Size != localSize {
		return false, localHash, nil
	}
	if _, err := localFile.Seek(0, io.SeekStart); err != nil {
		return false, localHash, err
	}
	rc, err := store.Get(ctx, key)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return false, localHash, nil
		}
		return false, localHash, err
	}
	defer rc.Close()

	const chunkSize = 32 * 1024
	bufA := make([]byte, chunkSize)
	bufB := make([]byte, chunkSize)
	for {
		nA, errA := io.ReadFull(localFile, bufA)
		nB, errB := io.ReadFull(rc, bufB)
		if nA != nB || !bytes.Equal(bufA[:nA], bufB[:nB]) {
			return false, localHash, nil
		}
		if (errA == io.EOF || errA == io.ErrUnexpectedEOF) && (errB == io.EOF || errB == io.ErrUnexpectedEOF) {
			return true, localHash, nil
		}
		if errA != nil {
			return false, localHash, errA
		}
		if errB != nil {
			return false, localHash, errB
		}
	}
}

func (e *Engine) TierColdSegments(ctx context.Context, now time.Time) (int, error) {
	if e.readOnly {
		return 0, ErrArchiveReadOnly
	}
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
	for i, sr := range cands {
		if err := ctx.Err(); err != nil {
			e.releaseCompactingRef(sr)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		id := sr.Meta().ID
		objKey := coldObjectKey(e.storeID, id)

		dataPath := filepath.Join(sr.Dir(), segmentDataFile)
		putCtx, cancelPut := context.WithCancel(ctx)
		stopCancel := context.AfterFunc(e.stopCtx, cancelPut)
		var putErr error
		alreadyUploaded := false
		if _, statErr := e.opts.ObjStore.Stat(putCtx, objKey); statErr == nil {
			same, localHash, cmpErr := localFileMatchesColdObject(putCtx, e.opts.ObjStore, objKey, dataPath, sr.SizeBytes())
			if cmpErr != nil {
				putErr = cmpErr
			} else if same {
				alreadyUploaded = true
			} else {
				// Avoid clobbering an existing distinct cold segment object (for example
				// from an earlier summary or diverged writer history); write to a
				// content-scoped key instead.
				objKey = coldObjectKeyWithHash(e.storeID, id, localHash[:16])
				if _, hStatErr := e.opts.ObjStore.Stat(putCtx, objKey); hStatErr == nil {
					sameHashed, _, hCmpErr := localFileMatchesColdObject(putCtx, e.opts.ObjStore, objKey, dataPath, sr.SizeBytes())
					if hCmpErr != nil {
						putErr = hCmpErr
					} else if sameHashed {
						alreadyUploaded = true
					} else {
						putErr = fmt.Errorf("%w: cold object %s already exists with different content", ErrArchiveCorrupt, objKey)
					}
				} else if !errors.Is(hStatErr, objstore.ErrNotFound) {
					putErr = hStatErr
				}
			}
		} else if !errors.Is(statErr, objstore.ErrNotFound) {
			putErr = statErr
		}
		if putErr == nil && !alreadyUploaded {
			f, err := os.Open(dataPath)
			if err != nil {
				putErr = err
			} else {
				putErr = e.opts.ObjStore.Put(putCtx, objKey, f, sr.SizeBytes())
				_ = f.Close()
			}
		}
		stopCancel()
		cancelPut()
		if putErr != nil {
			e.releaseCompactingRef(sr)
			if e.stopCtx.Err() != nil {
				for _, rem := range cands[i+1:] {
					e.releaseCompactingRef(rem)
				}
				return tiered, ErrEngineClosed
			}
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
			for _, rem := range cands[i:] {
				e.releaseCompactingRef(rem)
			}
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
		candidate.CatalogDirty = true
		syncErr := saveManifest(e.dir, candidate)
		if syncErr != nil && !isManifestSyncError(syncErr) {
			e.manifestMu.Unlock()
			e.releaseCompactingRef(sr)
			if firstErr == nil {
				firstErr = syncErr
			}
			continue
		}
		e.manifestDirDirty.Store(syncErr != nil)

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
		e.coldStateSeq.Add(1)
		if syncErr == nil && isManifestSyncError(e.flushErr) {
			e.flushErr = nil
		}
		e.mu.Unlock()
		e.manifestMu.Unlock()

		if syncErr == nil {
			sr.MarkDeleteOnRelease()
		}
		_ = sr.Close()
		_ = sr.DecRef()
		tiered++
		if syncErr != nil {
			e.tierErrors.Add(1)
			e.recordError("manifest_sync", syncErr)
			if firstErr == nil {
				firstErr = syncErr
			}
		}
	}

	return tiered, firstErr
}

func (e *Engine) releaseCompactingRef(sr *SegmentReader) {
	e.mu.Lock()
	delete(e.compacting, sr.Meta().ID)
	e.mu.Unlock()
	_ = sr.DecRef()
}

func (e *Engine) ensureManifestDurableLocked() error {
	if !e.manifestDirDirty.Load() {
		return nil
	}
	if err := syncManifestDir(e.dir); err != nil {
		return &manifestSyncError{err: err}
	}
	e.manifestDirDirty.Store(false)
	return nil
}

func (e *Engine) drainPendingColdDeletesLocked() ([]string, error) {
	e.mu.RLock()
	hasPending := len(e.pendingColdDeletes) > 0
	e.mu.RUnlock()
	if !hasPending {
		return nil, nil
	}
	if err := e.ensureManifestDurableLocked(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	pending := e.pendingColdDeletes
	e.pendingColdDeletes = nil
	if isManifestSyncError(e.flushErr) {
		e.flushErr = nil
	}
	e.mu.Unlock()
	return pending, nil
}

func (e *Engine) catalogActiveLocked() bool {
	return e.opts.ObjStore != nil && (e.opts.PublishCatalog || e.manifest.CatalogGeneration > 0 || e.manifest.NextCatalogGen > 0)
}

func (e *Engine) EnforceRetention(now time.Time) (int, error) {
	if e.readOnly {
		return 0, ErrArchiveReadOnly
	}
	if err := e.lockCatalog(e.stopCtx); err != nil {
		return 0, ErrEngineClosed
	}
	defer e.unlockCatalog()

	if e.opts.RetentionDuration <= 0 && e.opts.MaxDiskBytes <= 0 {
		e.manifestMu.Lock()
		e.mu.RLock()
		closed := e.closed
		e.mu.RUnlock()
		if closed {
			e.manifestMu.Unlock()
			return 0, ErrEngineClosed
		}
		catalogActive := e.catalogActiveLocked()
		activeGen := e.manifest.CatalogGeneration
		pending, err := e.drainPendingColdDeletesLocked()
		e.manifestMu.Unlock()
		if err != nil {
			e.retentionErrors.Add(1)
			e.recordError("manifest_sync", err)
			return 0, err
		}
		return 0, e.finalizeColdRetentionLocked(now, catalogActive, activeGen, pending, nil)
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
		catalogActive := e.catalogActiveLocked()
		activeGen := e.manifest.CatalogGeneration
		pending, err := e.drainPendingColdDeletesLocked()
		e.manifestMu.Unlock()
		if err != nil {
			e.retentionErrors.Add(1)
			e.recordError("manifest_sync", err)
			return 0, err
		}
		return 0, e.finalizeColdRetentionLocked(now, catalogActive, activeGen, pending, nil)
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
			if ms.ObjectKey != "" {
				candidate.PendingColdDeletes = append(candidate.PendingColdDeletes, ms.ObjectKey)
			}
			continue
		}
		keptMeta = append(keptMeta, ms)
	}
	candidate.Segments = keptMeta
	if len(dropCold) > 0 {
		candidate.CatalogDirty = true
	}

	syncErr := saveManifest(e.dir, candidate)
	if syncErr != nil && !isManifestSyncError(syncErr) {
		e.mu.Lock()
		for id := range dropLocal {
			delete(e.compacting, id)
		}
		e.mu.Unlock()
		e.manifestMu.Unlock()
		return 0, syncErr
	}
	e.manifestDirDirty.Store(syncErr != nil)

	e.manifest = candidate
	catalogActive := e.catalogActiveLocked()
	activeGen := e.manifest.CatalogGeneration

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

	var pending []string
	if syncErr == nil {
		pending = e.pendingColdDeletes
		e.pendingColdDeletes = nil
	}
	var droppedCold []*ColdSegmentReader
	nextCold := make([]*ColdSegmentReader, 0, len(e.coldSegments))
	for _, cr := range e.coldSegments {
		if _, dropped := dropCold[cr.manifestSeg.ID]; dropped {
			droppedCold = append(droppedCold, cr)
			continue
		}
		nextCold = append(nextCold, cr)
	}
	e.coldSegments = nextCold

	removedCount := len(dropLocal) + len(dropCold)
	e.expiredSegments.Add(uint64(removedCount))
	if len(dropCold) > 0 {
		e.coldStateSeq.Add(1)
	}
	if syncErr == nil && isManifestSyncError(e.flushErr) {
		e.flushErr = nil
	}
	e.mu.Unlock()
	e.manifestMu.Unlock()

	for _, sr := range dropLocal {
		if syncErr == nil {
			sr.MarkDeleteOnRelease()
		}
		_ = sr.Close()
	}
	if syncErr != nil {
		e.deferColdDeletes(droppedCold)
		e.retentionErrors.Add(1)
		e.recordError("manifest_sync", syncErr)
		return removedCount, syncErr
	}
	return removedCount, e.finalizeColdRetentionLocked(now, catalogActive, activeGen, pending, droppedCold)
}

func (e *Engine) deferColdDeletes(droppedCold []*ColdSegmentReader) {
	for _, cr := range droppedCold {
		key := cr.manifestSeg.ObjectKey
		if key == "" {
			cr.DecRef()
			continue
		}
		if cr.ReleaseForDelete(func() { e.queuePendingColdDelete(key) }) {
			e.queuePendingColdDelete(key)
		}
	}
}

func (e *Engine) finalizeColdRetentionLocked(now time.Time, catalogActive bool, activeGen uint64, pending []string, droppedCold []*ColdSegmentReader) error {
	ctx := e.stopCtx
	if ctx == nil {
		ctx = context.Background()
	}
	if catalogActive && (len(droppedCold) > 0 || len(pending) > 0) {
		cat, err := e.publishArchiveCatalogLocked(ctx, now)
		if err != nil {
			e.requeuePendingColdDeletes(pending)
			e.deferColdDeletes(droppedCold)
			return err
		}
		activeGen = cat.Generation
	}

	coldKeys := pending
	for _, cr := range droppedCold {
		key := cr.manifestSeg.ObjectKey
		if key == "" {
			cr.DecRef()
			continue
		}
		if cr.ReleaseForDelete(func() { e.enqueueAsyncColdDelete(key) }) {
			coldKeys = append(coldKeys, key)
		}
	}

	delErr := e.deleteColdObjects(coldKeys)
	if catalogActive {
		pruneErr := e.pruneArchiveCatalogVersionsLocked(ctx, now, activeGen)
		if delErr == nil && pruneErr != nil {
			return pruneErr
		}
	}
	return delErr
}

func (e *Engine) requeuePendingColdDeletes(keys []string) {
	if len(keys) == 0 {
		return
	}
	e.mu.Lock()
	e.pendingColdDeletes = normalizePendingColdDeletes(append(e.pendingColdDeletes, keys...))
	e.mu.Unlock()
}

func (e *Engine) enqueueAsyncColdDelete(key string) {
	if key == "" || e.opts.ObjStore == nil {
		return
	}
	select {
	case <-e.stopCh:
		e.queuePendingColdDelete(key)
	case e.coldDeleteCh <- key:
	default:
		e.queuePendingColdDelete(key)
	}
}

func (e *Engine) coldDeleteLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case key := <-e.coldDeleteCh:
			_ = e.deleteColdObjects([]string{key})
		}
	}
}

func (e *Engine) queuePendingColdDelete(key string) {
	if key == "" {
		return
	}
	e.mu.Lock()
	e.pendingColdDeletes = normalizePendingColdDeletes(append(e.pendingColdDeletes, key))
	e.mu.Unlock()
}

func (e *Engine) clearManifestPendingColdDeletes(deleted []string) {
	if len(deleted) == 0 {
		return
	}
	drop := make(map[string]struct{}, len(deleted))
	for _, k := range deleted {
		drop[k] = struct{}{}
	}

	e.manifestMu.Lock()
	defer e.manifestMu.Unlock()
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed || len(e.manifest.PendingColdDeletes) == 0 {
		return
	}

	candidate := e.manifest.clone()
	kept := candidate.PendingColdDeletes[:0]
	removed := false
	for _, k := range candidate.PendingColdDeletes {
		if _, ok := drop[k]; ok {
			removed = true
			continue
		}
		kept = append(kept, k)
	}
	if !removed {
		return
	}
	candidate.PendingColdDeletes = kept
	syncErr := saveManifest(e.dir, candidate)
	if syncErr != nil && !isManifestSyncError(syncErr) {
		e.retentionErrors.Add(1)
		e.recordError("retention", syncErr)
		e.mu.Lock()
		e.pendingColdDeletes = normalizePendingColdDeletes(append(e.pendingColdDeletes, deleted...))
		e.mu.Unlock()
		return
	}
	e.manifestDirDirty.Store(syncErr != nil)
	e.manifest = candidate
	if syncErr != nil {
		e.retentionErrors.Add(1)
		e.recordError("manifest_sync", syncErr)
	} else {
		e.mu.Lock()
		if isManifestSyncError(e.flushErr) {
			e.flushErr = nil
		}
		e.mu.Unlock()
	}
}

func (e *Engine) deleteColdObjects(keys []string) error {
	if e.opts.ObjStore == nil || len(keys) == 0 {
		return nil
	}
	ctx := e.stopCtx
	if ctx == nil {
		ctx = context.Background()
	}

	e.manifestMu.Lock()
	catalogActive := e.catalogActiveLocked()
	e.manifestMu.Unlock()

	var unlock func()
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()

	var referenced map[string]struct{}
	if catalogActive {
		var err error
		unlock, err = acquireTargetBuildLock(ctx, e.opts.ObjStore, e.storeID)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				e.retentionErrors.Add(1)
				e.recordError("retention", err)
			}
			e.requeuePendingColdDeletes(keys)
			return &coldDeleteError{err: err}
		}
		refSet, err := activeCatalogObjectKeys(ctx, e.opts.ObjStore, e.storeID)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				e.retentionErrors.Add(1)
				e.recordError("retention", err)
			}
			e.requeuePendingColdDeletes(keys)
			return &coldDeleteError{err: err}
		}
		referenced = refSet
	}

	var succeeded []string
	var keptReferenced []string
	var failed []string
	var firstErr error
	for _, key := range keys {
		if key == "" {
			continue
		}
		if _, inUse := referenced[key]; inUse {
			keptReferenced = append(keptReferenced, key)
			continue
		}
		if err := e.opts.ObjStore.Delete(ctx, key); err != nil {
			if !errors.Is(err, context.Canceled) {
				e.retentionErrors.Add(1)
				e.recordError("retention", err)
			}
			failed = append(failed, key)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		succeeded = append(succeeded, key)
	}
	if unlock != nil {
		// Release the store lock before clearManifestPendingColdDeletes takes manifestMu.
		unlock()
		unlock = nil
	}
	if len(succeeded) > 0 {
		e.clearManifestPendingColdDeletes(succeeded)
	}
	if len(keptReferenced) > 0 {
		e.requeuePendingColdDeletes(keptReferenced)
	}
	if len(failed) > 0 {
		e.requeuePendingColdDeletes(failed)
		return &coldDeleteError{err: firstErr}
	}
	return nil
}
