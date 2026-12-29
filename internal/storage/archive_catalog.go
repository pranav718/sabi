package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/objstore"
)

const (
	ArchiveSegmentFormat         = "sabicol/v1"
	ArchiveCatalogVersion        = 1
	ArchiveCatalogSummaryVersion = 2

	maxArchivePointerBytes = 1 << 20
	maxArchiveCatalogBytes = 64 << 20
)

var (
	maxCatalogUploadBytes int64 = maxArchiveCatalogBytes
	maxPointerUploadBytes int64 = maxArchivePointerBytes
)

var (
	ErrArchiveNotFound   = errors.New("storage: archive catalog not found")
	ErrArchiveCorrupt    = errors.New("storage: corrupt archive catalog")
	ErrArchiveExpired    = errors.New("storage: archive catalog expired")
	ErrArchiveStale      = errors.New("storage: archive catalog stale")
	ErrArchiveIncomplete = errors.New("storage: archive catalog incomplete")

	errObjStoreNotConfigured = errors.New("storage: object store not configured")
)

type ArchiveSegment struct {
	ID          uint64 `json:"id"`
	Level       int    `json:"level"`
	MinLSN      uint64 `json:"min_lsn"`
	MaxLSN      uint64 `json:"max_lsn"`
	MinTime     int64  `json:"min_time"`
	MaxTime     int64  `json:"max_time"`
	SpanCount   uint32 `json:"span_count"`
	LogCount    uint32 `json:"log_count"`
	MetricCount uint32 `json:"metric_count"`
	SizeBytes   int64  `json:"size_bytes"`
	FooterLen   uint32 `json:"footer_len,omitempty"`
	ObjectKey   string `json:"object_key"`
	Format      string `json:"format"`
}

func (s ArchiveSegment) manifestSegment() ManifestSegment {
	return ManifestSegment{
		ID:          s.ID,
		Level:       s.Level,
		MinLSN:      s.MinLSN,
		MaxLSN:      s.MaxLSN,
		MinTime:     s.MinTime,
		MaxTime:     s.MaxTime,
		SpanCount:   s.SpanCount,
		LogCount:    s.LogCount,
		MetricCount: s.MetricCount,
		SizeBytes:   s.SizeBytes,
		FooterLen:   s.FooterLen,
		Tier:        TierCold,
		ObjectKey:   s.ObjectKey,
	}
}

type ArchiveSummaryRef struct {
	SummaryKey       string `json:"summary_key"`
	SummaryCRC32     uint32 `json:"summary_crc32"`
	SourceCatalogKey string `json:"source_catalog_key,omitempty"`
	SourceGeneration uint64 `json:"source_generation,omitempty"`
	WindowStart      int64  `json:"window_start"`
	WindowEnd        int64  `json:"window_end"`
}

type ArchiveCatalog struct {
	Version       uint32             `json:"version"`
	StoreID       string             `json:"store_id,omitempty"`
	Generation    uint64             `json:"generation"`
	PublishedAt   int64              `json:"published_at"`
	ExpiresAt     int64              `json:"expires_at,omitempty"`
	SegmentFormat string             `json:"segment_format"`
	MinTime       int64              `json:"min_time"`
	MaxTime       int64              `json:"max_time"`
	Segments      []ArchiveSegment   `json:"segments"`
	Summary       *ArchiveSummaryRef `json:"summary,omitempty"`
}

type ArchivePointer struct {
	Version     uint32 `json:"version"`
	StoreID     string `json:"store_id,omitempty"`
	Generation  uint64 `json:"generation"`
	CatalogKey  string `json:"catalog_key"`
	PublishedAt int64  `json:"published_at"`
	ExpiresAt   int64  `json:"expires_at,omitempty"`
	CRC32       uint32 `json:"crc32"`
}

func ArchiveCatalogCurrentKey(storeID string) string {
	if storeID == "" {
		return "catalog/CURRENT"
	}
	return fmt.Sprintf("stores/%s/catalog/CURRENT", storeID)
}

func ArchiveCatalogVersionKey(storeID string, gen uint64) string {
	if storeID == "" {
		return fmt.Sprintf("catalog/versions/v-%020d.json", gen)
	}
	return fmt.Sprintf("stores/%s/catalog/versions/v-%020d.json", storeID, gen)
}

func ArchiveSummaryVersionKey(storeID string, gen uint64) string {
	if storeID == "" {
		return fmt.Sprintf("catalog/summaries/v-%020d.json", gen)
	}
	return fmt.Sprintf("stores/%s/catalog/summaries/v-%020d.json", storeID, gen)
}

func ArchiveCatalogPointerVersionKey(storeID string, gen uint64) string {
	if storeID == "" {
		return fmt.Sprintf("catalog/versions/v-%020d.ptr.json", gen)
	}
	return fmt.Sprintf("stores/%s/catalog/versions/v-%020d.ptr.json", storeID, gen)
}

func archiveCatalogVersionsPrefix(storeID string) string {
	if storeID == "" {
		return "catalog/versions/"
	}
	return fmt.Sprintf("stores/%s/catalog/versions/", storeID)
}

func parseArchiveCatalogVersionKey(prefix, key string) (uint64, bool) {
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	name := strings.TrimPrefix(key, prefix)
	if len(name) != 27 || !strings.HasPrefix(name, "v-") || !strings.HasSuffix(name, ".json") {
		return 0, false
	}
	digits := name[2 : len(name)-5]
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	gen, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, false
	}
	return gen, true
}

func (e *Engine) shouldPublishCatalog(tiered int, now time.Time) bool {
	if tiered > 0 || e.coldStateSeq.Load() != e.publishedColdSeq.Load() {
		return true
	}
	e.manifestMu.Lock()
	gen := e.manifest.CatalogGeneration
	nextGen := e.manifest.NextCatalogGen
	dirty := e.manifest.CatalogDirty
	var coldIDs []uint64
	if e.catalogReconcile.Load() {
		for _, ms := range e.manifest.Segments {
			if ms.Tier == TierCold && ms.ObjectKey != "" {
				coldIDs = append(coldIDs, ms.ID)
			}
		}
	}
	storeID := e.storeID
	e.manifestMu.Unlock()

	if gen == 0 || dirty || nextGen > gen+1 {
		return true
	}
	if e.catalogReconcile.Load() {
		cat, err := OpenArchiveCatalog(e.stopCtx, e.opts.ObjStore, storeID, now)
		if err != nil || len(cat.Segments) != len(coldIDs) {
			return true
		}
		if (e.opts.CatalogTTL == 0) != (cat.ExpiresAt == 0) {
			return true
		}
		if e.opts.CatalogTTL > 0 && cat.ExpiresAt > now.Add(e.opts.CatalogTTL).UnixNano() {
			return true
		}
		sort.Slice(coldIDs, func(i, j int) bool { return coldIDs[i] < coldIDs[j] })
		for i, seg := range cat.Segments {
			if seg.ID != coldIDs[i] {
				return true
			}
		}
		e.catalogExpiresAt.Store(cat.ExpiresAt)
		e.catalogReconcile.Store(false)
	}
	if e.opts.CatalogTTL > 0 {
		exp := e.catalogExpiresAt.Load()
		if exp == 0 || now.UnixNano() >= exp-int64(e.opts.CatalogTTL/2) {
			return true
		}
	}
	return false
}

func (e *Engine) withStopCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	pubCtx, cancel := context.WithCancel(ctx)
	if e.stopCtx == nil {
		return pubCtx, cancel
	}
	stop := context.AfterFunc(e.stopCtx, cancel)
	return pubCtx, func() {
		stop()
		cancel()
	}
}

func (e *Engine) isClosed() bool {
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	return closed
}

func (e *Engine) lockCatalog(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case e.catalogSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) unlockCatalog() {
	<-e.catalogSem
}

func (e *Engine) PublishArchiveCatalog(ctx context.Context) (*ArchiveCatalog, error) {
	if e.readOnly {
		return nil, ErrArchiveReadOnly
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pubCtx, cancel := e.withStopCancel(ctx)
	defer cancel()

	if err := e.lockCatalog(pubCtx); err != nil {
		if e.isClosed() && ctx.Err() == nil {
			return nil, ErrEngineClosed
		}
		return nil, err
	}
	defer e.unlockCatalog()
	return e.publishArchiveCatalogLocked(pubCtx, e.opts.Now())
}

// Drop optional hints if they would prevent publishing a previously valid
// catalog. Keep the returned catalog in sync with the bytes being uploaded.
func (cat *ArchiveCatalog) marshalForUpload(limit int64) ([]byte, error) {
	data, err := json.Marshal(cat)
	if err != nil || int64(len(data)) <= limit {
		return data, err
	}
	for i := range cat.Segments {
		cat.Segments[i].FooterLen = 0
	}
	data, err = json.Marshal(cat)
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: catalog exceeds %d byte limit", ErrArchiveCorrupt, limit)
	}
	return data, err
}

func (e *Engine) publishArchiveCatalogLocked(ctx context.Context, now time.Time) (*ArchiveCatalog, error) {
	if e.opts.ObjStore == nil {
		return nil, errObjStoreNotConfigured
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	e.manifestMu.Lock()
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		e.manifestMu.Unlock()
		return nil, ErrEngineClosed
	}

	candidate := e.manifest.clone()
	gen := candidate.NextCatalogGen
	if gen <= candidate.CatalogGeneration {
		gen = candidate.CatalogGeneration + 1
	}
	if gen == 0 {
		gen = 1
	}
	candidate.NextCatalogGen = gen + 1

	syncErr := saveManifest(e.dir, candidate)
	if syncErr != nil && !isManifestSyncError(syncErr) {
		e.manifestMu.Unlock()
		return nil, syncErr
	}
	e.manifestDirDirty.Store(syncErr != nil)
	e.manifest = candidate
	if syncErr != nil {
		e.manifestMu.Unlock()
		e.recordError("manifest_sync", syncErr)
		return nil, syncErr
	}
	e.mu.Lock()
	if isManifestSyncError(e.flushErr) {
		e.flushErr = nil
	}
	e.mu.Unlock()

	coldSeq := e.coldStateSeq.Load()
	storeID := e.storeID
	segs := make([]ArchiveSegment, 0)
	var minTime, maxTime int64
	hasTime := false
	for _, ms := range candidate.Segments {
		if ms.Tier != TierCold || ms.ObjectKey == "" {
			continue
		}
		segs = append(segs, ArchiveSegment{
			ID:          ms.ID,
			Level:       ms.Level,
			MinLSN:      ms.MinLSN,
			MaxLSN:      ms.MaxLSN,
			MinTime:     ms.MinTime,
			MaxTime:     ms.MaxTime,
			SpanCount:   ms.SpanCount,
			LogCount:    ms.LogCount,
			MetricCount: ms.MetricCount,
			SizeBytes:   ms.SizeBytes,
			FooterLen:   ms.FooterLen,
			ObjectKey:   ms.ObjectKey,
			Format:      ArchiveSegmentFormat,
		})
		if ms.MinTime != 0 || ms.MaxTime != 0 {
			if !hasTime || ms.MinTime < minTime {
				minTime = ms.MinTime
			}
			if !hasTime || ms.MaxTime > maxTime {
				maxTime = ms.MaxTime
			}
			hasTime = true
		}
	}
	e.manifestMu.Unlock()

	sort.Slice(segs, func(i, j int) bool {
		return segs[i].ID < segs[j].ID
	})

	publishedAt := now.UnixNano()
	var expiresAt int64
	if e.opts.CatalogTTL > 0 {
		expiresAt = now.Add(e.opts.CatalogTTL).UnixNano()
	}

	cat := &ArchiveCatalog{
		Version:       ArchiveCatalogVersion,
		StoreID:       storeID,
		Generation:    gen,
		PublishedAt:   publishedAt,
		ExpiresAt:     expiresAt,
		SegmentFormat: ArchiveSegmentFormat,
		MinTime:       minTime,
		MaxTime:       maxTime,
		Segments:      segs,
	}
	catBytes, err := cat.marshalForUpload(maxCatalogUploadBytes)
	if err != nil {
		return nil, err
	}
	if e.isClosed() {
		return nil, ErrEngineClosed
	}
	if err := func() error {
		unlock, err := acquireTargetBuildLock(ctx, e.opts.ObjStore, storeID)
		if err != nil {
			return err
		}
		defer unlock()

		if e.isClosed() {
			return ErrEngineClosed
		}
		storeNextGen, err := nextTargetGeneration(ctx, e.opts.ObjStore, storeID)
		if err != nil {
			return err
		}
		if storeNextGen > gen {
			gen = storeNextGen
			cat.Generation = gen
			catBytes, err = cat.marshalForUpload(maxCatalogUploadBytes)
			if err != nil {
				return err
			}
		}

		catKey := ArchiveCatalogVersionKey(storeID, gen)
		if _, statErr := e.opts.ObjStore.Stat(ctx, catKey); statErr == nil {
			return fmt.Errorf("%w: catalog version %s already exists", ErrArchiveCorrupt, catKey)
		} else if !errors.Is(statErr, objstore.ErrNotFound) {
			return statErr
		}
		ptrVerKey := ArchiveCatalogPointerVersionKey(storeID, gen)
		if _, statErr := e.opts.ObjStore.Stat(ctx, ptrVerKey); statErr == nil {
			return fmt.Errorf("%w: catalog pointer %s already exists", ErrArchiveCorrupt, ptrVerKey)
		} else if !errors.Is(statErr, objstore.ErrNotFound) {
			return statErr
		}
		if err := e.opts.ObjStore.Put(ctx, catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
			return err
		}

		ptr := ArchivePointer{
			Version:     ArchiveCatalogVersion,
			StoreID:     storeID,
			Generation:  gen,
			CatalogKey:  catKey,
			PublishedAt: publishedAt,
			ExpiresAt:   expiresAt,
			CRC32:       crc32.Checksum(catBytes, segCastagnoli),
		}
		ptrBytes, err := json.Marshal(ptr)
		if err != nil {
			return err
		}
		if int64(len(ptrBytes)) > maxPointerUploadBytes {
			return fmt.Errorf("%w: pointer exceeds %d byte limit", ErrArchiveCorrupt, maxPointerUploadBytes)
		}
		if e.isClosed() {
			return ErrEngineClosed
		}
		// Persist versioned pointer metadata alongside the catalog so rollback can verify historical CRC32 checksums.
		if err := e.opts.ObjStore.Put(ctx, ptrVerKey, bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
			return err
		}
		if e.isClosed() {
			return ErrEngineClosed
		}
		if err := preserveCurrentArchivePointer(ctx, e.opts.ObjStore, storeID, false); err != nil {
			return err
		}
		if e.isClosed() {
			return ErrEngineClosed
		}
		curKey := ArchiveCatalogCurrentKey(storeID)
		return e.opts.ObjStore.Put(ctx, curKey, bytes.NewReader(ptrBytes), int64(len(ptrBytes)))
	}(); err != nil {
		return nil, err
	}

	e.manifestMu.Lock()
	e.mu.RLock()
	closed = e.closed
	e.mu.RUnlock()
	if closed {
		e.manifestMu.Unlock()
		return nil, ErrEngineClosed
	}

	latest := e.manifest.clone()
	if gen > latest.CatalogGeneration {
		latest.CatalogGeneration = gen
	}
	if gen+1 > latest.NextCatalogGen {
		latest.NextCatalogGen = gen + 1
	}
	if e.coldStateSeq.Load() == coldSeq {
		latest.CatalogDirty = false
	}
	syncErr = saveManifest(e.dir, latest)
	if syncErr != nil && !isManifestSyncError(syncErr) {
		e.manifestMu.Unlock()
		return nil, syncErr
	}
	e.manifestDirDirty.Store(syncErr != nil)
	e.manifest = latest
	if syncErr == nil {
		e.mu.Lock()
		if isManifestSyncError(e.flushErr) {
			e.flushErr = nil
		}
		e.mu.Unlock()
	}
	e.manifestMu.Unlock()

	e.publishedColdSeq.Store(coldSeq)
	e.catalogExpiresAt.Store(expiresAt)
	e.catalogReconcile.Store(false)

	if syncErr != nil {
		e.recordError("manifest_sync", syncErr)
		return cat, syncErr
	}
	return cat, nil
}

func (e *Engine) pruneArchiveCatalogVersionsLocked(ctx context.Context, now time.Time, activeGen uint64) error {
	if e.opts.ObjStore == nil || activeGen == 0 {
		return nil
	}
	if e.opts.CatalogRetainVersions <= 0 && e.opts.CatalogTTL <= 0 {
		return nil
	}

	unlock, err := acquireTargetBuildLock(ctx, e.opts.ObjStore, e.storeID)
	if err != nil {
		return err
	}
	defer unlock()

	curPtr, err := readArchivePointer(ctx, e.opts.ObjStore, e.storeID)
	if err != nil {
		if errors.Is(err, ErrArchiveNotFound) {
			return nil
		}
		return err
	}

	prefix := archiveCatalogVersionsPrefix(e.storeID)
	objs, err := e.opts.ObjStore.List(ctx, prefix)
	if err != nil {
		return err
	}
	type versionObj struct {
		key string
		gen uint64
	}
	var superseded []versionObj
	for _, obj := range objs {
		gen, ok := parseArchiveCatalogVersionKey(prefix, obj.Key)
		if !ok || gen == curPtr.Generation || gen >= activeGen {
			continue
		}
		superseded = append(superseded, versionObj{key: obj.Key, gen: gen})
	}
	if len(superseded) == 0 {
		return nil
	}
	sort.Slice(superseded, func(i, j int) bool {
		return superseded[i].gen > superseded[j].gen
	})

	keepByCount := len(superseded)
	if e.opts.CatalogRetainVersions > 0 {
		keepByCount = min(e.opts.CatalogRetainVersions-1, len(superseded))
	}

	var firstErr error
	deleteSafeVersion := func(v versionObj) {
		latestPtr, ptrErr := readArchivePointer(ctx, e.opts.ObjStore, e.storeID)
		if ptrErr != nil {
			if firstErr == nil {
				firstErr = ptrErr
			}
			return
		}
		if v.gen == latestPtr.Generation || v.gen >= activeGen {
			return
		}
		// Pruning discovers generations by catalog key. Keep it until both
		// companion objects are gone so an interrupted prune can be retried.
		for _, key := range []string{
			ArchiveCatalogPointerVersionKey(e.storeID, v.gen),
			ArchiveSummaryVersionKey(e.storeID, v.gen),
			v.key,
		} {
			if err := e.opts.ObjStore.Delete(ctx, key); err != nil && !errors.Is(err, objstore.ErrNotFound) {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
		}
	}

	for _, v := range superseded[keepByCount:] {
		deleteSafeVersion(v)
	}
	if e.opts.CatalogTTL > 0 {
		nowNano := now.UnixNano()
		for _, v := range superseded[:keepByCount] {
			raw, err := readObjectBytes(ctx, e.opts.ObjStore, v.key, maxArchiveCatalogBytes)
			if err != nil {
				if errors.Is(err, objstore.ErrNotFound) {
					continue
				}
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			var cat ArchiveCatalog
			if err := json.Unmarshal(raw, &cat); err != nil {
				continue
			}
			if cat.ExpiresAt > 0 && nowNano >= cat.ExpiresAt {
				deleteSafeVersion(v)
			}
		}
	}
	return firstErr
}

func readObjectBytes(ctx context.Context, store objstore.Store, key string, maxBytes int64) ([]byte, error) {
	rc, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds max size", ErrArchiveCorrupt, key)
	}
	return data, nil
}

func readArchivePointer(ctx context.Context, store objstore.Store, storeID string) (*ArchivePointer, error) {
	curKey := ArchiveCatalogCurrentKey(storeID)
	raw, err := readObjectBytes(ctx, store, curKey, maxArchivePointerBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: missing %s", ErrArchiveNotFound, curKey)
		}
		return nil, err
	}
	var ptr ArchivePointer
	if err := json.Unmarshal(raw, &ptr); err != nil {
		return nil, fmt.Errorf("%w: invalid pointer json: %v", ErrArchiveCorrupt, err)
	}
	if ptr.Version != ArchiveCatalogVersion && ptr.Version != ArchiveCatalogSummaryVersion {
		return nil, fmt.Errorf("%w: unsupported pointer version %d", ErrArchiveCorrupt, ptr.Version)
	}
	if ptr.StoreID != storeID {
		return nil, fmt.Errorf("%w: pointer store_id %q != %q", ErrArchiveCorrupt, ptr.StoreID, storeID)
	}
	if ptr.Generation == 0 {
		return nil, fmt.Errorf("%w: invalid generation 0", ErrArchiveCorrupt)
	}
	wantKey := ArchiveCatalogVersionKey(storeID, ptr.Generation)
	if ptr.CatalogKey != wantKey {
		return nil, fmt.Errorf("%w: pointer catalog_key %q != %q", ErrArchiveCorrupt, ptr.CatalogKey, wantKey)
	}
	return &ptr, nil
}

func OpenArchiveCatalog(ctx context.Context, store objstore.Store, storeID string, now time.Time) (*ArchiveCatalog, error) {
	if store == nil {
		return nil, errObjStoreNotConfigured
	}
	if now.IsZero() {
		now = time.Now()
	}

	ptr, err := readArchivePointer(ctx, store, storeID)
	if err != nil {
		return nil, err
	}
	if ptr.ExpiresAt > 0 && now.UnixNano() >= ptr.ExpiresAt {
		return nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, ptr.Generation)
	}

	catBytes, err := readObjectBytes(ctx, store, ptr.CatalogKey, maxArchiveCatalogBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			curPtr, curErr := readArchivePointer(ctx, store, storeID)
			if curErr != nil {
				if errors.Is(curErr, ErrArchiveNotFound) {
					return nil, fmt.Errorf("%w: catalog pointer removed during read", ErrArchiveStale)
				}
				return nil, curErr
			}
			if curPtr.Generation != ptr.Generation || curPtr.CatalogKey != ptr.CatalogKey {
				return nil, fmt.Errorf("%w: catalog moved from generation %d to %d", ErrArchiveStale, ptr.Generation, curPtr.Generation)
			}
			if curPtr.ExpiresAt > 0 && now.UnixNano() >= curPtr.ExpiresAt {
				return nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, curPtr.Generation)
			}
			return nil, fmt.Errorf("%w: catalog object %s missing", ErrArchiveIncomplete, ptr.CatalogKey)
		}
		return nil, err
	}

	if crc32.Checksum(catBytes, segCastagnoli) != ptr.CRC32 {
		return nil, fmt.Errorf("%w: catalog checksum mismatch", ErrArchiveCorrupt)
	}

	var cat ArchiveCatalog
	if err := json.Unmarshal(catBytes, &cat); err != nil {
		return nil, fmt.Errorf("%w: invalid catalog json: %v", ErrArchiveCorrupt, err)
	}
	if err := validateArchiveCatalog(&cat, storeID, ptr.Generation); err != nil {
		return nil, err
	}
	if cat.Version != ptr.Version {
		return nil, fmt.Errorf("%w: catalog version %d != pointer version %d", ErrArchiveCorrupt, cat.Version, ptr.Version)
	}
	if cat.PublishedAt != ptr.PublishedAt || cat.ExpiresAt != ptr.ExpiresAt {
		return nil, fmt.Errorf("%w: catalog timestamps mismatch pointer", ErrArchiveCorrupt)
	}
	if cat.ExpiresAt > 0 && now.UnixNano() >= cat.ExpiresAt {
		return nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, cat.Generation)
	}
	return &cat, nil
}

func validateArchiveCatalog(cat *ArchiveCatalog, storeID string, gen uint64) error {
	wantVersion := uint32(ArchiveCatalogVersion)
	if cat.Summary != nil {
		wantVersion = ArchiveCatalogSummaryVersion
	}
	if cat.Version != wantVersion {
		return fmt.Errorf("%w: unsupported catalog version %d", ErrArchiveCorrupt, cat.Version)
	}
	if cat.StoreID != storeID {
		return fmt.Errorf("%w: catalog store_id %q != %q", ErrArchiveCorrupt, cat.StoreID, storeID)
	}
	if cat.Generation != gen {
		return fmt.Errorf("%w: catalog generation %d != expected generation %d", ErrArchiveCorrupt, cat.Generation, gen)
	}
	if cat.SegmentFormat != ArchiveSegmentFormat {
		return fmt.Errorf("%w: unsupported segment format %q", ErrArchiveCorrupt, cat.SegmentFormat)
	}
	for i, seg := range cat.Segments {
		if seg.ObjectKey == "" {
			return fmt.Errorf("%w: segment %d missing object_key", ErrArchiveCorrupt, seg.ID)
		}
		if seg.Format != ArchiveSegmentFormat {
			return fmt.Errorf("%w: segment %d unsupported format %q", ErrArchiveCorrupt, seg.ID, seg.Format)
		}
		if i > 0 && seg.ID <= cat.Segments[i-1].ID {
			return fmt.Errorf("%w: segments not strictly sorted by id", ErrArchiveCorrupt)
		}
	}
	if cat.Summary != nil {
		wantSummaryKey := ArchiveSummaryVersionKey(storeID, gen)
		if cat.Summary.SummaryKey != wantSummaryKey {
			return fmt.Errorf("%w: catalog summary_key %q != %q", ErrArchiveCorrupt, cat.Summary.SummaryKey, wantSummaryKey)
		}
		if cat.Summary.WindowStart > cat.Summary.WindowEnd {
			return fmt.Errorf("%w: invalid summary window [%d, %d]", ErrArchiveCorrupt, cat.Summary.WindowStart, cat.Summary.WindowEnd)
		}
	}
	return nil
}

func OpenColdSegmentReader(store objstore.Store, cat *ArchiveCatalog, seg ArchiveSegment, now func() time.Time) *ColdSegmentReader {
	if now == nil {
		now = time.Now
	}
	wrapped := &archiveCatalogStore{
		store: store,
		cat:   cat,
		now:   now,
	}
	return NewColdSegmentReader(wrapped, seg.manifestSegment())
}

type storeAccessChecker interface {
	checkAccess() error
}

type archiveCatalogStore struct {
	store objstore.Store
	cat   *ArchiveCatalog
	now   func() time.Time
}

func (s *archiveCatalogStore) checkAccess() error {
	return s.checkExpired()
}

func (s *archiveCatalogStore) checkExpired() error {
	if s.cat != nil && s.cat.ExpiresAt > 0 && s.now().UnixNano() >= s.cat.ExpiresAt {
		return fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, s.cat.Generation)
	}
	return nil
}

func (s *archiveCatalogStore) classifyNotFound(ctx context.Context, key string) error {
	if err := s.checkExpired(); err != nil {
		return err
	}
	if s.cat == nil {
		return fmt.Errorf("%w: segment object %s missing", ErrArchiveIncomplete, key)
	}
	curPtr, err := readArchivePointer(ctx, s.store, s.cat.StoreID)
	if err != nil {
		if errors.Is(err, ErrArchiveNotFound) {
			return fmt.Errorf("%w: catalog pointer removed while reading %s", ErrArchiveStale, key)
		}
		return err
	}
	if curPtr.Generation != s.cat.Generation {
		return fmt.Errorf("%w: catalog moved from generation %d to %d while reading %s", ErrArchiveStale, s.cat.Generation, curPtr.Generation, key)
	}
	if curPtr.ExpiresAt > 0 && s.now().UnixNano() >= curPtr.ExpiresAt {
		return fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, curPtr.Generation)
	}
	return fmt.Errorf("%w: segment object %s missing from generation %d", ErrArchiveIncomplete, key, s.cat.Generation)
}

func (s *archiveCatalogStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.store.Put(ctx, key, r, size)
}

func (s *archiveCatalogStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := s.checkExpired(); err != nil {
		return nil, err
	}
	rc, err := s.store.Get(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return nil, s.classifyNotFound(ctx, key)
	}
	return rc, err
}

func (s *archiveCatalogStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := s.checkExpired(); err != nil {
		return nil, err
	}
	b, err := s.store.GetRange(ctx, key, offset, length)
	if errors.Is(err, objstore.ErrNotFound) {
		return nil, s.classifyNotFound(ctx, key)
	}
	return b, err
}

func (s *archiveCatalogStore) Delete(ctx context.Context, key string) error {
	return s.store.Delete(ctx, key)
}

func (s *archiveCatalogStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	return s.store.List(ctx, prefix)
}

func (s *archiveCatalogStore) Stat(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	if err := s.checkExpired(); err != nil {
		return objstore.ObjectInfo{}, err
	}
	info, err := s.store.Stat(ctx, key)
	if errors.Is(err, objstore.ErrNotFound) {
		return objstore.ObjectInfo{}, s.classifyNotFound(ctx, key)
	}
	return info, err
}
