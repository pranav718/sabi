package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

type catalogHookStore struct {
	objstore.Store
	onPut    func(ctx context.Context, key string, data []byte) error
	onGet    func(ctx context.Context, key string) (io.ReadCloser, error, bool)
	onDelete func(ctx context.Context, key string) error
}

func (h *catalogHookStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if h.onPut == nil {
		return h.Store.Put(ctx, key, r, size)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if err := h.onPut(ctx, key, data); err != nil {
		return err
	}
	return h.Store.Put(ctx, key, bytes.NewReader(data), int64(len(data)))
}

func (h *catalogHookStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if h.onGet != nil {
		if rc, err, handled := h.onGet(ctx, key); handled {
			return rc, err
		}
	}
	return h.Store.Get(ctx, key)
}

func (h *catalogHookStore) Delete(ctx context.Context, key string) error {
	if h.onDelete != nil {
		if err := h.onDelete(ctx, key); err != nil {
			return err
		}
	}
	return h.Store.Delete(ctx, key)
}

func TestArchiveCatalogPublishVerifyAndRead(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               2 * time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	oldSpan := makeTimedSpan(1, now.Add(-6*time.Hour), "checkout")
	oldLog := makeTimedLog(1, now.Add(-6*time.Hour), "checkout")
	oldMetric := makeTimedMetric(1, now.Add(-6*time.Hour), "checkout")
	if err := eng.WriteSpans(t.Context(), []model.Span{oldSpan}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(t.Context(), []model.LogRecord{oldLog}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteMetrics(t.Context(), []model.MetricPoint{oldMetric}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	// Second segment stays local (newer than ColdTierAfter).
	newSpan := makeTimedSpan(2, now.Add(-10*time.Minute), "api")
	if err := eng.WriteSpans(t.Context(), []model.Span{newSpan}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	tiered, err := eng.TierColdSegments(t.Context(), now)
	if err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}

	// Plant a stray uncommitted object under segments/ to verify catalog never lists ObjStore.
	strayKey := coldObjectKey(eng.StoreID(), 999999)
	if err := store.Put(t.Context(), strayKey, bytes.NewReader([]byte("stray")), 5); err != nil {
		t.Fatal(err)
	}

	pub, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil {
		t.Fatalf("PublishArchiveCatalog: %v", err)
	}
	if pub.Version != ArchiveCatalogVersion || pub.Generation != 1 || pub.StoreID != eng.StoreID() {
		t.Fatalf("unexpected published catalog header: %+v", pub)
	}
	if pub.SegmentFormat != ArchiveSegmentFormat {
		t.Fatalf("SegmentFormat = %q, want %q", pub.SegmentFormat, ArchiveSegmentFormat)
	}
	if len(pub.Segments) != 1 {
		t.Fatalf("expected 1 committed cold segment, got %d: %+v", len(pub.Segments), pub.Segments)
	}
	if pub.Segments[0].ObjectKey == strayKey {
		t.Fatal("stray uncommitted object appeared in published catalog")
	}
	if pub.Segments[0].Format != ArchiveSegmentFormat {
		t.Fatalf("segment Format = %q, want %q", pub.Segments[0].Format, ArchiveSegmentFormat)
	}

	// Verify exact object keys.
	if _, err := store.Stat(t.Context(), ArchiveCatalogCurrentKey(eng.StoreID())); err != nil {
		t.Fatalf("missing CURRENT: %v", err)
	}
	if _, err := store.Stat(t.Context(), ArchiveCatalogVersionKey(eng.StoreID(), 1)); err != nil {
		t.Fatalf("missing version 1: %v", err)
	}

	// Open and verify catalog via read-side API.
	cat, err := OpenArchiveCatalog(t.Context(), store, eng.StoreID(), now)
	if err != nil {
		t.Fatalf("OpenArchiveCatalog: %v", err)
	}
	if !reflect.DeepEqual(cat, pub) {
		t.Fatalf("opened catalog mismatch:\ngot:  %+v\nwant: %+v", cat, pub)
	}

	// Read back spans, logs, and metrics using OpenColdSegmentReader.
	cr := OpenColdSegmentReader(store, cat, cat.Segments[0], func() time.Time { return now })
	gotSpans, err := cr.ReadSpans(t.Context())
	if err != nil || len(gotSpans) != 1 || gotSpans[0].SpanID != oldSpan.SpanID {
		t.Fatalf("ReadSpans: got=%+v err=%v", gotSpans, err)
	}
	gotLogs, err := cr.ReadLogs(t.Context())
	if err != nil || len(gotLogs) != 1 || gotLogs[0].Body != oldLog.Body {
		t.Fatalf("ReadLogs: got=%+v err=%v", gotLogs, err)
	}
	gotMetrics, err := cr.ReadMetrics(t.Context())
	if err != nil || len(gotMetrics) != 1 || gotMetrics[0].Name != oldMetric.Name {
		t.Fatalf("ReadMetrics: got=%+v err=%v", gotMetrics, err)
	}

	// Verify MANIFEST persisted CatalogGeneration and NextCatalogGen.
	m, ok, err := loadManifest(dir)
	if err != nil || !ok {
		t.Fatalf("loadManifest: ok=%v err=%v", ok, err)
	}
	if m.CatalogGeneration != 1 || m.NextCatalogGen != 2 {
		t.Fatalf("manifest catalog gens = (gen=%d, next=%d), want (1, 2)", m.CatalogGeneration, m.NextCatalogGen)
	}
}

func TestArchiveCatalogMonotonicGenerationOnFailedUpload(t *testing.T) {
	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var failPattern atomic.Value
	failPattern.Store("")
	store := &catalogHookStore{
		Store: localObj,
		onPut: func(ctx context.Context, key string, data []byte) error {
			pat := failPattern.Load().(string)
			if pat != "" && strings.Contains(key, pat) {
				return errors.New("injected put failure")
			}
			return nil
		},
	}

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()

	// Fail upload of v-1.json: CURRENT must not exist and gen 1 must not be reused.
	failPattern.Store("/versions/")
	if _, err := eng.PublishArchiveCatalog(t.Context()); err == nil {
		t.Fatal("expected error when version upload fails")
	}
	if _, err := OpenArchiveCatalog(t.Context(), localObj, storeID, now); !errors.Is(err, ErrArchiveNotFound) {
		t.Fatalf("OpenArchiveCatalog err = %v, want ErrArchiveNotFound", err)
	}

	// Succeed next publish -> must allocate gen 2.
	failPattern.Store("")
	cat2, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil || cat2.Generation != 2 {
		t.Fatalf("second publish: cat=%+v err=%v, want gen=2", cat2, err)
	}

	// Fail upload of CURRENT on gen 3 -> CURRENT must remain at gen 2, next publish must be gen 4.
	failPattern.Store("/CURRENT")
	if _, err := eng.PublishArchiveCatalog(t.Context()); err == nil {
		t.Fatal("expected error when CURRENT upload fails")
	}
	opened, err := OpenArchiveCatalog(t.Context(), localObj, storeID, now)
	if err != nil || opened.Generation != 2 {
		t.Fatalf("after failed CURRENT put: opened=%+v err=%v, want gen=2", opened, err)
	}

	// Restart engine to ensure NextCatalogGen survived crash/restart.
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	failPattern.Store("")
	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	cat4, err := eng2.PublishArchiveCatalog(t.Context())
	if err != nil || cat4.Generation != 4 {
		t.Fatalf("post-restart publish: cat=%+v err=%v, want gen=4", cat4, err)
	}
}

func TestArchiveCatalogPublishPreservesConcurrentManifestChanges(t *testing.T) {
	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	inCurrentPut := make(chan struct{})
	releaseCurrentPut := make(chan struct{})
	var blockOnce atomic.Bool
	store := &catalogHookStore{
		Store: localObj,
		onPut: func(ctx context.Context, key string, data []byte) error {
			if strings.HasSuffix(key, "/CURRENT") && blockOnce.CompareAndSwap(false, true) {
				close(inCurrentPut)
				<-releaseCurrentPut
			}
			return nil
		},
	}

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-6*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments 1: tiered=%d err=%v", tiered, err)
	}

	// Prepare a second old segment on disk, not yet tiered.
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(2, now.Add(-5*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	pubDone := make(chan error, 1)
	go func() {
		_, err := eng.PublishArchiveCatalog(context.Background())
		pubDone <- err
	}()

	<-inCurrentPut
	// Concurrently tier segment 2 and flush segment 3 while CURRENT put is blocked.
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		close(releaseCurrentPut)
		t.Fatalf("concurrent TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(3, now, "svc")}); err != nil {
		close(releaseCurrentPut)
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		close(releaseCurrentPut)
		t.Fatal(err)
	}
	close(releaseCurrentPut)

	if err := <-pubDone; err != nil {
		t.Fatalf("PublishArchiveCatalog: %v", err)
	}

	m, ok, err := loadManifest(dir)
	if err != nil || !ok {
		t.Fatalf("loadManifest: ok=%v err=%v", ok, err)
	}
	if m.CatalogGeneration != 1 || len(m.Segments) != 3 {
		t.Fatalf("manifest lost concurrent updates: gen=%d segs=%d", m.CatalogGeneration, len(m.Segments))
	}
	coldCount := 0
	for _, s := range m.Segments {
		if s.Tier == TierCold {
			coldCount++
		}
	}
	if coldCount != 2 {
		t.Fatalf("expected 2 cold segments preserved in manifest, got %d", coldCount)
	}
}

func TestRetentionPublishesCatalogBeforeColdDeleteAndRetriesOnFailure(t *testing.T) {
	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var ops []string
	var failCatalogPut atomic.Bool
	store := &catalogHookStore{
		Store: localObj,
		onPut: func(ctx context.Context, key string, data []byte) error {
			if strings.Contains(key, "/catalog/") {
				if failCatalogPut.Load() {
					return errors.New("catalog upload failed")
				}
				mu.Lock()
				ops = append(ops, "put:"+key)
				mu.Unlock()
			}
			return nil
		},
		onDelete: func(ctx context.Context, key string) error {
			mu.Lock()
			ops = append(ops, "del:"+key)
			mu.Unlock()
			return nil
		},
	}

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write two old segments: seg1 (-48h, will expire at now), seg2 (-6h, will stay).
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-48*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(2, now.Add(-6*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 2 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	cat1, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil || len(cat1.Segments) != 2 {
		t.Fatalf("PublishArchiveCatalog: cat=%+v err=%v", cat1, err)
	}
	seg1Key := cat1.Segments[0].ObjectKey
	seg2Key := cat1.Segments[1].ObjectKey
	storeID := eng.StoreID()

	// Inject catalog failure during EnforceRetention: seg1 must NOT be deleted!
	failCatalogPut.Store(true)
	removed, err := eng.EnforceRetention(now)
	if removed != 1 || err == nil {
		t.Fatalf("EnforceRetention with failed catalog publish: removed=%d err=%v", removed, err)
	}
	if _, statErr := localObj.Stat(t.Context(), seg1Key); statErr != nil {
		t.Fatalf("cold object %s was deleted despite failed catalog publish: %v", seg1Key, statErr)
	}
	// External reader holding cat1 can still read seg1 safely.
	cr1 := OpenColdSegmentReader(localObj, cat1, cat1.Segments[0], func() time.Time { return now })
	if spans, err := cr1.ReadSpans(t.Context()); err != nil || len(spans) != 1 {
		t.Fatalf("reader using cat1 failed while seg1 preserved: len=%d err=%v", len(spans), err)
	}

	// Close and reopen engine to verify retry after restart also publishes catalog before delete.
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	failCatalogPut.Store(false)
	mu.Lock()
	ops = nil
	mu.Unlock()

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	if _, err := eng2.EnforceRetention(now); err != nil {
		t.Fatalf("retry EnforceRetention: %v", err)
	}

	// Verify catalog CURRENT was uploaded BEFORE seg1 was deleted.
	mu.Lock()
	recorded := append([]string(nil), ops...)
	mu.Unlock()
	putCurIdx, delSegIdx := -1, -1
	for i, op := range recorded {
		if op == "put:"+ArchiveCatalogCurrentKey(storeID) {
			putCurIdx = i
		}
		if op == "del:"+seg1Key {
			delSegIdx = i
		}
	}
	if putCurIdx < 0 || delSegIdx < 0 || putCurIdx > delSegIdx {
		t.Fatalf("expected CURRENT put before cold segment delete, ops=%v", recorded)
	}

	// Verify seg1 deleted, seg2 intact, new catalog has only seg2, and PendingColdDeletes cleared.
	if _, err := localObj.Stat(t.Context(), seg1Key); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected seg1 deleted, got %v", err)
	}
	if _, err := localObj.Stat(t.Context(), seg2Key); err != nil {
		t.Fatalf("expected seg2 intact, got %v", err)
	}
	catNow, err := OpenArchiveCatalog(t.Context(), localObj, storeID, now)
	if err != nil || len(catNow.Segments) != 1 || catNow.Segments[0].ObjectKey != seg2Key {
		t.Fatalf("unexpected catalog after retention: cat=%+v err=%v", catNow, err)
	}
	m, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m.PendingColdDeletes) != 0 {
		t.Fatalf("expected PendingColdDeletes cleared, ok=%v err=%v pending=%v", ok, err, m.PendingColdDeletes)
	}
}

func TestArchiveCatalogVersionPruningAndTTL(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	curNow := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    store,
		CatalogTTL:                  time.Hour,
		CatalogRetainVersions:       2,
		Now:                         func() time.Time { return curNow },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	for i := 0; i < 4; i++ {
		if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
			t.Fatalf("publish %d: %v", i+1, err)
		}
		curNow = curNow.Add(5 * time.Minute)
	}

	// Retain latest 2 including active (gen 3 and gen 4); gen 1 and gen 2 pruned.
	if _, err := eng.EnforceRetention(curNow); err != nil {
		t.Fatalf("EnforceRetention retain count: %v", err)
	}
	objs, err := store.List(t.Context(), archiveCatalogVersionsPrefix(eng.StoreID()))
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 4 ||
		objs[0].Key != ArchiveCatalogVersionKey(eng.StoreID(), 3) ||
		objs[1].Key != ArchiveCatalogPointerVersionKey(eng.StoreID(), 3) ||
		objs[2].Key != ArchiveCatalogVersionKey(eng.StoreID(), 4) ||
		objs[3].Key != ArchiveCatalogPointerVersionKey(eng.StoreID(), 4) {
		t.Fatalf("unexpected retained versions: %+v", objs)
	}

	// Advance past gen 3 and gen 4 TTL without publishing a new gen:
	// superseded gen 3 is expired and deleted, while active CURRENT gen 4 MUST NOT be deleted.
	curNow = curNow.Add(2 * time.Hour)
	if _, err := eng.EnforceRetention(curNow); err != nil {
		t.Fatalf("EnforceRetention ttl: %v", err)
	}
	objs, err = store.List(t.Context(), archiveCatalogVersionsPrefix(eng.StoreID()))
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 2 ||
		objs[0].Key != ArchiveCatalogVersionKey(eng.StoreID(), 4) ||
		objs[1].Key != ArchiveCatalogPointerVersionKey(eng.StoreID(), 4) {
		t.Fatalf("expected only active gen 4 to remain, got: %+v", objs)
	}
}

func TestArchiveCatalogPruneRetriesInterruptedGeneration(t *testing.T) {
	ctx := t.Context()
	local, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &catalogHookStore{Store: local}
	e, err := Open(t.TempDir(), Options{
		ObjStore: store, CatalogRetainVersions: 1, DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for range 2 {
		if _, err := e.PublishArchiveCatalog(ctx); err != nil {
			t.Fatal(err)
		}
	}
	id := e.StoreID()
	pointer := ArchiveCatalogPointerVersionKey(id, 1)
	summary := ArchiveSummaryVersionKey(id, 1)
	catalog := ArchiveCatalogVersionKey(id, 1)
	if err := store.Put(ctx, summary, strings.NewReader("{}"), 2); err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("interrupted summary delete")
	store.onDelete = func(_ context.Context, key string) error {
		if key == summary {
			return interrupted
		}
		return nil
	}
	if _, err := e.EnforceRetention(time.Now()); !errors.Is(err, interrupted) {
		t.Fatalf("first prune: %v", err)
	}
	if _, err := store.Stat(ctx, pointer); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("version pointer should already be gone: %v", err)
	}
	for _, key := range []string{summary, catalog} {
		if _, err := store.Stat(ctx, key); err != nil {
			t.Fatalf("missing %s before retry: %v", key, err)
		}
	}
	store.onDelete = nil
	if _, err := e.EnforceRetention(time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{pointer, summary, catalog} {
		if _, err := store.Stat(ctx, key); !errors.Is(err, objstore.ErrNotFound) {
			t.Errorf("expected %s gone after retry: %v", key, err)
		}
	}
}

func TestArchiveCatalogDisabledLeavesObjStoreUntouched(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-6*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	objs, err := store.List(t.Context(), "stores/")
	if err != nil || len(objs) != 1 {
		t.Fatalf("expected only 1 segment object when PublishCatalog is false, got %+v err=%v", objs, err)
	}
	if removed, err := eng.EnforceRetention(now.Add(48 * time.Hour)); err != nil || removed != 1 {
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}
	objs, err = store.List(t.Context(), "stores/")
	if err != nil || len(objs) != 0 {
		t.Fatalf("expected 0 objects after retention when PublishCatalog is false, got %+v err=%v", objs, err)
	}
}

func TestMaintenanceLoopPublishesCatalogWhenEnabled(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:            wal.SyncAlways,
		FlushBytes:          1 << 20,
		FlushInterval:       time.Hour,
		MaintenanceInterval: 10 * time.Millisecond,
		ColdTierAfter:       time.Hour,
		ObjStore:            store,
		PublishCatalog:      true,
		Now:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-6*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		cat, err := OpenArchiveCatalog(t.Context(), store, eng.StoreID(), now)
		if err == nil && len(cat.Segments) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for maintenanceLoop to publish catalog: last err=%v cat=%+v", err, cat)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestOpenArchiveCatalogVerificationErrors(t *testing.T) {
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	writeCat := func(t *testing.T, storeID string, cat ArchiveCatalog, ptrOverride func(*ArchivePointer)) ([]byte, ArchivePointer) {
		t.Helper()
		catBytes, err := json.Marshal(cat)
		if err != nil {
			t.Fatal(err)
		}
		catKey := ArchiveCatalogVersionKey(storeID, cat.Generation)
		if err := store.Put(t.Context(), catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
			t.Fatal(err)
		}
		ptr := ArchivePointer{
			Version:     ArchiveCatalogVersion,
			StoreID:     storeID,
			Generation:  cat.Generation,
			CatalogKey:  catKey,
			PublishedAt: cat.PublishedAt,
			ExpiresAt:   cat.ExpiresAt,
			CRC32:       crc32.Checksum(catBytes, segCastagnoli),
		}
		if ptrOverride != nil {
			ptrOverride(&ptr)
		}
		ptrBytes, err := json.Marshal(ptr)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), ArchiveCatalogCurrentKey(storeID), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
			t.Fatal(err)
		}
		return catBytes, ptr
	}

	// Missing CURRENT -> ErrArchiveNotFound.
	if _, err := OpenArchiveCatalog(t.Context(), store, "missing", now); !errors.Is(err, ErrArchiveNotFound) {
		t.Fatalf("missing CURRENT err = %v, want ErrArchiveNotFound", err)
	}

	// Empty storeID key layout works.
	baseCat := ArchiveCatalog{
		Version:       ArchiveCatalogVersion,
		StoreID:       "",
		Generation:    1,
		PublishedAt:   now.UnixNano(),
		SegmentFormat: ArchiveSegmentFormat,
		Segments:      []ArchiveSegment{},
	}
	writeCat(t, "", baseCat, nil)
	if cat, err := OpenArchiveCatalog(t.Context(), store, "", now); err != nil || cat.Generation != 1 {
		t.Fatalf("empty storeID open: cat=%+v err=%v", cat, err)
	}

	// Expired pointer -> ErrArchiveExpired.
	expCat := baseCat
	expCat.StoreID = "exp"
	expCat.ExpiresAt = now.Add(-time.Second).UnixNano()
	writeCat(t, "exp", expCat, nil)
	if _, err := OpenArchiveCatalog(t.Context(), store, "exp", now); !errors.Is(err, ErrArchiveExpired) {
		t.Fatalf("expired err = %v, want ErrArchiveExpired", err)
	}

	// CRC mismatch -> ErrArchiveCorrupt.
	crcCat := baseCat
	crcCat.StoreID = "badcrc"
	writeCat(t, "badcrc", crcCat, func(p *ArchivePointer) { p.CRC32 ^= 1 })
	if _, err := OpenArchiveCatalog(t.Context(), store, "badcrc", now); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("bad crc err = %v, want ErrArchiveCorrupt", err)
	}

	// Bad SegmentFormat -> ErrArchiveCorrupt.
	fmtCat := baseCat
	fmtCat.StoreID = "badfmt"
	fmtCat.SegmentFormat = "other/v9"
	writeCat(t, "badfmt", fmtCat, nil)
	if _, err := OpenArchiveCatalog(t.Context(), store, "badfmt", now); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("bad format err = %v, want ErrArchiveCorrupt", err)
	}

	// Missing catalog version while CURRENT still points to gen 1 -> ErrArchiveIncomplete.
	incCat := baseCat
	incCat.StoreID = "incomplete"
	writeCat(t, "incomplete", incCat, nil)
	if err := store.Delete(t.Context(), ArchiveCatalogVersionKey("incomplete", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenArchiveCatalog(t.Context(), store, "incomplete", now); !errors.Is(err, ErrArchiveIncomplete) {
		t.Fatalf("incomplete err = %v, want ErrArchiveIncomplete", err)
	}

	// Missing catalog version because CURRENT advanced during read -> ErrArchiveStale.
	staleCat := baseCat
	staleCat.StoreID = "stale"
	writeCat(t, "stale", staleCat, nil)
	v1Key := ArchiveCatalogVersionKey("stale", 1)
	racingStore := &catalogHookStore{
		Store: store,
		onGet: func(ctx context.Context, key string) (io.ReadCloser, error, bool) {
			if key == v1Key {
				// Simulate concurrent publication of gen 2 + pruning of gen 1.
				cat2 := staleCat
				cat2.Generation = 2
				writeCat(t, "stale", cat2, nil)
				_ = store.Delete(ctx, v1Key)
				return nil, objstore.ErrNotFound, true
			}
			return nil, nil, false
		},
	}
	if _, err := OpenArchiveCatalog(t.Context(), racingStore, "stale", now); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("stale during open err = %v, want ErrArchiveStale", err)
	}
}

func TestOpenColdSegmentReaderClassifiesNotFoundAndExpiry(t *testing.T) {
	dir := t.TempDir()
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		CatalogTTL:                  time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-6*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(2, now.Add(-5*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 2 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	cat1, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil || len(cat1.Segments) != 2 {
		t.Fatalf("PublishArchiveCatalog: cat=%+v err=%v", cat1, err)
	}

	// 1. Expired catalog -> ErrArchiveExpired (including cached SpanIndex / trace miss fast paths).
	readerNow := now
	crExp := OpenColdSegmentReader(store, cat1, cat1.Segments[0], func() time.Time { return readerNow })
	if _, err := crExp.SpanIndex(t.Context()); err != nil {
		t.Fatalf("warm SpanIndex: %v", err)
	}
	readerNow = now.Add(2 * time.Hour)
	if _, err := crExp.SpanIndex(t.Context()); !errors.Is(err, ErrArchiveExpired) {
		t.Fatalf("expired cached SpanIndex err = %v, want ErrArchiveExpired", err)
	}
	if _, err := crExp.FindSpansByTraceID(t.Context(), model.TraceID{0xfe}); !errors.Is(err, ErrArchiveExpired) {
		t.Fatalf("expired FindSpansByTraceID err = %v, want ErrArchiveExpired", err)
	}
	if _, err := crExp.ReadSpans(t.Context()); !errors.Is(err, ErrArchiveExpired) {
		t.Fatalf("expired reader err = %v, want ErrArchiveExpired", err)
	}

	// 2. Out-of-band segment deletion while CURRENT is still gen 1 -> ErrArchiveIncomplete.
	if err := store.Delete(t.Context(), cat1.Segments[1].ObjectKey); err != nil {
		t.Fatal(err)
	}
	crInc := OpenColdSegmentReader(store, cat1, cat1.Segments[1], func() time.Time { return now })
	if _, err := crInc.ReadSpans(t.Context()); !errors.Is(err, ErrArchiveIncomplete) {
		t.Fatalf("incomplete segment reader err = %v, want ErrArchiveIncomplete", err)
	}

	// 3. Retention advances CURRENT to gen 2 and deletes seg 1 -> reader holding gen 1 gets ErrArchiveStale.
	crStale := OpenColdSegmentReader(store, cat1, cat1.Segments[0], func() time.Time { return now })
	// Load metadata first, then expire via retention to ensure column GetRange also classifies ErrNotFound.
	if _, err := crStale.SpanIndex(t.Context()); err != nil {
		t.Fatalf("SpanIndex before retention: %v", err)
	}
	if removed, err := eng.EnforceRetention(now.Add(48 * time.Hour)); err != nil || removed != 2 {
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}
	if _, err := crStale.ReadSpans(t.Context()); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("stale reader err = %v, want ErrArchiveStale", err)
	}
	// Also verify Stat and Get through the wrapped store classify ErrArchiveStale.
	if _, err := crStale.store.Stat(t.Context(), cat1.Segments[0].ObjectKey); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("stale Stat err = %v, want ErrArchiveStale", err)
	}
	if _, err := crStale.store.Get(t.Context(), cat1.Segments[0].ObjectKey); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("stale Get err = %v, want ErrArchiveStale", err)
	}
}

func TestArchiveCatalogCrashAndShutdownEdgeCases(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	t.Run("first manual publish commits CURRENT then fails before manifest save", func(t *testing.T) {
		dir := t.TempDir()
		localObj, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var failAfterCurrent atomic.Bool
		store := &catalogHookStore{
			Store: localObj,
			onPut: func(ctx context.Context, key string, data []byte) error {
				if strings.HasSuffix(key, "/CURRENT") && failAfterCurrent.Load() {
					// Write CURRENT remotely, then return an error so CatalogGeneration stays 0.
					if err := localObj.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
						return err
					}
					return errors.New("post-commit transport failure")
				}
				return nil
			},
		}
		// Wrap catalogHookStore so it does not double-Put when onPut already wrote CURRENT.
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Hour,
			RetentionDuration:           24 * time.Hour,
			ObjStore:                    store,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		for i, age := range []time.Duration{-48 * time.Hour, -6 * time.Hour} {
			if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(i+1, now.Add(age), "svc")}); err != nil {
				t.Fatal(err)
			}
			if err := eng.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 2 {
			t.Fatalf("TierColdSegments: %d %v", tiered, err)
		}

		failAfterCurrent.Store(true)
		if _, err := eng.PublishArchiveCatalog(t.Context()); err == nil {
			t.Fatal("expected post-commit failure")
		}
		failAfterCurrent.Store(false)
		storeID := eng.StoreID()
		_ = eng.Close()

		// Reopen with PublishCatalog=false: CatalogGeneration is still 0, NextCatalogGen > 0.
		eng2, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			RetentionDuration:           24 * time.Hour,
			ObjStore:                    store,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng2.Close()

		if removed, err := eng2.EnforceRetention(now); err != nil || removed != 1 {
			t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
		}
		cat, err := OpenArchiveCatalog(t.Context(), localObj, storeID, now)
		if err != nil || len(cat.Segments) != 1 || cat.Generation != 2 {
			t.Fatalf("expected retention to update CURRENT to gen 2 with 1 segment: cat=%+v err=%v", cat, err)
		}
	})

	t.Run("maintenance reconciles cold segments missed before restart", func(t *testing.T) {
		dir := t.TempDir()
		store, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Hour,
			ObjStore:                    store,
			PublishCatalog:              true,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-6*time.Hour), "svc")}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.TierColdSegments(t.Context(), now); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Tier a second segment without publishing, then close before maintenance runs.
		if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(2, now.Add(-5*time.Hour), "svc")}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.TierColdSegments(t.Context(), now); err != nil {
			t.Fatal(err)
		}
		if err := eng.Close(); err != nil {
			t.Fatal(err)
		}

		eng2, err := Open(dir, Options{
			SyncMode:            wal.SyncAlways,
			FlushBytes:          1 << 20,
			FlushInterval:       time.Hour,
			MaintenanceInterval: 10 * time.Millisecond,
			ColdTierAfter:       time.Hour,
			ObjStore:            store,
			PublishCatalog:      true,
			Now:                 func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng2.Close()

		deadline := time.Now().Add(3 * time.Second)
		for {
			cat, err := OpenArchiveCatalog(t.Context(), store, eng2.StoreID(), now)
			if err == nil && len(cat.Segments) == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for post-restart catalog reconciliation: err=%v cat=%+v", err, cat)
			}
			time.Sleep(15 * time.Millisecond)
		}
	})

	t.Run("close synchronizes with in-flight manual publish", func(t *testing.T) {
		dir := t.TempDir()
		localObj, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		inPut := make(chan struct{})
		releasePut := make(chan struct{})
		var blockOnce atomic.Bool
		store := &catalogHookStore{
			Store: localObj,
			onPut: func(ctx context.Context, key string, data []byte) error {
				if strings.HasSuffix(key, "/CURRENT") && blockOnce.CompareAndSwap(false, true) {
					close(inPut)
					<-releasePut
					return ctx.Err()
				}
				return nil
			},
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ObjStore:                    store,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		storeID := eng.StoreID()

		pubErr := make(chan error, 1)
		go func() {
			_, err := eng.PublishArchiveCatalog(context.Background())
			pubErr <- err
		}()
		<-inPut

		closeDone := make(chan error, 2)
		go func() { closeDone <- eng.Close() }()
		go func() { closeDone <- eng.Close() }()
		select {
		case <-closeDone:
			t.Fatal("Close returned while PublishArchiveCatalog was still running")
		case <-time.After(30 * time.Millisecond):
		}

		close(releasePut)
		for range 2 {
			if err := <-closeDone; err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
		if err := <-pubErr; err == nil {
			t.Fatal("expected canceled error from PublishArchiveCatalog on Close")
		}

		eng2, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ObjStore:                    localObj,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng2.Close()

		cat, err := eng2.PublishArchiveCatalog(t.Context())
		if err != nil || cat.Generation != 2 {
			t.Fatalf("eng2 publish: cat=%+v err=%v", cat, err)
		}
		opened, err := OpenArchiveCatalog(t.Context(), localObj, storeID, now)
		if err != nil || opened.Generation != 2 {
			t.Fatalf("CURRENT was overwritten or missing: opened=%+v err=%v", opened, err)
		}
	})

	t.Run("pruning protects actual remote CURRENT when older than activeGen", func(t *testing.T) {
		dir := t.TempDir()
		store, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ObjStore:                    store,
			CatalogRetainVersions:       1,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()

		if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Simulate remote CURRENT still pointing to gen 1 while activeGen is 2.
		rawV1, err := readObjectBytes(t.Context(), store, ArchiveCatalogVersionKey(eng.StoreID(), 1), maxArchiveCatalogBytes)
		if err != nil {
			t.Fatal(err)
		}
		ptr1 := ArchivePointer{
			Version:     ArchiveCatalogVersion,
			StoreID:     eng.StoreID(),
			Generation:  1,
			CatalogKey:  ArchiveCatalogVersionKey(eng.StoreID(), 1),
			PublishedAt: now.UnixNano(),
			CRC32:       crc32.Checksum(rawV1, segCastagnoli),
		}
		ptrBytes, _ := json.Marshal(ptr1)
		if err := store.Put(t.Context(), ArchiveCatalogCurrentKey(eng.StoreID()), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
			t.Fatal(err)
		}
		if err := eng.pruneArchiveCatalogVersionsLocked(t.Context(), now, 2); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenArchiveCatalog(t.Context(), store, eng.StoreID(), now); err != nil {
			t.Fatalf("pruning deleted active remote CURRENT target: %v", err)
		}
	})

	t.Run("oversized catalog is rejected before upload", func(t *testing.T) {
		prev := maxCatalogUploadBytes
		maxCatalogUploadBytes = 64
		defer func() { maxCatalogUploadBytes = prev }()

		dir := t.TempDir()
		store, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ObjStore:                    store,
			Now:                         func() time.Time { return now },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()

		if _, err := eng.PublishArchiveCatalog(t.Context()); !errors.Is(err, ErrArchiveCorrupt) {
			t.Fatalf("expected ErrArchiveCorrupt for oversized catalog, got %v", err)
		}
		objs, err := store.List(t.Context(), "stores/")
		if err != nil || len(objs) != 0 {
			t.Fatalf("oversized catalog uploaded objects: %+v err=%v", objs, err)
		}
	})

	t.Run("disabling TTL on restart republishes without expiry", func(t *testing.T) {
		dir := t.TempDir()
		store, err := objstore.NewLocalStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cur := now
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Hour,
			CatalogTTL:                  time.Hour,
			ObjStore:                    store,
			PublishCatalog:              true,
			Now:                         func() time.Time { return cur },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, cur.Add(-6*time.Hour), "svc")}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.TierColdSegments(t.Context(), cur); err != nil {
			t.Fatal(err)
		}
		cat1, err := eng.PublishArchiveCatalog(t.Context())
		if err != nil || cat1.ExpiresAt == 0 {
			t.Fatalf("expected TTL catalog, got %+v err=%v", cat1, err)
		}
		storeID := eng.StoreID()
		if err := eng.Close(); err != nil {
			t.Fatal(err)
		}

		// Simulate initial reconciliation finding a TTL mismatch, then failing at MANIFEST.tmp
		// reservation before NextCatalogGen changes; reconciliation must remain armed.
		engCheck, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Hour,
			CatalogTTL:                  0,
			ObjStore:                    store,
			PublishCatalog:              true,
			Now:                         func() time.Time { return cur },
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		tmpBlocker := filepath.Join(dir, manifestTmpName)
		if err := os.Mkdir(tmpBlocker, 0o755); err != nil {
			_ = engCheck.Close()
			t.Fatal(err)
		}
		if !engCheck.shouldPublishCatalog(0, cur) {
			_ = os.Remove(tmpBlocker)
			_ = engCheck.Close()
			t.Fatal("expected initial reconciliation to trigger publish")
		}
		if _, err := engCheck.PublishArchiveCatalog(t.Context()); err == nil {
			_ = os.Remove(tmpBlocker)
			_ = engCheck.Close()
			t.Fatal("expected PublishArchiveCatalog to fail when MANIFEST.tmp is blocked")
		}
		if !engCheck.shouldPublishCatalog(0, cur) {
			_ = os.Remove(tmpBlocker)
			_ = engCheck.Close()
			t.Fatal("failed reconciliation cleared catalogReconcile")
		}
		if err := os.Remove(tmpBlocker); err != nil {
			_ = engCheck.Close()
			t.Fatal(err)
		}
		if err := engCheck.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with CatalogTTL=0 and maintenance enabled before gen 1 expires; maintenance must republish with ExpiresAt=0.
		eng2, err := Open(dir, Options{
			SyncMode:            wal.SyncAlways,
			FlushBytes:          1 << 20,
			FlushInterval:       time.Hour,
			MaintenanceInterval: 10 * time.Millisecond,
			ColdTierAfter:       time.Hour,
			CatalogTTL:          0,
			ObjStore:            store,
			PublishCatalog:      true,
			Now:                 func() time.Time { return cur },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng2.Close()

		deadline := time.Now().Add(3 * time.Second)
		for {
			cat, err := OpenArchiveCatalog(t.Context(), store, storeID, cur.Add(2*time.Hour))
			if err == nil && cat.ExpiresAt == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for non-expiring catalog republish: err=%v cat=%+v", err, cat)
			}
			time.Sleep(15 * time.Millisecond)
		}
	})
}
