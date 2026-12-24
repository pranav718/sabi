package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

func publishArchiveFixture(
	t *testing.T,
	store objstore.Store,
	now time.Time,
	batches []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	},
) (string, *ArchiveCatalog) {
	t.Helper()
	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	for _, b := range batches {
		if len(b.spans) > 0 {
			if err := eng.WriteSpans(t.Context(), b.spans); err != nil {
				t.Fatalf("WriteSpans: %v", err)
			}
		}
		if len(b.logs) > 0 {
			if err := eng.WriteLogs(t.Context(), b.logs); err != nil {
				t.Fatalf("WriteLogs: %v", err)
			}
		}
		if len(b.metrics) > 0 {
			if err := eng.WriteMetrics(t.Context(), b.metrics); err != nil {
				t.Fatalf("WriteMetrics: %v", err)
			}
		}
		if err := eng.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	tiered, err := eng.TierColdSegments(t.Context(), now)
	if err != nil {
		t.Fatalf("TierColdSegments: %v", err)
	}
	if tiered != len(batches) {
		t.Fatalf("tiered = %d, want %d", tiered, len(batches))
	}
	cat, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil {
		t.Fatalf("PublishArchiveCatalog: %v", err)
	}
	return eng.StoreID(), cat
}

func TestReadOnlyLocalStore(t *testing.T) {
	ctx := t.Context()

	missing := filepath.Join(t.TempDir(), "does-not-exist")
	if _, err := objstore.NewReadOnlyLocalStore(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist for missing dir, got %v", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("NewReadOnlyLocalStore must not create directory, stat err = %v", err)
	}

	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := objstore.NewReadOnlyLocalStore(notDir); err == nil {
		t.Fatal("expected error for non-directory path")
	}

	root := t.TempDir()
	rw, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("readonly-archive-payload")
	if err := rw.Put(ctx, "a/b.bin", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}

	subDir := filepath.Join(root, "a")
	t.Cleanup(func() {
		_ = os.Chmod(root, 0o755)
		_ = os.Chmod(subDir, 0o755)
	})
	if err := os.Chmod(subDir, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0o555); err != nil {
		t.Fatal(err)
	}

	ro, err := objstore.NewReadOnlyLocalStore(root)
	if err != nil {
		t.Fatalf("NewReadOnlyLocalStore(0555): %v", err)
	}

	rc, err := ro.Get(ctx, "a/b.bin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get mismatch: got=%q err=%v", got, err)
	}
	rng, err := ro.GetRange(ctx, "a/b.bin", 9, 7)
	if err != nil || string(rng) != "archive" {
		t.Fatalf("GetRange: got=%q err=%v", rng, err)
	}
	listed, err := ro.List(ctx, "a/")
	if err != nil || len(listed) != 1 || listed[0].Key != "a/b.bin" {
		t.Fatalf("List: got=%+v err=%v", listed, err)
	}
	if err := ro.Put(ctx, "a/c.bin", bytes.NewReader([]byte("x")), 1); !errors.Is(err, objstore.ErrReadOnly) {
		t.Fatalf("Put err = %v, want ErrReadOnly", err)
	}
	if err := ro.Delete(ctx, "a/b.bin"); !errors.Is(err, objstore.ErrReadOnly) {
		t.Fatalf("Delete err = %v, want ErrReadOnly", err)
	}
}

func TestOpenArchiveDiscovery(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	if _, err := OpenArchive(ctx, nil, ArchiveOptions{}); !errors.Is(err, errObjStoreNotConfigured) {
		t.Fatalf("nil store err = %v, want errObjStoreNotConfigured", err)
	}

	rawStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	// 0 stores.
	if ids, err := DiscoverArchiveStores(ctx, store); err != nil || len(ids) != 0 {
		t.Fatalf("DiscoverArchiveStores(empty) = %v, %v", ids, err)
	}
	if _, err := OpenArchive(ctx, store, ArchiveOptions{Now: func() time.Time { return now }}); !errors.Is(err, ErrArchiveNotFound) {
		t.Fatalf("OpenArchive(empty) err = %v, want ErrArchiveNotFound", err)
	}

	// Plant malformed/nested keys that must be ignored by DiscoverArchiveStores.
	for _, key := range []string{
		"stores/catalog/CURRENT",
		"stores/a/b/catalog/CURRENT",
		"stores/onlyseg/segments/seg-000001/data.col",
	} {
		if err := rawStore.Put(ctx, key, bytes.NewReader([]byte("{}")), 2); err != nil {
			t.Fatal(err)
		}
	}

	// 1 store.
	id1, cat1 := publishArchiveFixture(t, rawStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: []model.Span{makeTimedSpan(1, now.Add(-3*time.Hour), "checkout")}}})

	ids, err := DiscoverArchiveStores(ctx, store)
	if err != nil || !reflect.DeepEqual(ids, []string{id1}) {
		t.Fatalf("DiscoverArchiveStores(1) = %v, %v; want [%s]", ids, err, id1)
	}

	arch1, err := OpenArchive(ctx, store, ArchiveOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive(1): %v", err)
	}
	if arch1.StoreID() != id1 || !reflect.DeepEqual(arch1.ArchiveCatalog(), cat1) {
		t.Fatalf("opened store=%q cat=%+v, want %q", arch1.StoreID(), arch1.ArchiveCatalog(), id1)
	}
	if err := arch1.Close(); err != nil {
		t.Fatal(err)
	}

	// Explicit StoreID must not call List.
	listsBefore := store.listCalls.Load()
	archExplicit, err := OpenArchive(ctx, store, ArchiveOptions{StoreID: id1, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive(explicit): %v", err)
	}
	if got := store.listCalls.Load() - listsBefore; got != 0 {
		t.Fatalf("explicit StoreID performed %d List calls, want 0", got)
	}
	if err := archExplicit.Close(); err != nil {
		t.Fatal(err)
	}

	// 2 stores -> ambiguous without explicit StoreID.
	id2, _ := publishArchiveFixture(t, rawStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: []model.Span{makeTimedSpan(2, now.Add(-3*time.Hour), "payments")}}})

	wantIDs := []string{id1, id2}
	sort.Strings(wantIDs)
	ids, err = DiscoverArchiveStores(ctx, store)
	if err != nil || !reflect.DeepEqual(ids, wantIDs) {
		t.Fatalf("DiscoverArchiveStores(2) = %v, %v; want %v", ids, err, wantIDs)
	}

	_, err = OpenArchive(ctx, store, ArchiveOptions{Now: func() time.Time { return now }})
	if err == nil || !strings.Contains(err.Error(), id1) || !strings.Contains(err.Error(), id2) {
		t.Fatalf("OpenArchive(multi) err = %v, want error listing %q and %q", err, id1, id2)
	}

	listsBefore = store.listCalls.Load()
	arch2, err := OpenArchive(ctx, store, ArchiveOptions{StoreID: id2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive(explicit id2): %v", err)
	}
	if got := store.listCalls.Load() - listsBefore; got != 0 {
		t.Fatalf("explicit StoreID (multi) performed %d List calls, want 0", got)
	}
	if arch2.StoreID() != id2 {
		t.Fatalf("StoreID = %q, want %q", arch2.StoreID(), id2)
	}
	if err := arch2.Close(); err != nil {
		t.Fatal(err)
	}

	// Unscoped root catalog (StoreID == "") opens directly without List.
	rootStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rootCat := ArchiveCatalog{
		Version:       ArchiveCatalogVersion,
		Generation:    1,
		PublishedAt:   now.UnixNano(),
		SegmentFormat: ArchiveSegmentFormat,
		Segments:      []ArchiveSegment{},
	}
	catBytes, _ := json.Marshal(&rootCat)
	catKey := ArchiveCatalogVersionKey("", 1)
	if err := rootStore.Put(ctx, catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
		t.Fatal(err)
	}
	ptr := ArchivePointer{
		Version:     ArchiveCatalogVersion,
		Generation:  1,
		CatalogKey:  catKey,
		PublishedAt: now.UnixNano(),
		CRC32:       crc32.Checksum(catBytes, segCastagnoli),
	}
	ptrBytes, _ := json.Marshal(&ptr)
	if err := rootStore.Put(ctx, ArchiveCatalogCurrentKey(""), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		t.Fatal(err)
	}
	countedRoot := &countingStore{inner: rootStore}
	rootArch, err := OpenArchive(ctx, countedRoot, ArchiveOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive(root): %v", err)
	}
	if countedRoot.listCalls.Load() != 0 {
		t.Fatalf("root catalog performed %d List calls, want 0", countedRoot.listCalls.Load())
	}
	if err := rootArch.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenArchiveReadOnlyGuardsAndLifecycle(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	rawStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := makeTimedSpan(1, now.Add(-3*time.Hour), "checkout")
	lg := makeTimedLog(1, now.Add(-3*time.Hour), "checkout")
	mt := makeTimedMetric(1, now.Add(-3*time.Hour), "checkout")
	storeID, _ := publishArchiveFixture(t, rawStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: []model.Span{sp}, logs: []model.LogRecord{lg}, metrics: []model.MetricPoint{mt}}})

	// OpenArchive must spawn zero background goroutines.
	t.Cleanup(func() { goleak.VerifyNone(t) })
	var archives []*Engine
	for range 8 {
		a, err := OpenArchive(ctx, rawStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
		if err != nil {
			t.Fatalf("OpenArchive: %v", err)
		}
		if a.dir != "" || a.wal != nil || a.active != nil || a.flushing != nil || a.stopCh != nil {
			t.Fatal("archive engine should have no dir, wal, memtables, or stopCh")
		}
		archives = append(archives, a)
	}
	for _, a := range archives[1:] {
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}

	arch := archives[0]
	if err := arch.WriteSpans(ctx, []model.Span{sp}); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("WriteSpans = %v, want ErrArchiveReadOnly", err)
	}
	if err := arch.WriteLogs(ctx, []model.LogRecord{lg}); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("WriteLogs = %v, want ErrArchiveReadOnly", err)
	}
	if err := arch.WriteMetrics(ctx, []model.MetricPoint{mt}); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("WriteMetrics = %v, want ErrArchiveReadOnly", err)
	}
	if err := arch.Flush(); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("Flush = %v, want ErrArchiveReadOnly", err)
	}
	if _, err := arch.CompactOnce(); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("CompactOnce = %v, want ErrArchiveReadOnly", err)
	}
	if err := arch.CompactAll(); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("CompactAll = %v, want ErrArchiveReadOnly", err)
	}
	if _, err := arch.TierColdSegments(ctx, now); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("TierColdSegments = %v, want ErrArchiveReadOnly", err)
	}
	if _, err := arch.EnforceRetention(now); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("EnforceRetention = %v, want ErrArchiveReadOnly", err)
	}
	if _, err := arch.PublishArchiveCatalog(ctx); !errors.Is(err, ErrArchiveReadOnly) {
		t.Fatalf("PublishArchiveCatalog = %v, want ErrArchiveReadOnly", err)
	}

	st := arch.Stats()
	if st.LocalSegments != 0 || st.ColdSegments != 1 || st.ColdBytes <= 0 || st.WALSyncs != 0 || st.WALErrors != 0 || st.Degraded {
		t.Fatalf("unexpected archive Stats: %+v", st)
	}

	var spanCount, logCount, metricCount int
	if err := arch.ScanSpans(func(model.Span) bool { spanCount++; return true }); err != nil || spanCount != 1 {
		t.Fatalf("ScanSpans: count=%d err=%v", spanCount, err)
	}
	if err := arch.ScanLogs(func(model.LogRecord) bool { logCount++; return true }); err != nil || logCount != 1 {
		t.Fatalf("ScanLogs: count=%d err=%v", logCount, err)
	}
	if err := arch.ScanMetrics(func(model.MetricPoint) bool { metricCount++; return true }); err != nil || metricCount != 1 {
		t.Fatalf("ScanMetrics: count=%d err=%v", metricCount, err)
	}
	if got, err := arch.QuerySpans(0, 0, nil); err != nil || len(got) != 1 {
		t.Fatalf("QuerySpans: len=%d err=%v", len(got), err)
	}

	if err := arch.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := arch.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := arch.QuerySpans(0, 0, nil); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("QuerySpans after Close = %v, want ErrEngineClosed", err)
	}

	// Concurrent archive queries racing Close must not panic or trip the race detector.
	concArch, err := OpenArchive(ctx, rawStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				if _, qErr := concArch.QuerySpans(0, 0, nil); qErr != nil && !errors.Is(qErr, ErrEngineClosed) {
					t.Errorf("concurrent QuerySpans err = %v", qErr)
					return
				}
			}
		}()
	}
	if err := concArch.Close(); err != nil {
		t.Fatalf("concurrent Close: %v", err)
	}
	wg.Wait()

	// Catalog/footer count mismatch must fail with ErrCorruptSegment even on limited queries.
	catBad := *arch.ArchiveCatalog()
	catBad.Segments = append([]ArchiveSegment(nil), catBad.Segments...)
	catBad.Segments[0].SpanCount += 5
	catBytes, _ := json.Marshal(&catBad)
	catKey := ArchiveCatalogVersionKey(storeID, catBad.Generation)
	if err := rawStore.Put(ctx, catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
		t.Fatal(err)
	}
	ptr := ArchivePointer{
		Version:     ArchiveCatalogVersion,
		StoreID:     storeID,
		Generation:  catBad.Generation,
		CatalogKey:  catKey,
		PublishedAt: catBad.PublishedAt,
		ExpiresAt:   catBad.ExpiresAt,
		CRC32:       crc32.Checksum(catBytes, segCastagnoli),
	}
	ptrBytes, _ := json.Marshal(&ptr)
	if err := rawStore.Put(ctx, ArchiveCatalogCurrentKey(storeID), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		t.Fatal(err)
	}
	mismatchArch, err := OpenArchive(ctx, rawStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer mismatchArch.Close()
	if _, _, err := mismatchArch.QuerySpansLimitContext(ctx, 0, 0, nil, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("QuerySpansLimit on catalog/footer count mismatch = %v, want ErrCorruptSegment", err)
	}
	if _, _, err := mismatchArch.QueryMetricsLimitContext(ctx, MetricQuery{Limit: 1}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("QueryMetricsLimit on catalog/footer count mismatch = %v, want ErrCorruptSegment", err)
	}

	// Zero catalog counts on non-empty segment must also fail with ErrCorruptSegment across all 3 signals.
	catZero := *arch.ArchiveCatalog()
	catZero.Segments = append([]ArchiveSegment(nil), catZero.Segments...)
	catZero.Segments[0].SpanCount = 0
	catZero.Segments[0].LogCount = 0
	catZero.Segments[0].MetricCount = 0
	zeroBytes, _ := json.Marshal(&catZero)
	if err := rawStore.Put(ctx, catKey, bytes.NewReader(zeroBytes), int64(len(zeroBytes))); err != nil {
		t.Fatal(err)
	}
	ptrZero := ArchivePointer{
		Version:     ArchiveCatalogVersion,
		StoreID:     storeID,
		Generation:  catZero.Generation,
		CatalogKey:  catKey,
		PublishedAt: catZero.PublishedAt,
		ExpiresAt:   catZero.ExpiresAt,
		CRC32:       crc32.Checksum(zeroBytes, segCastagnoli),
	}
	ptrZeroBytes, _ := json.Marshal(&ptrZero)
	if err := rawStore.Put(ctx, ArchiveCatalogCurrentKey(storeID), bytes.NewReader(ptrZeroBytes), int64(len(ptrZeroBytes))); err != nil {
		t.Fatal(err)
	}
	zeroArch, err := OpenArchive(ctx, rawStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer zeroArch.Close()
	if _, _, err := zeroArch.QuerySpansLimitContext(ctx, 0, 0, nil, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("QuerySpansLimit on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, _, err := zeroArch.QueryLogsLimitContext(ctx, LogQuery{Limit: 1}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("QueryLogsLimit on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, _, err := zeroArch.QueryMetricsLimitContext(ctx, MetricQuery{Limit: 1}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("QueryMetricsLimit on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.FindTraceContext(ctx, sp.TraceID); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("FindTraceContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.FindTraceLogsContext(ctx, sp.TraceID); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("FindTraceLogsContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.CountSpansContext(ctx, 0, 0, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("CountSpansContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.SpanDurationsContext(ctx, 0, 0, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("SpanDurationsContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.ServiceNamesContext(ctx, 0, 0); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("ServiceNamesContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.TopologySpansContext(ctx, 0, 0); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("TopologySpansContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, _, err := zeroArch.RecentTraceIDsContext(ctx, sp, 0, 5); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("RecentTraceIDsContext on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.coldSegments[0].SpanIndex(ctx); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("SpanIndex on zero catalog count = %v, want ErrCorruptSegment", err)
	}
	if _, err := zeroArch.coldSegments[0].LogIndex(ctx); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("LogIndex on zero catalog count = %v, want ErrCorruptSegment", err)
	}
}

func TestArchiveQueryExecutorSplitTraceAndIndexWarming(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	rawStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	splitTraceID := model.TraceID{0xaa, 0xbb, 0xcc, 0xdd, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c}
	var batches []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}
	services := []string{"gateway", "checkout", "payments"}
	for segIdx, svc := range services {
		baseTS := now.Add(-time.Duration(5-segIdx) * time.Hour)
		s := makeTimedSpan(100+segIdx, baseTS, svc)
		s.TraceID = splitTraceID
		if segIdx > 0 {
			s.ParentSpanID = model.SpanID{byte(segIdx)}
		} else {
			s.ParentSpanID = model.SpanID{}
		}
		s.SpanID = model.SpanID{byte(segIdx + 1)}

		spans := []model.Span{s}
		for i := range 16 {
			spans = append(spans, makeTimedSpan(1000+segIdx*100+i, baseTS.Add(time.Duration(i+1)*time.Millisecond), "noise"))
		}
		lg := makeTimedLog(segIdx+1, baseTS.Add(time.Millisecond), svc)
		lg.TraceID = splitTraceID
		batches = append(batches, struct {
			spans   []model.Span
			logs    []model.LogRecord
			metrics []model.MetricPoint
		}{spans: spans, logs: []model.LogRecord{lg}})
	}

	storeID, _ := publishArchiveFixture(t, rawStore, now, batches)
	counted := &countingStore{inner: rawStore}

	arch, err := OpenArchive(ctx, counted, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive: %v", err)
	}
	defer arch.Close()

	// Lazy index loading: opening archive must not touch segment files.
	if counted.rngCalls.Load() != 0 || counted.rngBytes.Load() != 0 {
		t.Fatalf("OpenArchive eagerly read segments: rngCalls=%d rngBytes=%d", counted.rngCalls.Load(), counted.rngBytes.Load())
	}

	exec := query.NewExecutor(arch)
	traceQ := "trace_id=" + splitTraceID.String()

	// Fresh lookup: loads footers + span indexes + trace columns across all 3 segments.
	callsBefore, bytesBefore := counted.rngCalls.Load(), counted.rngBytes.Load()
	fresh, err := exec.Execute(traceQ, query.ExecOptions{})
	if err != nil {
		t.Fatalf("fresh Execute: %v", err)
	}
	freshCalls := counted.rngCalls.Load() - callsBefore
	freshBytes := counted.rngBytes.Load() - bytesBefore
	if len(fresh.Spans) != 3 || fresh.Matched != 3 {
		t.Fatalf("fresh split trace spans = %d (matched %d), want 3", len(fresh.Spans), fresh.Matched)
	}

	// Warm lookup: reuses cached footers + span indexes -> fewer requests and bytes.
	callsBefore, bytesBefore = counted.rngCalls.Load(), counted.rngBytes.Load()
	warm, err := exec.Execute(traceQ, query.ExecOptions{})
	if err != nil {
		t.Fatalf("warm Execute: %v", err)
	}
	warmCalls := counted.rngCalls.Load() - callsBefore
	warmBytes := counted.rngBytes.Load() - bytesBefore
	if len(warm.Spans) != 3 || warm.Matched != 3 {
		t.Fatalf("warm split trace spans = %d (matched %d), want 3", len(warm.Spans), warm.Matched)
	}
	if warmCalls >= freshCalls || warmBytes >= freshBytes {
		t.Fatalf("expected warm lookup to issue fewer range calls/bytes than fresh: fresh=(%d calls, %d B) warm=(%d calls, %d B)",
			freshCalls, freshBytes, warmCalls, warmBytes)
	}

	// Verify aggregate + log join paths on archive executor.
	cntRes, err := exec.Execute("service=payments | count()", query.ExecOptions{})
	if err != nil || cntRes.Matched != 1 || len(cntRes.Groups) != 1 || cntRes.Groups[0].Count != 1 {
		t.Fatalf("count Execute: res=%+v err=%v", cntRes, err)
	}
	joinRes, err := exec.Execute("service=gateway | join logs on trace_id", query.ExecOptions{})
	if err != nil || joinRes.Join == nil || joinRes.Join.MatchedLogs != 3 {
		t.Fatalf("join logs Execute: res=%+v err=%v", joinRes, err)
	}
}
