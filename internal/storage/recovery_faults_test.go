package storage

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

type faultColdStore struct {
	objstore.Store
	rangeDelay   time.Duration
	onRange      func(ctx context.Context, key string) error
	onPut        func(ctx context.Context, key string) error
	onDelete     func(ctx context.Context, key string) error
	deleteCalls  atomic.Int64
	deleteFailed atomic.Int64
}

func (f *faultColdStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if f.onRange != nil {
		if err := f.onRange(ctx, key); err != nil {
			return nil, err
		}
	}
	if f.rangeDelay > 0 {
		t := time.NewTimer(f.rangeDelay)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	return f.Store.GetRange(ctx, key, offset, length)
}

func (f *faultColdStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if f.onPut != nil {
		if err := f.onPut(ctx, key); err != nil {
			return err
		}
	}
	return f.Store.Put(ctx, key, r, size)
}

func (f *faultColdStore) Delete(ctx context.Context, key string) error {
	f.deleteCalls.Add(1)
	if f.onDelete != nil {
		if err := f.onDelete(ctx, key); err != nil {
			f.deleteFailed.Add(1)
			return err
		}
	}
	return f.Store.Delete(ctx, key)
}

func TestSlowColdReadsWithRetentionAndCatalog(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignore) })

	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRange := make(chan struct{})
	store := &faultColdStore{
		Store:      localObj,
		rangeDelay: 15 * time.Millisecond,
		onRange: func(ctx context.Context, _ string) error {
			select {
			case <-releaseRange:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		PublishCatalog:              true,
		CatalogRetainVersions:       4,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-releaseRange:
		default:
			close(releaseRange)
		}
		if err := eng.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	ts := now.Add(-12 * time.Hour)
	sp := makeTimedSpan(1, ts, "checkout")
	lg := makeTimedLog(1, ts, "checkout")
	lg.TraceID = sp.TraceID
	lg.SpanID = sp.SpanID
	mt := makeTimedMetric(1, ts, "checkout")
	if err := eng.WriteSpans(t.Context(), []model.Span{sp}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(t.Context(), []model.LogRecord{lg}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteMetrics(t.Context(), []model.MetricPoint{mt}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
		t.Fatalf("PublishArchiveCatalog: %v", err)
	}

	eng.mu.RLock()
	coldReaders := append([]*ColdSegmentReader(nil), eng.coldSegments...)
	eng.mu.RUnlock()
	if len(coldReaders) != 1 {
		t.Fatalf("coldSegments=%d, want 1", len(coldReaders))
	}
	objKey := coldReaders[0].manifestSeg.ObjectKey

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	wg.Add(4)
	go func() {
		defer wg.Done()
		got, err := eng.QuerySpansContext(t.Context(), 0, 0, nil)
		if err == nil && len(got) != 1 {
			err = errors.New("expected 1 span from slow cold read")
		}
		errCh <- err
	}()
	go func() {
		defer wg.Done()
		got, err := eng.FindTraceContext(t.Context(), sp.TraceID)
		if err == nil && len(got) != 1 {
			err = errors.New("expected 1 trace span from slow cold read")
		}
		errCh <- err
	}()
	go func() {
		defer wg.Done()
		var n int
		err := eng.ScanLogs(func(model.LogRecord) bool { n++; return true })
		if err == nil && n != 1 {
			err = errors.New("expected 1 log from slow cold read")
		}
		errCh <- err
	}()
	go func() {
		defer wg.Done()
		var n int
		err := eng.ScanMetrics(func(model.MetricPoint) bool { n++; return true })
		if err == nil && n != 1 {
			err = errors.New("expected 1 metric from slow cold read")
		}
		errCh <- err
	}()

	// Synchronize until all 4 readers have acquired their read views (1 manager
	// ref + 4 reader refs = 5) so retention cannot outrun any reader under GOMAXPROCS=1.
	waitRefsDeadline := time.Now().Add(5 * time.Second)
	for coldReaders[0].refs.Load() < 5 {
		if time.Now().After(waitRefsDeadline) {
			close(releaseRange)
			t.Fatalf("timed out waiting for all 4 readers to acquire cold segment: refs=%d", coldReaders[0].refs.Load())
		}
		time.Sleep(time.Millisecond)
	}

	if removed, err := eng.EnforceRetention(now.Add(48 * time.Hour)); err != nil || removed != 1 {
		close(releaseRange)
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}
	// Cold object must still exist while all 4 slow readers are active.
	if _, err := localObj.Stat(t.Context(), objKey); err != nil {
		close(releaseRange)
		t.Fatalf("cold object deleted while slow readers active: %v", err)
	}

	close(releaseRange)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("slow reader failed: %v", err)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		_, statErr := localObj.Stat(t.Context(), objKey)
		if errors.Is(statErr, objstore.ErrNotFound) && coldReaders[0].refs.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deferred cleanup incomplete: statErr=%v refs=%d", statErr, coldReaders[0].refs.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFailedColdDeletesRetryAcrossShutdownAndReopen(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignore) })

	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var allowDelete atomic.Bool
	store := &faultColdStore{
		Store: localObj,
		onDelete: func(_ context.Context, _ string) error {
			if !allowDelete.Load() {
				return errors.New("injected object delete outage")
			}
			return nil
		},
	}

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	var keys []string
	for i := 1; i <= 2; i++ {
		ts := now.Add(-12 * time.Hour).Add(time.Duration(i) * time.Minute)
		if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(i, ts, "checkout")}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 2 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	eng.mu.RLock()
	for _, cr := range eng.coldSegments {
		keys = append(keys, cr.manifestSeg.ObjectKey)
	}
	eng.mu.RUnlock()
	if len(keys) != 2 {
		t.Fatalf("keys=%d, want 2", len(keys))
	}

	removed, err := eng.EnforceRetention(now.Add(48 * time.Hour))
	if removed != 2 || err == nil {
		t.Fatalf("first EnforceRetention: removed=%d err=%v, want removed=2 err!=nil", removed, err)
	}
	if _, err := eng.EnforceRetention(now.Add(49 * time.Hour)); err == nil {
		t.Fatal("expected second EnforceRetention during outage to return error")
	}
	if store.deleteFailed.Load() < 2 {
		t.Fatalf("expected >=2 failed delete attempts, got %d", store.deleteFailed.Load())
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close with pending deletes failed: %v", err)
	}

	m, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m.PendingColdDeletes) != 2 {
		t.Fatalf("persisted PendingColdDeletes = %v (ok=%v err=%v), want 2", m.PendingColdDeletes, ok, err)
	}

	allowDelete.Store(true)
	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := eng2.Close(); err != nil {
			t.Errorf("eng2.Close: %v", err)
		}
	}()

	if _, err := eng2.EnforceRetention(now.Add(50 * time.Hour)); err != nil {
		t.Fatalf("recovery EnforceRetention: %v", err)
	}
	for _, k := range keys {
		if _, err := localObj.Stat(t.Context(), k); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("expected cold object %s removed after retry, got %v", k, err)
		}
	}
	m2, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m2.PendingColdDeletes) != 0 {
		t.Fatalf("expected empty PendingColdDeletes after recovery, got %v (ok=%v err=%v)", m2.PendingColdDeletes, ok, err)
	}
}

func TestGracefulShutdownUnderActiveSlowReadsTieringAndFailedDeletes(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignore) })

	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	readEntered := make(chan struct{})
	putEntered := make(chan struct{})
	delAttempted := make(chan struct{})
	var readOnce, putOnce, delOnce atomic.Bool
	var blockPut atomic.Bool

	store := &faultColdStore{
		Store: localObj,
		onRange: func(ctx context.Context, _ string) error {
			if readOnce.CompareAndSwap(false, true) {
				close(readEntered)
			}
			<-ctx.Done()
			return ctx.Err()
		},
		onPut: func(ctx context.Context, _ string) error {
			if blockPut.Load() {
				if putOnce.CompareAndSwap(false, true) {
					close(putEntered)
				}
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
		onDelete: func(_ context.Context, _ string) error {
			if delOnce.CompareAndSwap(false, true) {
				close(delAttempted)
			}
			return errors.New("delete unavailable during shutdown")
		},
	}

	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Tier first segment so we have an active cold segment to read.
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-12*time.Hour), "checkout")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("first TierColdSegments: tiered=%d err=%v", tiered, err)
	}

	// Write second local segment (2h old: eligible for TierColdSegments(now) but
	// still within 24h retention at now+20h) whose tiering Put will block until
	// shutdown cancels the engine context.
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(2, now.Add(-2*time.Hour), "checkout")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	eng.mu.RLock()
	coldSegs := append([]*ColdSegmentReader(nil), eng.coldSegments...)
	localSegs := append([]*SegmentReader(nil), eng.segments...)
	eng.mu.RUnlock()

	readCtx, cancelRead := context.WithCancel(context.Background())
	readDone := make(chan error, 1)
	go func() {
		_, err := eng.QuerySpansContext(readCtx, 0, 0, nil)
		readDone <- err
	}()
	<-readEntered

	// Expire only the first (12h-old) cold segment while slow read holds a ref;
	// Delete will fire (and fail) when the reader releases its ref.
	if removed, err := eng.EnforceRetention(now.Add(20 * time.Hour)); err != nil || removed != 1 {
		cancelRead()
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}

	// Start a tiering Put on the second local segment that blocks on context cancellation.
	blockPut.Store(true)
	tierDone := make(chan error, 1)
	go func() {
		_, err := eng.TierColdSegments(context.Background(), now)
		tierDone <- err
	}()
	<-putEntered

	// Cancel the active slow read so its deferred delete runs and hits the
	// injected delete failure while shutdown overlaps with the blocked Put.
	cancelRead()
	select {
	case err := <-readDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled slow read err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled slow read did not unblock")
	}
	select {
	case <-delAttempted:
	case <-time.After(3 * time.Second):
		t.Fatal("expected deferred cold delete to be attempted after slow read release")
	}

	// Trigger graceful shutdown; Close must cancel the blocked Put via stopCtx
	// and exit cleanly without deadlocking.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- eng.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close deadlocked under active tiering and failed cold deletes")
	}

	select {
	case err := <-tierDone:
		if err == nil {
			t.Fatal("expected blocked TierColdSegments to abort on shutdown")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("TierColdSegments did not return after Close")
	}

	if store.deleteFailed.Load() < 1 {
		t.Fatalf("expected >=1 failed delete attempt, got %d", store.deleteFailed.Load())
	}
	m, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m.PendingColdDeletes) != 1 {
		t.Fatalf("expected 1 persisted PendingColdDeletes after failed delete + Close, got ok=%v err=%v pending=%v", ok, err, m.PendingColdDeletes)
	}

	if err := eng.WriteSpans(t.Context(), []model.Span{makeSpan(99)}); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("WriteSpans after Close err = %v, want ErrEngineClosed", err)
	}
	if err := eng.WriteLogs(t.Context(), []model.LogRecord{makeTimedLog(99, now, "checkout")}); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("WriteLogs after Close err = %v, want ErrEngineClosed", err)
	}
	if err := eng.WriteMetrics(t.Context(), []model.MetricPoint{makeTimedMetric(99, now, "checkout")}); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("WriteMetrics after Close err = %v, want ErrEngineClosed", err)
	}

	for i, sr := range localSegs {
		if refs := sr.refs.Load(); refs != 0 {
			t.Fatalf("local segment %d leaked refcount=%d", i, refs)
		}
	}
	for i, cr := range coldSegs {
		if refs := cr.refs.Load(); refs != 0 {
			t.Fatalf("cold segment %d leaked refcount=%d", i, refs)
		}
	}
}
