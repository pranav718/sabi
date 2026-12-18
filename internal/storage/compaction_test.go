package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

type countingStore struct {
	inner     objstore.Store
	putCalls  atomic.Int64
	getCalls  atomic.Int64
	rngCalls  atomic.Int64
	rngBytes  atomic.Int64
	delCalls  atomic.Int64
	statCalls atomic.Int64
}

func (c *countingStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	c.putCalls.Add(1)
	return c.inner.Put(ctx, key, r, size)
}

func (c *countingStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	c.getCalls.Add(1)
	return c.inner.Get(ctx, key)
}

func (c *countingStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	c.rngCalls.Add(1)
	b, err := c.inner.GetRange(ctx, key, offset, length)
	c.rngBytes.Add(int64(len(b)))
	return b, err
}

func (c *countingStore) Delete(ctx context.Context, key string) error {
	c.delCalls.Add(1)
	return c.inner.Delete(ctx, key)
}

func (c *countingStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	return c.inner.List(ctx, prefix)
}

func (c *countingStore) Stat(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	c.statCalls.Add(1)
	return c.inner.Stat(ctx, key)
}

func makeTimedSpan(seq int, ts time.Time, svc string) model.Span {
	s := makeSpan(seq)
	s.TraceID = model.TraceID{}
	s.SpanID = model.SpanID{}
	binary.BigEndian.PutUint64(s.TraceID[8:], uint64(seq))
	binary.BigEndian.PutUint64(s.SpanID[:], uint64(seq))
	s.StartTime = ts.UnixNano()
	s.EndTime = ts.Add(10 * time.Millisecond).UnixNano()
	s.ServiceName = svc
	return s
}

func makeTimedLog(seq int, ts time.Time, svc string) model.LogRecord {
	return model.LogRecord{
		Timestamp:    ts.UnixNano(),
		ObservedTime: ts.UnixNano(),
		ServiceName:  svc,
		Severity:     model.SeverityInfo,
		SeverityText: "INFO",
		Body:         fmt.Sprintf("log event %d", seq),
		Attributes:   []model.Attribute{model.IntAttr("seq", int64(seq))},
	}
}

func makeTimedMetric(seq int, ts time.Time, svc string) model.MetricPoint {
	return model.MetricPoint{
		Name:        "http.server.duration",
		ServiceName: svc,
		Timestamp:   ts.UnixNano(),
		Value:       float64(seq) * 1.5,
		Type:        model.MetricGauge,
		Attributes:  []model.Attribute{model.IntAttr("seq", int64(seq))},
	}
}

func TestManifestSaveLoadAndCorrupt(t *testing.T) {
	dir := t.TempDir()
	m := newManifest()
	m.NextSegID = 5
	m.MaxLSN = 99
	m.Segments = []ManifestSegment{
		{
			ID:        1,
			Level:     0,
			MinLSN:    1,
			MaxLSN:    50,
			MinTime:   1000,
			MaxTime:   2000,
			SpanCount: 10,
			SizeBytes: 512,
			Tier:      TierLocal,
		},
		{
			ID:        2,
			Level:     1,
			MinLSN:    51,
			MaxLSN:    99,
			MinTime:   2001,
			MaxTime:   3000,
			SpanCount: 20,
			SizeBytes: 1024,
			Tier:      TierCold,
			ObjectKey: "segments/seg-00000000000000000002/data.col",
		},
	}

	if err := os.WriteFile(filepath.Join(dir, manifestTmpName), []byte("garbage"), 0o644); err != nil {
		t.Fatalf("write tmp: %v", err)
	}
	if err := saveManifest(dir, m); err != nil {
		t.Fatalf("saveManifest: %v", err)
	}

	loaded, ok, err := loadManifest(dir)
	if err != nil || !ok {
		t.Fatalf("loadManifest: ok=%v err=%v", ok, err)
	}
	if loaded.NextSegID != 5 || loaded.MaxLSN != 99 || len(loaded.Segments) != 2 {
		t.Fatalf("unexpected manifest: %+v", loaded)
	}
	if loaded.Segments[1].Tier != TierCold || loaded.Segments[1].ObjectKey == "" {
		t.Fatalf("expected cold segment preserved: %+v", loaded.Segments[1])
	}

	manifestPath := filepath.Join(dir, manifestFileName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	raw[len(raw)-2] ^= 0xFF
	if err := os.WriteFile(manifestPath, raw, 0o644); err != nil {
		t.Fatalf("corrupt manifest: %v", err)
	}
	if _, _, err := loadManifest(dir); !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("expected ErrCorruptManifest, got %v", err)
	}
}

func TestManifestOrphanCleanupOnReopen(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	if err := eng.WriteSpans(ctx, []model.Span{makeSpan(1), makeSpan(2)}); err != nil {
		t.Fatalf("WriteSpans: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	orphanDir, _, err := WriteSegmentData(filepath.Join(dir, "segments"), 999, []model.Span{makeSpan(999)}, nil, nil, 100, 100)
	if err != nil {
		t.Fatalf("WriteSegmentData orphan: %v", err)
	}
	if _, err := os.Stat(orphanDir); err != nil {
		t.Fatalf("expected orphan dir to exist: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer eng2.Close()

	if _, err := os.Stat(orphanDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan dir to be removed on reopen, got err=%v", err)
	}
	var count int
	if err := eng2.ScanSpans(func(s model.Span) bool {
		count++
		return true
	}); err != nil {
		t.Fatalf("ScanSpans: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 spans after orphan cleanup, got %d", count)
	}
}

func TestLeveledCompactionAndDedup(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		CompactionMinSegments:       4,
		CompactionMaxBatch:          4,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	base := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	dupSpan := makeTimedSpan(1, base, "checkout")
	for seg := 0; seg < 5; seg++ {
		var spans []model.Span
		for j := 0; j < 10; j++ {
			seq := seg*10 + j + 1
			spans = append(spans, makeTimedSpan(seq, base.Add(time.Duration(seq)*time.Second), fmt.Sprintf("svc-%d", seg%2)))
		}
		if seg == 2 {
			spans = append(spans, dupSpan)
		}
		if err := eng.WriteSpans(ctx, spans); err != nil {
			t.Fatalf("WriteSpans seg %d: %v", seg, err)
		}
		if err := eng.WriteLogs(ctx, []model.LogRecord{makeTimedLog(seg+1, base.Add(time.Duration(seg)*time.Second), "api")}); err != nil {
			t.Fatalf("WriteLogs seg %d: %v", seg, err)
		}
		if err := eng.WriteMetrics(ctx, []model.MetricPoint{makeTimedMetric(seg+1, base.Add(time.Duration(seg)*time.Second), "api")}); err != nil {
			t.Fatalf("WriteMetrics seg %d: %v", seg, err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatalf("Flush seg %d: %v", seg, err)
		}
	}

	if got := eng.SegmentCount(); got != 5 {
		t.Fatalf("expected 5 segments before compaction, got %d", got)
	}

	did, err := eng.CompactOnce()
	if err != nil || !did {
		t.Fatalf("CompactOnce: did=%v err=%v", did, err)
	}
	if got := eng.SegmentCount(); got != 2 {
		t.Fatalf("expected 2 segments after compacting 4 of 5, got %d", got)
	}
	if st := eng.Stats(); st.Compactions != 1 {
		t.Fatalf("expected 1 compaction in stats, got %d", st.Compactions)
	}

	did2, err := eng.CompactOnce()
	if err != nil || did2 {
		t.Fatalf("second CompactOnce should be no-op: did=%v err=%v", did2, err)
	}

	entries, err := listSegmentDirs(filepath.Join(dir, "segments"))
	if err != nil {
		t.Fatalf("listSegmentDirs: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 segment dirs on disk after old deletion, got %d", len(entries))
	}

	var spanCount, logCount, metricCount int
	if err := eng.ScanSpans(func(s model.Span) bool {
		spanCount++
		return true
	}); err != nil {
		t.Fatalf("ScanSpans: %v", err)
	}
	if err := eng.ScanLogs(func(l model.LogRecord) bool {
		logCount++
		return true
	}); err != nil {
		t.Fatalf("ScanLogs: %v", err)
	}
	if err := eng.ScanMetrics(func(m model.MetricPoint) bool {
		metricCount++
		return true
	}); err != nil {
		t.Fatalf("ScanMetrics: %v", err)
	}
	if spanCount != 50 || logCount != 5 || metricCount != 5 {
		t.Fatalf("counts mismatch after compaction: spans=%d logs=%d metrics=%d", spanCount, logCount, metricCount)
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer eng2.Close()

	if eng2.SegmentCount() != 2 {
		t.Fatalf("expected 2 segments after reopen, got %d", eng2.SegmentCount())
	}
	gotSpans, err := eng2.FindTrace(dupSpan.TraceID)
	if err != nil {
		t.Fatalf("FindTrace: %v", err)
	}
	if len(gotSpans) != 1 {
		t.Fatalf("expected deduplicated trace to have 1 span, got %d", len(gotSpans))
	}
}

func TestCompactionConcurrentReadsUnderRace(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  4096,
		FlushInterval:               time.Hour,
		CompactionMinSegments:       2,
		CompactionMaxBatch:          4,
		MaintenanceInterval:         10 * time.Millisecond,
		DisableBackgroundCompaction: false,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	target := makeTimedSpan(42, base, "payments")
	if err := eng.WriteSpans(ctx, []model.Span{target}); err != nil {
		t.Fatalf("WriteSpans target: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush target: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var readErr atomic.Value

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			expr := index.Eq("service", "payments")
			for {
				select {
				case <-stop:
					return
				default:
					got, err := eng.FindTrace(target.TraceID)
					if err != nil {
						readErr.Store(err)
						return
					}
					if len(got) != 1 {
						readErr.Store(fmt.Errorf("FindTrace got %d spans, want 1", len(got)))
						return
					}
					if _, err := eng.QuerySpans(0, 0, &expr); err != nil {
						readErr.Store(err)
						return
					}
				}
			}
		}()
	}

	for b := 0; b < 12; b++ {
		batch := make([]model.Span, 20)
		for i := range batch {
			batch[i] = makeTimedSpan(1000+b*20+i, base.Add(time.Duration(b*20+i)*time.Millisecond), "checkout")
		}
		if err := eng.WriteSpans(ctx, batch); err != nil {
			t.Fatalf("WriteSpans batch %d: %v", b, err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatalf("Flush batch %d: %v", b, err)
		}
		_, _ = eng.CompactOnce()
	}

	close(stop)
	wg.Wait()

	if v := readErr.Load(); v != nil {
		t.Fatalf("concurrent reader error: %v", v)
	}
	if eng.Stats().Compactions == 0 {
		t.Fatalf("expected at least 1 compaction during concurrent test")
	}
}

func TestRetentionTTLAndMaxDiskBytes(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	oldSpan := makeTimedSpan(1, now.Add(-48*time.Hour), "old-svc")
	if err := eng.WriteSpans(ctx, []model.Span{oldSpan}); err != nil {
		t.Fatalf("WriteSpans old: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush old: %v", err)
	}

	freshSpan := makeTimedSpan(2, now.Add(-2*time.Hour), "fresh-svc")
	if err := eng.WriteSpans(ctx, []model.Span{freshSpan}); err != nil {
		t.Fatalf("WriteSpans fresh: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush fresh: %v", err)
	}

	removed, err := eng.EnforceRetention(now)
	if err != nil {
		t.Fatalf("EnforceRetention TTL: %v", err)
	}
	if removed != 1 {
		t.Fatalf("expected 1 expired segment, got %d", removed)
	}
	if eng.SegmentCount() != 1 {
		t.Fatalf("expected 1 remaining segment, got %d", eng.SegmentCount())
	}

	gotOld, err := eng.FindTrace(oldSpan.TraceID)
	if err != nil || len(gotOld) != 0 {
		t.Fatalf("expired span should not be found: len=%d err=%v", len(gotOld), err)
	}
	gotFresh, err := eng.FindTrace(freshSpan.TraceID)
	if err != nil || len(gotFresh) != 1 {
		t.Fatalf("fresh span should remain: len=%d err=%v", len(gotFresh), err)
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		MaxDiskBytes:                1,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer eng2.Close()

	if eng2.SegmentCount() != 1 {
		t.Fatalf("reopen should not resurrect expired segment, got %d segments", eng2.SegmentCount())
	}

	for i := 3; i <= 6; i++ {
		if err := eng2.WriteSpans(ctx, []model.Span{makeTimedSpan(i, now.Add(-time.Duration(10-i)*time.Minute), "svc")}); err != nil {
			t.Fatalf("WriteSpans %d: %v", i, err)
		}
		if err := eng2.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}
	if eng2.SegmentCount() != 5 {
		t.Fatalf("expected 5 segments before MaxDiskBytes eviction, got %d", eng2.SegmentCount())
	}

	oneSegBytes := eng2.Stats().LocalBytes / 5
	eng2.opts.MaxDiskBytes = oneSegBytes * 2
	evicted, err := eng2.EnforceRetention(now)
	if err != nil {
		t.Fatalf("EnforceRetention MaxDiskBytes: %v", err)
	}
	if evicted == 0 {
		t.Fatalf("expected MaxDiskBytes eviction to remove segments")
	}
	if st := eng2.Stats(); st.LocalBytes > eng2.opts.MaxDiskBytes {
		t.Fatalf("local bytes %d still exceeds MaxDiskBytes %d", st.LocalBytes, eng2.opts.MaxDiskBytes)
	}
}

func TestColdTieringAndRangeReadQueries(t *testing.T) {
	dir := t.TempDir()
	coldRoot := t.TempDir()
	localObj, err := objstore.NewLocalStore(coldRoot)
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	store := &countingStore{inner: localObj}

	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               6 * time.Hour,
		RetentionDuration:           72 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	coldTime := now.Add(-24 * time.Hour)
	coldSpans := make([]model.Span, 25)
	for i := range coldSpans {
		svc := "catalog"
		if i == 7 {
			svc = "payments"
		}
		coldSpans[i] = makeTimedSpan(100+i, coldTime.Add(time.Duration(i)*time.Second), svc)
	}
	coldLog := makeTimedLog(1, coldTime, "payments")
	coldMetric := makeTimedMetric(1, coldTime, "payments")

	if err := eng.WriteSpans(ctx, coldSpans); err != nil {
		t.Fatalf("WriteSpans cold: %v", err)
	}
	if err := eng.WriteLogs(ctx, []model.LogRecord{coldLog}); err != nil {
		t.Fatalf("WriteLogs cold: %v", err)
	}
	if err := eng.WriteMetrics(ctx, []model.MetricPoint{coldMetric}); err != nil {
		t.Fatalf("WriteMetrics cold: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush cold: %v", err)
	}

	hotSpan := makeTimedSpan(500, now.Add(-1*time.Hour), "payments")
	if err := eng.WriteSpans(ctx, []model.Span{hotSpan}); err != nil {
		t.Fatalf("WriteSpans hot: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush hot: %v", err)
	}

	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		t.Fatalf("TierColdSegments: %v", err)
	}
	if tiered != 1 {
		t.Fatalf("expected 1 tiered segment, got %d", tiered)
	}
	if eng.SegmentCount() != 1 || eng.ColdSegmentCount() != 1 {
		t.Fatalf("expected 1 local + 1 cold segment, got local=%d cold=%d", eng.SegmentCount(), eng.ColdSegmentCount())
	}
	if store.putCalls.Load() != 1 {
		t.Fatalf("expected 1 object store Put, got %d", store.putCalls.Load())
	}

	diskSegs, err := listSegmentDirs(filepath.Join(dir, "segments"))
	if err != nil {
		t.Fatalf("listSegmentDirs: %v", err)
	}
	if len(diskSegs) != 1 {
		t.Fatalf("expected tiered segment dir deleted from local disk, got %d dirs", len(diskSegs))
	}

	rngBefore := store.rngCalls.Load()
	recentOnly, err := eng.QuerySpans(now.Add(-2*time.Hour).UnixNano(), now.UnixNano(), nil)
	if err != nil {
		t.Fatalf("QuerySpans recentOnly: %v", err)
	}
	if len(recentOnly) != 1 || recentOnly[0].TraceID != hotSpan.TraceID {
		t.Fatalf("unexpected recentOnly spans: %d", len(recentOnly))
	}
	if store.rngCalls.Load() != rngBefore {
		t.Fatalf("time-pruned query should make 0 GetRange calls to cold store, made %d", store.rngCalls.Load()-rngBefore)
	}

	foundCold, err := eng.FindTrace(coldSpans[7].TraceID)
	if err != nil {
		t.Fatalf("FindTrace cold: %v", err)
	}
	if len(foundCold) != 1 || foundCold[0].ServiceName != "payments" {
		t.Fatalf("FindTrace cold mismatch: %+v", foundCold)
	}
	if store.getCalls.Load() != 0 {
		t.Fatalf("cold reads should use GetRange only, never full Get; got %d Get calls", store.getCalls.Load())
	}

	rngBeforeMiss := store.rngCalls.Load()
	var missingTrace model.TraceID
	missingTrace[0] = 0xDE
	missingTrace[15] = 0xAD
	miss, err := eng.FindTrace(missingTrace)
	if err != nil || len(miss) != 0 {
		t.Fatalf("missing trace lookup failed: len=%d err=%v", len(miss), err)
	}
	if store.rngCalls.Load() != rngBeforeMiss {
		t.Fatalf("cached cold bloom filter should prune missing trace with 0 range calls, got %d", store.rngCalls.Load()-rngBeforeMiss)
	}

	expr := index.Eq("service", "payments")
	both, err := eng.QuerySpans(0, 0, &expr)
	if err != nil {
		t.Fatalf("QuerySpans payments: %v", err)
	}
	if len(both) != 2 {
		t.Fatalf("expected 2 payments spans across cold + local, got %d", len(both))
	}

	var logCount, metricCount int
	if err := eng.ScanLogs(func(l model.LogRecord) bool {
		logCount++
		return true
	}); err != nil {
		t.Fatalf("ScanLogs: %v", err)
	}
	if err := eng.ScanMetrics(func(m model.MetricPoint) bool {
		metricCount++
		return true
	}); err != nil {
		t.Fatalf("ScanMetrics: %v", err)
	}
	if logCount != 1 || metricCount != 1 {
		t.Fatalf("expected 1 cold log and 1 cold metric, got logs=%d metrics=%d", logCount, metricCount)
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               6 * time.Hour,
		RetentionDuration:           72 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen with cold store: %v", err)
	}
	defer eng2.Close()

	if eng2.SegmentCount() != 1 || eng2.ColdSegmentCount() != 1 {
		t.Fatalf("expected 1 local + 1 cold after reopen, got local=%d cold=%d", eng2.SegmentCount(), eng2.ColdSegmentCount())
	}
	foundAfterReopen, err := eng2.FindTrace(coldSpans[7].TraceID)
	if err != nil || len(foundAfterReopen) != 1 {
		t.Fatalf("FindTrace cold after reopen failed: len=%d err=%v", len(foundAfterReopen), err)
	}

	futureNow := now.Add(60 * time.Hour)
	expired, err := eng2.EnforceRetention(futureNow)
	if err != nil {
		t.Fatalf("EnforceRetention cold: %v", err)
	}
	if expired != 1 {
		t.Fatalf("expected 1 cold segment expired, got %d", expired)
	}
	if eng2.ColdSegmentCount() != 0 {
		t.Fatalf("expected 0 cold segments after retention, got %d", eng2.ColdSegmentCount())
	}
	if store.delCalls.Load() != 1 {
		t.Fatalf("expected 1 Delete on cold objstore, got %d", store.delCalls.Load())
	}
}
