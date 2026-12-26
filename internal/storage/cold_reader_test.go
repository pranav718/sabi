package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func coldSpans(n int) []model.Span {
	spans := make([]model.Span, n)
	for i := range spans {
		spans[i] = makeTimedSpan(i+1, time.Unix(1234, int64(i)), "gateway")
	}
	return spans
}

func coldFixture(t testing.TB) (*ColdSegmentReader, *countingStore, []model.Span) {
	t.Helper()
	spans := coldSpans(SpanGranuleRows + 13)
	logs := make([]model.LogRecord, 128)
	metrics := make([]model.MetricPoint, len(logs))
	for i := range logs {
		logs[i] = makeTimedLog(i, time.Unix(1234, int64(i)), "gateway")
		metrics[i] = makeTimedMetric(i, time.Unix(1234, int64(i)), "gateway")
	}
	reader, store := coldReaderFor(t, spans, logs, metrics)
	return reader, store, spans
}

func coldReaderFor(t testing.TB, spans []model.Span, logs []model.LogRecord, metrics []model.MetricPoint) (*ColdSegmentReader, *countingStore) {
	t.Helper()
	root := t.TempDir()
	store, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingStore{inner: store}
	dir, meta, err := WriteSegmentData(root, 1, spans, logs, metrics, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(filepath.Base(dir), segmentDataFile)
	reader := NewColdSegmentReader(counted, ManifestSegment{
		ObjectKey: key, Tier: TierCold, MinTime: meta.MinTime, MaxTime: meta.MaxTime,
		SpanCount: meta.SpanCount, LogCount: meta.LogCount, MetricCount: meta.MetricCount,
	})
	if _, err = reader.SpanIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	return reader, counted
}

func BenchmarkColdRanges(b *testing.B) {
	reader, store, spans := coldFixture(b)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		read func() (int, error)
		n    int
	}{
		{"trace", func() (int, error) {
			rows, err := reader.FindSpansByTraceID(ctx, spans[55].TraceID)
			return len(rows), err
		}, 1},
		{"selected", func() (int, error) {
			rows, err := reader.ReadSpansByRows(ctx, []uint32{1, 5, 128, 4095})
			return len(rows), err
		}, 4},
		{"logs", func() (int, error) { rows, err := reader.ReadLogs(ctx); return len(rows), err }, 128},
		{"metrics", func() (int, error) { rows, err := reader.ReadMetrics(ctx); return len(rows), err }, 128},
		{"scan", func() (int, error) { rows, err := reader.ReadSpans(ctx); return len(rows), err }, len(spans)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
			for b.Loop() {
				rows, err := tc.read()
				if err != nil || rows != tc.n {
					b.Fatalf("len=%d err=%v", rows, err)
				}
			}
			b.ReportMetric(float64(store.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
			b.ReportMetric(float64(store.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
		})
	}
}

func TestColdColumnRanges(t *testing.T) {
	reader, store, spans := coldFixture(t)
	ctx := t.Context()
	calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
	trace, err := reader.FindSpansByTraceID(ctx, spans[55].TraceID)
	if err != nil || !reflect.DeepEqual(trace, spans[55:56]) {
		t.Fatalf("trace mismatch: %v %v", trace, err)
	}
	if got := store.rngCalls.Load() - calls; got != 2 {
		t.Fatalf("trace ranges: %d", got)
	}
	size := store.rngBytes.Load() - bytes
	calls, bytes = store.rngCalls.Load(), store.rngBytes.Load()
	rows, err := reader.ReadSpansByRows(ctx, []uint32{55, 56})
	if err != nil || !reflect.DeepEqual(rows, spans[55:57]) {
		t.Fatalf("rows mismatch: %v %v", rows, err)
	}
	if store.rngCalls.Load()-calls != 1 || store.rngBytes.Load()-bytes != size {
		t.Fatal("expected one range and the same bytes as the trace lookup")
	}
	calls = store.rngCalls.Load()
	cross, err := reader.ReadSpansByRows(ctx, []uint32{SpanGranuleRows - 1, SpanGranuleRows, SpanGranuleRows + 1})
	if err != nil || store.rngCalls.Load()-calls != 2 || !reflect.DeepEqual(cross, spans[SpanGranuleRows-1:SpanGranuleRows+2]) {
		t.Fatalf("cross-granule mismatch: %v", err)
	}
	calls = store.rngCalls.Load()
	all, err := reader.ReadSpans(ctx)
	if err != nil || !reflect.DeepEqual(all, spans) || store.rngCalls.Load()-calls != 2 {
		t.Fatalf("full scan mismatch: %v", err)
	}
	logs, err := reader.ReadLogs(ctx)
	if err != nil || len(logs) != 128 || !reflect.DeepEqual(logs[7], makeTimedLog(7, time.Unix(1234, 7), "gateway")) {
		t.Fatalf("log mismatch: %v", err)
	}
	metrics, err := reader.ReadMetrics(ctx)
	if err != nil || len(metrics) != 128 || !reflect.DeepEqual(metrics[7], makeTimedMetric(7, time.Unix(1234, 7), "gateway")) {
		t.Fatalf("metric mismatch: %v", err)
	}
	if store.rngCalls.Load()-calls != 4 {
		t.Fatal("expected one range for logs and one for metrics")
	}
	if !reflect.DeepEqual(trace, spans[55:56]) || !reflect.DeepEqual(rows, spans[55:57]) {
		t.Fatal("subsequent reads changed earlier results")
	}
}

func TestColdLegacySpanLayout(t *testing.T) {
	const dir = "testdata/segment-7c53ef9"
	store, err := objstore.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingStore{inner: store}
	reader := NewColdSegmentReader(counted, ManifestSegment{ObjectKey: segmentDataFile, SpanCount: 3, Tier: TierCold})
	ctx := t.Context()
	if _, err := reader.SpanIndex(ctx); err != nil {
		t.Fatal(err)
	}

	want := []model.Span{
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, ServiceName: "cart", Name: "checkout", StartTime: 100, EndTime: 112},
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, ServiceName: "api", Name: "list", StartTime: 102, EndTime: 105},
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{3}, ParentSpanID: model.SpanID{1}, ServiceName: "db", Name: "select", StartTime: 104, EndTime: 109, Attributes: []model.Attribute{model.IntAttr("rows", 4)}},
	}
	calls := counted.rngCalls.Load()
	all, err := reader.ReadSpans(ctx)
	if err != nil || !reflect.DeepEqual(all, want) || counted.rngCalls.Load()-calls != 1 {
		t.Fatalf("legacy scan: %v, %d ranges, %v", all, counted.rngCalls.Load()-calls, err)
	}
	e := &Engine{coldSegments: []*ColdSegmentReader{reader}, active: NewMemtable()}
	checkProjection(t, e, 0, 0, nil)
	projected, err := e.TopologySpansContext(ctx, 0, 0)
	if err != nil || len(projected) != len(want) || projected[2].ParentSpanID != want[2].ParentSpanID || projected[2].ServiceName != "db" {
		t.Fatalf("legacy topology: %v, %v", projected, err)
	}
	trace := []model.Span{want[0], want[2]}
	calls = counted.rngCalls.Load()
	rows, err := reader.ReadSpansByRows(ctx, []uint32{0, 2})
	if err != nil || !reflect.DeepEqual(rows, trace) || counted.rngCalls.Load()-calls != 1 {
		t.Fatalf("legacy rows: %v, %d ranges, %v", rows, counted.rngCalls.Load()-calls, err)
	}
	calls = counted.rngCalls.Load()
	got, err := reader.FindSpansByTraceID(ctx, trace[0].TraceID)
	if err != nil || !reflect.DeepEqual(got, trace) || counted.rngCalls.Load()-calls != 3 {
		t.Fatalf("legacy trace: %v, %d ranges, %v", got, counted.rngCalls.Load()-calls, err)
	}
}

type rangeHook struct {
	objstore.Store
	after func([]byte) ([]byte, error)
}

func (h rangeHook) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	data, err := h.Store.GetRange(ctx, key, offset, length)
	if err != nil {
		return nil, err
	}
	return h.after(data)
}

type failLargeRange struct{ objstore.Store }

func (store failLargeRange) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if length > 4<<20 {
		return nil, context.DeadlineExceeded
	}
	return store.Store.GetRange(ctx, key, offset, length)
}

func TestColdFallbackReadError(t *testing.T) {
	reader, store, _ := coldFixture(t)
	reader.store = failLargeRange{store}
	block := reader.meta.Blocks[granuleBlockName(colLogTraceID, 0)]
	block.Length = (4 << 20) + 1
	reader.meta.Blocks[granuleBlockName(colLogTraceID, 0)] = block
	if _, err := reader.ReadLogs(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("large column timeout: %v", err)
	}
}

func TestColdRangeErrors(t *testing.T) {
	reader, store, spans := coldFixture(t)
	for _, tc := range []struct {
		name   string
		want   error
		change func([]byte) ([]byte, error)
	}{
		{"short", ErrCorruptSegment, func(b []byte) ([]byte, error) { return b[:len(b)-1], nil }},
		{"checksum", ErrCorruptSegment, func(b []byte) ([]byte, error) { b[len(b)-1] ^= 1; return b, nil }},
		{"timeout", context.DeadlineExceeded, func([]byte) ([]byte, error) { return nil, context.DeadlineExceeded }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader.store = rangeHook{store, tc.change}
			if _, err := reader.ReadSpansByRows(t.Context(), []uint32{1}); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			calls := store.rngCalls.Load()
			reader.store = rangeHook{store, func(b []byte) ([]byte, error) {
				if store.rngCalls.Load()-calls == 2 {
					return tc.change(b)
				}
				return b, nil
			}}
			if _, err := reader.FindSpansByTraceID(t.Context(), spans[55].TraceID); !errors.Is(err, tc.want) {
				t.Fatalf("trace second read: got %v, want %v", err, tc.want)
			}
			if got := store.rngCalls.Load() - calls; got != 2 {
				t.Fatalf("trace second read ranges: %d", got)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader.store = rangeHook{store, func(b []byte) ([]byte, error) { cancel(); return b, nil }}
	if _, err := reader.ReadLogs(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want canceled", err)
	}
}

func TestColdRecordsOwnDecodedValues(t *testing.T) {
	root := t.TempDir()
	store, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	logs := make([]model.LogRecord, 128)
	metrics := make([]model.MetricPoint, len(logs))
	for i := range logs {
		ts := time.Unix(1234, int64(i))
		logs[i] = makeTimedLog(i, ts, "api")
		logs[i].TraceID = model.TraceID{0: byte(i), 15: 0xaa}
		logs[i].SpanID = model.SpanID{0: 0xbb, 7: byte(i)}
		metrics[i] = makeTimedMetric(i, ts, "worker")
	}
	dir, meta, err := WriteSegmentData(root, 1, nil, logs, metrics, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	reader := NewColdSegmentReader(store, ManifestSegment{ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile), LogCount: meta.LogCount, MetricCount: meta.MetricCount, Tier: TierCold})
	gotLogs, err := reader.ReadLogs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	gotMetrics, err := reader.ReadMetrics(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadLogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotLogs, logs) {
		t.Fatal("log data changed across cold reads")
	}
	if !reflect.DeepEqual(gotMetrics, metrics) {
		t.Fatal("metric data changed across cold reads")
	}
}

func TestColdConcurrentIndexLoads(t *testing.T) {
	warmed, store, _ := coldFixture(t)
	start := store.rngCalls.Load()
	synctest.Test(t, func(t *testing.T) {
		reader := NewColdSegmentReader(&latencyStore{inner: store, rtt: time.Second}, warmed.manifestSeg)
		defer reader.DecRef()
		leader, cancelLeader := context.WithCancel(t.Context())
		defer cancelLeader()
		leaderDone := make(chan error, 1)
		go func() { _, err := reader.SpanIndex(leader); leaderDone <- err }()
		synctest.Wait() // The first request is blocked in Stat.
		waiter, cancelWaiter := context.WithCancel(t.Context())
		defer cancelWaiter()
		waiterDone := make(chan error, 1)
		go func() { _, err := reader.SpanIndex(waiter); waiterDone <- err }()
		const queries = 8
		results := make(chan error, queries)
		for i := range queries {
			go func() {
				if i%2 == 0 {
					idx, err := reader.SpanIndex(t.Context())
					if err == nil && (idx == nil || idx.RowCount != warmed.manifestSeg.SpanCount) {
						t.Error("missing span index")
					}
					results <- err
				} else {
					idx, err := reader.LogIndex(t.Context())
					if err == nil && (idx == nil || idx.RowCount != warmed.manifestSeg.LogCount) {
						t.Error("missing log index")
					}
					results <- err
				}
			}()
		}
		synctest.Wait()
		cancelWaiter()
		synctest.Wait()
		select {
		case err := <-waiterDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter: %v", err)
			}
		default:
			t.Fatal("canceled waiter still blocked on the loader")
		}
		cancelLeader()
		if err := <-leaderDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("loader: %v", err)
		}
		for range queries {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if n := store.rngCalls.Load() - start; n != 4 {
			t.Fatalf("got %d ranges, want one trailer, footer, span index and log index", n)
		}
	})
}
