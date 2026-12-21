package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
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
	reader := NewColdSegmentReader(counted, ManifestSegment{ObjectKey: key, SpanCount: meta.SpanCount, LogCount: meta.LogCount, MetricCount: meta.MetricCount, Tier: TierCold})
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
	if got := store.rngCalls.Load() - calls; got != 3 {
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
	cross, err := reader.ReadSpansByRows(ctx, []uint32{SpanGranuleRows - 1, SpanGranuleRows, SpanGranuleRows + 1})
	if err != nil || !reflect.DeepEqual(cross, spans[SpanGranuleRows-1:SpanGranuleRows+2]) {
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
	block := reader.meta.Blocks[colLogTraceID]
	block.Length = (4 << 20) + 1
	reader.meta.Blocks[colLogTraceID] = block
	if _, err := reader.ReadLogs(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("large column timeout: %v", err)
	}
}

func TestColdRangeErrors(t *testing.T) {
	reader, store, _ := coldFixture(t)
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
