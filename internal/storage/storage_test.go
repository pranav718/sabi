package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

var _ ingest.Sink = (*Engine)(nil)

func makeSpan(seq int) model.Span {
	var tid model.TraceID
	var sid model.SpanID
	var pid model.SpanID
	tid[0] = byte(seq >> 8)
	tid[15] = byte(seq / 4)
	sid[0] = byte(seq >> 8)
	sid[7] = byte(seq)
	pid[7] = byte(seq / 4)

	services := []string{"gateway", "checkout", "payments", "inventory", "auth"}
	ops := []string{"GET /orders", "POST /checkout", "POST /charge", "SELECT items", "POST /verify"}
	status := model.StatusOk
	msg := ""
	httpCode := int64(200)
	if seq%25 == 0 {
		status = model.StatusError
		msg = "upstream timeout"
		httpCode = 504
	}
	start := int64(1733400000000000000) + int64(seq)*1_000_000
	return model.Span{
		TraceID:      tid,
		SpanID:       sid,
		ParentSpanID: pid,
		ServiceName:  services[seq%len(services)],
		Name:         ops[seq%len(ops)],
		StartTime:    start,
		EndTime:      start + int64(5_000_000+(seq%40)*250_000),
		Kind:         model.SpanKindServer,
		Status:       status,
		StatusMsg:    msg,
		Attributes: []model.Attribute{
			model.StringAttr("http.method", "POST"),
			model.IntAttr("http.status_code", httpCode),
			model.FloatAttr("db.pool.util", 0.25+float64(seq%10)*0.05),
			model.BoolAttr("retry", seq%10 == 0),
			model.IntAttr("seq", int64(seq)),
		},
	}
}

func TestMemtableInsertScan(t *testing.T) {
	m := NewMemtable()
	spans := []model.Span{makeSpan(1), makeSpan(2), makeSpan(3)}
	logs := []model.LogRecord{
		{
			Timestamp:    1733400001000000000,
			ObservedTime: 1733400001001000000,
			ServiceName:  "checkout",
			Severity:     model.SeverityError,
			SeverityText: "ERROR",
			Body:         "payment failed",
			Attributes:   []model.Attribute{model.StringAttr("code", "E42")},
		},
	}
	metrics := []model.MetricPoint{
		{
			Timestamp:   1733400002000000000,
			Name:        "cpu.usage",
			ServiceName: "gateway",
			Type:        model.MetricGauge,
			Value:       0.64,
		},
	}

	m.InsertSpans(10, spans)
	m.InsertLogs(11, logs)
	m.InsertMetrics(12, metrics)

	if m.Count() != 5 {
		t.Fatalf("Count = %d, want 5", m.Count())
	}
	if m.MinLSN() != 10 || m.MaxLSN() != 12 {
		t.Fatalf("LSN range = [%d, %d], want [10, 12]", m.MinLSN(), m.MaxLSN())
	}
	if m.ApproxBytes() <= 0 {
		t.Fatalf("ApproxBytes = %d, want > 0", m.ApproxBytes())
	}

	var gotSpans []model.Span
	m.ScanSpans(func(s model.Span) bool {
		gotSpans = append(gotSpans, s)
		return len(gotSpans) < 2
	})
	if len(gotSpans) != 2 {
		t.Fatalf("early-stopped ScanSpans got %d, want 2", len(gotSpans))
	}

	var logCount, metricCount int
	m.ScanLogs(func(model.LogRecord) bool { logCount++; return true })
	m.ScanMetrics(func(model.MetricPoint) bool { metricCount++; return true })
	if logCount != 1 || metricCount != 1 {
		t.Fatalf("counts logs=%d metrics=%d, want 1 each", logCount, metricCount)
	}
}

func TestMemtableRotationNonBlocking(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:      wal.SyncOff,
		FlushBytes:    1024,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	flushStarted := make(chan struct{})
	releaseFlush := make(chan struct{})
	var hooked bool
	eng.mu.Lock()
	eng.beforeFlush = func() {
		if !hooked {
			hooked = true
			close(flushStarted)
			<-releaseFlush
		}
	}
	eng.mu.Unlock()

	ctx := context.Background()
	initial := make([]model.Span, 12)
	for i := range initial {
		initial[i] = makeSpan(i + 1)
	}
	if err := eng.WriteSpans(ctx, initial); err != nil {
		t.Fatalf("initial WriteSpans failed: %v", err)
	}

	select {
	case <-flushStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("background flush did not start after rotation")
	}

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- eng.WriteSpans(ctx, []model.Span{makeSpan(100), makeSpan(101)})
	}()

	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("write during flush failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		close(releaseFlush)
		t.Fatal("WriteSpans blocked while background flush was in progress")
	}

	close(releaseFlush)
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	var count int
	if err := eng.ScanSpans(func(model.Span) bool { count++; return true }); err != nil {
		t.Fatalf("ScanSpans failed: %v", err)
	}
	if count != 14 {
		t.Fatalf("total spans = %d, want 14", count)
	}
	if eng.SegmentCount() < 2 {
		t.Fatalf("SegmentCount = %d, want >= 2", eng.SegmentCount())
	}
}

func TestSegmentWriteRead(t *testing.T) {
	dir := t.TempDir()
	spans := []model.Span{makeSpan(1), makeSpan(2), makeSpan(3)}
	spans[1].Attributes = nil
	spans[2].Name = "GET /café"

	logs := []model.LogRecord{
		{
			Timestamp:    1733400001000000000,
			ObservedTime: 1733400001005000000,
			TraceID:      spans[0].TraceID,
			SpanID:       spans[0].SpanID,
			ServiceName:  "payments",
			Severity:     model.SeverityWarn,
			SeverityText: "WARN",
			Body:         "slow query",
			Attributes:   []model.Attribute{model.StringAttr("db", "pg"), model.BoolAttr("cached", false)},
		},
	}
	metrics := []model.MetricPoint{
		{
			Timestamp:   1733400002000000000,
			Name:        "latency.ms",
			ServiceName: "gateway",
			Type:        model.MetricHistogram,
			Value:       math.NaN(),
			Attributes:  []model.Attribute{model.FloatAttr("p99", math.Copysign(0, -1))},
		},
		{
			Timestamp:   1733400003000000000,
			Name:        "mem.bytes",
			ServiceName: "gateway",
			Type:        model.MetricGauge,
			Value:       math.Inf(1),
		},
	}

	segDir, meta, err := WriteSegmentData(dir, 7, spans, logs, metrics, 10, 25)
	if err != nil {
		t.Fatalf("WriteSegmentData failed: %v", err)
	}
	if meta.ID != 7 || meta.MinLSN != 10 || meta.MaxLSN != 25 {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	sr, err := OpenSegment(segDir)
	if err != nil {
		t.Fatalf("OpenSegment failed: %v", err)
	}
	defer sr.Close()

	gotSpans, err := sr.ReadSpans()
	if err != nil {
		t.Fatalf("ReadSpans failed: %v", err)
	}
	if !reflect.DeepEqual(gotSpans, spans) {
		t.Fatalf("spans mismatch:\ngot:  %+v\nwant: %+v", gotSpans, spans)
	}

	gotLogs, err := sr.ReadLogs()
	if err != nil {
		t.Fatalf("ReadLogs failed: %v", err)
	}
	if !reflect.DeepEqual(gotLogs, logs) {
		t.Fatalf("logs mismatch:\ngot:  %+v\nwant: %+v", gotLogs, logs)
	}

	gotMetrics, err := sr.ReadMetrics()
	if err != nil {
		t.Fatalf("ReadMetrics failed: %v", err)
	}
	if len(gotMetrics) != len(metrics) {
		t.Fatalf("metrics len = %d, want %d", len(gotMetrics), len(metrics))
	}
	if math.Float64bits(gotMetrics[0].Value) != math.Float64bits(metrics[0].Value) {
		t.Fatalf("metric[0] NaN bits mismatch")
	}
	if math.Float64bits(gotMetrics[0].Attributes[0].FltVal) != math.Float64bits(metrics[0].Attributes[0].FltVal) {
		t.Fatalf("metric[0] -0.0 attr bits mismatch")
	}
	if math.Float64bits(gotMetrics[1].Value) != math.Float64bits(metrics[1].Value) {
		t.Fatalf("metric[1] +Inf bits mismatch")
	}
}

func TestSegmentFooterCorruption(t *testing.T) {
	dir := t.TempDir()
	segDir, _, err := WriteSegmentData(dir, 1, []model.Span{makeSpan(1), makeSpan(2)}, nil, nil, 1, 2)
	if err != nil {
		t.Fatalf("WriteSegmentData failed: %v", err)
	}
	origPath := filepath.Join(segDir, segmentDataFile)
	origBytes, err := os.ReadFile(origPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}

	cases := []struct {
		name      string
		mutate    func(b []byte)
		failOnNew bool
	}{
		{
			name:      "bad-header-magic",
			mutate:    func(b []byte) { b[0] ^= 0xFF },
			failOnNew: true,
		},
		{
			name:      "bad-footer-magic",
			mutate:    func(b []byte) { b[len(b)-1] ^= 0xFF },
			failOnNew: true,
		},
		{
			name:      "bad-footer-crc",
			mutate:    func(b []byte) { b[len(b)-10] ^= 0xFF },
			failOnNew: true,
		},
		{
			name:      "bad-footer-json-byte",
			mutate:    func(b []byte) { b[len(b)-segmentTrailerSize-5] ^= 0xFF },
			failOnNew: true,
		},
		{
			name:      "bad-block-payload-byte",
			mutate:    func(b []byte) { b[len(segmentHeaderMagic)+2] ^= 0xFF },
			failOnNew: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := t.TempDir()
			corrupt := append([]byte(nil), origBytes...)
			tc.mutate(corrupt)
			if err := os.WriteFile(filepath.Join(sub, segmentDataFile), corrupt, 0o644); err != nil {
				t.Fatalf("WriteFile failed: %v", err)
			}

			sr, err := OpenSegment(sub)
			if tc.failOnNew {
				if !errors.Is(err, ErrCorruptSegment) {
					if sr != nil {
						_ = sr.Close()
					}
					t.Fatalf("OpenSegment err = %v, want %v", err, ErrCorruptSegment)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected OpenSegment err: %v", err)
			}
			defer sr.Close()
			if _, err := sr.ReadSpans(); !errors.Is(err, ErrCorruptSegment) {
				t.Fatalf("ReadSpans err = %v, want %v", err, ErrCorruptSegment)
			}
		})
	}
}

func TestSegmentTmpDirCleanup(t *testing.T) {
	dir := t.TempDir()
	tmpSeg := filepath.Join(dir, "segments", segmentDirName(99)+segmentTmpSuffix)
	if err := os.MkdirAll(tmpSeg, 0o755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpSeg, segmentDataFile), []byte("partial"), 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	eng, err := Open(dir, Options{SyncMode: wal.SyncOff})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	if _, err := os.Stat(tmpSeg); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected tmp segment dir to be removed, stat err = %v", err)
	}
}

func TestEngineRestartNoLoss(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	eng, err := Open(dir, Options{SyncMode: wal.SyncAlways, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	for i := 1; i <= 30; i++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(i)}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	for i := 31; i <= 50; i++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(i)}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
	}
	if err := eng.WriteLogs(ctx, []model.LogRecord{{Timestamp: 100, ServiceName: "auth", Body: "ok"}}); err != nil {
		t.Fatalf("WriteLogs failed: %v", err)
	}
	if err := eng.WriteMetrics(ctx, []model.MetricPoint{{Timestamp: 200, Name: "rps", ServiceName: "gateway", Type: model.MetricSum, Value: 42}}); err != nil {
		t.Fatalf("WriteMetrics failed: %v", err)
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	eng2, err := Open(dir, Options{SyncMode: wal.SyncAlways, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()

	seen := make(map[int64]int)
	if err := eng2.ScanSpans(func(s model.Span) bool {
		attr, ok := model.FindAttr(s.Attributes, "seq")
		if !ok {
			t.Fatalf("missing seq attr")
		}
		seen[attr.IntVal]++
		return true
	}); err != nil {
		t.Fatalf("ScanSpans failed: %v", err)
	}
	if len(seen) != 50 {
		t.Fatalf("recovered %d unique spans, want 50", len(seen))
	}
	for i := int64(1); i <= 50; i++ {
		if seen[i] != 1 {
			t.Fatalf("span seq %d count = %d, want 1", i, seen[i])
		}
	}

	var logs, metrics int
	_ = eng2.ScanLogs(func(model.LogRecord) bool { logs++; return true })
	_ = eng2.ScanMetrics(func(model.MetricPoint) bool { metrics++; return true })
	if logs != 1 || metrics != 1 {
		t.Fatalf("recovered logs=%d metrics=%d, want 1 each", logs, metrics)
	}
}

func TestEngineRestartNoDuplicates(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	eng, err := Open(dir, Options{
		SyncMode:       wal.SyncAlways,
		WALSegmentSize: 1024,
		FlushInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	eng.mu.Lock()
	eng.skipWALPrune = true
	eng.mu.Unlock()

	for i := 1; i <= 40; i++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(i)}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	for i := 41; i <= 60; i++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(i)}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	eng2, err := Open(dir, Options{SyncMode: wal.SyncAlways, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()

	counts := make(map[int64]int)
	total := 0
	if err := eng2.ScanSpans(func(s model.Span) bool {
		total++
		attr, _ := model.FindAttr(s.Attributes, "seq")
		counts[attr.IntVal]++
		return true
	}); err != nil {
		t.Fatalf("ScanSpans failed: %v", err)
	}
	if total != 60 || len(counts) != 60 {
		t.Fatalf("total=%d unique=%d, want 60 each (duplicate WAL replay detected)", total, len(counts))
	}
	for i := int64(1); i <= 60; i++ {
		if counts[i] != 1 {
			t.Fatalf("seq %d appeared %d times, want 1", i, counts[i])
		}
	}
}

func TestCompressionRatio(t *testing.T) {
	const n = 10000
	rng := rand.New(rand.NewPCG(42, 99))
	spans := make([]model.Span, n)
	var curTrace model.TraceID
	var rootSpan model.SpanID
	for i := 0; i < n; i++ {
		s := makeSpan(i + 1)
		if i%4 == 0 {
			fillRandBytes(rng, curTrace[:])
			fillRandBytes(rng, rootSpan[:])
			s.TraceID = curTrace
			s.SpanID = rootSpan
			s.ParentSpanID = model.SpanID{}
		} else {
			s.TraceID = curTrace
			fillRandBytes(rng, s.SpanID[:])
			s.ParentSpanID = rootSpan
		}
		spans[i] = s
	}

	rawJSON, err := json.Marshal(spans)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	dir := t.TempDir()
	segDir, _, err := WriteSegmentData(dir, 1, spans, nil, nil, 1, n)
	if err != nil {
		t.Fatalf("WriteSegmentData failed: %v", err)
	}
	st, err := os.Stat(filepath.Join(segDir, segmentDataFile))
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}

	ratio := float64(len(rawJSON)) / float64(st.Size())
	t.Logf("10k spans (random IDs): rawJSON=%d bytes, segment=%d bytes, ratio=%.2fx", len(rawJSON), st.Size(), ratio)
	if ratio <= 8.0 {
		t.Fatalf("compression ratio = %.2fx, want > 8.0x", ratio)
	}
}

func fillRandBytes(rng *rand.Rand, dst []byte) {
	for i := 0; i < len(dst); i += 8 {
		v := rng.Uint64()
		for j := 0; j < 8 && i+j < len(dst); j++ {
			dst[i+j] = byte(v >> (j * 8))
		}
	}
}

func BenchmarkIngestEndToEnd(b *testing.B) {
	const batchSize = 100
	batch := make([]model.Span, batchSize)
	for i := range batch {
		batch[i] = makeSpan(i + 1)
	}

	dir := b.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:      wal.SyncBatch,
		FlushBytes:    16 << 20,
		FlushInterval: 30 * time.Second,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	for i := 0; i < b.N; i++ {
		if err := eng.WriteSpans(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	b.StopTimer()

	totalSpans := float64(b.N * batchSize)
	if elapsed > 0 {
		b.ReportMetric(totalSpans/elapsed.Seconds(), "spans/sec")
	}
	if err := eng.Flush(); err != nil {
		b.Fatal(err)
	}
}

func TestQuerySpanBatchOwnership(t *testing.T) {
	e, err := Open(t.TempDir(), Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	check := func(n int) {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			rows, err := e.QuerySpans(0, 0, nil)
			if err != nil || len(rows) != n {
				t.Fatalf("got %d spans, want %d, err=%v", len(rows), n, err)
			}
			for i := range rows {
				if rows[i].SpanID != makeSpan(i+1).SpanID {
					t.Fatalf("pass %d row %d: unexpected ID %v", pass, i, rows[i].SpanID)
				}
				rows[i] = model.Span{}
			}
		}
	}
	check(0)
	for i := 1; i <= 3; i++ {
		if err := e.WriteSpans(t.Context(), []model.Span{makeSpan(i)}); err != nil {
			t.Fatal(err)
		}
		check(i)
		if err := e.Flush(); err != nil {
			t.Fatal(err)
		}
		check(i)
	}
}

func TestQueryDoesNotRetainFilteredSegment(t *testing.T) {
	e, err := Open(t.TempDir(), Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	rows := make([]model.Span, 256)
	for i := range rows {
		rows[i] = makeSpan(i + 1)
	}
	if err := e.WriteSpans(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := e.QuerySpans(0, rows[0].StartTime, nil)
	if err != nil || len(got) != 1 || got[0].SpanID != rows[0].SpanID {
		t.Fatalf("got %d rows, err=%v", len(got), err)
	}
	if cap(got) >= len(rows) {
		t.Fatal("single result retains the whole segment")
	}
}

func TestEngineGroupCommit(t *testing.T) {
	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  16 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	const workers = 32
	var appended atomic.Int32
	releaseSync := make(chan struct{})
	eng.beforeWaitSync = func() {
		if appended.Add(1) == workers {
			close(releaseSync)
		}
		<-releaseSync
	}

	var ready sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})
	errCh := make(chan error, workers)
	var done sync.WaitGroup
	done.Add(workers)

	ctx := context.Background()
	for i := 0; i < workers; i++ {
		seq := i + 1
		go func() {
			defer done.Done()
			span := makeSpan(seq)
			ready.Done()
			<-start
			errCh <- eng.WriteSpans(ctx, []model.Span{span})
		}()
	}

	ready.Wait()
	close(start)
	done.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
	}

	st := eng.Stats()
	if st.WALSyncs != 1 {
		t.Fatalf("WALSyncs = %d, want 1", st.WALSyncs)
	}

	got, err := eng.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans failed: %v", err)
	}
	if len(got) != workers {
		t.Fatalf("QuerySpans len = %d, want %d", len(got), workers)
	}
	seen := make(map[int64]bool, workers)
	for _, s := range got {
		attr, ok := model.FindAttr(s.Attributes, "seq")
		if !ok {
			t.Fatalf("missing seq attr")
		}
		seen[attr.IntVal] = true
	}
	if len(seen) != workers {
		t.Fatalf("unique spans = %d, want %d", len(seen), workers)
	}
}

func TestEngineFlushFailureRecovers(t *testing.T) {
	dir := t.TempDir()
	var errMu sync.Mutex
	var ops []string
	var errs []error
	errNotified := make(chan struct{}, 4)

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
		OnError: func(op string, err error) {
			errMu.Lock()
			ops = append(ops, op)
			errs = append(errs, err)
			errMu.Unlock()
			select {
			case errNotified <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	ctx := context.Background()
	firstBatch := []model.Span{makeSpan(1), makeSpan(2), makeSpan(3)}
	if err := eng.WriteSpans(ctx, firstBatch); err != nil {
		t.Fatalf("WriteSpans firstBatch failed: %v", err)
	}

	segDir := filepath.Join(dir, "segments")
	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove segments dir: %v", err)
	}
	if err := os.WriteFile(segDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("write blocker file: %v", err)
	}

	if err := eng.Flush(); err == nil {
		t.Fatalf("expected Flush error when segments path is blocked")
	}

	st := eng.Stats()
	if st.FlushErrors < 1 {
		t.Fatalf("FlushErrors = %d, want >= 1", st.FlushErrors)
	}
	if !st.Degraded {
		t.Fatalf("Degraded = false, want true")
	}
	if !strings.HasPrefix(st.LastError, "flush: ") {
		t.Fatalf("LastError = %q, want flush prefix", st.LastError)
	}
	select {
	case <-errNotified:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async OnError callback")
	}
	errMu.Lock()
	gotOps := append([]string(nil), ops...)
	gotErrs := append([]error(nil), errs...)
	errMu.Unlock()
	if len(gotOps) == 0 || gotOps[0] != "flush" || gotErrs[0] == nil {
		t.Fatalf("OnError got ops=%v errs=%v, want flush error", gotOps, gotErrs)
	}

	gotTrace, err := eng.FindTrace(firstBatch[0].TraceID)
	if err != nil {
		t.Fatalf("FindTrace while degraded failed: %v", err)
	}
	if len(gotTrace) == 0 {
		t.Fatalf("FindTrace lost spans in flushing slot after flush failure")
	}
	gotAll, err := eng.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans while degraded failed: %v", err)
	}
	if len(gotAll) != 3 {
		t.Fatalf("QuerySpans while degraded = %d, want 3", len(gotAll))
	}

	secondBatch := []model.Span{makeSpan(4), makeSpan(5)}
	if err := eng.WriteSpans(ctx, secondBatch); err != nil {
		t.Fatalf("WriteSpans while degraded failed: %v", err)
	}

	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove blocker file: %v", err)
	}
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("recreate segments dir: %v", err)
	}

	if err := eng.Flush(); err != nil {
		t.Fatalf("recovery Flush failed: %v", err)
	}

	st = eng.Stats()
	if st.Degraded {
		t.Fatalf("Degraded = true after recovery flush, want false")
	}
	if eng.SegmentCount() < 2 {
		t.Fatalf("SegmentCount = %d, want >= 2", eng.SegmentCount())
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()

	reopened, err := eng2.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans after reopen failed: %v", err)
	}
	if len(reopened) != 5 {
		t.Fatalf("reopened span count = %d, want 5", len(reopened))
	}
	seen := make(map[int64]int, 5)
	for _, s := range reopened {
		attr, ok := model.FindAttr(s.Attributes, "seq")
		if !ok {
			t.Fatalf("missing seq attr")
		}
		seen[attr.IntVal]++
	}
	for seq := int64(1); seq <= 5; seq++ {
		if seen[seq] != 1 {
			t.Fatalf("seq %d count = %d, want 1", seq, seen[seq])
		}
	}
}

func TestEngineBackpressureReturnsFlushError(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  512,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	segDir := filepath.Join(dir, "segments")
	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove segments dir: %v", err)
	}
	if err := os.WriteFile(segDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("write blocker file: %v", err)
	}

	ctx := context.Background()
	batch1 := make([]model.Span, 10)
	for i := range batch1 {
		batch1[i] = makeSpan(i + 1)
	}
	if err := eng.WriteSpans(ctx, batch1); err != nil {
		t.Fatalf("first WriteSpans failed: %v", err)
	}

	batch2 := make([]model.Span, 20)
	for i := range batch2 {
		batch2[i] = makeSpan(100 + i)
	}
	if err := eng.WriteSpans(ctx, batch2); err != nil {
		t.Fatalf("second WriteSpans failed: %v", err)
	}

	batch3 := make([]model.Span, 5)
	for i := range batch3 {
		batch3[i] = makeSpan(200 + i)
	}
	done := make(chan error, 1)
	go func() {
		done <- eng.WriteSpans(ctx, batch3)
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("expected backpressure WriteSpans to return flush error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WriteSpans hung under backpressure after flush failure")
	}

	checkNoRejected := func(label string, spans []model.Span) {
		t.Helper()
		if len(spans) != len(batch1)+len(batch2) {
			t.Fatalf("%s span count = %d, want %d", label, len(spans), len(batch1)+len(batch2))
		}
		for _, s := range spans {
			attr, ok := model.FindAttr(s.Attributes, "seq")
			if !ok {
				t.Fatalf("%s missing seq attr", label)
			}
			if attr.IntVal >= 200 && attr.IntVal < 205 {
				t.Fatalf("%s contains rejected span seq %d", label, attr.IntVal)
			}
		}
	}

	memSpans, err := eng.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans before recovery failed: %v", err)
	}
	checkNoRejected("memory", memSpans)

	walMem := NewMemtable()
	if err := wal.Replay(filepath.Join(dir, "wal"), 1, func(lsn uint64, payload []byte) error {
		return applyWALBatch(walMem, lsn, payload)
	}); err != nil {
		t.Fatalf("wal.Replay failed: %v", err)
	}
	checkNoRejected("wal", walMem.snapshot().spans)

	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove blocker file: %v", err)
	}
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("recreate segments dir: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("recovery Flush failed: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  512,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()

	reopened, err := eng2.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans after reopen failed: %v", err)
	}
	checkNoRejected("reopened", reopened)
}

func TestEngineOnErrorCanCallFlush(t *testing.T) {
	dir := t.TempDir()
	var engPtr atomic.Pointer[Engine]
	var once sync.Once
	cbDone := make(chan error, 1)

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
		OnError: func(op string, err error) {
			if op != "flush" {
				return
			}
			once.Do(func() {
				e := engPtr.Load()
				cbDone <- e.Flush()
			})
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	engPtr.Store(eng)

	segDir := filepath.Join(dir, "segments")
	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove segments dir: %v", err)
	}
	if err := os.WriteFile(segDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("write blocker file: %v", err)
	}

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(1)}); err != nil {
		t.Fatalf("WriteSpans failed: %v", err)
	}
	if err := eng.Flush(); err == nil {
		t.Fatal("expected initial Flush error")
	}

	select {
	case cbErr := <-cbDone:
		if cbErr == nil {
			t.Fatal("expected nested Flush in OnError to return flush error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnError calling Flush deadlocked")
	}

	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove blocker file: %v", err)
	}
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("recreate segments dir: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("recovery Flush failed: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestEngineSyncAlwaysManifestDoesNotOutrunWAL(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	for i := 1; i <= 10; i++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(i)}); err != nil {
			t.Fatalf("WriteSpans %d failed: %v", i, err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	beforeManifest, ok, err := loadManifest(dir)
	if err != nil || !ok {
		t.Fatalf("loadManifest failed: ok=%v err=%v", ok, err)
	}
	if beforeManifest.MaxLSN != 10 {
		t.Fatalf("manifest MaxLSN = %d, want 10", beforeManifest.MaxLSN)
	}

	eng.writeMu.Lock()
	eng.active.InsertSpans(eng.wal.LastLSN()+100, []model.Span{makeSpan(999)})
	eng.writeMu.Unlock()

	if err := eng.Flush(); err == nil {
		t.Fatal("expected Flush to fail when memtable LSN exceeds durable WAL")
	}
	afterManifest, ok, err := loadManifest(dir)
	if err != nil || !ok {
		t.Fatalf("loadManifest after failed flush: ok=%v err=%v", ok, err)
	}
	if afterManifest.MaxLSN != 10 || len(afterManifest.Segments) != len(beforeManifest.Segments) {
		t.Fatalf("manifest advanced past unsynced WAL: %+v", afterManifest)
	}

	_ = eng.Close()

	walDir := filepath.Join(dir, "wal")
	walEntries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir wal: %v", err)
	}
	for _, entry := range walEntries {
		if err := os.Remove(filepath.Join(walDir, entry.Name())); err != nil {
			t.Fatalf("remove wal file: %v", err)
		}
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen after wal reset failed: %v", err)
	}
	if err := eng2.WriteSpans(ctx, []model.Span{makeSpan(11)}); err != nil {
		t.Fatalf("WriteSpans 11 failed: %v", err)
	}
	if got := eng2.wal.LastLSN(); got <= 10 {
		t.Fatalf("WAL reused LSN <= manifest MaxLSN: got %d, want > 10", got)
	}
	if err := eng2.Close(); err != nil {
		t.Fatalf("Close eng2 failed: %v", err)
	}

	eng3, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen eng3 failed: %v", err)
	}
	defer eng3.Close()

	gotSpans, err := eng3.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatalf("QuerySpans eng3 failed: %v", err)
	}
	if len(gotSpans) != 11 {
		t.Fatalf("recovered span count = %d, want 11", len(gotSpans))
	}
}

func TestEngineOnErrorCanCallClose(t *testing.T) {
	dir := t.TempDir()
	var engPtr atomic.Pointer[Engine]
	var once sync.Once
	closedCh := make(chan error, 1)

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
		OnError: func(op string, err error) {
			if op != "flush" {
				return
			}
			once.Do(func() {
				e := engPtr.Load()
				closedCh <- e.Close()
			})
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	engPtr.Store(eng)

	segDir := filepath.Join(dir, "segments")
	if err := os.Remove(segDir); err != nil {
		t.Fatalf("remove segments dir: %v", err)
	}
	if err := os.WriteFile(segDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("write blocker file: %v", err)
	}

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(1)}); err != nil {
		t.Fatalf("WriteSpans failed: %v", err)
	}
	if err := eng.Flush(); err == nil {
		t.Fatal("expected initial Flush error")
	}

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("OnError calling Close deadlocked")
	}

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(2)}); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("WriteSpans after Close in OnError = %v, want ErrEngineClosed", err)
	}
}

func TestEngineSplitBatchAtomicAdmission(t *testing.T) {
	chunk512K := strings.Repeat("x", 512*1024)
	makeLargeSpan := func(seq int, numChunks int) model.Span {
		s := makeSpan(seq)
		for i := 0; i < numChunks; i++ {
			s.Attributes = append(s.Attributes, model.StringAttr(fmt.Sprintf("blob-%d", i), chunk512K))
		}
		return s
	}

	t.Run("oversized-batch-commits-atomically-across-threshold", func(t *testing.T) {
		dir := t.TempDir()
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncOff,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer eng.Close()

		segDir := filepath.Join(dir, "segments")
		if err := os.Remove(segDir); err != nil {
			t.Fatalf("remove segments dir: %v", err)
		}
		if err := os.WriteFile(segDir, []byte("block"), 0o644); err != nil {
			t.Fatalf("write blocker file: %v", err)
		}

		ctx := context.Background()
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(1)}); err != nil {
			t.Fatalf("seed WriteSpans failed: %v", err)
		}
		if err := eng.Flush(); err == nil {
			t.Fatal("expected seed Flush to fail")
		}

		splitBatch := []model.Span{
			makeLargeSpan(10, 18),
			makeLargeSpan(11, 18),
		}
		if err := eng.WriteSpans(ctx, splitBatch); err != nil {
			t.Fatalf("split WriteSpans below threshold should commit all chunks atomically, got: %v", err)
		}

		rejectedBatch := []model.Span{
			makeLargeSpan(20, 18),
			makeLargeSpan(21, 18),
		}
		if err := eng.WriteSpans(ctx, rejectedBatch); err == nil {
			t.Fatal("expected split WriteSpans above backpressure threshold to fail")
		}

		got, err := eng.QuerySpans(0, 0, nil)
		if err != nil {
			t.Fatalf("QuerySpans failed: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("span count = %d, want 3 (seed + 2 committed split spans)", len(got))
		}
		for _, s := range got {
			attr, ok := model.FindAttr(s.Attributes, "seq")
			if !ok {
				t.Fatal("missing seq attr")
			}
			if attr.IntVal == 20 || attr.IntVal == 21 {
				t.Fatalf("rejected split span seq %d leaked into memtable", attr.IntVal)
			}
		}

		walMem := NewMemtable()
		if err := wal.Replay(filepath.Join(dir, "wal"), 1, func(lsn uint64, payload []byte) error {
			return applyWALBatch(walMem, lsn, payload)
		}); err != nil {
			t.Fatalf("wal.Replay failed: %v", err)
		}
		if len(walMem.snapshot().spans) != 3 {
			t.Fatalf("WAL span count = %d, want 3", len(walMem.snapshot().spans))
		}
	})

	t.Run("oversized-second-item-leaves-no-partial-commit", func(t *testing.T) {
		dir := t.TempDir()
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncOff,
			FlushBytes:                  16 << 20,
			FlushInterval:               time.Hour,
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer eng.Close()

		badBatch := []model.Span{
			makeSpan(1),
			makeLargeSpan(2, 34),
		}
		if err := eng.WriteSpans(context.Background(), badBatch); !errors.Is(err, wal.ErrRecordTooLarge) {
			t.Fatalf("WriteSpans err = %v, want ErrRecordTooLarge", err)
		}
		got, err := eng.QuerySpans(0, 0, nil)
		if err != nil {
			t.Fatalf("QuerySpans failed: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("partial commit leaked %d spans into memtable", len(got))
		}
	})
}

func TestEngineWALFailureUpdatesStatsAndDegraded(t *testing.T) {
	dir := t.TempDir()
	errCh := make(chan string, 8)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		WALSegmentSize:              1,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
		OnError: func(op string, err error) {
			if err != nil {
				select {
				case errCh <- op:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(1)}); err != nil {
		t.Fatalf("first WriteSpans failed: %v", err)
	}

	walDir := filepath.Join(dir, "wal")
	if err := os.RemoveAll(walDir); err != nil {
		t.Fatalf("remove wal dir: %v", err)
	}
	if err := os.WriteFile(walDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("block wal dir: %v", err)
	}

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(2)}); err == nil {
		t.Fatal("expected WriteSpans to fail on WAL rotation error")
	}

	st := eng.Stats()
	if !st.Degraded {
		t.Fatal("expected Degraded = true after WAL failure")
	}
	if st.WALErrors != 1 {
		t.Fatalf("WALErrors = %d, want 1", st.WALErrors)
	}
	if !strings.HasPrefix(st.LastError, "wal: ") {
		t.Fatalf("LastError = %q, want wal prefix", st.LastError)
	}
	select {
	case op := <-errCh:
		if op != "wal" {
			t.Fatalf("OnError op = %q, want wal", op)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for wal OnError callback")
	}
}

func TestEngineFlushRetriesManifestDirSyncWhenActiveEmpty(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(1)}); err != nil {
		t.Fatalf("WriteSpans failed: %v", err)
	}

	origSync := syncManifestDir
	defer func() { syncManifestDir = origSync }()

	var failSync atomic.Bool
	failSync.Store(true)
	syncManifestDir = func(d string) error {
		if failSync.Load() {
			return errors.New("manifest dir fsync failed")
		}
		return origSync(d)
	}

	if err := eng.Flush(); err == nil || !isManifestSyncError(err) {
		t.Fatalf("first Flush err = %v, want manifestSyncError", err)
	}
	if !eng.Stats().Degraded {
		t.Fatal("expected Degraded = true after manifest dir sync failure")
	}

	if err := eng.Flush(); err == nil || !isManifestSyncError(err) {
		t.Fatalf("empty-active Flush while sync failing err = %v, want manifestSyncError", err)
	}
	if !eng.Stats().Degraded {
		t.Fatal("expected Degraded = true while manifest dir sync still failing")
	}

	failSync.Store(false)
	if err := eng.Flush(); err != nil {
		t.Fatalf("empty-active Flush after sync recovery failed: %v", err)
	}
	if eng.Stats().Degraded {
		t.Fatal("expected Degraded = false after empty-active Flush synced manifest dir")
	}
}

func TestEngineMaintenanceRestoresManifestSyncDegradedState(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		CompactionMinSegments:       2,
		CompactionMaxBatch:          4,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	ctx := context.Background()
	if err := eng.WriteSpans(ctx, []model.Span{makeSpan(1)}); err != nil {
		t.Fatalf("WriteSpans 1 failed: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush 1 failed: %v", err)
	}

	origSync := syncManifestDir
	defer func() { syncManifestDir = origSync }()

	var failSync atomic.Bool
	failSync.Store(true)
	syncManifestDir = func(d string) error {
		if failSync.Load() {
			return errors.New("manifest dir fsync failed")
		}
		return origSync(d)
	}

	if err := eng.WriteSpans(ctx, []model.Span{makeSpan(2)}); err != nil {
		t.Fatalf("WriteSpans 2 failed: %v", err)
	}
	if err := eng.Flush(); err == nil || !isManifestSyncError(err) {
		t.Fatalf("Flush 2 err = %v, want manifestSyncError", err)
	}
	if !eng.Stats().Degraded {
		t.Fatal("expected Degraded = true after failed flush manifest sync")
	}

	failSync.Store(false)
	compacted, err := eng.CompactOnce()
	if err != nil || !compacted {
		t.Fatalf("CompactOnce = (%v, %v), want (true, nil)", compacted, err)
	}
	if eng.Stats().Degraded {
		t.Fatal("expected Degraded = false once compaction restored manifest durability")
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("empty Flush after compaction recovery failed: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close after compaction recovery returned stale error: %v", err)
	}
}

// Recompute the footer checksum so a malformed block reaches the range and
// decompression checks instead of failing the outer checksum.
func writeTestSegmentFooter(t *testing.T, data []byte, meta SegmentMeta) string {
	t.Helper()
	trailer := len(data) - segmentTrailerSize
	payloadEnd := trailer - int(binary.LittleEndian.Uint32(data[trailer:]))
	footer, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt := append(data[:payloadEnd:payloadEnd], footer...)
	rebuilt = binary.LittleEndian.AppendUint32(rebuilt, uint32(len(footer)))
	rebuilt = binary.LittleEndian.AppendUint32(rebuilt, crc32.Checksum(footer, segCastagnoli))
	rebuilt = append(rebuilt, segmentFooterMagic...)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, segmentDataFile), rebuilt, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestCorruptSegmentQueriesReleaseViews(t *testing.T) {
	span := makeTimedSpan(1, time.Unix(100, 0), "web")
	dir, meta, err := WriteSegmentData(t.TempDir(), 1, []model.Span{span}, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, segmentDataFile))
	if err != nil {
		t.Fatal(err)
	}
	key := granuleBlockName(colSpanTraceID, 0)
	block := meta.Blocks[key]
	for _, tc := range []struct {
		name         string
		mutate       func(*BlockRange)
		rejectFooter bool
	}{
		{"bad checksum", func(b *BlockRange) { b.CRC32 ^= 1 }, false},
		{"truncated frame", func(b *BlockRange) {
			b.Length--
			b.CRC32 = crc32.Checksum(data[b.Offset:b.Offset+b.Length], segCastagnoli)
		}, false},
		{"overflowing length", func(b *BlockRange) { b.Length = math.MaxUint64 }, true},
		{"oversized output", func(b *BlockRange) { b.UncompressedLen = encoding.DefaultMaxDecompressSize + 1 }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			br := block
			tc.mutate(&br)
			meta.Blocks[key] = br
			dir := writeTestSegmentFooter(t, data, meta)
			check := func(e *Engine) {
				t.Helper()
				if _, _, err := e.QuerySpansLimitContext(t.Context(), 0, 0, nil, 1); !errors.Is(err, ErrCorruptSegment) {
					t.Errorf("span query: %v", err)
				}
				if _, _, err := e.FindTraceCandidatesContext(t.Context(), []model.TraceID{span.TraceID}, 1, 1); !errors.Is(err, ErrCorruptSegment) {
					t.Errorf("trace candidates: %v", err)
				}
			}
			sr, err := OpenSegment(dir)
			if tc.rejectFooter {
				if sr != nil {
					sr.Close()
				}
				if !errors.Is(err, ErrCorruptSegment) {
					t.Errorf("open malformed segment: %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				check(&Engine{segments: []*SegmentReader{sr}})
				if err := sr.Close(); err != nil || sr.refs.Load() != 0 {
					t.Errorf("local refs=%d after close: %v", sr.refs.Load(), err)
				}
			}
			store, err := objstore.NewLocalStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			cr := NewColdSegmentReader(store, ManifestSegment{ObjectKey: segmentDataFile, SpanCount: 1, Tier: TierCold})
			check(&Engine{coldSegments: []*ColdSegmentReader{cr}})
			cr.DecRef()
			if n := cr.refs.Load(); n != 0 {
				t.Errorf("cold refs=%d after release", n)
			}
		})
	}
}

func TestTruncatedColdObjectAfterMetadataLoad(t *testing.T) {
	spans := coldSpans(2)
	cr, store := coldReaderFor(t, spans, nil, nil)
	if err := store.Put(t.Context(), cr.manifestSeg.ObjectKey, strings.NewReader(segmentHeaderMagic), int64(len(segmentHeaderMagic))); err != nil {
		t.Fatal(err)
	}
	e := &Engine{coldSegments: []*ColdSegmentReader{cr}}
	if _, _, err := e.FindTraceCandidatesContext(t.Context(), []model.TraceID{spans[0].TraceID}, 1, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Errorf("truncated cold data range: %v", err)
	}
	cr.DecRef()
	if n := cr.refs.Load(); n != 0 {
		t.Errorf("cold refs=%d after release", n)
	}
}

func TestCorruptUncompressedLenRejected(t *testing.T) {
	dir := t.TempDir()
	segDir, meta, err := WriteSegmentData(dir, 1, []model.Span{makeSpan(1)}, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	origBytes, err := os.ReadFile(filepath.Join(segDir, segmentDataFile))
	if err != nil {
		t.Fatal(err)
	}

	var targetKey string
	for k := range meta.Blocks {
		targetKey = k
		break
	}

	for _, badLen := range []uint64{uint64(encoding.DefaultMaxDecompressSize) + 1, (uint64(1) << 63) + 1} {
		corruptMeta := meta
		corruptMeta.Blocks = make(map[string]BlockRange, len(meta.Blocks))
		for k, v := range meta.Blocks {
			if k == targetKey {
				v.UncompressedLen = badLen
			}
			corruptMeta.Blocks[k] = v
		}
		sub := writeTestSegmentFooter(t, origBytes, corruptMeta)
		if sr, err := OpenSegment(sub); !errors.Is(err, ErrCorruptSegment) {
			if sr != nil {
				_ = sr.Close()
			}
			t.Fatalf("badLen=%d OpenSegment err = %v, want ErrCorruptSegment", badLen, err)
		}

		store, err := objstore.NewLocalStore(filepath.Dir(sub))
		if err != nil {
			t.Fatal(err)
		}
		cr := NewColdSegmentReader(store, ManifestSegment{
			ObjectKey: filepath.Join(filepath.Base(sub), segmentDataFile),
			SpanCount: meta.SpanCount,
			Tier:      TierCold,
		})
		if _, err := cr.SpanIndex(t.Context()); !errors.Is(err, ErrCorruptSegment) {
			t.Fatalf("badLen=%d cold loadMeta err = %v, want ErrCorruptSegment", badLen, err)
		}
	}

	// Direct block reader guards must also reject mutated huge UncompressedLen.
	sr, err := OpenSegment(segDir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	br := sr.meta.Blocks[targetKey]
	br.UncompressedLen = (uint64(1) << 63) + 1
	sr.meta.Blocks[targetKey] = br
	if _, _, err := sr.readBlockPooled(targetKey); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("readBlockPooled err = %v, want ErrCorruptSegment", err)
	}
	if _, err := sr.readBlockInto(targetKey, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("readBlockInto err = %v, want ErrCorruptSegment", err)
	}
	if _, err := decodeColdBlock(targetKey, br, nil, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("decodeColdBlock err = %v, want ErrCorruptSegment", err)
	}
}
