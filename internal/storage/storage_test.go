package storage

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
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
