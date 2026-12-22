package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func parsePromSamples(t *testing.T, body string) map[string]int64 {
	t.Helper()
	samples := make(map[string]int64)
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("malformed prometheus metric line: %q", line)
		}
		v, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			t.Fatalf("non-integer metric value on line %q: %v", line, err)
		}
		samples[fields[0]] = v
	}
	return samples
}

func TestPrometheusMetricsEndpoint(t *testing.T) {
	s := fixture(t)
	s.SetAlertStatuses(func() []alerts.RuleStatus {
		return []alerts.RuleStatus{
			{Name: "r-ok", State: alerts.StateOK, Fires: 1},
			{Name: "r-pending", State: alerts.StatePending, Fires: 2},
			{Name: "r-firing", State: alerts.StateFiring, Fires: 4},
		}
	})

	baseSpans := int64(s.ingestedSpans.Load())
	if err := s.WriteSpans(t.Context(), []model.Span{
		{TraceID: model.TraceID{9}, SpanID: model.SpanID{9}, ServiceName: "checkout", Name: "POST /pay", StartTime: 10, EndTime: 20},
		{TraceID: model.TraceID{9}, SpanID: model.SpanID{10}, ServiceName: "checkout", Name: "db", StartTime: 12, EndTime: 18},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{
		{Timestamp: 15, ServiceName: "checkout", Severity: model.SeverityInfo, Body: "paid"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMetrics(t.Context(), []model.MetricPoint{
		{Timestamp: 15, Name: "orders.total", ServiceName: "checkout", Type: model.MetricSum, Value: 1},
		{Timestamp: 16, Name: "orders.total", ServiceName: "checkout", Type: model.MetricSum, Value: 2},
		{Timestamp: 17, Name: "orders.total", ServiceName: "checkout", Type: model.MetricSum, Value: 3},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.Flush(); err != nil {
		t.Fatal(err)
	}

	// Empty batches succeed without bumping counts or errors.
	if err := s.WriteSpans(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLogs(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMetrics(t.Context(), nil); err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.WriteSpans(canceled, []model.Span{{Name: "dropped"}}); err == nil {
		t.Fatal("expected WriteSpans on canceled context to fail")
	}
	if err := s.WriteLogs(canceled, []model.LogRecord{{Body: "dropped"}}); err == nil {
		t.Fatal("expected WriteLogs on canceled context to fail")
	}
	if err := s.WriteMetrics(canceled, []model.MetricPoint{{Name: "dropped"}}); err == nil {
		t.Fatal("expected WriteMetrics on canceled context to fail")
	}

	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != promContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, promContentType)
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}

	body := w.Body.String()
	for _, header := range []string{
		"# HELP sabi_up ",
		"# TYPE sabi_up gauge",
		"# TYPE sabi_ingested_spans_total counter",
		"# TYPE sabi_storage_segments gauge",
		"# TYPE sabi_storage_errors_total counter",
		"# TYPE sabi_alerts_rules gauge",
		"# TYPE sabi_go_goroutines gauge",
	} {
		if !strings.Contains(body, header) {
			t.Fatalf("missing Prometheus header %q in:\n%s", header, body)
		}
	}

	got := parsePromSamples(t, body)
	want := map[string]int64{
		"sabi_up":                            1,
		"sabi_ingested_spans_total":          baseSpans + 2,
		"sabi_ingested_logs_total":           1,
		"sabi_ingested_metrics_total":        3,
		"sabi_ingest_errors_total":           3,
		`sabi_alerts_rules{state="ok"}`:      1,
		`sabi_alerts_rules{state="pending"}`: 1,
		`sabi_alerts_rules{state="firing"}`:  1,
		"sabi_alerts_fires_total":            7,
	}
	for k, wv := range want {
		v, ok := got[k]
		if !ok || v != wv {
			t.Fatalf("metric %s = %d (present=%v), want %d", k, v, ok, wv)
		}
	}
	if got[`sabi_storage_segments{tier="local"}`] < 1 || got[`sabi_storage_bytes{tier="local"}`] <= 0 {
		t.Fatalf("expected non-zero local storage metrics, got segments=%d bytes=%d",
			got[`sabi_storage_segments{tier="local"}`], got[`sabi_storage_bytes{tier="local"}`])
	}
	if got["sabi_go_goroutines"] <= 0 || got["sabi_go_memstats_alloc_bytes"] <= 0 || got["sabi_go_memstats_heap_inuse_bytes"] < got["sabi_go_memstats_alloc_bytes"] {
		t.Fatalf("expected positive runtime metrics, got goroutines=%d alloc=%d inuse=%d",
			got["sabi_go_goroutines"], got["sabi_go_memstats_alloc_bytes"], got["sabi_go_memstats_heap_inuse_bytes"])
	}

	// Verify /api/stats reflects the same ingest counters.
	var st statsResponse
	get(t, s, "/api/stats", http.StatusOK, &st)
	if st.IngestedSpans != uint64(baseSpans+2) || st.IngestedLogs != 1 || st.IngestedMetrics != 3 || st.IngestErrors != 3 {
		t.Fatalf("unexpected /api/stats ingest counters: %+v", st)
	}

	// HEAD /metrics succeeds with the same exposition Content-Type; POST /metrics returns 405.
	hw := httptest.NewRecorder()
	s.ServeHTTP(hw, httptest.NewRequest(http.MethodHead, "/metrics", nil))
	if hw.Code != http.StatusOK || hw.Header().Get("Content-Type") != promContentType {
		t.Fatalf("HEAD /metrics status=%d ct=%q", hw.Code, hw.Header().Get("Content-Type"))
	}
	pw := httptest.NewRecorder()
	s.ServeHTTP(pw, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if pw.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics status = %d, want 405", pw.Code)
	}
}

func TestPrometheusMetricsDegradedAndNoAlerts(t *testing.T) {
	dir := t.TempDir()
	eng, err := storage.Open(dir, storage.Options{
		SyncMode:                    wal.SyncAlways,
		WALSegmentSize:              64,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := New(eng, 4)
	t.Cleanup(func() { s.Close(); _ = eng.Close() })

	// Default (nil alertsFn) exposes 0 across alert rule states and sabi_up == 1.
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", w.Code)
	}
	got := parsePromSamples(t, w.Body.String())
	if v, ok := got["sabi_up"]; !ok || v != 1 {
		t.Fatalf("healthy sabi_up = %d (present=%v), want 1", v, ok)
	}
	for _, k := range []string{
		`sabi_alerts_rules{state="ok"}`,
		`sabi_alerts_rules{state="pending"}`,
		`sabi_alerts_rules{state="firing"}`,
		"sabi_alerts_fires_total",
	} {
		if v, ok := got[k]; !ok || v != 0 {
			t.Fatalf("metric %s = %d (present=%v), want 0", k, v, ok)
		}
	}

	// Trigger a sticky WAL rotation error so engine reports Degraded == true.
	span := model.Span{
		TraceID:     model.TraceID{1},
		SpanID:      model.SpanID{1},
		ServiceName: "web",
		Name:        "GET /api/orders/1234567890",
		StartTime:   100,
		EndTime:     150,
	}
	if err := s.WriteSpans(t.Context(), []model.Span{span}); err != nil {
		t.Fatal(err)
	}
	walDir := filepath.Join(dir, "wal")
	if err := os.RemoveAll(walDir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walDir, []byte("block"), 0o644); err != nil {
		t.Fatal(err)
	}
	span.SpanID = model.SpanID{2}
	if err := s.WriteSpans(t.Context(), []model.Span{span}); err == nil {
		t.Fatal("expected WriteSpans to fail on WAL rotation")
	}

	dw := httptest.NewRecorder()
	s.ServeHTTP(dw, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if dw.Code != http.StatusOK {
		t.Fatalf("degraded GET /metrics status = %d, want 200", dw.Code)
	}
	dgot := parsePromSamples(t, dw.Body.String())
	if v, ok := dgot["sabi_up"]; !ok || v != 0 {
		t.Fatalf("degraded sabi_up = %d (present=%v), want 0", v, ok)
	}
	if v, ok := dgot[`sabi_storage_errors_total{component="wal"}`]; !ok || v < 1 {
		t.Fatalf("degraded wal errors = %d (present=%v), want >= 1", v, ok)
	}
}
