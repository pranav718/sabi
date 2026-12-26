package api

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/topology"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/pranav718/sabi/internal/wire"
)

func fixture(t *testing.T) *Server {
	t.Helper()
	e, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	s := New(e, 4)
	t.Cleanup(func() {
		s.Close()
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	parent := model.Span{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET", StartTime: 100, EndTime: 150}
	if err := s.WriteSpans(t.Context(), []model.Span{parent}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	child := model.Span{TraceID: parent.TraceID, SpanID: model.SpanID{2}, ParentSpanID: parent.SpanID, ServiceName: "db", Name: "SELECT", Status: model.StatusError, StartTime: 105, EndTime: 120, Attributes: []model.Attribute{model.FloatAttr("v", math.Inf(1)), model.IntAttr("size", 42)}}
	target := parent
	target.TraceID = model.TraceID{2}
	target.StartTime, target.EndTime = 200, 300
	if err := s.WriteSpans(t.Context(), []model.Span{child, target}); err != nil {
		t.Fatal(err)
	}
	return s
}

func get(t *testing.T, s *Server, path string, code int, dst any) {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != code || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("GET %s: %d %s", path, w.Code, w.Body.String())
	}
	if dst == nil {
		dst = new(any)
	}
	if err := json.Unmarshal(w.Body.Bytes(), dst); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveAPIErrors(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	objDir := t.TempDir()
	rwStore, err := objstore.NewLocalStore(objDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    rwStore,
		CatalogTTL:                  time.Minute,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	tid := model.TraceID{0x11, 0x22, 0x33}
	ts := now.Add(-2 * time.Hour).UnixNano()
	if err := eng.WriteSpans(ctx, []model.Span{{
		TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET", StartTime: ts, EndTime: ts + 1000,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(ctx, []model.LogRecord{{
		Timestamp: ts, ObservedTime: ts, TraceID: tid, ServiceName: "web", SeverityText: "INFO", Body: "ok",
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteMetrics(ctx, []model.MetricPoint{{
		Timestamp: ts, Name: "req.count", ServiceName: "web", Type: model.MetricGauge, Value: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.TierColdSegments(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	cur := now
	var reads, expireAt int
	roStore, err := objstore.NewReadOnlyLocalStore(objDir)
	if err != nil {
		t.Fatal(err)
	}
	arch, err := storage.OpenArchive(ctx, roStore, storage.ArchiveOptions{
		StoreID: storeID,
		Now: func() time.Time {
			reads++
			if reads == expireAt {
				cur = now.Add(2 * time.Minute)
			}
			return cur
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := New(arch, 4)
	t.Cleanup(func() {
		s.Close()
		_ = arch.Close()
	})

	get(t, s, "/healthz", 200, nil)
	get(t, s, "/api/stats", 200, nil)
	get(t, s, "/api/search?q=service%3Dweb", 200, nil)
	get(t, s, "/api/traces/"+tid.String(), 200, nil)
	get(t, s, "/api/logs?service=web", 200, nil)
	get(t, s, "/api/metrics?name=req.count", 200, nil)

	// The service list must not be returned if the summary check fails.
	reads = 0
	get(t, s, "/api/services", 200, nil)
	expireAt = reads
	reads = 0
	get(t, s, "/api/services", 500, nil)
	cur = now.Add(2 * time.Minute)
	for _, path := range []string{
		"/api/search?q=service%3Dweb",
		"/api/traces/" + tid.String(),
		"/api/traces/" + tid.String() + "/logs",
		"/api/logs?service=web",
		"/api/metrics?name=req.count",
		"/api/services",
		"/api/topology",
	} {
		var body map[string]string
		get(t, s, path, 500, &body)
		if !strings.Contains(body["error"], storage.ErrArchiveExpired.Error()) {
			t.Fatalf("GET %s error = %q, want %q", path, body["error"], storage.ErrArchiveExpired.Error())
		}
	}
}

func TestSearchHandler(t *testing.T) {
	s := fixture(t)
	var rows struct {
		Matched int
		Spans   []wire.SpanData
	}
	get(t, s, "/api/search?q=service%3Dweb&limit=1", 200, &rows)
	if rows.Matched != 2 || len(rows.Spans) != 1 {
		t.Fatal(rows)
	}
	get(t, s, "/api/search?start=110&end=115&q=status%3Derror", 200, &rows)
	if rows.Matched != 1 || len(rows.Spans) != 1 || rows.Spans[0].Attributes["v"] != "+Inf" || rows.Spans[0].Attributes["size"] != float64(42) {
		t.Fatal(rows)
	}
	var agg struct {
		Matched int
		Groups  []struct {
			Group string
			Count int
			Value float64
		}
	}
	get(t, s, "/api/search?q="+url.QueryEscape("| count() by service | limit 1"), 200, &agg)
	if agg.Matched != 3 || len(agg.Groups) != 1 || agg.Groups[0].Group != "web" || agg.Groups[0].Value != 2 {
		t.Fatal(agg)
	}
	for _, tc := range []struct {
		query string
		n     int
		value float64
	}{
		{"service=web | count()", 1, 1},
		{"| p50(duration)", 2, 32.5},
		{"service=db | p99(duration)", 1, 15},
	} {
		get(t, s, "/api/search?start=120&end=120&q="+url.QueryEscape(tc.query), 200, &agg)
		if agg.Matched != tc.n || len(agg.Groups) != 1 || agg.Groups[0].Count != tc.n || agg.Groups[0].Value != tc.value {
			t.Fatalf("%s: %+v", tc.query, agg)
		}
	}
	for _, p := range []string{"q=service%3D", "limit=0", "limit=10001", "start=2&end=1", "end=-1", "start=now"} {
		get(t, s, "/api/search?"+p, 400, nil)
	}
}

func TestSearchTimeBuckets(t *testing.T) {
	s := fixture(t)
	path := "/api/search?q=" + url.QueryEscape("| bucket(50ns) p95(duration) by service")
	get(t, s, path+"&end=201", 400, nil)
	get(t, s, path+"&start=101&end=999999", 422, nil)
	var result wire.TimeSeries
	get(t, s, path+"&start=101&end=201&limit=1", 200, &result)
	if result.Matched != 2 || result.StartNS != 100 || result.BucketNS != 50 || !result.Truncated ||
		len(result.Series) != 1 || result.Series[0].Group != "db" {
		t.Fatal(result)
	}
	points := result.Series[0].Points
	if len(points) != 3 || points[0].Value != float64(15) || points[1].Value != nil || points[2].Value != nil {
		t.Fatal(points)
	}
}

func TestTraceHandlerNotFound(t *testing.T) {
	s := fixture(t)
	get(t, s, "/api/traces/"+model.TraceID{9}.String(), 404, nil)
	get(t, s, "/api/traces/bad", 400, nil)
	get(t, s, "/api/traces/"+model.TraceID{}.String(), 400, nil)
	get(t, s, "/api/diff?base=bad", 400, nil)
	get(t, s, "/api/diff?base="+model.TraceID{1}.String()+"&target="+model.TraceID{9}.String(), 404, nil)
}

func TestExplainTrace(t *testing.T) {
	s := fixture(t)
	id := model.TraceID{1}.String()
	ref := model.TraceID{2}.String()
	path := "/api/traces/" + id + "/explain?against="
	var report trace.Explanation
	get(t, s, path+ref, 200, &report)
	if report.TraceID != id || report.ReferenceID != ref || report.Baseline != nil || len(report.Operations) != 2 ||
		report.Operations[0].UncoveredNS != 35 || report.Operations[1].SpanIDs[0] != (model.SpanID{2}).String() {
		t.Fatal(report)
	}
	log := model.LogRecord{TraceID: model.TraceID{1}, SpanID: model.SpanID{2}, ObservedTime: 110, Body: "private log body"}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{log}); err != nil {
		t.Fatal(err)
	}
	var raw json.RawMessage
	get(t, s, path+ref+"&logs=1", 200, &raw)
	if strings.Contains(string(raw), log.Body) {
		t.Fatal("explanation included a log body")
	}
	if err := json.Unmarshal(raw, &report); err != nil || !slices.Equal(report.LogRefs, []trace.LogRef{{SpanID: log.SpanID.String(), TimeNS: 110}}) {
		t.Fatal(report.LogRefs, err)
	}
	get(t, s, path+id, 400, nil)
	get(t, s, path+"%ZZ", 400, nil)
	get(t, s, path+model.TraceID{3}.String(), 404, nil)
}

func TestExplainAcrossTiers(t *testing.T) {
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e, err := storage.Open(t.TempDir(), storage.Options{
		ObjStore: store, ColdTierAfter: time.Second, FlushInterval: time.Hour, SyncMode: wal.SyncOff,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	s := New(e, 4)
	defer s.Close()
	root := func(id byte, duration int64) model.Span {
		start := int64(id) * 100
		return model.Span{
			TraceID: model.TraceID{id}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "checkout",
			StartTime: start, EndTime: start + duration,
		}
	}
	write := func(spans ...model.Span) {
		t.Helper()
		if err := e.WriteSpans(t.Context(), spans); err != nil {
			t.Fatal(err)
		}
	}
	write(root(1, 10), root(2, 50))
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, err := e.TierColdSegments(t.Context(), time.Now()); err != nil || n != 1 {
		t.Fatalf("tiered %d segments: %v", n, err)
	}
	write(root(3, 20))
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	failed := model.Span{TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, ParentSpanID: model.SpanID{1},
		ServiceName: "db", Name: "select", StartTime: 201, EndTime: 205, Status: model.StatusError}
	write(failed, root(5, 90), root(6, 20))
	path := "/api/traces/" + model.TraceID{5}.String() + "/explain"
	var few trace.Explanation
	get(t, s, path, 200, &few)
	if few.ReferenceID != "" || few.Baseline == nil || few.Baseline.Samples != 2 || len(few.Warnings) == 0 {
		t.Fatal(few)
	}
	write(root(4, 30))
	var report trace.Explanation
	get(t, s, path, 200, &report)
	b := report.Baseline
	if b == nil || b.Samples != 3 || b.Excluded != 1 || b.MedianNS != 20 || report.ReferenceID != (model.TraceID{3}).String() || len(report.Warnings) != 0 {
		t.Fatalf("baseline %+v, report %+v", b, report)
	}
}

func TestTraceAndDiff(t *testing.T) {
	s := fixture(t)
	a, b := model.TraceID{1}.String(), model.TraceID{2}.String()
	var tree struct {
		Roots []struct {
			wire.SpanData
			Children []wire.SpanData
		}
	}
	get(t, s, "/api/traces/"+a, 200, &tree)
	if len(tree.Roots) != 1 || tree.Roots[0].TraceID != a || len(tree.Roots[0].Children) != 1 || tree.Roots[0].Children[0].ParentSpanID != tree.Roots[0].SpanID {
		t.Fatal(tree)
	}
	var diff struct {
		Delta   int64 `json:"duration_delta_ns"`
		Removed int   `json:"removed_count"`
	}
	get(t, s, "/api/diff?base="+a+"&target="+b, 200, &diff)
	if diff.Delta != 50 || diff.Removed != 1 {
		t.Fatal(diff)
	}
}

func TestServiceGraph(t *testing.T) {
	s := fixture(t)
	var list struct{ Services []string }
	get(t, s, "/api/services", 200, &list)
	if !slices.Equal(list.Services, []string{"db", "web"}) {
		t.Fatal(list)
	}
	get(t, s, "/api/services?start=200", 200, &list)
	if !slices.Equal(list.Services, []string{"web"}) {
		t.Fatal(list)
	}
	get(t, s, "/api/services?start=301", 200, &list)
	if list.Services == nil || len(list.Services) != 0 {
		t.Fatal(list)
	}
	var g topology.Graph
	get(t, s, "/api/topology", 200, &g)
	if len(g.Edges) != 1 || g.Edges[0].Source != "web" || g.Edges[0].Target != "db" || g.Edges[0].Errors != 1 {
		t.Fatal(g)
	}
	get(t, s, "/api/topology?start=301", 200, &g)
	if g.Edges == nil || g.Nodes == nil || len(g.Nodes)+len(g.Edges) > 0 {
		t.Fatal(g)
	}
}

func TestTailOnlyPublishesAcceptedWrites(t *testing.T) {
	s := fixture(t)
	srv := httptest.NewServer(s)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/tail?q=service%3Dweb", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := s.WriteSpans(stopped, []model.Span{{Name: "rejected", ServiceName: "web"}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := s.WriteSpans(ctx, []model.Span{{Name: "other", ServiceName: "db"}, {Name: "accepted", ServiceName: "web"}}); err != nil {
		t.Fatal(err)
	}
	var event wire.SpanData
	if err := wsjson.Read(ctx, c, &event); err != nil || event.Name != "accepted" {
		t.Fatalf("%+v %v", event, err)
	}
	if _, err := s.engine.QuerySpansContext(stopped, 0, 0, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.engine.FindTraceContext(stopped, model.TraceID{1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestHealthzAndStats(t *testing.T) {
	dir := t.TempDir()
	segDir := filepath.Join(dir, "segments")
	e, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	s := New(e, 4)
	t.Cleanup(func() {
		_ = os.Chmod(segDir, 0o755)
		s.Close()
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	var health map[string]string
	get(t, s, "/healthz", 200, &health)
	if health["status"] != "ok" || len(health) != 1 {
		t.Fatalf("unexpected healthz: %v", health)
	}

	if err := s.WriteSpans(t.Context(), []model.Span{{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET", StartTime: 100, EndTime: 150}}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}

	var st statsResponse
	get(t, s, "/api/stats", 200, &st)
	if st.LocalSegments < 1 || st.LocalBytes <= 0 || st.Degraded || st.WALErrors != 0 || st.TailSubscribers != 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	srv := httptest.NewServer(s)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/tail", nil)
	if err != nil {
		t.Fatal(err)
	}
	get(t, s, "/api/stats", 200, &st)
	if st.TailSubscribers != 1 {
		c.CloseNow()
		t.Fatalf("expected 1 tail subscriber, got %d", st.TailSubscribers)
	}
	c.CloseNow()
	deadline := time.Now().Add(2 * time.Second)
	for {
		get(t, s, "/api/stats", 200, &st)
		if st.TailSubscribers == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("tail subscribers did not return to 0, got %d", st.TailSubscribers)
		}
		time.Sleep(5 * time.Millisecond)
	}

	if os.Geteuid() == 0 {
		return
	}
	if err := os.Chmod(segDir, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteSpans(t.Context(), []model.Span{{TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, ServiceName: "web", Name: "POST", StartTime: 200, EndTime: 250}}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err == nil {
		t.Fatal("expected flush failure on read-only segments dir")
	}

	health = nil
	get(t, s, "/healthz", 503, &health)
	if health["status"] != "degraded" || health["error"] == "" {
		t.Fatalf("unexpected degraded healthz: %v", health)
	}
	st = statsResponse{}
	get(t, s, "/api/stats", 200, &st)
	if !st.Degraded || st.FlushErrors < 1 || st.LastError == "" {
		t.Fatalf("unexpected degraded stats: %+v", st)
	}

	if err := os.Chmod(segDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}

	health = nil
	get(t, s, "/healthz", 200, &health)
	if health["status"] != "ok" || len(health) != 1 {
		t.Fatalf("unexpected recovered healthz: %v", health)
	}
	st = statsResponse{}
	get(t, s, "/api/stats", 200, &st)
	if st.Degraded || st.WALErrors != 0 {
		t.Fatalf("expected degraded=false after recovery: %+v", st)
	}
}

func TestHealthzDegradedOnStickyWALError(t *testing.T) {
	dir := t.TempDir()
	e, err := storage.Open(dir, storage.Options{
		SyncMode:                    wal.SyncAlways,
		WALSegmentSize:              64,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := New(e, 4)
	t.Cleanup(func() {
		s.Close()
		_ = e.Close()
	})

	span1 := model.Span{
		TraceID:     model.TraceID{1},
		SpanID:      model.SpanID{1},
		ServiceName: "web",
		Name:        "GET /api/orders/1234567890",
		StartTime:   100,
		EndTime:     150,
	}
	if err := s.WriteSpans(t.Context(), []model.Span{span1}); err != nil {
		t.Fatalf("initial WriteSpans failed: %v", err)
	}

	walDir := filepath.Join(dir, "wal")
	if err := os.RemoveAll(walDir); err != nil {
		t.Fatalf("RemoveAll wal dir: %v", err)
	}
	if err := os.WriteFile(walDir, []byte("block"), 0o644); err != nil {
		t.Fatalf("write wal blocker: %v", err)
	}

	span2 := span1
	span2.SpanID = model.SpanID{2}
	if err := s.WriteSpans(t.Context(), []model.Span{span2}); err == nil {
		t.Fatal("expected WriteSpans to fail on WAL segment rotation")
	}

	var health map[string]string
	get(t, s, "/healthz", 503, &health)
	if health["status"] != "degraded" || health["error"] == "" {
		t.Fatalf("unexpected degraded healthz: %v", health)
	}

	var st statsResponse
	get(t, s, "/api/stats", 200, &st)
	if strings.Contains(health["error"], dir) {
		t.Fatal("public health check exposed the WAL path")
	}
	if !st.Degraded || st.WALErrors < 1 || st.LastError == "" {
		t.Fatalf("unexpected degraded stats on WAL error: %+v", st)
	}
}

func TestProjectedRequestCancellation(t *testing.T) {
	s := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, path := range []string{"/api/services", "/api/topology", "/api/search?q=%7Ccount()", "/api/search?q=%7Cp99(duration)"} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		if w.Code != http.StatusInternalServerError {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
}

func TestTraceLogsHandlers(t *testing.T) {
	s := fixture(t)
	traceID := model.TraceID{1}
	otherID := model.TraceID{2}

	first := model.LogRecord{
		Timestamp:    110,
		ObservedTime: 111,
		TraceID:      traceID,
		SpanID:       model.SpanID{1},
		Severity:     model.SeverityInfo,
		SeverityText: "INFO",
		ServiceName:  "web",
		Body:         "handling checkout",
		Attributes:   []model.Attribute{model.IntAttr("attempt", 1), model.FloatAttr("ratio", math.Inf(1))},
	}
	second := model.LogRecord{
		Timestamp:    115,
		ObservedTime: 116,
		TraceID:      traceID,
		SpanID:       model.SpanID{2},
		Severity:     model.SeverityError,
		SeverityText: "ERROR",
		ServiceName:  "db",
		Body:         "query failed",
		Attributes:   []model.Attribute{model.StringAttr("sqlstate", "40001")},
	}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{second}); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{
		first,
		{Timestamp: 220, TraceID: otherID, SpanID: model.SpanID{9}, Severity: model.SeverityWarn, ServiceName: "web", Body: "other trace"},
	}); err != nil {
		t.Fatal(err)
	}

	var resp struct {
		TraceID string         `json:"trace_id"`
		Count   int            `json:"count"`
		Logs    []wire.LogData `json:"logs"`
	}
	get(t, s, "/api/traces/"+traceID.String()+"/logs", 200, &resp)
	if resp.TraceID != traceID.String() || resp.Count != 2 || len(resp.Logs) != 2 {
		t.Fatalf("unexpected logs response: %+v", resp)
	}
	if resp.Logs[0].Service != "web" || resp.Logs[0].Body != "handling checkout" || resp.Logs[0].Severity != "INFO" {
		t.Fatalf("unexpected first log: %+v", resp.Logs[0])
	}
	if resp.Logs[0].Attributes["ratio"] != "+Inf" {
		t.Fatalf("expected non-finite float formatted via wire.Number, got %v", resp.Logs[0].Attributes["ratio"])
	}
	if resp.Logs[1].Service != "db" || resp.Logs[1].Body != "query failed" || resp.Logs[1].Severity != "ERROR" {
		t.Fatalf("unexpected second log: %+v", resp.Logs[1])
	}

	emptyID := model.TraceID{3}
	var rawEmpty map[string]json.RawMessage
	get(t, s, "/api/traces/"+emptyID.String()+"/logs", 200, &rawEmpty)
	if string(rawEmpty["logs"]) != "[]" {
		t.Fatalf("expected empty JSON array for logs, got %s", rawEmpty["logs"])
	}

	get(t, s, "/api/traces/not-hex/logs", 400, nil)
	get(t, s, "/api/traces/00000000000000000000000000000000/logs", 400, nil)

	var plainTrace map[string]any
	get(t, s, "/api/traces/"+traceID.String(), 200, &plainTrace)
	if _, ok := plainTrace["logs"]; ok {
		t.Fatal("default trace response should omit logs")
	}

	for _, suffix := range []string{"?logs=1", "?include_logs=true"} {
		var withLogs struct {
			Logs []wire.LogData `json:"logs"`
		}
		get(t, s, "/api/traces/"+traceID.String()+suffix, 200, &withLogs)
		if len(withLogs.Logs) != 2 || withLogs.Logs[0].Body != "handling checkout" || withLogs.Logs[1].Body != "query failed" {
			t.Fatalf("%s: unexpected logs %+v", suffix, withLogs.Logs)
		}
	}

	get(t, s, "/api/traces/"+emptyID.String()+"?logs=1", 404, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/traces/"+traceID.String()+"/logs", nil))
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on canceled request, got %d", w.Code)
	}
}

func TestTraceSpanEventsAndLinks(t *testing.T) {
	s := fixture(t)
	tid := model.TraceID{0xaa}
	sp := model.Span{
		TraceID:     tid,
		SpanID:      model.SpanID{0xbb},
		ServiceName: "orders",
		Name:        "checkout",
		StartTime:   500,
		EndTime:     600,
		Events: []model.SpanEvent{{
			Name:       "payment.authorized",
			Timestamp:  550,
			Attributes: []model.Attribute{model.StringAttr("provider", "stripe")},
		}},
		Links: []model.SpanLink{{
			TraceID:    model.TraceID{1},
			SpanID:     model.SpanID{1},
			TraceState: "rojo=1",
			Attributes: []model.Attribute{model.IntAttr("batch", 7)},
		}},
	}
	if err := s.WriteSpans(t.Context(), []model.Span{sp}); err != nil {
		t.Fatal(err)
	}

	var tree struct {
		Roots []wire.SpanData `json:"roots"`
	}
	get(t, s, "/api/traces/"+tid.String(), 200, &tree)
	if len(tree.Roots) != 1 || len(tree.Roots[0].Events) != 1 || len(tree.Roots[0].Links) != 1 {
		t.Fatalf("unexpected trace roots with events/links: %+v", tree.Roots)
	}
	if tree.Roots[0].Events[0].Name != "payment.authorized" || tree.Roots[0].Events[0].Timestamp != 550 {
		t.Fatalf("unexpected wire event: %+v", tree.Roots[0].Events[0])
	}
	if tree.Roots[0].Links[0].TraceState != "rojo=1" || tree.Roots[0].Links[0].TraceID != (model.TraceID{1}).String() {
		t.Fatalf("unexpected wire link: %+v", tree.Roots[0].Links[0])
	}
}

func TestUnknownAPIEndpoint(t *testing.T) {
	s := fixture(t)
	get(t, s, "/api/does-not-exist", 404, nil)

	postRec := httptest.NewRecorder()
	s.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/api/does-not-exist", nil))
	if postRec.Code != http.StatusNotFound || postRec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("POST /api/does-not-exist: %d %s", postRec.Code, postRec.Body.String())
	}
}

func TestAlertsHandler(t *testing.T) {
	s := fixture(t)
	var empty struct {
		Rules []alerts.RuleStatus `json:"rules"`
	}
	get(t, s, "/api/alerts", 200, &empty)
	if len(empty.Rules) != 0 {
		t.Fatalf("expected empty rules, got %+v", empty.Rules)
	}

	rules, err := alerts.ParseConfig([]byte(`{"rules":[{"name":"err","query":"status=error","condition":"gt","threshold":0}]}`))
	if err != nil {
		t.Fatal(err)
	}
	mgr := alerts.NewManager(s.engine, rules)
	mgr.EvaluateOnce(t.Context(), time.Unix(1, 0))
	s.SetAlertStatuses(mgr.Statuses)

	var active struct {
		Rules []alerts.RuleStatus `json:"rules"`
	}
	get(t, s, "/api/alerts", 200, &active)
	if len(active.Rules) != 1 || active.Rules[0].State != alerts.StateFiring {
		t.Fatalf("unexpected active alert rules: %+v", active.Rules)
	}

	// Non-finite aggregate metrics in alert rules must still JSON-encode cleanly over HTTP 200.
	if err := s.WriteSpans(t.Context(), []model.Span{{
		TraceID: model.TraceID{9}, SpanID: model.SpanID{9},
		ServiceName: "infsvc", Name: "op", StartTime: 100, EndTime: 200,
		Attributes: []model.Attribute{model.FloatAttr("score", math.Inf(1))},
	}}); err != nil {
		t.Fatal(err)
	}
	infRules, err := alerts.ParseConfig([]byte(`{"rules":[{"name":"inf","query":"service=infsvc | max(score) by service","condition":"gt","threshold":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	infMgr := alerts.NewManager(s.engine, infRules)
	infMgr.EvaluateOnce(t.Context(), time.Unix(1, 0))
	s.SetAlertStatuses(infMgr.Statuses)
	get(t, s, "/api/alerts", 200, &active)
	if len(active.Rules) != 1 || active.Rules[0].LastValue != "+Inf" {
		t.Fatalf("unexpected non-finite alert JSON: %+v", active.Rules)
	}
}

func TestLogsAndMetricsHandlers(t *testing.T) {
	s := fixture(t)
	traceA := model.TraceID{0x11, 0x22}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{
		{Timestamp: 1000, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe timeout", TraceID: traceA, SpanID: model.SpanID{1}},
		{Timestamp: 2000, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe backoff", TraceID: traceA, SpanID: model.SpanID{2}},
		{Timestamp: 3000, ServiceName: "auth", Severity: model.SeverityInfo, Body: "ok", SpanID: model.SpanID{3}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMetrics(t.Context(), []model.MetricPoint{
		{Timestamp: 1000, Name: "http.requests", ServiceName: "pay", Type: model.MetricSum, Value: 5},
		{Timestamp: 2000, Name: "http.requests", ServiceName: "pay", Type: model.MetricSum, Value: math.NaN()},
		{Timestamp: 3000, Name: "db.pool", ServiceName: "auth", Type: model.MetricGauge, Value: 12},
	}); err != nil {
		t.Fatal(err)
	}

	var logResp struct {
		Matched int            `json:"matched"`
		Count   int            `json:"count"`
		Logs    []wire.LogData `json:"logs"`
	}
	get(t, s, "/api/logs?service=pay&severity=error&q=stripe&trace_id="+traceA.String()+"&limit=1", 200, &logResp)
	if logResp.Matched != 2 || logResp.Count != 1 || len(logResp.Logs) != 1 {
		t.Fatalf("unexpected /api/logs response: %+v", logResp)
	}
	get(t, s, "/api/logs?trace_id=bad", 400, nil)
	get(t, s, "/api/logs?limit=0", 400, nil)

	var metricResp struct {
		Matched int               `json:"matched"`
		Count   int               `json:"count"`
		Metrics []wire.MetricData `json:"metrics"`
	}
	get(t, s, "/api/metrics?name=http.requests&service=pay", 200, &metricResp)
	if metricResp.Matched != 2 || metricResp.Count != 2 || len(metricResp.Metrics) != 2 {
		t.Fatalf("unexpected /api/metrics response: %+v", metricResp)
	}
	if metricResp.Metrics[1].Value != "NaN" {
		t.Fatalf("expected NaN sentinel in /api/metrics, got %v", metricResp.Metrics[1].Value)
	}
	get(t, s, "/api/metrics?start=20&end=10", 400, nil)
	get(t, s, "/api/search?start=100&end=0", 400, nil)
	get(t, s, "/api/logs?start=100&end=0", 400, nil)
	get(t, s, "/api/metrics?start=100&end=0", 400, nil)
}

func TestSearchJoinLogs(t *testing.T) {
	s := fixture(t)
	id := model.TraceID{1}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{
		{TraceID: id, Timestamp: 99, Body: "before"},
		{TraceID: id, Timestamp: 155, Body: "after"},
		{Timestamp: 110, Body: "no trace"},
		{TraceID: model.TraceID{2}, Timestamp: 110, Body: "other trace"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMetrics(t.Context(), []model.MetricPoint{
		{Name: "requests", ServiceName: "WEB", Timestamp: 110, Value: 1},
		{Name: "requests", ServiceName: "db", Timestamp: 111, Value: 2},
		{Name: "requests", ServiceName: "auth", Timestamp: 110},
		{Name: "requests", ServiceName: "web", Timestamp: 200},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.Flush(); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Matched int
		Join    wire.LogJoin
	}
	path := "/api/search?q=" + url.QueryEscape("| join logs on trace_id")
	get(t, s, path+"&context_metric=requests", 400, nil)
	get(t, s, path+"&start=100&end=150&context_metric=requests", 200, &result)
	j := result.Join
	if result.Matched != 2 || len(j.Traces) != 1 || j.Traces[0].TraceID != id.String() || j.Traces[0].Spans != 2 {
		t.Fatal(result)
	}
	logs := j.Traces[0].Logs
	if j.MatchedLogs != 2 || j.LogsTruncated || len(logs) != 2 || logs[0].Body != "before" || logs[1].Body != "after" {
		t.Fatal(j)
	}
	if m := j.MetricContext; m == nil || len(m.Points) != 2 || m.Points[0].Service != "WEB" || m.Points[1].Service != "db" {
		t.Fatal(m)
	}
	get(t, s, path+"&limit=1", 200, &result)
	if result.Matched != 3 || !result.Join.SpansTruncated || result.Join.SelectedSpans != 1 {
		t.Fatal(result)
	}
}

func TestSummarizedArchiveAPI(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Minute)
	base := now.Add(-2 * time.Hour)

	srcStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    srcStore,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var spans []model.Span
	droppedTID := model.TraceID{0xaa, 0x01}
	errTID := model.TraceID{0xbb, 0x01}
	for i := range 15 {
		tid := model.TraceID{0xaa, byte(i + 1)}
		ts := base.Add(time.Duration(i) * time.Second).UnixNano()
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET /home",
			StartTime: ts, EndTime: ts + int64((10+i)*int(time.Millisecond)), Status: model.StatusOk,
			Attributes: []model.Attribute{model.IntAttr("tenant.id", int64(i))},
		})
	}
	spans = append(spans, model.Span{
		TraceID: errTID, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET /home",
		StartTime: base.Add(30 * time.Second).UnixNano(), EndTime: base.Add(30*time.Second + 80*time.Millisecond).UnixNano(),
		Status: model.StatusError,
	})
	if err := eng.WriteSpans(ctx, spans); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(ctx, []model.LogRecord{
		{
			Timestamp: base.Add(15 * time.Second).UnixNano(), TraceID: droppedTID, SpanID: model.SpanID{1},
			ServiceName: "web", Body: "dropped log in window",
		},
		{
			Timestamp: base.Add(35 * time.Second).UnixNano(), TraceID: model.TraceID{0xaa, 0x02}, SpanID: model.SpanID{1},
			ServiceName: "web", Body: "retained log after window",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.TierColdSegments(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	_ = eng.Close()

	if _, err := storage.BuildSummarizedArchive(ctx, storage.SummaryArchiveConfig{
		SourceStore: srcStore, SourceStoreID: storeID, TargetStore: dstStore,
		Now: func() time.Time { return now },
	}); err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	arch, err := storage.OpenArchive(ctx, dstStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	s := New(arch, 4)
	t.Cleanup(func() {
		s.Close()
		_ = arch.Close()
	})

	// Exact count reports summarized=true, approximate omitted.
	var cntResp map[string]any
	get(t, s, "/api/search?q="+url.QueryEscape("| count()"), 200, &cntResp)
	if cntResp["summarized"] != true || cntResp["approximate"] != nil || cntResp["matched"] != float64(16) {
		t.Fatalf("unexpected exact count response: %+v", cntResp)
	}

	// Percentile reports summarized=true, approximate=true, summary_window, and low/high/max_rel_error bounds.
	var pctResp struct {
		Matched       int       `json:"matched"`
		Summarized    bool      `json:"summarized"`
		Approximate   bool      `json:"approximate"`
		SummaryWindow *[2]int64 `json:"summary_window"`
		Groups        []struct {
			Value       float64 `json:"value"`
			Low         float64 `json:"low"`
			High        float64 `json:"high"`
			MaxRelError float64 `json:"max_rel_error"`
		} `json:"groups"`
	}
	get(t, s, "/api/search?q="+url.QueryEscape("| p95(duration)"), 200, &pctResp)
	if !pctResp.Summarized || !pctResp.Approximate || pctResp.SummaryWindow == nil || len(pctResp.Groups) != 1 ||
		pctResp.Groups[0].Low <= 0 || pctResp.Groups[0].High < pctResp.Groups[0].Low || pctResp.Groups[0].MaxRelError != 0.05 {
		t.Fatalf("unexpected percentile response: %+v", pctResp)
	}

	// Bucketed percentile includes summarized/approximate flags and point bounds.
	var tsResp wire.TimeSeries
	get(t, s, "/api/search?start="+url.QueryEscape(strconv.FormatInt(base.UnixNano(), 10))+
		"&end="+url.QueryEscape(strconv.FormatInt(base.Add(2*time.Minute).UnixNano(), 10))+
		"&q="+url.QueryEscape("| bucket(1m) p95(duration)"), 200, &tsResp)
	if !tsResp.Summarized || !tsResp.Approximate || tsResp.MaxRelError != 0.05 ||
		len(tsResp.Series) != 1 || tsResp.Series[0].Points[0].Low == nil || tsResp.Series[0].Points[0].High == nil {
		t.Fatalf("unexpected bucketed percentile response: %+v", tsResp)
	}

	// Protected trace succeeds (200); dropped routine trace/logs return 410 Gone; never-written returns 404; guarded endpoints return 422; services reconciles & flags summarized.
	get(t, s, "/api/traces/"+errTID.String(), 200, nil)
	get(t, s, "/api/traces/"+droppedTID.String(), 410, nil)
	get(t, s, "/api/traces/"+droppedTID.String()+"/logs", 410, nil)
	get(t, s, "/api/traces/"+model.TraceID{0xfe, 0xed}.String(), 404, nil)
	get(t, s, "/api/search?q="+url.QueryEscape("trace_id="+droppedTID.String()), 410, nil)
	get(t, s, "/api/search?q="+url.QueryEscape("tenant.id=1 | count()"), 422, nil)
	get(t, s, "/api/search?q="+url.QueryEscape("service=web | join logs on trace_id"), 422, nil)
	get(t, s, "/api/logs", 422, nil)
	var afterLogResp map[string]any
	get(t, s, "/api/logs?start="+strconv.FormatInt(base.Add(34*time.Second).UnixNano(), 10)+
		"&end="+strconv.FormatInt(base.Add(36*time.Second).UnixNano(), 10), 200, &afterLogResp)
	if afterLogResp["matched"] != float64(1) {
		t.Fatalf("expected 1 retained outside-window log, got %+v", afterLogResp)
	}
	get(t, s, "/api/topology", 422, nil)
	get(t, s, "/api/changes?window=3h", 422, nil)

	var svcResp map[string]any
	get(t, s, "/api/services", 200, &svcResp)
	if svcResp["summarized"] != true {
		t.Fatalf("expected summarized=true on /api/services: %+v", svcResp)
	}
	var explainResp map[string]any
	get(t, s, "/api/traces/"+errTID.String()+"/explain", 200, &explainResp)
	if explainResp["baseline"] != nil {
		t.Fatalf("expected baseline skipped on summarized archive explain: %+v", explainResp)
	}
}

func TestMalformedQueryDoesNotDropFilters(t *testing.T) {
	s := fixture(t)
	for _, path := range []string{
		"/api/search?q=service%ZZ", "/api/search?start=100&start=200",
		"/api/logs?trace_id=%ZZ", "/api/logs?trace_id=", "/api/metrics?name=%ZZ",
		"/api/services?end=%ZZ", "/api/topology?start=%ZZ",
	} {
		t.Run(path, func(t *testing.T) { get(t, s, path, 400, nil) })
	}
}

func TestDiffRejectsUnrepresentableTotal(t *testing.T) {
	s := fixture(t)
	id := model.TraceID{3}
	a := model.Span{TraceID: id, SpanID: model.SpanID{1}, ServiceName: "db", Name: "query", StartTime: 1, EndTime: math.MaxInt64}
	b := a
	b.SpanID = model.SpanID{2}
	if err := s.WriteSpans(t.Context(), []model.Span{a, b}); err != nil {
		t.Fatal(err)
	}
	get(t, s, "/api/diff?base="+model.TraceID{1}.String()+"&target="+id.String(), 422, nil)
}
