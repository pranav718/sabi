package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/pranav718/sabi/internal/wire"
	"go.uber.org/goleak"
)

func cliTestServer(t *testing.T) (*api.Server, *httptest.Server, model.TraceID) {
	t.Helper()
	e, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := api.New(e, 16)
	hs := httptest.NewServer(srv)
	t.Cleanup(func() {
		hs.Close()
		srv.Close()
		http.DefaultClient.CloseIdleConnections()
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	tid := model.TraceID{0xaa, 0xbb}
	parent := model.Span{
		TraceID:     tid,
		SpanID:      model.SpanID{1},
		ServiceName: "gateway",
		Name:        "POST /checkout",
		StartTime:   1_000_000_000,
		EndTime:     1_050_000_000,
		Kind:        model.SpanKindServer,
		Status:      model.StatusOk,
		Events:      []model.SpanEvent{{Name: "auth.ok", Timestamp: 1_005_000_000}},
		Links:       []model.SpanLink{{TraceID: model.TraceID{9}, SpanID: model.SpanID{8}}},
	}
	child := model.Span{
		TraceID:      tid,
		SpanID:       model.SpanID{2},
		ParentSpanID: parent.SpanID,
		ServiceName:  "payments",
		Name:         "charge",
		StartTime:    1_010_000_000,
		EndTime:      1_045_000_000,
		Kind:         model.SpanKindClient,
		Status:       model.StatusError,
		StatusMsg:    "declined",
	}
	if err := srv.WriteSpans(t.Context(), []model.Span{parent, child}); err != nil {
		t.Fatal(err)
	}
	if err := e.WriteLogs(t.Context(), []model.LogRecord{{
		Timestamp:    1_012_000_000,
		ObservedTime: 1_012_000_100,
		TraceID:      tid,
		SpanID:       child.SpanID,
		Severity:     model.SeverityError,
		SeverityText: "ERROR",
		ServiceName:  "payments",
		Body:         "card declined",
	}}); err != nil {
		t.Fatal(err)
	}
	return srv, hs, tid
}

func runCLICmd(ctx context.Context, args ...string) (string, error) {
	var out, errBuf bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&errBuf)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(ctx)
	return out.String(), err
}

func TestCLIHelpers(t *testing.T) {
	if got := normalizeBaseURL(""); got != defaultCLIAddr {
		t.Fatalf("empty addr = %q", got)
	}
	if got := normalizeBaseURL("127.0.0.1:9090/"); got != "http://127.0.0.1:9090" {
		t.Fatalf("bare addr = %q", got)
	}
	if got := wsEndpoint("HTTPS://sabi.example/", "/ws/tail"); got != "wss://sabi.example/ws/tail" {
		t.Fatalf("ws endpoint = %q", got)
	}
	if got := formatDurationNS(math.MinInt64); !strings.HasSuffix(got, "s") {
		t.Fatalf("MinInt64 dur = %q", got)
	}
	if got := formatDurationNS(-25_000_000); got != "-25.00ms" {
		t.Fatalf("neg ms dur = %q", got)
	}
}

func TestCLIQueryAndTrace(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	srv, hs, tid := cliTestServer(t)

	got, err := runCLICmd(t.Context(), "query", "--addr", hs.URL, "status = error")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "matched=1 showing=1") || !strings.Contains(got, "payments") || !strings.Contains(got, "charge") {
		t.Fatalf("unexpected query output:\n%s", got)
	}

	got, err = runCLICmd(t.Context(), "query", "--addr", hs.URL, "| limit 2 | join logs on trace_id")
	if err != nil || !strings.Contains(got, tid.String()+" spans=2 logs=1") || strings.Count(got, "card declined") != 1 {
		t.Fatalf("log join: %v\n%s", err, got)
	}

	got, err = runCLICmd(t.Context(), "query", "--addr", hs.URL, "| count() by service")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "gateway") || !strings.Contains(got, "payments") {
		t.Fatalf("unexpected aggregate output:\n%s", got)
	}

	// Verify huge --since clamps start >= 0 and pipe limit is not truncated by default --limit.
	got, err = runCLICmd(t.Context(), "query", "--addr", hs.URL, "--since", "1000000h", "| limit 200")
	if err != nil {
		t.Fatalf("query with large --since failed: %v", err)
	}
	if !strings.Contains(got, "matched=2 showing=2") {
		t.Fatalf("expected all 2 spans, got:\n%s", got)
	}

	if _, err := runCLICmd(t.Context(), "query", "--addr", hs.URL, "--since", "-1m"); err == nil {
		t.Fatal("expected error for negative --since")
	}
	if _, err := runCLICmd(t.Context(), "query", "--addr", hs.URL, "--limit", "-1"); err == nil {
		t.Fatal("expected error for negative --limit")
	}
	if _, err := runCLICmd(t.Context(), "query", "--addr", hs.URL, "bad ===="); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Fatalf("expected HTTP 400 on invalid SabiQL, got %v", err)
	}

	// Add orphan span on a trace with no logs to verify flags and empty-logs output.
	orphanTID := model.TraceID{0xcc}
	if err := srv.WriteSpans(t.Context(), []model.Span{{
		TraceID:      orphanTID,
		SpanID:       model.SpanID{5},
		ParentSpanID: model.SpanID{99},
		ServiceName:  "worker",
		Name:         "job",
		StartTime:    100,
		EndTime:      200,
	}}); err != nil {
		t.Fatal(err)
	}
	got, err = runCLICmd(t.Context(), "trace", "--addr", hs.URL, "--logs", orphanTID.String())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "[orphan]") || !strings.Contains(got, "logs=0") {
		t.Fatalf("expected orphan flag and logs=0:\n%s", got)
	}

	traceOut, err := runCLICmd(t.Context(), "trace", "--addr", hs.URL, "--logs", tid.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"spans=2", "gateway / POST /checkout", "payments / charge", "* +5.00ms auth.ok", "-> link 0900", "logs=1", "card declined"} {
		if !strings.Contains(traceOut, want) {
			t.Fatalf("trace output missing %q:\n%s", want, traceOut)
		}
	}

	jsonOut, err := runCLICmd(t.Context(), "trace", "--addr", hs.URL, "--json", tid.String())
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &parsed); err != nil || parsed["trace_id"] != tid.String() {
		t.Fatalf("unexpected trace json: %v %s", err, jsonOut)
	}

	if _, err := runCLICmd(t.Context(), "trace", "--addr", hs.URL, "   "); err == nil {
		t.Fatal("expected error for blank trace ID")
	}
	if _, err := runCLICmd(t.Context(), "trace", "--addr", hs.URL, model.TraceID{0xff}.String()); err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("expected HTTP 404 error, got %v", err)
	}
}

func waitForTailSubscribers(t *testing.T, baseURL string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := http.Get(baseURL + "/api/stats")
		if err == nil {
			var st struct {
				TailSubscribers int `json:"tail_subscribers"`
			}
			err = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			if err == nil && resp.StatusCode == http.StatusOK && st.TailSubscribers == want {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d tail subscribers", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCLITail(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	srv, hs, tid := cliTestServer(t)

	if _, err := runCLICmd(t.Context(), "tail", "--addr", hs.URL, "-n", "-1"); err == nil {
		t.Fatal("expected error for negative --count")
	}
	if _, err := runCLICmd(t.Context(), "tail", "--addr", hs.URL, "-q", "status = error | count()"); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Fatalf("expected HTTP 400 on pipe query in tail, got %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var textOut string
	done := make(chan error, 1)
	go func() {
		var err error
		textOut, err = runCLICmd(ctx, "tail", "--addr", hs.URL, "-q", "service = gateway", "-n", "1")
		done <- err
	}()

	waitForTailSubscribers(t, hs.URL, 1)

	// Verify spans > 32 KiB (default coder/websocket limit) succeed when SetReadLimit is raised.
	bigVal := strings.Repeat("x", 40<<10)
	if err := srv.WriteSpans(ctx, []model.Span{
		{TraceID: tid, SpanID: model.SpanID{9}, ServiceName: "db", Name: "SELECT", StartTime: 10, EndTime: 20},
		{TraceID: tid, SpanID: model.SpanID{10}, ServiceName: "gateway", Name: "GET /health", StartTime: 10, EndTime: 30,
			Attributes: []model.Attribute{model.StringAttr("payload", bigVal)},
			Events:     []model.SpanEvent{{Name: "ok"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textOut, "GET /health") || strings.Contains(textOut, "SELECT") || !strings.Contains(textOut, "[1 events]") {
		t.Fatalf("unexpected tail output:\n%s", textOut)
	}

	waitForTailSubscribers(t, hs.URL, 0)
	var jsonOut string
	doneJSON := make(chan error, 1)
	go func() {
		var err error
		jsonOut, err = runCLICmd(ctx, "tail", "--addr", hs.URL, "--json", "-n", "1")
		doneJSON <- err
	}()
	waitForTailSubscribers(t, hs.URL, 1)
	if err := srv.WriteSpans(ctx, []model.Span{{TraceID: tid, SpanID: model.SpanID{11}, ServiceName: "api", Name: "POST /pay", StartTime: 1, EndTime: 100}}); err != nil {
		t.Fatal(err)
	}
	if err := <-doneJSON; err != nil {
		t.Fatal(err)
	}
	var span wire.SpanData
	if err := json.Unmarshal(bytes.TrimSpace([]byte(jsonOut)), &span); err != nil || span.Name != "POST /pay" {
		t.Fatalf("unexpected tail json: err=%v out=%s", err, jsonOut)
	}

	waitForTailSubscribers(t, hs.URL, 0)
	cancelCtx, cancelTail := context.WithCancel(t.Context())
	doneCancel := make(chan error, 1)
	go func() {
		_, err := runCLICmd(cancelCtx, "tail", "--addr", hs.URL)
		doneCancel <- err
	}()
	waitForTailSubscribers(t, hs.URL, 1)
	cancelTail()
	if err := <-doneCancel; err != nil {
		t.Fatalf("expected nil on canceled tail, got %v", err)
	}
}

func TestCLIStatusAlertsDiffAndServices(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	srv, hs, baseTID := cliTestServer(t)

	// status (text & json)
	stOut, err := runCLICmd(t.Context(), "status", "--addr", hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stOut, "health=ok") || !strings.Contains(stOut, "local=") {
		t.Fatalf("unexpected status output: %s", stOut)
	}
	stJSON, err := runCLICmd(t.Context(), "status", "--addr", hs.URL, "--json")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stJSON, `"health_http_status": 200`) {
		t.Fatalf("unexpected status json: %s", stJSON)
	}

	// services (text & invalid --since)
	svcOut, err := runCLICmd(t.Context(), "services", "--addr", hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(svcOut, "gateway") || !strings.Contains(svcOut, "payments") {
		t.Fatalf("unexpected services output: %s", svcOut)
	}
	if _, err := runCLICmd(t.Context(), "services", "--addr", hs.URL, "--since", "-5s"); err == nil {
		t.Fatal("expected error for negative --since")
	}

	// alerts (empty & firing)
	emptyAlerts, err := runCLICmd(t.Context(), "alerts", "--addr", hs.URL)
	if err != nil || !strings.Contains(emptyAlerts, "rules=0") {
		t.Fatalf("unexpected empty alerts: %v %s", err, emptyAlerts)
	}
	rules, err := alerts.ParseConfig([]byte(`{"rules":[{"name":"err-spike","query":"status=error | count() by service","condition":"gte","threshold":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	e, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour, DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	_ = e.WriteSpans(t.Context(), []model.Span{{TraceID: model.TraceID{7}, SpanID: model.SpanID{7}, ServiceName: "payments", Name: "charge", Status: model.StatusError, StartTime: time.Now().Add(-time.Second).UnixNano(), EndTime: time.Now().UnixNano()}})
	mgr := alerts.NewManager(e, rules)
	mgr.EvaluateOnce(t.Context(), time.Now())
	srv.SetAlertStatuses(mgr.Statuses)

	alertsOut, err := runCLICmd(t.Context(), "alerts", "--addr", hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(alertsOut, "err-spike") || !strings.Contains(alertsOut, "firing") || !strings.Contains(alertsOut, "payments") {
		t.Fatalf("unexpected alerts output:\n%s", alertsOut)
	}

	// diff (text, json, and blank-ID error)
	targetTID := model.TraceID{0xdd}
	if err := srv.WriteSpans(t.Context(), []model.Span{{
		TraceID:     targetTID,
		SpanID:      model.SpanID{1},
		ServiceName: "gateway",
		Name:        "POST /checkout",
		StartTime:   2_000_000_000,
		EndTime:     2_090_000_000,
		Kind:        model.SpanKindServer,
		Status:      model.StatusOk,
	}}); err != nil {
		t.Fatal(err)
	}
	explanation, err := runCLICmd(t.Context(), "explain", "--addr", hs.URL, baseTID.String(), "--against", targetTID.String())
	if err != nil || !strings.Contains(explanation, "payments / charge") || !strings.Contains(explanation, "0->1 (+1)") {
		t.Fatalf("explain: %v\n%s", err, explanation)
	}
	diffOut, err := runCLICmd(t.Context(), "diff", "--addr", hs.URL, baseTID.String(), targetTID.String())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(diffOut, "delta=") || !strings.Contains(diffOut, "gateway / POST /checkout") {
		t.Fatalf("unexpected diff output:\n%s", diffOut)
	}
	diffJSON, err := runCLICmd(t.Context(), "diff", "--addr", hs.URL, "--json", baseTID.String(), targetTID.String())
	if err != nil || !strings.Contains(diffJSON, `"duration_delta_ns"`) {
		t.Fatalf("unexpected diff json: %v %s", err, diffJSON)
	}
	if _, err := runCLICmd(t.Context(), "diff", "--addr", hs.URL, " ", targetTID.String()); err == nil {
		t.Fatal("expected error for blank diff trace ID")
	}
}

func TestCLILogsMetricsAndTopology(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	srv, hs, traceID := cliTestServer(t)

	if err := srv.WriteLogs(t.Context(), []model.LogRecord{{
		Timestamp:   1_020_000_000,
		ServiceName: "billing",
		Severity:    model.SeverityError,
		Body:        "stripe timeout",
		TraceID:     traceID,
		SpanID:      model.SpanID{2},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := srv.WriteMetrics(t.Context(), []model.MetricPoint{
		{Timestamp: 1_025_000_000, Name: "http.requests", ServiceName: "gateway", Type: model.MetricSum, Value: 42},
		{Timestamp: 1_030_000_000, Name: "http.latency", ServiceName: "billing", Type: model.MetricHistogram, Value: math.Inf(1)},
	}); err != nil {
		t.Fatal(err)
	}

	logsOut, err := runCLICmd(t.Context(), "logs", "--addr", hs.URL, "--service", "billing", "--severity", "error", "--q", "stripe", "--trace", traceID.String())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logsOut, "matched=1 showing=1") || !strings.Contains(logsOut, "stripe timeout") {
		t.Fatalf("unexpected logs output:\n%s", logsOut)
	}
	logsJSON, err := runCLICmd(t.Context(), "logs", "--addr", hs.URL, "--json")
	if err != nil || !strings.Contains(logsJSON, `"stripe timeout"`) {
		t.Fatalf("unexpected logs json: %v %s", err, logsJSON)
	}
	if _, err := runCLICmd(t.Context(), "logs", "--addr", hs.URL, "--trace", "bad"); err == nil {
		t.Fatal("expected error for invalid trace ID")
	}
	if _, err := runCLICmd(t.Context(), "logs", "--addr", hs.URL, "--limit", "0"); err == nil {
		t.Fatal("expected error for limit 0")
	}

	metricsOut, err := runCLICmd(t.Context(), "metrics", "--addr", hs.URL, "--service", "billing")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metricsOut, "http.latency") || !strings.Contains(metricsOut, "+Inf") {
		t.Fatalf("unexpected metrics output:\n%s", metricsOut)
	}
	if _, err := runCLICmd(t.Context(), "metrics", "--addr", hs.URL, "--since", "-1s"); err == nil {
		t.Fatal("expected error for negative since")
	}

	topoOut, err := runCLICmd(t.Context(), "topology", "--addr", hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(topoOut, "nodes=2 edges=1") || !strings.Contains(topoOut, "gateway") || !strings.Contains(topoOut, "payments") {
		t.Fatalf("unexpected topology output:\n%s", topoOut)
	}
	topoJSON, err := runCLICmd(t.Context(), "topology", "--addr", hs.URL, "--json")
	if err != nil || !strings.Contains(topoJSON, `"edges"`) {
		t.Fatalf("unexpected topology json: %v %s", err, topoJSON)
	}
	if _, err := runCLICmd(t.Context(), "topology", "--addr", hs.URL, "--since", "-1s"); err == nil {
		t.Fatal("expected error for negative topology since")
	}
}

func TestCLIAuditRegressions(t *testing.T) {
	// 1. sabi trace validates trace IDs before building URL path (preventing '..' path traversal).
	if _, err := runCLICmd(t.Context(), "trace", "--addr", "http://127.0.0.1:1", ".."); err == nil || !strings.Contains(err.Error(), "invalid trace ID") {
		t.Fatalf("expected invalid trace ID error for '..', got %v", err)
	}

	// 2. sabi status --json handles non-JSON /healthz proxy responses cleanly.
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("OK\n"))
		case "/api/stats":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"local_segments":0}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer proxySrv.Close()

	out, err := runCLICmd(t.Context(), "status", "--addr", proxySrv.URL, "--json")
	if err != nil {
		t.Fatalf("sabi status --json failed on non-JSON /healthz: %v", err)
	}
	if !strings.Contains(out, `"health": "OK"`) {
		t.Fatalf("unexpected status --json output:\n%s", out)
	}
}

func TestCLIAuth(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "env-secret")
	t.Cleanup(func() { goleak.VerifyNone(t) })
	const tid = "01000000000000000000000000000000"
	for _, tc := range []struct {
		name  string
		flags []string
		want  string
	}{
		{"environment", nil, "Bearer env-secret"},
		{"override", []string{"--auth-token", "flag-secret"}, "Bearer flag-secret"},
		{"disabled", []string{"--auth-token="}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != tc.want || strings.Contains(r.RequestURI, "secret") {
					t.Errorf("incorrect authorization for %s", r.URL.Path)
				}
				if r.URL.Path == "/ws/tail" {
					conn, err := websocket.Accept(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.CloseNow()
					if err := conn.Write(r.Context(), websocket.MessageText, []byte("{}")); err != nil {
						t.Error(err)
					}
					conn.Close(websocket.StatusNormalClosure, "")
					return
				}
				_, _ = w.Write([]byte("{}"))
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			for _, args := range [][]string{
				{"query"}, {"trace", tid}, {"logs"}, {"metrics"}, {"diff", tid, tid}, {"explain", tid}, {"tail", "-n", "1"},
				{"topology"}, {"services"}, {"alerts"}, {"status"},
			} {
				args = append(args, "--addr", srv.URL, "--json")
				out, err := runCLICmd(ctx, append(args, tc.flags...)...)
				if err != nil || out == "" || strings.Contains(out, "secret") {
					t.Errorf("%s: unexpected output or error: %v", args[0], err)
				}
			}
		})
	}
}

func TestCLIAuthErrors(t *testing.T) {
	const token = "env-secret"
	t.Setenv("SABI_AUTH_TOKEN", token)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, r.Header.Get("Authorization"), http.StatusUnauthorized)
	}))
	defer srv.Close()
	for _, command := range []string{"tail", "query"} {
		_, err := runCLICmd(t.Context(), command, "--addr", srv.URL)
		if err == nil || !strings.Contains(err.Error(), "401") || strings.Contains(err.Error(), token) {
			t.Errorf("%s: expected a redacted 401 error, got %v", command, err)
		}
	}
	for _, command := range []string{"serve", "query", "tail"} {
		out, err := runCLICmd(t.Context(), command, "--help")
		if err != nil || !strings.Contains(out, "--auth-token") || strings.Contains(out, token) {
			t.Errorf("%s: unexpected help output", command)
		}
	}
}

func TestCLIAuthRejectsCrossOriginRedirects(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "env-secret")
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("followed authenticated redirect to another origin")
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer srv.Close()
	for _, command := range []string{"query", "tail"} {
		if _, err := runCLICmd(t.Context(), command, "--addr", srv.URL); err == nil {
			t.Errorf("%s: expected redirect error", command)
		}
	}
}

func TestCLITextEscapesTelemetry(t *testing.T) {
	s, hs, id := cliTestServer(t)
	const name = "worker\x1b[31m\nnext"
	if err := s.WriteSpans(t.Context(), []model.Span{{TraceID: id, SpanID: model.SpanID{9}, ServiceName: name, Name: name, StartTime: 1, EndTime: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLogs(t.Context(), []model.LogRecord{{ServiceName: name, Body: name, Timestamp: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMetrics(t.Context(), []model.MetricPoint{{Name: name, ServiceName: name, Timestamp: 1, Type: model.MetricGauge}}); err != nil {
		t.Fatal(err)
	}
	s.SetAlertStatuses(func() []alerts.RuleStatus { return []alerts.RuleStatus{{MatchingGroup: name}} })
	for _, args := range [][]string{
		{"query"}, {"query", "| count() by service"}, {"services"}, {"logs"}, {"metrics"},
		{"topology"}, {"alerts"}, {"diff", id.String(), id.String()},
	} {
		out, err := runCLICmd(t.Context(), append(args, "--addr", hs.URL)...)
		if err != nil || !strings.Contains(out, terminalText(name)) || strings.Contains(out, "\x1b") {
			t.Errorf("%v: %q %v", args, out, err)
		}
	}
}

func TestCLIDiffNegativeDepth(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"roots":[{"depth":-1,"service":"db","name":"select"}]}`))
	}))
	defer s.Close()
	id := model.TraceID{1}.String()
	out, err := runCLICmd(t.Context(), "diff", id, id, "--addr", s.URL)
	if err != nil || !strings.Contains(out, "db / select") {
		t.Fatal(out, err)
	}
}

func TestCLITransportErrorsRedactToken(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", testToken)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ws/tail" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close(websocket.StatusPolicyViolation, r.Header.Get("Authorization"))
			return
		}
		w.Header().Set("Location", "/"+testToken+"%ZZ")
		w.WriteHeader(302)
	}))
	defer srv.Close()
	for _, command := range []string{"query", "tail"} {
		_, err := runCLICmd(t.Context(), command, "--addr", srv.URL)
		if err == nil || strings.Contains(err.Error(), testToken) {
			t.Errorf("%s: %v", command, err)
		}
	}
}

func TestCLITailEscapesText(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		conn.Write(r.Context(), websocket.MessageText, []byte(`{"service":"web\u001b[31m","name":"first\nsecond"}`))
		conn.Close(websocket.StatusNormalClosure, "")
	}))
	defer s.Close()
	out, err := runCLICmd(t.Context(), "tail", "--addr", s.URL, "--count", "1")
	if err != nil || strings.Contains(out, "\x1b") || strings.Count(out, "\n") != 1 {
		t.Fatal(out, err)
	}
}

func TestCLIStatusRedactsHealthError(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", testToken)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			http.Error(w, r.Header.Get("Authorization"), 401)
			return
		}
		w.Write([]byte("{}"))
	}))
	defer s.Close()
	out, err := runCLICmd(t.Context(), "status", "--addr", s.URL, "--json")
	var status struct{ Health string }
	if err != nil || strings.Contains(out, testToken) || json.Unmarshal([]byte(out), &status) != nil || status.Health == "" {
		t.Fatal(out, err)
	}
}

func TestCLIQueryBoundsTablePadding(t *testing.T) {
	s, hs, _ := cliTestServer(t)
	if err := s.WriteSpans(t.Context(), []model.Span{{Name: strings.Repeat("x", 8192), StartTime: 1, EndTime: 2}}); err != nil {
		t.Fatal(err)
	}
	out, err := runCLICmd(t.Context(), "query", "--addr", hs.URL)
	if err != nil || len(out) > 4096 {
		t.Fatalf("query wrote %d bytes: %v", len(out), err)
	}
}

func TestCLIRejectsInvalidTraceSelection(t *testing.T) {
	_, hs, _ := cliTestServer(t)
	for _, args := range [][]string{{"logs", "--trace="}, {"logs", "--trace", " "}, {"trace", model.TraceID{}.String()}} {
		if _, err := runCLICmd(t.Context(), append(args, "--addr", hs.URL)...); err == nil || strings.Contains(err.Error(), "HTTP") {
			t.Errorf("%v: expected local validation error, got %v", args, err)
		}
	}
}

type writeCounter struct {
	writes int
	buf    bytes.Buffer
}

func (c *writeCounter) Write(p []byte) (int, error) {
	c.writes++
	return c.buf.Write(p)
}

type failAfterWriter struct {
	remaining int
	err       error
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	n := min(w.remaining, len(p))
	w.remaining -= n
	if n < len(p) {
		return n, w.err
	}
	return n, nil
}

func TestCLIQueryTableBufferingAndWriteErrors(t *testing.T) {
	spans := make([]wire.SpanData, 200)
	for i := range spans {
		spans[i] = wire.SpanData{
			TraceID:  fmt.Sprintf("%032x", i+1),
			Service:  "checkout",
			Name:     "POST /orders",
			Status:   "ok",
			Duration: 12_345_678,
		}
	}
	spansRaw, err := json.Marshal(map[string]any{"matched": len(spans), "spans": spans})
	if err != nil {
		t.Fatal(err)
	}
	spansClient := apiClient{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(spansRaw)
	})}

	var full writeCounter
	if err := runQuery(t.Context(), &full, spansClient, "", "", 0, 200, false); err != nil {
		t.Fatal(err)
	}
	total := full.buf.Len()
	if total <= 8192 || full.writes >= 20 {
		t.Fatalf("expected buffered writes for %d-byte table, got %d writes", total, full.writes)
	}

	for _, cut := range []int{0, 31, 4097, total - 1} {
		err := runQuery(t.Context(), &failAfterWriter{remaining: cut, err: io.ErrClosedPipe}, spansClient, "", "", 0, 200, false)
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("spans cut=%d: got %v, want io.ErrClosedPipe", cut, err)
		}
	}
	if err := runQuery(t.Context(), &failAfterWriter{remaining: total - 1}, spansClient, "", "", 0, 200, false); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write: got %v, want io.ErrShortWrite", err)
	}

	groups := make([]map[string]any, 400)
	for i := range groups {
		groups[i] = map[string]any{"group": fmt.Sprintf("svc-%03d", i), "count": i + 1, "value": i + 1}
	}
	groupsRaw, err := json.Marshal(map[string]any{"matched": len(groups), "groups": groups})
	if err != nil {
		t.Fatal(err)
	}
	groupsClient := apiClient{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(groupsRaw)
	})}
	var groupsFull writeCounter
	if err := runQuery(t.Context(), &groupsFull, groupsClient, "| count() by service", "", 0, len(groups), false); err != nil {
		t.Fatal(err)
	}
	if groupsFull.buf.Len() <= 4097 || groupsFull.writes >= 20 {
		t.Fatalf("expected buffered writes for %d-byte groups table, got %d writes", groupsFull.buf.Len(), groupsFull.writes)
	}
	for _, cut := range []int{0, 4097, groupsFull.buf.Len() - 1} {
		err := runQuery(t.Context(), &failAfterWriter{remaining: cut, err: io.ErrClosedPipe}, groupsClient, "| count() by service", "", 0, len(groups), false)
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("groups cut=%d: got %v, want io.ErrClosedPipe", cut, err)
		}
	}
}
