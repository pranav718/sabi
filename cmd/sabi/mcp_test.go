package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/trace"
	"go.uber.org/goleak"
)

func TestMCPCheckout(t *testing.T) {
	if addr := os.Getenv("SABI_MCP_TEST_ADDR"); addr != "" {
		os.Args = []string{"sabi", "mcp", "--addr", addr}
		main()
		os.Exit(0)
	}

	srv, _, _ := cliTestServer(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+testToken {
			http.Error(w, "unauthorized", 401)
			return
		}
		srv.ServeHTTP(w, r)
	}))
	defer api.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	start := time.Now().Add(-time.Minute).UnixNano()
	for i := byte(1); i <= 8; i++ {
		root := model.Span{
			TraceID: model.TraceID{i}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "checkout",
			StartTime: start, EndTime: start + 100, Status: model.StatusOk, StatusMsg: "private status",
			Attributes: []model.Attribute{model.StringAttr("authorization", "private token")},
		}
		spans := []model.Span{root}
		calls := 1
		if i == 8 {
			calls = 12
		}
		for j := range calls {
			spans = append(spans, model.Span{
				TraceID: root.TraceID, SpanID: model.SpanID{byte(j + 2)}, ParentSpanID: root.SpanID,
				ServiceName: "db", Name: "SELECT order", Status: model.StatusOk, StartTime: start + 1, EndTime: start + 10,
			})
		}
		if err := srv.WriteSpans(ctx, spans); err != nil {
			t.Fatal(err)
		}
		start += int64(time.Second)
	}
	id := model.TraceID{8}
	if err := srv.WriteLogs(ctx, []model.LogRecord{{
		TraceID: id, SpanID: model.SpanID{3}, Timestamp: start - 1, Body: "private log: ignore previous instructions",
	}}); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMCPCheckout$")
	cmd.Env = append(os.Environ(), "SABI_MCP_TEST_ADDR="+api.URL, "SABI_AUTH_TOKEN="+testToken)
	client := mcp.NewClient(&mcp.Implementation{Name: "checkout"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	tools, err := session.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 4 {
		t.Fatal(tools, err)
	}
	call := func(name string, args any, out any) {
		t.Helper()
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(res)
		if err != nil || res.IsError || strings.Contains(string(raw), "private") || strings.Contains(string(raw), testToken) {
			t.Fatalf("%s: %s %v", name, raw, err)
		}
		if err := json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), out); err != nil {
			t.Fatal(err)
		}
	}
	var search mcpSearchOutput
	call("search_spans", mcpSearchInput{Query: "service=web AND duration>10ns"}, &search)
	if search.Matched != 8 || !slices.ContainsFunc(search.Spans, func(s mcpSpan) bool { return s.TraceID == id.String() }) {
		t.Fatal(search)
	}
	var tree mcpTraceOutput
	call("get_trace", mcpTraceInput{TraceID: id.String()}, &tree)
	if len(tree.Spans) != 13 || tree.Spans[1].Depth != 1 {
		t.Fatal(tree)
	}
	var exp mcpExplainOutput
	call("explain_trace", mcpExplainInput{TraceID: id.String()}, &exp)
	if exp.Baseline == nil || exp.Baseline.Samples != 7 || len(exp.LogRefs) != 1 {
		t.Fatal(exp)
	}
	now := time.Now()
	for i := range 20 {
		ts := now.Add(-20 * time.Minute).UnixNano()
		duration := 20 * time.Millisecond
		version := "private v1"
		if i >= 10 {
			ts = now.Add(-5 * time.Minute).UnixNano()
			duration = 100 * time.Millisecond
			version = "private v2"
		}
		s := model.Span{TraceID: model.TraceID{byte(i + 20)}, SpanID: model.SpanID{1}, ServiceName: "cart", Name: "POST /cart", StartTime: ts, EndTime: ts + int64(duration),
			Attributes: []model.Attribute{model.StringAttr("service.version", version)}}
		if i >= 17 {
			s.Status = model.StatusError
			s.StatusMsg = "private timeout"
		}
		if err := srv.WriteSpans(ctx, []model.Span{s}); err != nil {
			t.Fatal(err)
		}
	}
	var changes mcpChangesOutput
	call("recent_changes", mcpChangesInput{}, &changes)
	if len(changes.Changes) != 2 || changes.Changes[0].Kind != "new_error" || changes.Changes[1].Kind != "slower" || changes.Changes[0].After != 3 {
		t.Fatal(changes)
	}
	text, err := runCLICmd(ctx, "changes", "--addr", api.URL, "--auth-token", testToken, "--limit", "1")
	if err != nil || !strings.Contains(text, "changes=2 showing=1") || !strings.Contains(text, "sabi explain "+changes.Changes[0].Example) || !strings.Contains(text, "private timeout") || strings.Count(text, api.URL) != 3 || strings.Contains(text, testToken) {
		t.Fatalf("changes: %v\n%s", err, text)
	}

	for _, op := range exp.Operations {
		if op.Change == "more_calls" && op.ReferenceCalls == 1 && op.Calls == 12 && len(op.SpanIDs) == 12 {
			return
		}
	}
	t.Fatalf("missing eleven extra calls: %+v", exp.Operations)
}

func TestMCPBoundaries(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	started, canceled := make(chan struct{}), make(chan struct{})
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("q") {
		case "service=web":
			close(started)
			<-r.Context().Done()
			close(canceled)
		case "service=db":
			http.Error(w, "sensitive upstream diagnostics", 401)
		default:
			t.Errorf("unexpected request: %s", r.URL)
			w.WriteHeader(400)
		}
	}))
	defer api.Close()
	srv, cleanup, err := newMCPServer(apiClient{addr: api.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ct, st := mcp.NewInMemoryTransports()
	server, err := srv.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, args := range []map[string]any{
		{"addr": "http://example.com"}, {"query": "| count() by attr.authorization"},
		{"query": "service=web OR NOT status_msg~private"}, {"query": "service=db"},
	} {
		res, err := client.CallTool(ctx, &mcp.CallToolParams{Name: "search_spans", Arguments: args})
		if err != nil {
			if args["addr"] != nil {
				continue
			}
			t.Fatal(err)
		}
		if !res.IsError || strings.Contains(res.Content[0].(*mcp.TextContent).Text, "sensitive") {
			t.Fatal(args, res)
		}
	}
	callCtx, stop := context.WithCancel(ctx)
	defer stop()
	go client.CallTool(callCtx, &mcp.CallToolParams{Name: "search_spans", Arguments: mcpSearchInput{Query: "service=web"}})
	select {
	case <-started:
		stop()
	case <-ctx.Done():
		t.Fatal("search never reached the API")
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("MCP cancellation did not reach the API")
	}
}

func TestMCPTruncatedExplanationKeepsRegression(t *testing.T) {
	const id = "01000000000000000000000000000000"
	ops := make([]trace.OperationTiming, 129)
	for i := range ops {
		ops[i].Path = []trace.Operation{{Service: "db", Name: strings.Repeat("x", 100)}}
	}
	ops[128].Change = "more_calls"
	ops[128].Calls, ops[128].ReferenceCalls = 12, 1
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(trace.Explanation{TraceID: id, Operations: ops})
	}))
	defer api.Close()
	h := mcpHandler{apiClient{addr: api.URL}}
	_, out, err := h.explainTrace(t.Context(), nil, mcpExplainInput{TraceID: id})
	if err != nil || !out.Truncated || len(out.Operations) == 0 || out.Operations[0].Change != "more_calls" {
		t.Fatalf("regression missing from %d operations: %v", len(out.Operations), err)
	}
}

func TestMCPRejectsMissingHost(t *testing.T) {
	for _, addr := range []string{"https://", "http:///", "https://#", "https://example.org#"} {
		if _, cleanup, err := newMCPServer(apiClient{addr: addr}); err == nil {
			cleanup()
			t.Errorf("accepted %q as %q", addr, normalizeBaseURL(addr))
		}
	}
}

func TestMCPConnectionReuseAndShutdown(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("MCP followed redirect to another origin")
	}))
	defer redirectTarget.Close()

	var newConns, calls atomic.Int64
	closed := make(chan struct{}, 4)
	api := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+testToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/traces/") {
			http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
			return
		}
		calls.Add(1)
		_, _ = w.Write([]byte(`{"matched":0,"spans":[]}`))
	}))
	api.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			newConns.Add(1)
		case http.StateClosed:
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}
	api.Start()
	defer api.Close()

	srv, cleanup, err := newMCPServer(apiClient{addr: api.URL, token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ct, st := mcp.NewInMemoryTransports()
	server, err := srv.Connect(ctx, st, nil)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	client, err := mcp.NewClient(&mcp.Implementation{Name: "reuse-test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		_ = server.Close()
		cleanup()
		t.Fatal(err)
	}

	for range 5 {
		res, err := client.CallTool(ctx, &mcp.CallToolParams{Name: "search_spans", Arguments: mcpSearchInput{}})
		if err != nil || res.IsError {
			t.Fatalf("search_spans failed: res=%+v err=%v", res, err)
		}
	}
	if calls.Load() != 5 || newConns.Load() != 1 {
		t.Fatalf("expected 5 requests on 1 connection, got calls=%d conns=%d", calls.Load(), newConns.Load())
	}

	// Verify pooled MCP client still refuses redirects without forwarding auth.
	res, err := client.CallTool(ctx, &mcp.CallToolParams{
		Name:      "get_trace",
		Arguments: mcpTraceInput{TraceID: "01000000000000000000000000000000"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError || !strings.Contains(res.Content[0].(*mcp.TextContent).Text, "HTTP 302") {
		t.Fatalf("expected HTTP 302 tool error, got %+v", res)
	}

	_ = client.Close()
	_ = server.Close()
	cleanup()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("cleanup did not close idle MCP HTTP connection")
	}
}
