package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/coder/websocket"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/trace"
	"go.uber.org/goleak"
)

func TestCLITailInteractiveValidation(t *testing.T) {
	if _, err := runCLICmd(t.Context(), "tail", "--interactive", "--json"); err == nil {
		t.Fatal("expected mutually exclusive flag error for --interactive --json")
	}
	if _, err := runCLICmd(t.Context(), "tail", "--interactive", "-n", "1"); err == nil {
		t.Fatal("expected mutually exclusive flag error for --interactive --count")
	}

	var out bytes.Buffer
	err := interactiveTail(t.Context(), strings.NewReader(""), &out, apiClient{addr: defaultCLIAddr}, "")
	if err == nil || !strings.Contains(err.Error(), "requires a terminal") {
		t.Fatalf("expected non-terminal error, got %v", err)
	}
}

func TestTailHistoryBoundedAndSafe(t *testing.T) {
	var h tailHistory
	// Zero or invalid trace IDs must not return an error and close the tail stream.
	for _, raw := range []string{
		`{}`,
		`{"trace_id":"00000000000000000000000000000000","service":"api","name":"health","status":"OK","duration_ns":1000}`,
	} {
		if err := h.add([]byte(raw)); err != nil {
			t.Fatalf("zero trace ID returned error: %v", err)
		}
	}
	rows := h.snapshot(nil)
	if len(rows) != 2 || rows[0].id != "" || rows[1].id != "" {
		t.Fatalf("unexpected zero-id rows: %+v", rows)
	}

	// Verify UTF-8 boundary clipping, control-char escaping, and 500-row ring bound.
	longUTF8 := strings.Repeat("é", 160) + "\x1b[31m"
	for i := 1; i <= 550; i++ {
		payload, err := json.Marshal(map[string]any{
			"trace_id":    fmt.Sprintf("%032x", i),
			"service":     "svc",
			"name":        fmt.Sprintf("op-%03d-%s", i, longUTF8),
			"status":      "OK",
			"duration_ns": 1000000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.add(payload); err != nil {
			t.Fatalf("add(%d): %v", i, err)
		}
	}
	rows = h.snapshot(nil)
	if len(rows) != 500 {
		t.Fatalf("got %d rows, want 500", len(rows))
	}
	if !strings.Contains(rows[0].text, "op-550-") || !strings.Contains(rows[499].text, "op-051-") {
		t.Fatalf("unexpected ring order: first=%q last=%q", rows[0].text, rows[499].text)
	}
	if !utf8.ValidString(rows[0].text) || strings.Contains(rows[0].text, "\x1b") {
		t.Fatalf("unsafe row text: %q", rows[0].text)
	}
}

func TestTailModelFlowResizeAndDetail(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, hs, tid := cliTestServer(t)

	m := &tailModel{
		ctx:    t.Context(),
		client: apiClient{addr: hs.URL},
	}
	if err := m.history.add([]byte(fmt.Sprintf(`{"trace_id":%q,"service":"gateway","name":"POST /checkout","status":"OK","duration_ns":50000000}`, tid.String()))); err != nil {
		t.Fatal(err)
	}
	if err := m.history.add([]byte(`{"trace_id":"00000000000000000000000000000000","service":"probe","name":"ping","status":"OK","duration_ns":1000}`)); err != nil {
		t.Fatal(err)
	}

	m.Update(tea.WindowSizeMsg{Width: 100, Height: 16})
	m.Update(tailTick{})
	if len(m.matches) != 2 {
		t.Fatalf("got %d matches, want 2", len(m.matches))
	}

	// Open detail on the zero-trace-ID row (newest, cursor 0) without crashing or spawning network calls.
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if m.detail == nil || len(m.detail.lines) == 0 || !strings.Contains(m.detail.lines[0], "nonzero trace ID") {
		t.Fatalf("unexpected zero-id detail: %+v", m.detail)
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	if m.detail != nil {
		t.Fatal("expected esc to exit detail view")
	}

	// Filter to the checkout trace, open detail, load waterfall+explanation, scroll, and resize small.
	m.Update(tea.KeyPressMsg{Code: '/', Text: "/"})
	for _, r := range "checkout" {
		m.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(m.matches) != 1 || m.matches[0].id != tid.String() {
		t.Fatalf("unexpected filtered matches: %+v", m.matches)
	}

	cmd := m.key(tea.KeyPressMsg{Code: tea.KeyEnter})
	if cmd == nil {
		t.Fatal("expected detail load cmd")
	}
	m.Update(cmd())
	view := m.View().Content
	if !strings.Contains(view, "Waterfall") || !strings.Contains(view, "Explanation") || !strings.Contains(view, "POST /checkout") {
		t.Fatalf("detail view missing expected content:\n%s", view)
	}

	for _, sz := range []tea.WindowSizeMsg{{Width: 40, Height: 6}, {Width: 1, Height: 1}} {
		m.Update(sz)
		m.Update(tea.KeyPressMsg{Code: tea.KeyDown})
		m.Update(tea.KeyPressMsg{Code: tea.KeyRight})
		_ = m.View()
	}
}

func TestWriteExplanationBoundsPadding(t *testing.T) {
	exp := &trace.Explanation{
		TraceID:    "01000000000000000000000000000000",
		DurationNS: 10_000_000,
		Operations: []trace.OperationTiming{
			{Path: []trace.Operation{{Service: "api", Name: "GET /ok"}}, Calls: 1, TotalNS: 1_000_000},
			{Path: []trace.Operation{{Service: "api", Name: strings.Repeat("a", 8192)}}, Calls: 1, TotalNS: 9_000_000},
		},
	}
	var out bytes.Buffer
	if err := writeExplanation(&out, exp); err != nil {
		t.Fatal(err)
	}
	if out.Len() > 2048 {
		t.Fatalf("explanation padded excessively (%d bytes):\n%s", out.Len(), out.String())
	}
}

func TestStreamTailDisconnectRedactsAndSlowSubscriberNonBlocking(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	const secret = "secret-tail-token"
	discSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.CloseNow()
	}))
	defer discSrv.Close()

	err := streamTail(t.Context(), apiClient{addr: discSrv.URL, token: secret}, "", 0, func([]byte) error { return nil })
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("expected non-nil redacted disconnect error, got %v", err)
	}

	// Slow tail reader must not block server span ingestion.
	srv, hs, tid := cliTestServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	firstSeen := make(chan struct{})
	gate := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		var once bool
		done <- streamTail(ctx, apiClient{addr: hs.URL}, "", 0, func([]byte) error {
			if !once {
				once = true
				close(firstSeen)
				<-gate
			}
			return nil
		})
	}()
	waitForTailSubscribers(t, hs.URL, 1)
	for i := 1; i <= 50; i++ {
		if err := srv.WriteSpans(t.Context(), []model.Span{{
			TraceID: tid, SpanID: model.SpanID{byte(i)}, ServiceName: "api", Name: "fast", StartTime: int64(i), EndTime: int64(i + 1),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	<-firstSeen
	close(gate)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("streamTail after cancel: %v", err)
	}
}
