package alerts

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

func TestParseConfigValidation(t *testing.T) {
	rules, err := ParseConfig([]byte(`{
		"rules": [{
			"name": "high-errors",
			"query": "status = error | count() by service",
			"window": "2m",
			"interval": "10s",
			"for": "30s",
			"condition": "gte",
			"threshold": 3,
			"webhook_url": "https://hooks.example.com/sabi",
			"labels": {"severity": "page"}
		}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0].Window.Duration() != 2*time.Minute || rules[0].For.Duration() != 30*time.Second {
		t.Fatalf("unexpected parsed rules: %+v", rules)
	}

	defaults, err := ParseConfig([]byte(`{"rules":[{"name":"r1","query":"status = error","condition":"gt","threshold":0}]}`))
	if err != nil || defaults[0].Window.Duration() != DefaultWindow || defaults[0].Interval.Duration() != DefaultInterval {
		t.Fatalf("expected defaults, got err=%v rules=%+v", err, defaults)
	}

	badConfigs := []string{
		`{"rules":[{"name":"a","query":"| bucket(1m) count()","condition":"gt","threshold":0}]}`,
		`{"unknown": 1}`,
		`{"rules":[{"name":"","query":"status=error","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"gt","threshold":1},{"name":"a","query":"status=error","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"bad ===","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"nope","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","window":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","interval":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","for":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"gt","threshold":1,"webhook_url":"ftp://example.com"}]}`,
		`{"rules":[{"name":"a","change":"faster"}]}`,
		`{"rules":[{"name":"a","change":" "}]}`,
		`{"rules":[{"name":"a","change":"more_calls","query":"status=error"}]}`,
		`{"rules":[{"name":"a","change":"more_calls","condition":"gt"}]}`,
		`{"rules":[{"name":"a","change":"more_calls","threshold":0}]}`,
		`{"rules":[{"name":"a","change":"more_calls","threshold":2}]}`,
		`{"rules":[{"name":"a","change":"more_calls","window":"30s"}]}`,
		`{"rules":[{"name":"a","change":"more_calls","window":"25h"}]}`,
		`{"rules":[]} {"extra":true}`,
	}
	for _, raw := range badConfigs {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Fatalf("expected error for config %s", raw)
		}
	}
	if _, err := LoadConfig("/nonexistent/alerts.json"); err == nil {
		t.Fatal("expected missing config file error")
	}

	nanRules := []Rule{{Name: "nan", Query: "status=error", Condition: OpGT, Threshold: math.NaN()}}
	if raw, err := json.Marshal(map[string]any{"rules": nanRules}); err == nil {
		if _, err := ParseConfig(raw); err == nil {
			t.Fatal("expected NaN threshold error")
		}
	}
}

func TestManagerLifecycleAndWebhooks(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	e, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	var mu sync.Mutex
	var events []WebhookPayload
	var hookMode atomic.Int32 // 0=ok, 1=500, 2=redirect
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch hookMode.Load() {
		case 1:
			http.Error(w, "downstream fail", http.StatusInternalServerError)
			return
		case 2:
			http.Redirect(w, r, "/other", http.StatusFound)
			return
		}
		var p WebhookPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		events = append(events, p)
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(func() {
		hook.Close()
		hook.CloseClientConnections()
	})

	rules, err := ParseConfig([]byte(`{
		"rules": [
			{
				"name": "error-burst",
				"query": "status = error | count() by service",
				"window": "5m",
				"interval": "15ms",
				"for": "50ms",
				"condition": "gte",
				"threshold": 2,
				"webhook_url": "` + hook.URL + `",
				"labels": {"team": "payments"}
			},
			{
				"name": "missing-heartbeat",
				"query": "service = worker | count()",
				"window": "5m",
				"interval": "20ms",
				"condition": "eq",
				"threshold": 0
			},
			{
				"name": "no-empty-lt",
				"query": "service = none | p99(duration) by service",
				"window": "5m",
				"interval": "20ms",
				"condition": "lt",
				"threshold": 100
			}
		]
	}`))
	if err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(e, rules)
	base := time.Unix(1_700_000_000, 0)

	mgr.EvaluateOnce(t.Context(), base)
	statuses := mgr.Statuses()
	// Sorted by Name: error-burst (0), missing-heartbeat (1), no-empty-lt (2).
	if statuses[0].State != StateOK || statuses[1].State != StateFiring || statuses[2].State != StateOK {
		t.Fatalf("unexpected initial states: %+v", statuses)
	}

	// Write 2 error spans -> error-burst becomes pending, clears if window has no errors yet.
	for i := range 2 {
		if err := e.WriteSpans(t.Context(), []model.Span{{
			TraceID:     model.TraceID{byte(i + 1)},
			SpanID:      model.SpanID{byte(i + 1)},
			ServiceName: "checkout",
			Name:        "pay",
			Status:      model.StatusError,
			StartTime:   base.Add(-10 * time.Second).UnixNano(),
			EndTime:     base.Add(-9 * time.Second).UnixNano(),
		}}); err != nil {
			t.Fatal(err)
		}
	}

	mgr.EvaluateOnce(t.Context(), base.Add(10*time.Millisecond))
	if st := mgr.Statuses()[0]; st.State != StatePending || st.Fires != 0 {
		t.Fatalf("expected pending before For elapses, got %+v", st)
	}

	// Re-clearing mid-Pending resets back to OK before firing.
	mgr.EvaluateOnce(t.Context(), base.Add(6*time.Minute))
	if st := mgr.Statuses()[0]; st.State != StateOK || st.PendingSince != nil || st.Fires != 0 {
		t.Fatalf("expected Pending to reset cleanly, got %+v", st)
	}

	// Re-trigger and cross For boundary while webhook returns HTTP 500.
	base2 := base
	mgr.EvaluateOnce(t.Context(), base2.Add(10*time.Millisecond))
	hookMode.Store(1)
	mgr.EvaluateOnce(t.Context(), base2.Add(70*time.Millisecond))
	st := mgr.Statuses()[0]
	if st.State != StateFiring || st.Fires != 1 || st.LastWebhookError == "" {
		t.Fatalf("expected firing with webhook error, got %+v", st)
	}

	// Redirects must NOT be followed.
	hookMode.Store(2)
	mgr.EvaluateOnce(t.Context(), base2.Add(6*time.Minute))
	if st := mgr.Statuses()[0]; st.State != StateOK || st.LastWebhookError == "" {
		t.Fatalf("expected redirect webhook rejection, got %+v", st)
	}

	// Healthy webhook clears LastWebhookError and delivers firing + resolved without duplicate fires.
	hookMode.Store(0)
	mgr.EvaluateOnce(t.Context(), base2.Add(10*time.Millisecond))
	mgr.EvaluateOnce(t.Context(), base2.Add(70*time.Millisecond))
	mgr.EvaluateOnce(t.Context(), base2.Add(80*time.Millisecond)) // repeat eval in firing state
	if st := mgr.Statuses()[0]; st.Fires != 2 || st.LastWebhookError != "" {
		t.Fatalf("expected single fire transition + cleared webhook error, got %+v", st)
	}
	mgr.EvaluateOnce(t.Context(), base2.Add(6*time.Minute))

	mu.Lock()
	if len(events) != 2 || events[0].Status != "firing" || events[1].Status != "resolved" || events[0].Group != "checkout" {
		mu.Unlock()
		t.Fatalf("unexpected webhook events: %+v", events)
	}
	mu.Unlock()

	// Exercise non-finite aggregate value handling (NaN / +Inf) + concurrent Start/EvaluateOnce/Statuses.
	if err := e.WriteSpans(t.Context(), []model.Span{{
		TraceID:     model.TraceID{0xee},
		SpanID:      model.SpanID{0xee},
		ServiceName: "weird",
		Name:        "float",
		StartTime:   base2.Add(-5 * time.Second).UnixNano(),
		EndTime:     base2.Add(-4 * time.Second).UnixNano(),
		Attributes:  []model.Attribute{model.FloatAttr("score", math.Inf(1))},
	}}); err != nil {
		t.Fatal(err)
	}
	nanMgr := NewManager(e, []Rule{
		{
			Name:      "inf-attr",
			Query:     "service = weird | max(score) by service",
			Window:    Duration(5 * time.Minute),
			Interval:  Duration(5 * time.Millisecond),
			Condition: OpGT,
			Threshold: 1,
		},
		{
			Name:      "bad-query",
			Query:     "invalid ===",
			Window:    Duration(time.Minute),
			Interval:  Duration(5 * time.Millisecond),
			Condition: OpGT,
			Threshold: 0,
		},
	})
	nanMgr.EvaluateOnce(t.Context(), base2)
	nst := nanMgr.Statuses()
	if raw, err := json.Marshal(nst); err != nil || len(raw) == 0 {
		t.Fatalf("expected JSON-marshalable non-finite RuleStatus, got err=%v", err)
	}
	if nst[0].LastError == "" {
		t.Fatalf("expected bad-query LastError to be recorded: %+v", nst[0])
	}

	stop := nanMgr.Start(t.Context())
	var raceWG sync.WaitGroup
	raceWG.Add(2)
	go func() {
		defer raceWG.Done()
		for range 5 {
			nanMgr.EvaluateOnce(t.Context(), base2)
		}
	}()
	go func() {
		defer raceWG.Done()
		for range 5 {
			_ = nanMgr.Statuses()
		}
	}()
	raceWG.Wait()
	stop()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	nanMgr.EvaluateOnce(canceled, base2)
	if nst[1].LastError != "" {
		t.Fatalf("expected canceled eval not to overwrite inf-attr LastError, got %+v", nst[1])
	}
}

func TestAlertsAuditRegressions(t *testing.T) {
	// 1. Trailing brace/bracket and hostless webhook URL rejected by ParseConfig.
	if _, err := ParseConfig([]byte(`{"rules":[]}}`)); err == nil {
		t.Fatal("expected ParseConfig to reject trailing '}'")
	}
	if _, err := ParseConfig([]byte(`{"rules":[{"name":"r","query":"status=error","condition":"gt","threshold":1,"webhook_url":"http://:8080/hook"}]}`)); err == nil {
		t.Fatal("expected ParseConfig to reject hostless webhook_url")
	}

	// 2. Webhook transport errors must never leak secret webhook URLs into LastWebhookError.
	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	base := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)
	if err := eng.WriteSpans(t.Context(), []model.Span{{
		TraceID:     model.TraceID{1},
		SpanID:      model.SpanID{1},
		ServiceName: "auth",
		Name:        "POST /login",
		StartTime:   base.Add(-5 * time.Second).UnixNano(),
		EndTime:     base.Add(-4 * time.Second).UnixNano(),
		Status:      model.StatusError,
	}}); err != nil {
		t.Fatal(err)
	}

	// Closed test server gives deterministic connection-refused *url.Error.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closedSrv.URL + "/services/T00/B00/TOP_SECRET?token=LEAKME"
	closedSrv.Close()

	secretMgr := NewManager(eng, []Rule{{
		Name:       "secret-hook",
		Query:      "status = error | count()",
		Condition:  OpGTE,
		Threshold:  1,
		WebhookURL: closedURL,
	}})
	secretMgr.EvaluateOnce(t.Context(), base)
	st := secretMgr.Statuses()
	if len(st) != 1 || st[0].State != StateFiring {
		t.Fatalf("expected firing rule (with default window), got %+v", st)
	}
	if st[0].LastWebhookError == "" {
		t.Fatal("expected LastWebhookError to be populated")
	}
	if strings.Contains(st[0].LastWebhookError, "TOP_SECRET") || strings.Contains(st[0].LastWebhookError, "LEAKME") {
		t.Fatalf("LastWebhookError leaked secret webhook URL: %q", st[0].LastWebhookError)
	}

	// 3. Per-group state prevents `for` bypass across groups and emits resolve + fire webhooks independently.
	var mu sync.Mutex
	var events []WebhookPayload
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p WebhookPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err == nil {
			mu.Lock()
			events = append(events, p)
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	groupedEng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer groupedEng.Close()

	t0 := time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)
	writeErrSpan := func(svc string, at time.Time, id byte) {
		if err := groupedEng.WriteSpans(t.Context(), []model.Span{{
			TraceID:     model.TraceID{id},
			SpanID:      model.SpanID{id},
			ServiceName: svc,
			Name:        "op",
			StartTime:   at.UnixNano(),
			EndTime:     at.Add(time.Millisecond).UnixNano(),
			Status:      model.StatusError,
		}}); err != nil {
			t.Fatal(err)
		}
	}

	mgr := NewManager(groupedEng, []Rule{{
		Name:       "grouped-errors",
		Query:      "status = error | count() by service",
		Window:     Duration(20 * time.Second),
		For:        Duration(60 * time.Second),
		Condition:  OpGTE,
		Threshold:  1,
		WebhookURL: hookSrv.URL,
	}})

	// t0: auth breaches -> pending.
	writeErrSpan("auth", t0.Add(-5*time.Second), 1)
	mgr.EvaluateOnce(t.Context(), t0)
	if got := mgr.Statuses()[0]; got.State != StatePending || got.MatchingGroup != "auth" {
		t.Fatalf("t0 status = %+v, want pending auth", got)
	}

	// t0+30s: auth outside 20s window, checkout breaches -> checkout must start its own pending timer.
	t30 := t0.Add(30 * time.Second)
	writeErrSpan("checkout", t30.Add(-5*time.Second), 2)
	mgr.EvaluateOnce(t.Context(), t30)
	if got := mgr.Statuses()[0]; got.State != StatePending || got.MatchingGroup != "checkout" {
		t.Fatalf("t30 status = %+v, want pending checkout", got)
	}

	// t0+60s: only 30s since checkout started pending -> MUST still be pending (not firing!).
	t60 := t0.Add(60 * time.Second)
	writeErrSpan("checkout", t60.Add(-5*time.Second), 3)
	mgr.EvaluateOnce(t.Context(), t60)
	if got := mgr.Statuses()[0]; got.State != StatePending || got.MatchingGroup != "checkout" {
		t.Fatalf("t60 status = %+v, want pending checkout (for=60s not elapsed)", got)
	}

	// t0+90s: 60s elapsed for checkout -> checkout fires!
	t90 := t0.Add(90 * time.Second)
	writeErrSpan("checkout", t90.Add(-5*time.Second), 4)
	mgr.EvaluateOnce(t.Context(), t90)
	if got := mgr.Statuses()[0]; got.State != StateFiring || got.MatchingGroup != "checkout" {
		t.Fatalf("t90 status = %+v, want firing checkout", got)
	}

	// t0+120s: checkout recovers, billing breaches -> checkout must emit resolved webhook while billing enters pending.
	t120 := t0.Add(120 * time.Second)
	writeErrSpan("billing", t120.Add(-5*time.Second), 5)
	mgr.EvaluateOnce(t.Context(), t120)
	if got := mgr.Statuses()[0]; got.State != StatePending || got.MatchingGroup != "billing" {
		t.Fatalf("t120 status = %+v, want pending billing", got)
	}

	mu.Lock()
	gotEvents := append([]WebhookPayload(nil), events...)
	mu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0].Status != "firing" || gotEvents[0].Group != "checkout" || gotEvents[1].Status != "resolved" || gotEvents[1].Group != "checkout" {
		t.Fatalf("unexpected webhook sequence: %+v", gotEvents)
	}
}

func TestChangeAlertWebhookLifecycle(t *testing.T) {
	eng, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	var mu sync.Mutex
	var events []WebhookPayload
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event WebhookPayload
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}))
	defer hook.Close()

	rules, err := ParseConfig([]byte(`{"rules":[{"name":"errors","change":"new_error","window":"1m","webhook_url":"` + hook.URL + `"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(eng, rules)
	now := time.Date(2026, 1, 2, 13, 0, 0, 0, time.UTC)
	var spans []model.Span
	for i := range 30 {
		at := now.Add(time.Duration(i/10-3)*time.Minute + time.Second)
		s := model.Span{TraceID: model.TraceID{byte(i + 1)}, SpanID: model.SpanID{1}, ServiceName: "shop", Name: "checkout",
			StartTime: at.UnixNano(), EndTime: at.Add(time.Millisecond).UnixNano()}
		if i >= 10 && i < 20 {
			s.Status = model.StatusError
			s.StatusMsg = "private timeout"
			if i >= 15 {
				s.StatusMsg = "private deadlock"
			}
		}
		spans = append(spans, s)
	}
	if err := eng.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	mgr.EvaluateOnce(t.Context(), now)
	mgr.EvaluateOnce(t.Context(), now.Add(30*time.Second))
	if st := mgr.Statuses()[0]; st.State != StateFiring || st.Fires != 1 || st.LastValue != float64(2) {
		t.Fatal(st)
	}

	broken, err := storage.Open(t.TempDir(), storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := broken.Close(); err != nil {
		t.Fatal(err)
	}
	mgr.engine = broken
	mgr.EvaluateOnce(t.Context(), now.Add(time.Minute))
	if st := mgr.Statuses()[0]; st.State != StateFiring || st.LastError == "" {
		t.Fatal(st)
	}
	mgr.engine = eng
	mgr.EvaluateOnce(t.Context(), now.Add(time.Minute))
	mgr.EvaluateOnce(t.Context(), now.Add(90*time.Second))
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 || events[0].Status != "firing" || events[1].Status != "resolved" ||
		events[0].Change != "new_error" || events[0].Group != events[1].Group || strings.Contains(events[0].Group, "private") {
		t.Fatal(events)
	}
}

func TestWebhookDiagnosticsOmitSecrets(t *testing.T) {
	const secret = "private-hook-key"
	_, err := ParseConfig([]byte(`{"rules":[{"name":"r","condition":"gt","threshold":1,"query":"| count()","webhook_url":"ftp://host/private-hook-key"}]}`))
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Errorf("config error = %v", err)
	}
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", r.URL.Path+"%ZZ")
		w.WriteHeader(302)
	}))
	defer hook.Close()
	m := NewManager(nil, nil)
	defer m.client.CloseIdleConnections()
	err = m.sendWebhook(t.Context(), hook.URL+"/"+secret, &WebhookPayload{})
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Errorf("delivery error = %v", err)
	}
}
