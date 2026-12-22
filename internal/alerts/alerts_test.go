package alerts

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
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
		`{"unknown": 1}`,
		`{"rules":[{"name":"","query":"status=error","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"gt","threshold":1},{"name":"a","query":"status=error","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"bad ===","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"nope","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","window":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","interval":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","for":"-1s","condition":"gt","threshold":1}]}`,
		`{"rules":[{"name":"a","query":"status=error","condition":"gt","threshold":1,"webhook_url":"ftp://example.com"}]}`,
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
