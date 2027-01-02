package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRedactShareJSONScrubsSecrets(t *testing.T) {
	input := `{
		"version": 1,
		"trace": {
			"trace_id": "11111111111111111111111111111111",
			"authorization": "Bearer top-secret-token",
			"attrs": [
				{"key": "http.header.x-api-key", "value": "my-secret-key"},
				{"key": "db.statement", "value": "SELECT * FROM users WHERE email='alice@example.com'"}
			],
			"note": "failed with password=supersecret and sk-live1234567890abcdef"
		}
	}`
	gotBytes, err := RedactShareJSON([]byte(input))
	if err != nil {
		t.Fatalf("RedactShareJSON: %v", err)
	}
	got := string(gotBytes)
	for _, secret := range []string{"top-secret-token", "my-secret-key", "alice@example.com", "supersecret", "sk-live1234567890abcdef"} {
		if strings.Contains(got, secret) {
			t.Errorf("redacted JSON still leaked %q:\n%s", secret, got)
		}
	}
	if !strings.Contains(got, "11111111111111111111111111111111") {
		t.Errorf("redacted JSON lost trace_id:\n%s", got)
	}
}

func TestShareStoreLifecycleHTMLAndExpiry(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	store, err := NewShareStore(ShareStoreConfig{
		Dir:       t.TempDir(),
		PublicURL: "https://sabi.knightkun.codes",
		TTL:       24 * time.Hour,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	bundle := ShareBundle{
		Version: 1,
		Trace: json.RawMessage(`{
			"trace_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"total_spans":1,
			"duration_ns":128000000,
			"roots":[{"service":"web","name":"POST /checkout <script>alert(1)</script>","status":"ok","duration_ns":128000000,"depth":0,"display_start_ns":"1000","display_end_ns":"128001000"}]
		}`),
		Explain: json.RawMessage(`{
			"trace_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"duration_ns":128000000,
			"reference_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			"reference_duration_ns":29000000,
			"operations":[{"path":[{"service":"db","name":"SELECT order"}],"calls":12,"reference_calls":1,"total_ns":108000000,"reference_total_ns":9000000,"span_ids":["1111"]}]
		}`),
	}
	raw, _ := json.Marshal(bundle)

	req := httptest.NewRequest(http.MethodPost, "/api/share", bytes.NewReader(raw))
	rec := httptest.NewRecorder()
	store.HandleCreate(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created ShareResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.URL, "https://sabi.knightkun.codes/t/") {
		t.Fatalf("unexpected share URL: %+v", created)
	}

	// HTML viewer renders escaped content and strict CSP.
	htmlRec := httptest.NewRecorder()
	store.HandleViewHTML(htmlRec, httptest.NewRequest(http.MethodGet, "/t/"+created.ID, nil), created.ID)
	if htmlRec.Code != http.StatusOK {
		t.Fatalf("html status=%d", htmlRec.Code)
	}
	body := htmlRec.Body.String()
	if strings.Contains(body, "<script>alert(1)</script>") {
		t.Fatalf("HTML did not escape script tag")
	}
	if !strings.Contains(body, "SELECT order") || !strings.Contains(body, "1 → 12") || !strings.Contains(body, "9.00ms → 108.00ms") {
		t.Fatalf("HTML missing explain content:\n%s", body)
	}
	if csp := htmlRec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'none'") {
		t.Fatalf("missing strict CSP header: %q", csp)
	}

	// Advance past TTL and verify expiry + sweep.
	now = now.Add(25 * time.Hour)
	if _, err := store.Get(created.ID); err == nil {
		t.Fatal("expected expired share to fail Get")
	}
}

func TestTunnelEndToEndOTLPForwardingAndSecurity(t *testing.T) {
	hub := NewTunnelHub(TunnelHubConfig{
		BaseDomain:   "sabi.knightkun.codes",
		RelayHost:    "relay.sabi.knightkun.codes",
		IngestDomain: "ingest.sabi.knightkun.codes",
		Scheme:       "http",
	})

	relayMux := http.NewServeMux()
	relayMux.HandleFunc("/v1/tunnel", hub.HandleControl)
	relayMux.HandleFunc("/internal/tls-check", hub.HandleTLSCheck)
	relayMux.HandleFunc("/", hub.HandleIngest)
	relaySrv := httptest.NewServer(relayMux)
	defer relaySrv.Close()

	var received atomic.Int64
	localOTLP := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/traces" && string(b) == `{"resourceSpans":[]}` {
			received.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	readyCh := make(chan TunnelMessage, 1)
	clientDone := make(chan error, 1)
	wsURL := "ws" + strings.TrimPrefix(relaySrv.URL, "http") + "/v1/tunnel"
	go func() {
		clientDone <- RunTunnelClient(ctx, TunnelClientConfig{
			URL: wsURL,
			OnReady: func(h TunnelMessage) {
				select {
				case readyCh <- h:
				default:
				}
			},
		}, localOTLP)
	}()

	var hello TunnelMessage
	select {
	case hello = <-readyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for tunnel hello")
	}

	ingestHost := hello.Subdomain + ".ingest.sabi.knightkun.codes"
	if !hub.CheckTLS(ingestHost) || !hub.CheckTLS("sabi.knightkun.codes") || !hub.CheckTLS("relay.sabi.knightkun.codes") {
		t.Fatalf("expected CheckTLS to approve active host %s", ingestHost)
	}
	if hub.CheckTLS("unknown1.ingest.sabi.knightkun.codes") || hub.CheckTLS("evil.example.com") {
		t.Fatal("CheckTLS approved unregistered host")
	}

	// Reject GET / non-OTLP / wrong bearer token.
	doIngest := func(method, path, token, body string) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), method, relaySrv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Host = ingestHost
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	if r := doIngest(http.MethodGet, "/v1/traces", hello.Token, ""); r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", r.StatusCode)
	}
	if r := doIngest(http.MethodPost, "/index.html", hello.Token, ""); r.StatusCode != http.StatusNotFound {
		t.Fatalf("non-OTLP path status = %d, want 404", r.StatusCode)
	}
	if r := doIngest(http.MethodPost, "/v1/traces", "wrong-token", `{}`); r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong bearer status = %d, want 401", r.StatusCode)
	}

	// Valid OTLP POST succeeds and reaches local handler.
	resp := doIngest(http.MethodPost, "/v1/traces", hello.Token, `{"resourceSpans":[]}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || received.Load() != 1 {
		t.Fatalf("valid OTLP ingest: status=%d received=%d", resp.StatusCode, received.Load())
	}

	cancel()
	<-clientDone
}
