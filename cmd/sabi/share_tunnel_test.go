package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/relay"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func TestShareDryRunAndUpload(t *testing.T) {
	dir := t.TempDir()
	engine, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	now := time.Now().UTC().Truncate(time.Millisecond)
	traces, err := seedDemoCheckoutData(t.Context(), engine, now)
	if err != nil {
		t.Fatal(err)
	}
	// Inject a sensitive attribute into a log to verify client-side redaction.
	if err := engine.WriteLogs(t.Context(), []model.LogRecord{{
		Timestamp:    now.UnixNano(),
		ObservedTime: now.UnixNano(),
		Severity:     model.Severity(13),
		SeverityText: "WARN",
		Body:         "auth header Bearer super-secret-value email user@example.com",
		ServiceName:  "web",
		TraceID:      traces.nplus1,
	}}); err != nil {
		t.Fatal(err)
	}

	srv := api.New(engine, 16)
	defer srv.Close()
	apiSrv := httptest.NewServer(srv)
	defer apiSrv.Close()

	// 1. Dry-run prints redacted JSON without contacting any remote server.
	out, err := runCLICmd(t.Context(), "share", traces.nplus1.String(), "--addr", apiSrv.URL, "--dry-run")
	if err != nil {
		t.Fatalf("share --dry-run: %v", err)
	}
	if strings.Contains(out, "super-secret-value") || strings.Contains(out, "user@example.com") {
		t.Fatalf("dry-run leaked secret:\n%s", out)
	}
	if !strings.Contains(out, traces.nplus1.String()) {
		t.Fatalf("dry-run missing trace ID:\n%s", out)
	}

	// 2. Upload against a local relay ShareStore.
	shareStore, err := relay.NewShareStore(relay.ShareStoreConfig{
		Dir:       t.TempDir(),
		PublicURL: "https://sabi.knightkun.codes",
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/share", shareStore.HandleCreate)
	mux.HandleFunc("/t/", func(w http.ResponseWriter, r *http.Request) {
		shareStore.HandleViewHTML(w, r, strings.TrimPrefix(r.URL.Path, "/t/"))
	})
	shareSrv := httptest.NewServer(mux)
	defer shareSrv.Close()

	// No-arg share automatically picks slowest trace (retry trace).
	out, err = runCLICmd(t.Context(), "share", "--addr", apiSrv.URL, "--share-url", shareSrv.URL)
	if err != nil {
		t.Fatalf("share upload: %v", err)
	}
	if !strings.HasPrefix(out, "https://sabi.knightkun.codes/t/") {
		t.Fatalf("unexpected share output: %q", out)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServeWithTunnelReceivesOTLPIntoLocalEngine(t *testing.T) {
	hub := relay.NewTunnelHub(relay.TunnelHubConfig{
		BaseDomain:   "sabi.knightkun.codes",
		RelayHost:    "relay.sabi.knightkun.codes",
		IngestDomain: "ingest.sabi.knightkun.codes",
		Scheme:       "http",
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/tunnel", hub.HandleControl)
	mux.HandleFunc("/", hub.HandleIngest)
	relaySrv := httptest.NewServer(mux)
	defer relaySrv.Close()

	wsURL := "ws" + strings.TrimPrefix(relaySrv.URL, "http") + "/v1/tunnel"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var logBuf syncBuffer
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, serveOptions{
			dataDir:           t.TempDir(),
			apiAddr:           "127.0.0.1:0",
			grpcAddr:          "127.0.0.1:0",
			httpAddr:          "127.0.0.1:0",
			tailCapacity:      16,
			walSync:           "off",
			disableCompaction: true,
			tunnel:            true,
			tunnelURL:         wsURL,
		}, &logBuf)
	}()

	// Wait for serve + tunnel ready output.
	var apiAddr, endpoint, bearerToken string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		text := logBuf.String()
		for _, line := range strings.Split(text, "\n") {
			if strings.HasPrefix(line, "sabi api=") {
				fields := strings.Fields(line)
				for _, f := range fields {
					if v, ok := strings.CutPrefix(f, "api="); ok {
						apiAddr = "http://" + v
					}
				}
			}
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "export OTEL_EXPORTER_OTLP_ENDPOINT="); ok {
				endpoint = v
			}
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), `export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer `); ok {
				bearerToken = strings.TrimSuffix(v, `"`)
			}
		}
		if apiAddr != "" && endpoint != "" && bearerToken != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if apiAddr == "" || endpoint == "" || bearerToken == "" {
		cancel()
		<-done
		t.Fatalf("tunnel did not become ready:\n%s", logBuf.String())
	}

	ingestHost := strings.TrimPrefix(endpoint, "http://")
	now := time.Now().UTC().UnixNano()
	payload := `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"vercel-app"}}]},"scopeSpans":[{"spans":[{"traceId":"33333333333333333333333333333333","spanId":"4444444444444444","name":"GET /api/checkout","kind":2,"startTimeUnixNano":"` +
		formatInt64(now) + `","endTimeUnixNano":"` + formatInt64(now+int64(42*time.Millisecond)) + `","status":{"code":1}}]}]}]}`

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, relaySrv.URL+"/v1/traces", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = ingestHost
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tunneled OTLP ingest failed: status=%d body=%s", resp.StatusCode, body)
	}

	// Verify the trace landed in the local Sabi query API!
	getResp, err := http.Get(apiAddr + "/api/traces/33333333333333333333333333333333")
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()
	var tree struct {
		TraceID    string `json:"trace_id"`
		TotalSpans int    `json:"total_spans"`
	}
	if err := json.NewDecoder(getResp.Body).Decode(&tree); err != nil {
		t.Fatal(err)
	}
	if getResp.StatusCode != http.StatusOK || tree.TraceID != "33333333333333333333333333333333" || tree.TotalSpans != 1 {
		t.Fatalf("unexpected local trace readback: status=%d tree=%+v", getResp.StatusCode, tree)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve shutdown error: %v", err)
	}
}
