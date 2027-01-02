package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wal"
)

func TestDemoScenariosAndJSON(t *testing.T) {
	var out, errOut bytes.Buffer
	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "nplus1"}); err != nil {
		t.Fatalf("demo nplus1: %v", err)
	}
	got := out.String()
	for _, want := range []string{"POST /checkout", "SELECT order", "1->12 (+11)", "baseline: 8 healthy"} {
		if !strings.Contains(got, want) {
			t.Errorf("demo nplus1 output missing %q:\n%s", want, got)
		}
	}

	out.Reset()
	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "retry"}); err != nil {
		t.Fatalf("demo retry: %v", err)
	}
	if !strings.Contains(out.String(), "postgres lock wait exceeded") {
		t.Errorf("demo retry missing correlated warning log:\n%s", out.String())
	}

	out.Reset()
	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "both"}); err != nil {
		t.Fatalf("demo both: %v", err)
	}
	if !strings.Contains(out.String(), "1->12 (+11)") || !strings.Contains(out.String(), "postgres lock wait exceeded") {
		t.Errorf("demo both missing expected sections:\n%s", out.String())
	}

	out.Reset()
	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "nplus1", jsonOut: true}); err != nil {
		t.Fatalf("demo json: %v", err)
	}
	var exp trace.Explanation
	if err := json.Unmarshal(out.Bytes(), &exp); err != nil {
		t.Fatalf("decode demo json: %v\n%s", err, out.String())
	}
	if exp.TraceID == "" || exp.ReferenceID == "" || exp.DurationNS <= exp.ReferenceDurationNS {
		t.Fatalf("unexpected demo explanation: %+v", exp)
	}

	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "bad"}); err == nil {
		t.Fatal("expected error for invalid scenario")
	}
	if err := runDemo(t.Context(), &out, &errOut, demoOptions{scenario: "both", jsonOut: true}); err == nil {
		t.Fatal("expected error for --json with --scenario both")
	}
}

func TestExplainWithoutTraceIDPicksSlowestRoot(t *testing.T) {
	dir := t.TempDir()
	engine, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	srv := api.New(engine, 16)
	defer srv.Close()
	hs := httptest.NewServer(srv)
	defer hs.Close()

	// Empty store returns a clear error.
	if _, err := runCLICmd(t.Context(), "explain", "--addr", hs.URL); err == nil || !strings.Contains(err.Error(), "no traces found") {
		t.Fatalf("empty explain: want no traces error, got %v", err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	traces, err := seedDemoCheckoutData(t.Context(), engine, now)
	if err != nil {
		t.Fatal(err)
	}

	// Slowest root across demo data is the 250ms retry trace.
	out, err := runCLICmd(t.Context(), "explain", "--addr", hs.URL, "--since", "15m")
	if err != nil {
		t.Fatalf("no-arg explain: %v", err)
	}
	if !strings.Contains(out, "trace="+traces.retry.String()) {
		t.Fatalf("expected slowest root %s, got:\n%s", traces.retry.String(), out)
	}

	// Filtering by a service with no traces returns a clean error.
	if _, err := runCLICmd(t.Context(), "explain", "--addr", hs.URL, "--service", "missing-svc"); err == nil || !strings.Contains(err.Error(), "no traces found") {
		t.Fatalf("filtered empty explain: got %v", err)
	}
}

func TestDevRunsChildWithOTLPAndStoresSpans(t *testing.T) {
	if os.Getenv("SABI_DEV_TEST_HELPER") == "1" {
		endpoint := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
		if endpoint == "" {
			os.Exit(11)
		}
		now := time.Now().UTC().UnixNano()
		payload := `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"dev-app"}}]},"scopeSpans":[{"spans":[{"traceId":"11111111111111111111111111111111","spanId":"2222222222222222","name":"GET /hello","kind":2,"startTimeUnixNano":"` +
			formatInt64(now) + `","endTimeUnixNano":"` + formatInt64(now+int64(15*time.Millisecond)) + `","status":{"code":1}}]}]}]}`
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint, strings.NewReader(payload))
		if err != nil {
			os.Exit(12)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			os.Exit(13)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			os.Exit(14)
		}
		os.Exit(0)
	}

	dataDir := filepath.Join(t.TempDir(), "sabi-data")
	t.Setenv("SABI_DEV_TEST_HELPER", "1")
	cmd := newRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{
		"dev",
		"--data-dir", dataDir,
		"--api-addr", "127.0.0.1:0",
		"--protocol", "http/json",
		"--", os.Args[0], "-test.run=^TestDevRunsChildWithOTLPAndStoresSpans$",
	})
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatalf("sabi dev failed: %v\nstderr:\n%s", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "captured 1 spans") {
		t.Fatalf("expected captured 1 spans in stderr:\n%s", stderr.String())
	}

	// Verify span persisted to dataDir.
	engine, err := storage.Open(dataDir, storage.Options{DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	tid, _ := model.ParseTraceID("11111111111111111111111111111111")
	spans, err := engine.FindTraceLimitContext(t.Context(), tid, 10)
	if err != nil || len(spans) != 1 || spans[0].ServiceName != "dev-app" {
		t.Fatalf("persisted spans = %+v, err = %v", spans, err)
	}
}

func formatInt64(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestMCPInstallClientsAndValidation(t *testing.T) {
	// 1. Generic snippet.
	var out bytes.Buffer
	err := runMCPInstall(&out, mcpInstallOptions{
		client:     "generic",
		addr:       "http://127.0.0.1:8080",
		binaryPath: "/usr/local/bin/sabi",
	})
	if err != nil {
		t.Fatalf("generic mcp install: %v", err)
	}
	if !strings.Contains(out.String(), `"/usr/local/bin/sabi"`) || !strings.Contains(out.String(), `"http://127.0.0.1:8080"`) {
		t.Fatalf("unexpected generic snippet:\n%s", out.String())
	}

	// 2. Claude JSON preserves unrelated keys and servers.
	claudePath := filepath.Join(t.TempDir(), "claude.json")
	if err := os.WriteFile(claudePath, []byte(`{"theme":"dark","mcpServers":{"other":{"command":"other-bin"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	err = runMCPInstall(&out, mcpInstallOptions{
		client:     "claude",
		addr:       "http://127.0.0.1:9090/",
		configPath: claudePath,
		binaryPath: "/opt/bin/sabi",
	})
	if err != nil {
		t.Fatalf("claude mcp install: %v", err)
	}
	raw, err := os.ReadFile(claudePath)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid claude json: %v\n%s", err, raw)
	}
	if parsed["theme"] != "dark" {
		t.Fatalf("lost existing key: %+v", parsed)
	}
	servers := parsed["mcpServers"].(map[string]any)
	if servers["other"] == nil || servers["sabi"] == nil {
		t.Fatalf("expected both other and sabi servers: %+v", servers)
	}

	// 3. Codex TOML appends and replaces idempotently without losing other sections.
	codexPath := filepath.Join(t.TempDir(), "config.toml")
	initialTOML := "model = \"gpt-6.3-astra\"\n\n[mcp_servers.other]\ncommand = \"other\"\n"
	if err := os.WriteFile(codexPath, []byte(initialTOML), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"http://127.0.0.1:8080", "http://127.0.0.1:8081"} {
		out.Reset()
		err = runMCPInstall(&out, mcpInstallOptions{
			client:     "codex",
			addr:       addr,
			configPath: codexPath,
			binaryPath: "/opt/bin/sabi",
		})
		if err != nil {
			t.Fatalf("codex mcp install (%s): %v", addr, err)
		}
	}
	tomlRaw, err := os.ReadFile(codexPath)
	if err != nil {
		t.Fatal(err)
	}
	tomlText := string(tomlRaw)
	if strings.Count(tomlText, "[mcp_servers.sabi]") != 1 {
		t.Fatalf("expected single [mcp_servers.sabi] block:\n%s", tomlText)
	}
	if !strings.Contains(tomlText, "[mcp_servers.other]") || !strings.Contains(tomlText, "http://127.0.0.1:8081") {
		t.Fatalf("unexpected codex toml:\n%s", tomlText)
	}

	// 4. Dry-run does not create file.
	dryPath := filepath.Join(t.TempDir(), "cursor-mcp.json")
	out.Reset()
	err = runMCPInstall(&out, mcpInstallOptions{
		client:     "cursor",
		addr:       "http://127.0.0.1:8080",
		configPath: dryPath,
		binaryPath: "/opt/bin/sabi",
		dryRun:     true,
	})
	if err != nil {
		t.Fatalf("dry-run cursor install: %v", err)
	}
	if _, err := os.Stat(dryPath); !os.IsNotExist(err) {
		t.Fatalf("dry-run created file: %v", err)
	}

	// 5. Rejects invalid addresses with credentials/query/fragment.
	for _, bad := range []string{"http://user:pass@127.0.0.1:8080", "http://127.0.0.1:8080?x=1", "http://127.0.0.1:8080#", "ftp://127.0.0.1:8080"} {
		if err := runMCPInstall(&out, mcpInstallOptions{client: "generic", addr: bad}); err == nil {
			t.Errorf("accepted invalid --addr %q", bad)
		}
	}
}
