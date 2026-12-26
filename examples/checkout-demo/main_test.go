package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func buildBinaries(t *testing.T) (sabiBin, demoBin string) {
	t.Helper()
	binDir := t.TempDir()
	sabiBin = filepath.Join(binDir, "sabi")
	demoBin = filepath.Join(binDir, "checkout-demo")

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	buildSabi := exec.Command("go", "build", "-o", sabiBin, "./cmd/sabi")
	buildSabi.Dir = root
	if out, err := buildSabi.CombinedOutput(); err != nil {
		t.Fatalf("build sabi: %v\n%s", err, out)
	}

	buildDemo := exec.Command("go", "build", "-o", demoBin, ".")
	if out, err := buildDemo.CombinedOutput(); err != nil {
		t.Fatalf("build checkout-demo: %v\n%s", err, out)
	}
	return sabiBin, demoBin
}

func cleanChildEnv(extra []string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if strings.HasPrefix(kv, "SABI_AUTH_TOKEN=") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

func startSabi(t *testing.T, sabiBin, dataDir string) (apiAddr, httpAddr string, stopFn func()) {
	t.Helper()
	cmd := exec.Command(sabiBin,
		"serve",
		"--data-dir", dataDir,
		"--api-addr", "127.0.0.1:0",
		"--otlp-grpc-addr", "127.0.0.1:0",
		"--otlp-http-addr", "127.0.0.1:0",
	)
	cmd.Env = cleanChildEnv(nil)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sabi: %v", err)
	}

	var logsMu sync.Mutex
	var logs bytes.Buffer
	readyCh := make(chan string, 1)
	stderrDone := make(chan struct{})
	waitCh := make(chan error, 1)
	go func() {
		defer close(stderrDone)
		sc := bufio.NewScanner(stderr)
		sent := false
		for sc.Scan() {
			line := sc.Text()
			logsMu.Lock()
			logs.WriteString(line)
			logs.WriteByte('\n')
			logsMu.Unlock()
			if !sent && strings.HasPrefix(line, "sabi api=") {
				sent = true
				readyCh <- line
			}
		}
		if !sent {
			close(readyCh)
		}
	}()
	go func() {
		<-stderrDone
		waitCh <- cmd.Wait()
	}()

	var stopped bool
	stopFn = func() {
		if stopped {
			return
		}
		stopped = true
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-waitCh:
			if err != nil {
				logsMu.Lock()
				logOut := logs.String()
				logsMu.Unlock()
				t.Errorf("sabi serve exited with %v\n%s", err, logOut)
			}
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-waitCh
			t.Errorf("timed out stopping sabi serve")
		}
	}
	t.Cleanup(stopFn)

	var grpcAddr string
	select {
	case line, ok := <-readyCh:
		if !ok {
			err := <-waitCh
			stopped = true
			logsMu.Lock()
			logOut := logs.String()
			logsMu.Unlock()
			t.Fatalf("sabi serve exited early: %v\n%s", err, logOut)
		}
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &apiAddr, &grpcAddr, &httpAddr); err != nil {
			t.Fatalf("parse startup line %q: %v", line, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for sabi serve startup")
	}

	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + apiAddr + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return apiAddr, httpAddr, stopFn
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("healthz check failed on %s", apiAddr)
	return "", "", stopFn
}

func runCLIWithEnv(t *testing.T, bin string, extraEnv []string, args ...string) (string, int, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = cleanChildEnv(extraEnv)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return string(out), exitErr.ExitCode(), err
	}
	return string(out), -1, err
}

func runCLI(t *testing.T, bin string, args ...string) (string, int, error) {
	t.Helper()
	return runCLIWithEnv(t, bin, nil, args...)
}

func TestCheckoutDemoEndToEnd(t *testing.T) {
	sabiBin, demoBin := buildBinaries(t)
	apiAddr, httpAddr, stopFn := startSabi(t, sabiBin, t.TempDir())
	apiURL := "http://" + apiAddr
	otlpURL := "http://" + httpAddr

	demoOut, code, err := runCLI(t, demoBin, "--mode=demo", "--otlp-http", otlpURL)
	if err != nil || code != 0 {
		t.Fatalf("demo failed (code=%d err=%v):\n%s", code, err, demoOut)
	}

	reNPlus1 := regexp.MustCompile(`n\+1 regression \(12 db calls \+ log\):\s+([0-9a-f]{32})`)
	reSlow := regexp.MustCompile(`slow db call \(230ms \+ retry event\):\s+([0-9a-f]{32})`)
	mNPlus1 := reNPlus1.FindStringSubmatch(demoOut)
	mSlow := reSlow.FindStringSubmatch(demoOut)
	if len(mNPlus1) != 2 || len(mSlow) != 2 {
		t.Fatalf("missing trace IDs in demo output:\n%s", demoOut)
	}
	nplus1ID := mNPlus1[1]
	slowID := mSlow[1]

	explainOut, code, err := runCLI(t, sabiBin, "explain", "--addr", apiURL, nplus1ID)
	if err != nil || code != 0 {
		t.Fatalf("sabi explain n+1 failed (code=%d err=%v):\n%s", code, err, explainOut)
	}
	if !strings.Contains(explainOut, "SELECT order") || !strings.Contains(explainOut, "1->12 (+11)") {
		t.Fatalf("expected 1->12 (+11) SELECT order in explain output:\n%s", explainOut)
	}

	slowExplainOut, code, err := runCLI(t, sabiBin, "explain", "--addr", apiURL, slowID)
	if err != nil || code != 0 {
		t.Fatalf("sabi explain slow failed (code=%d err=%v):\n%s", code, err, slowExplainOut)
	}
	if !strings.Contains(slowExplainOut, "SELECT order") || !strings.Contains(slowExplainOut, "230.00ms") {
		t.Fatalf("expected 230.00ms SELECT order in slow explain output:\n%s", slowExplainOut)
	}

	traceLogsOut, code, err := runCLI(t, sabiBin, "trace", "--addr", apiURL, "--logs", nplus1ID)
	if err != nil || code != 0 {
		t.Fatalf("sabi trace --logs failed (code=%d err=%v):\n%s", code, err, traceLogsOut)
	}
	if !strings.Contains(traceLogsOut, "logs=1") || !strings.Contains(traceLogsOut, "possible N+1") {
		t.Fatalf("expected correlated log in trace output:\n%s", traceLogsOut)
	}

	slowTraceOut, code, err := runCLI(t, sabiBin, "trace", "--addr", apiURL, slowID)
	if err != nil || code != 0 {
		t.Fatalf("sabi trace slow failed (code=%d err=%v):\n%s", code, err, slowTraceOut)
	}
	if !strings.Contains(slowTraceOut, "retry") {
		t.Fatalf("expected retry event in slow trace output:\n%s", slowTraceOut)
	}

	queryOut, code, err := runCLI(t, sabiBin, "query", "--addr", apiURL, "service=web | bucket(1m) count()", "--since", "15m")
	if err != nil || code != 0 {
		t.Fatalf("sabi query failed (code=%d err=%v):\n%s", code, err, queryOut)
	}
	if !strings.Contains(queryOut, "matched=10") {
		t.Fatalf("expected matched=10 in query output:\n%s", queryOut)
	}

	stopFn()

	workDir := t.TempDir()
	beforeFile := filepath.Join(workDir, "before.json")
	afterFile := filepath.Join(workDir, "after.json")

	beforeOut, code, err := runCLI(t, sabiBin, "run", "--out", beforeFile, "--workload", "checkout", "--protocol", "http/json", "--", demoBin, "--mode=baseline")
	if err != nil || code != 0 {
		t.Fatalf("sabi run baseline failed (code=%d err=%v):\n%s", code, err, beforeOut)
	}
	afterOut, code, err := runCLI(t, sabiBin, "run", "--out", afterFile, "--workload", "checkout", "--protocol", "http/json", "--", demoBin, "--mode=nplus1")
	if err != nil || code != 0 {
		t.Fatalf("sabi run nplus1 failed (code=%d err=%v):\n%s", code, err, afterOut)
	}

	checkOut, code, err := runCLI(t, sabiBin, "check", beforeFile, afterFile, "--fail-on", "extra-calls")
	if code != 2 {
		t.Fatalf("sabi check expected exit code 2, got code=%d err=%v\n%s", code, err, checkOut)
	}
	if !strings.Contains(checkOut, "11 extra calls") || !strings.Contains(checkOut, "calls=1->12 (+11)") || !strings.Contains(checkOut, "failed: extra-calls") {
		t.Fatalf("unexpected sabi check output:\n%s", checkOut)
	}
	if _, err := os.Stat(beforeFile); err != nil {
		t.Fatalf("missing before.json: %v", err)
	}

	// Verify sabi run still succeeds when SABI_AUTH_TOKEN is exported in the parent shell
	// and OTEL_EXPORTER_OTLP_LOGS_ENDPOINT is invalid for trace-only modes.
	envFile := filepath.Join(workDir, "with-env.json")
	envOut, envCode, envErr := runCLIWithEnv(t, sabiBin,
		[]string{"SABI_AUTH_TOKEN=unrelated-shell-token", "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=://bad-logs-url"},
		"run", "--out", envFile, "--workload", "checkout", "--protocol", "http/json", "--", demoBin, "--mode=baseline",
	)
	if envErr != nil || envCode != 0 {
		t.Fatalf("sabi run with SABI_AUTH_TOKEN set failed (code=%d err=%v):\n%s", envCode, envErr, envOut)
	}
}

func TestCheckoutDemoRedirects(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/traces" {
					http.Redirect(w, r, "/receiver", code)
					return
				}
				if r.Method != http.MethodPost || r.ContentLength <= 0 {
					t.Errorf("redirect lost the export: %s, %d bytes", r.Method, r.ContentLength)
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, "{}")
			}))
			defer stub.Close()
			var out bytes.Buffer
			err := run([]string{"--mode=baseline", "--otlp-http", stub.URL}, &out)
			if code == 307 || code == 308 {
				if err != nil || out.Len() == 0 {
					t.Fatalf("expected successful POST, err=%v out=%q", err, out.String())
				}
			} else if err == nil || out.Len() != 0 {
				t.Fatalf("expected redirect failure, err=%v out=%q", err, out.String())
			}
		})
	}
}

func TestCheckoutDemoExportResponse(t *testing.T) {
	const jsonType = "application/json"
	atLimit := "{}" + strings.Repeat(" ", (1<<20)-2)
	for _, tc := range []struct {
		name, signal string
		status       int
		contentType  string
		body         string
		wantErr      string
	}{
		{"success", "traces", 200, jsonType, `{}`, ""},
		{"at limit", "traces", 200, jsonType, atLimit, ""},
		{"warning", "traces", 200, jsonType + "; charset=utf-8", `{"partialSuccess":{"rejectedSpans":"0","errorMessage":"warning"}}`, ""},
		{"implicit zero", "logs", 200, jsonType, `{"partialSuccess":{"errorMessage":"warning"},"futureField":1}`, ""},
		{"zero logs", "logs", 200, jsonType, `{"partialSuccess":{"rejectedLogRecords":0}}`, ""},
		{"unset fields", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":null}}`, ""},
		{"trace rejection", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":"2","errorMessage":"rejected"}}`, "partial rejection (rejectedSpans=2"},
		{"log rejection", "logs", 200, jsonType, `{"partialSuccess":{"rejectedLogRecords":1,"errorMessage":"dropped"}}`, "rejectedLogRecords=1"},
		{"integral exponent", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":1.0e0}}`, "rejectedSpans=1"},
		{"wrong status", "traces", 202, jsonType, `{}`, "HTTP 202"},
		{"server error", "traces", 503, "text/plain", "busy", "HTTP 503: busy"},
		{"html", "traces", 200, "text/html", "<html>hello</html>", "Content-Type"},
		{"wrong media type", "traces", 200, "text/plain", `{}`, "Content-Type"},
		{"empty", "traces", 200, jsonType, "", "invalid OTLP"},
		{"null", "traces", 200, jsonType, `null`, "invalid OTLP"},
		{"array", "traces", 200, jsonType, `[]`, "invalid OTLP"},
		{"malformed", "traces", 200, jsonType, `{"partialSuccess":`, "invalid OTLP"},
		{"trailing data", "traces", 200, jsonType, `{}{}`, "invalid OTLP"},
		{"bad partial success", "traces", 200, jsonType, `{"partialSuccess":false}`, "invalid OTLP"},
		{"bad message", "traces", 200, jsonType, `{"partialSuccess":{"errorMessage":42}}`, "invalid OTLP"},
		{"invalid count", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":"many"}}`, "invalid OTLP"},
		{"empty count", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":""}}`, "invalid OTLP"},
		{"hex count", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":"0x0"}}`, "invalid OTLP"},
		{"negative count", "logs", 200, jsonType, `{"partialSuccess":{"rejectedLogRecords":"-1"}}`, "invalid OTLP"},
		{"fraction", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":0.5}}`, "invalid OTLP"},
		{"overflow", "logs", 200, jsonType, `{"partialSuccess":{"rejectedLogRecords":9223372036854775808}}`, "invalid OTLP"},
		{"duplicate count", "traces", 200, jsonType, `{"partialSuccess":{"rejectedSpans":1,"rejectedSpans":0}}`, "invalid OTLP"},
		{"oversize valid prefix", "traces", 200, jsonType, atLimit + " ", "exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/"+tc.signal {
					w.Header().Set("Content-Type", jsonType)
					fmt.Fprint(w, "{}")
					return
				}
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer stub.Close()

			mode := "baseline"
			if tc.signal == "logs" {
				mode = "demo"
			}
			var out bytes.Buffer
			err := run([]string{"--mode", mode, "--otlp-http", stub.URL}, &out)
			if tc.wantErr == "" {
				if err != nil || out.Len() == 0 {
					t.Fatalf("expected success, got err=%v out=%q", err, out.String())
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) || out.Len() != 0 {
				t.Fatalf("expected %q and no success output, got err=%v out=%q", tc.wantErr, err, out.String())
			}
		})
	}
}

func TestCheckoutDemoHelpers(t *testing.T) {
	gotURL, err := appendSignalSuffix("http://127.0.0.1:4318/ingest?test=yes", "/v1/traces")
	if err != nil {
		t.Fatalf("appendSignalSuffix: %v", err)
	}
	if gotURL != "http://127.0.0.1:4318/ingest/v1/traces?test=yes" {
		t.Fatalf("appendSignalSuffix = %q, want path suffix before query", gotURL)
	}

	h := resolveHeaders(false, "", "fallback-token", "authorization=Bearer%20injected-token", "")
	if got := h.Get("Authorization"); got != "Bearer injected-token" {
		t.Fatalf("resolveHeaders Auth = %q, want injected OTLP header over SABI_AUTH_TOKEN", got)
	}
	hFlag := resolveHeaders(true, "flag-token", "fallback-token", "authorization=Bearer%20injected-token", "")
	if got := hFlag.Get("Authorization"); got != "Bearer flag-token" {
		t.Fatalf("resolveHeaders explicit flag = %q, want Bearer flag-token", got)
	}

	// Verify trace-only modes ignore an invalid OTEL_EXPORTER_OTLP_LOGS_ENDPOINT directly.
	okStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer okStub.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", okStub.URL+"/v1/traces")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "://invalid-logs-url")
	var out bytes.Buffer
	if err := run([]string{"--mode=baseline"}, &out); err != nil {
		t.Fatalf("baseline mode failed with invalid logs endpoint: %v", err)
	}
	out.Reset()
	if err := run([]string{"--mode=nplus1"}, &out); err != nil {
		t.Fatalf("nplus1 mode failed with invalid logs endpoint: %v", err)
	}
}
