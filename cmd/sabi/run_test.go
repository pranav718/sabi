package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/run"
)

func TestRunExport(t *testing.T) {
	if os.Getenv("SABI_RUN_TEST_CHILD") == "1" {
		endpoint := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
		if os.Getenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE") != "" {
			t.Fatal("inherited remote collector certificate")
		}
		for _, key := range []string{"NO_PROXY", "no_proxy"} {
			if os.Getenv(key) != "internal.example,127.0.0.1" {
				t.Fatalf("%s lost the existing bypass or the capture endpoint", key)
			}
		}
		const body = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"00000000000000000000000000000001","spanId":"0000000000000001","name":"private-operation","startTimeUnixNano":"10","endTimeUnixNano":"20"}]}]}]}`
		header, err := url.PathUnescape(strings.TrimPrefix(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS"), "authorization="))
		if err != nil {
			t.Fatal(err)
		}
		for _, code := range []int{401, 200} {
			req, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			if code == 200 {
				req.Header.Set("Authorization", header)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != code {
				t.Fatalf("export status %d, want %d", resp.StatusCode, code)
			}
		}
		return
	}
	t.Setenv("SABI_RUN_TEST_CHILD", "1")
	t.Setenv("NO_PROXY", "internal.example")
	t.Setenv("no_proxy", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", "collector.pem")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://127.0.0.1:1")
	out := filepath.Join(t.TempDir(), "run.json")
	output, err := runCLICmd(t.Context(), "run", "--out", out, "--protocol", "http/json", "--", os.Args[0], "-test.run=^TestRunExport$")
	if err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var summary run.Summary
	if err := json.Unmarshal(raw, &summary); err != nil || summary.Version != 1 || summary.Spans != 1 || summary.Incomplete || bytes.Contains(raw, []byte("private-operation")) {
		t.Fatalf("capture %s: %v", raw, err)
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != "http://127.0.0.1:1" {
		t.Fatal("parent endpoint changed")
	}
}

func TestRunEmptyFailure(t *testing.T) {
	t.Chdir(t.TempDir())
	out := "run.json"
	var stderr bytes.Buffer
	cmd := newRootCmd()
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"run", "--out", out, "--", "sh", "-c", `test -z "$(ls -A)" && exit 27`})
	if err := cmd.ExecuteContext(t.Context()); err != exitStatus(27) || !strings.Contains(stderr.String(), "no telemetry received") {
		t.Fatalf("exit %v: %s", err, stderr.String())
	}
	var s run.Summary
	raw, err := os.ReadFile(out)
	if err != nil || json.Unmarshal(raw, &s) != nil || !s.Incomplete || s.ExitCode != 27 {
		t.Fatal(s, err)
	}
}

func TestRunCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	child := exec.Command("sh", "-c", "trap 'exit 42' TERM; echo ready; while :; do sleep 1; done")
	ready, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if _, err := ready.Read(make([]byte, 1)); err == nil {
			cancel()
		}
	}()
	code, interrupted, err := runChild(ctx, child)
	if err != nil || code != 42 || !interrupted {
		t.Fatal(code, interrupted, err)
	}
}
