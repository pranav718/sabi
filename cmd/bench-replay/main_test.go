package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/bench/cold"
	"github.com/pranav718/sabi/internal/bench/replay"
)

func stubBench(t *testing.T, replayFn func(context.Context, replay.Workload, string, string) replay.Result, coldFn func(context.Context) ([]cold.Result, error)) {
	t.Helper()
	oldReplay, oldCold := replayRun, coldRun
	replayRun, coldRun = replayFn, coldFn
	t.Cleanup(func() { replayRun, coldRun = oldReplay, oldCold })
}

func TestRunInvalidFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-profile", "bogus"},
		{"-protocol", "udp"},
		{"-sync", "fast"},
		{"-profile", "small", "extra"},
		{"-unknown"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) = %d, want 2", args, code)
		}
		if stdout.Len() != 0 {
			t.Errorf("run(%v) wrote report on invalid flags: %s", args, stdout.String())
		}
	}
}

func TestRunReportSchema(t *testing.T) {
	stubBench(t,
		func(context.Context, replay.Workload, string, string) replay.Result {
			return replay.Result{Ingest: replay.Ingest{Accepted: 1000, Protocol: "http", Sync: "always"}, Valid: true}
		},
		func(context.Context) ([]cold.Result, error) {
			return []cold.Result{{
				Backend: cold.BackendLocal,
				Fresh:   cold.ReadMetrics{Correct: true},
				Warm:    cold.ReadMetrics{Correct: true},
			}}, nil
		},
	)
	args := []string{"-profile", "small", "-protocol", "http", "-sync", "always"}
	var stdout, stderr bytes.Buffer
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, stderr = %s", code, stderr.String())
	}
	var r map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
		t.Fatalf("report is not JSON: %v", err)
	}
	for _, key := range []string{
		"revision", "dirty", "go", "os", "arch", "logical_cpus", "gomaxprocs", "flags",
		"profile", "seed", "batch_size", "workload", "flush_bytes", "batch_sync_interval_ns",
		"maintenance_interval_ns", "started_utc", "duration_ns", "runs", "cold_reads", "failures",
	} {
		if _, ok := r[key]; !ok {
			t.Errorf("report missing %q", key)
		}
	}
	if runs, ok := r["runs"].([]any); !ok || len(runs) != 1 {
		t.Fatalf("runs = %#v, want 1 entry", r["runs"])
	}
	if failures, ok := r["failures"].([]any); !ok || len(failures) != 0 {
		t.Fatalf("failures = %#v, want empty", r["failures"])
	}
}

func TestRunExitCodesOnFailures(t *testing.T) {
	okReplay := func(context.Context, replay.Workload, string, string) replay.Result {
		return replay.Result{Ingest: replay.Ingest{Accepted: 1000, Protocol: "http", Sync: "always"}, Valid: true}
	}
	okCold := func(context.Context) ([]cold.Result, error) {
		return []cold.Result{{
			Backend: cold.BackendLocal,
			Fresh:   cold.ReadMetrics{Correct: true},
			Warm:    cold.ReadMetrics{Correct: true},
		}}, nil
	}
	args := []string{"-profile", "small", "-protocol", "http", "-sync", "always"}
	for name, tc := range map[string]struct {
		replay func(context.Context, replay.Workload, string, string) replay.Result
		cold   func(context.Context) ([]cold.Result, error)
		want   string
	}{
		"invalid replay": {
			replay: func(context.Context, replay.Workload, string, string) replay.Result {
				return replay.Result{Ingest: replay.Ingest{Protocol: "http", Sync: "always"}, Failure: "partial success"}
			},
			cold: okCold,
			want: "http/always: partial success",
		},
		"incorrect cold trace": {
			replay: okReplay,
			cold: func(context.Context) ([]cold.Result, error) {
				return []cold.Result{{Backend: cold.BackendS3, Fresh: cold.ReadMetrics{Correct: false}}}, nil
			},
			want: "incorrect trace from s3",
		},
		"cold error": {
			replay: okReplay,
			cold: func(context.Context) ([]cold.Result, error) {
				return nil, errors.New("cold backend failed")
			},
			want: "cold backend failed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			stubBench(t, tc.replay, tc.cold)
			var stdout, stderr bytes.Buffer
			if code := run(args, &stdout, &stderr); code != 1 {
				t.Fatalf("run = %d, want 1 (stderr=%s)", code, stderr.String())
			}
			var r struct {
				Failures []string `json:"failures"`
			}
			if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
				t.Fatalf("report is not JSON: %v", err)
			}
			if len(r.Failures) == 0 || !strings.Contains(strings.Join(r.Failures, "; "), tc.want) {
				t.Fatalf("failures = %v, want %q", r.Failures, tc.want)
			}
		})
	}
}
