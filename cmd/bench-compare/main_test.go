package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/bench/compare"
)

func stubCompare(t *testing.T, fn func(context.Context, compare.Config) (compare.Report, error)) {
	t.Helper()
	old := runCompare
	runCompare = fn
	t.Cleanup(func() { runCompare = old })
}

func TestRunInvalidFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-profile", "bogus"},
		{"-protocol", "udp"},
		{"-sync", "fast"},
		{"-runs", "4"},
		{"-runs", "0"},
		{"-targets", ""},
		{"-targets", "sabi,unknown"},
		{"-targets", "sabi,sabi"},
		{"-targets", "sabi,"},
		{"-profile", "small", "extra"},
		{"-unknown"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) = %d, want 2 (stderr=%q)", args, code, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Errorf("run(%v) wrote report on invalid flags: %s", args, stdout.String())
		}
	}
}

func TestRunHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("run(-h) = %d, want 0", code)
	}
	if stdout.Len() != 0 || !strings.Contains(stderr.String(), "-targets") {
		t.Fatalf("unexpected help output: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestRunConfigPassThroughAndJSONSchema(t *testing.T) {
	var got compare.Config
	stubCompare(t, func(_ context.Context, cfg compare.Config) (compare.Report, error) {
		got = cfg
		return compare.Report{
			Profile:       cfg.Profile,
			Protocol:      cfg.Protocol,
			Sync:          cfg.Sync,
			SignalScope:   compare.SignalScopeTracesOnly,
			RunsPerConfig: cfg.Runs,
			Environments:  []compare.Environment{},
			Runs:          []compare.RunRecord{},
			Summaries:     []compare.Summary{},
			Comparison: compare.Comparison{
				SignalScope:   compare.SignalScopeTracesOnly,
				RankingMetric: compare.RankingMetric,
				Caveats:       []string{"colocated_generator"},
			},
			Warnings:   []string{},
			Exclusions: []compare.Exclusion{},
			Failures:   []string{},
		}, nil
	})
	args := []string{
		"-profile", "10m",
		"-protocol", "all",
		"-sync", "always",
		"-targets", "sabi, otel-lgtm",
		"-runs", "7",
		"-offline",
		"-sabi-bin", "/tmp/custom-sabi",
	}
	var stdout, stderr bytes.Buffer
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, stderr = %s", code, stderr.String())
	}
	if got.Profile != "10m" || got.Protocol != "all" || got.Sync != "always" || got.Runs != 7 || !got.Offline || got.SabiBinary != "/tmp/custom-sabi" {
		t.Fatalf("unexpected config: %+v", got)
	}
	if !reflect.DeepEqual(got.Targets, []string{compare.TargetSabi, compare.TargetOtelLGTM}) {
		t.Fatalf("targets = %v", got.Targets)
	}
	if !reflect.DeepEqual(got.Flags, args) {
		t.Fatalf("flags = %v, want %v", got.Flags, args)
	}
	var r map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
		t.Fatalf("report is not JSON: %v", err)
	}
	for _, key := range []string{
		"profile", "protocol", "sync", "signal_scope", "runs_per_configuration",
		"environments", "runs", "summaries", "comparison", "warnings", "exclusions", "failures",
	} {
		if _, ok := r[key]; !ok {
			t.Errorf("report missing key %q", key)
		}
	}
}

func TestRunExitCodes(t *testing.T) {
	t.Run("driver error", func(t *testing.T) {
		stubCompare(t, func(context.Context, compare.Config) (compare.Report, error) {
			return compare.Report{}, errors.New("boom")
		})
		var stdout, stderr bytes.Buffer
		if code := run(nil, &stdout, &stderr); code != 1 {
			t.Fatalf("code = %d, want 1", code)
		}
		if stdout.Len() != 0 || !strings.Contains(stderr.String(), "boom") {
			t.Fatalf("stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
	})

	t.Run("report failures still emit JSON and exit 1", func(t *testing.T) {
		stubCompare(t, func(context.Context, compare.Config) (compare.Report, error) {
			return compare.Report{Failures: []string{"sabi/http run 1: timeout"}}, nil
		})
		var stdout, stderr bytes.Buffer
		if code := run(nil, &stdout, &stderr); code != 1 {
			t.Fatalf("code = %d, want 1", code)
		}
		var r struct {
			Failures []string `json:"failures"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if len(r.Failures) != 1 || r.Failures[0] != "sabi/http run 1: timeout" {
			t.Fatalf("failures = %v", r.Failures)
		}
	})
}
