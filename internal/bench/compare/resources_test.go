package compare

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseProcessTree(t *testing.T) {
	out := []byte(`
  100   1  1024
  101 100  2048
  102 101  4096
  103 100  512
  200   1  8192
  201 999  garbage
  202 100  -1
  not a line
`)
	procs, rss, err := parseProcessTree(out, 100)
	if err != nil {
		t.Fatal(err)
	}
	if procs != 4 {
		t.Errorf("processes=%d, want 4", procs)
	}
	wantRSS := int64(1024+2048+4096+512) * 1024
	if rss != wantRSS {
		t.Errorf("rss=%d, want %d", rss, wantRSS)
	}
	if _, _, err := parseProcessTree(out, 0); err == nil {
		t.Error("expected error for invalid root pid")
	}
	if _, _, err := parseProcessTree(out, 999); err == nil {
		t.Error("expected error for missing root pid")
	}
	// A cycle must not cause infinite recursion.
	cycle := []byte("1 2 100\n2 1 200\n")
	procs, rss, err = parseProcessTree(cycle, 1)
	if err != nil || procs != 2 || rss != 300*1024 {
		t.Errorf("cycle: procs=%d rss=%d err=%v", procs, rss, err)
	}
}

func TestParseDockerStats(t *testing.T) {
	out := []byte(strings.Join([]string{
		"3|120.5MiB / 1GiB|1.5%",
		"5|512MiB / 2GiB|0.25%",
		"   ",
	}, "\n"))
	procs, rss, cpu, containers, err := parseDockerStats(out)
	if err != nil {
		t.Fatal(err)
	}
	if procs != 8 || containers != 2 {
		t.Errorf("procs=%d containers=%d, want 8/2", procs, containers)
	}
	wantRSS := int64(120.5*(1<<20)) + int64(512*(1<<20))
	if rss != wantRSS {
		t.Errorf("rss=%d, want %d", rss, wantRSS)
	}
	if cpu != 1.75 {
		t.Errorf("cpu=%v, want 1.75", cpu)
	}

	if _, _, _, _, err := parseDockerStats(nil); err == nil {
		t.Errorf("empty stats succeeded, want error")
	}
	for name, line := range map[string]string{
		"fields":     "1|2GiB",
		"pids":       "x|2GiB|1%",
		"neg pids":   "-1|2GiB|1%",
		"memory":     "1|??|1%",
		"cpu":        "1|2GiB|bad",
		"neg cpu":    "1|2GiB|-1%",
		"empty cpu":  "1|2GiB|",
		"empty line": "1|2GiB|1%|extra",
	} {
		if _, _, _, _, err := parseDockerStats([]byte(line)); err == nil {
			t.Errorf("%s: %q accepted", name, line)
		}
	}
}

func TestParseDockerSizeAndPercent(t *testing.T) {
	sizes := map[string]int64{
		"0B":       0,
		"10":       10,
		"1kB":      1000,
		"1KiB":     1024,
		"1.5MB":    1_500_000,
		"2MiB":     2 * (1 << 20),
		"1GB":      1_000_000_000,
		"3GiB":     3 * (1 << 30),
		"1TB":      1_000_000_000_000,
		"1TiB":     1 << 40,
		"1PB":      1_000_000_000_000_000,
		"1PiB":     1 << 50,
		" 4MiB ":   4 * (1 << 20),
		"120.5MiB": int64(120.5 * (1 << 20)),
	}
	for in, want := range sizes {
		got, err := parseDockerSize(in)
		if err != nil || got != want {
			t.Errorf("parseDockerSize(%q)=%d,%v want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "MiB", "-1MiB", "1XB", "NaNMiB", "1e3MiB"} {
		if _, err := parseDockerSize(bad); err == nil {
			t.Errorf("parseDockerSize(%q) accepted", bad)
		}
	}
	percents := map[string]float64{"0%": 0, "1.5%": 1.5, " 2 % ": 2, "3": 3}
	for in, want := range percents {
		got, err := parseDockerPercent(in)
		if err != nil || got != want {
			t.Errorf("parseDockerPercent(%q)=%v,%v want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "%", "-1%", "NaN%", "Inf%", "abc"} {
		if _, err := parseDockerPercent(bad); err == nil {
			t.Errorf("parseDockerPercent(%q) accepted", bad)
		}
	}
}

func TestDirBytes(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.bin"), []byte("12345"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "b.bin"), []byte("123"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "a.bin"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	got, err := dirBytes(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != 8 {
		t.Errorf("dirBytes=%d, want 8", got)
	}
	if _, err := dirBytes(filepath.Join(dir, "missing")); err == nil {
		t.Error("expected error for missing directory")
	}
}

func TestSummarizeResources(t *testing.T) {
	if got := summarizeResources(nil, 2, 10, 20, 30); got.Samples != 0 || got.SampleErrors != 2 || got.DiskBytes != 10 || got.CPUUserNS != 20 || got.CPUSystemNS != 30 {
		t.Errorf("empty summary: %+v", got)
	}
	samples := []ResourceSample{
		{Processes: 3, RSSBytes: 100, Containers: 1, DockerCPUPerc: 0.5},
		{Processes: 1, RSSBytes: 300, Containers: 2, DockerCPUPerc: 1.5},
		{Processes: 2, RSSBytes: 200, Containers: 0, DockerCPUPerc: 1.0},
	}
	got := summarizeResources(samples, 1, 4096, 7, 8)
	want := ResourceSummary{
		ProcessCountMin: 1, ProcessCountMax: 3, ContainersMax: 2, RSSBytesMax: 300,
		DiskBytes: 4096, Samples: 3, SampleErrors: 1, DockerCPUPercMax: 1.5,
		CPUUserNS: 7, CPUSystemNS: 8,
	}
	if got != want {
		t.Errorf("summary=%+v, want %+v", got, want)
	}
}

func TestResourceSampler(t *testing.T) {
	var calls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newResourceSampler(time.Millisecond, func(context.Context) (ResourceSample, error) {
		n := calls.Add(1)
		if n == 2 {
			return ResourceSample{}, errors.New("sample failed")
		}
		return ResourceSample{Processes: int(n), RSSBytes: n * 100}, nil
	})
	rs.Start(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for {
		rs.mu.Lock()
		samples, errs := len(rs.samples), rs.errors
		rs.mu.Unlock()
		if samples >= 2 && errs >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sampler did not collect expected samples: samples=%d errs=%d calls=%d", samples, errs, calls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	rs.Stop()
	rs.Stop() // idempotent
	summary := rs.Summary(1000, 5, 6)
	if summary.Samples < 2 || summary.SampleErrors < 1 || summary.DiskBytes != 1000 || summary.CPUUserNS != 5 || summary.CPUSystemNS != 6 {
		t.Errorf("unexpected summary: %+v", summary)
	}
	if summary.RSSBytesMax <= 0 || summary.ProcessCountMax <= 0 {
		t.Errorf("missing resource maxima: %+v", summary)
	}
	callsAfterStop := calls.Load()
	time.Sleep(5 * time.Millisecond)
	if calls.Load() != callsAfterStop {
		t.Error("sampler continued after Stop")
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	rs2 := newResourceSampler(time.Second, func(context.Context) (ResourceSample, error) {
		return ResourceSample{Processes: 1, RSSBytes: 1}, nil
	})
	rs2.Start(ctx2)
	cancel2()
	rs2.Stop()
	if rs2.Summary(0, 0, 0).Samples < 1 {
		t.Error("cancellation sampler should still collect the initial sample")
	}
}

func TestRunCommandErrors(t *testing.T) {
	out, err := runCommand(context.Background(), ExecRunner{}, "sh", "-c", "printf out; printf err >&2; exit 1")
	if err == nil || !strings.Contains(err.Error(), "err") || !strings.Contains(err.Error(), "exit status 1") {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(out) != "out" {
		t.Errorf("stdout=%q", out)
	}
	out, err = runCommand(context.Background(), ExecRunner{}, "sh", "-c", "printf out; exit 1")
	if err == nil || !strings.Contains(err.Error(), "out") {
		t.Fatalf("stdout not included in error: %v", err)
	}
	if string(out) != "out" {
		t.Errorf("stdout=%q", out)
	}
	long := strings.Repeat("x", 3000)
	_, err = runCommand(context.Background(), ExecRunner{}, "sh", "-c", "printf '"+long+"' >&2; exit 1")
	if err == nil || len(err.Error()) > 2200 {
		t.Fatalf("long error was not truncated: len=%d err=%v", len(err.Error()), err)
	}
}

func TestParseDockerTopStatsAndWritableSizes(t *testing.T) {
	procs, rss, err := parseDockerTop([]byte("PID RSS\n1 1024\n42 2048\n"))
	if err != nil {
		t.Fatal(err)
	}
	if procs != 2 || rss != 3072*1024 {
		t.Fatalf("parseDockerTop = (%d, %d), want (2, %d)", procs, rss, 3072*1024)
	}
	for _, bad := range []string{"", "PID RSS\n", "0 100\n", "1 -5\n", "1\n"} {
		if _, _, err := parseDockerTop([]byte(bad)); err == nil {
			t.Errorf("parseDockerTop(%q) succeeded, want error", bad)
		}
	}

	threads, mem, cpu, err := parseDockerStatsByID(
		[]byte("c1|12|100MiB / 1GiB|1.5%\nc2|8|200MiB / 2GiB|2.5%\n"),
		[]string{"c1", "c2"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if threads != 20 || mem != 300*(1<<20) || cpu != 4.0 {
		t.Fatalf("statsByID = (%d, %d, %v)", threads, mem, cpu)
	}
	// Missing expected container or empty output must be rejected.
	if _, _, _, err := parseDockerStatsByID([]byte("c1|12|100MiB / 1GiB|1.5%\n"), []string{"c1", "c2"}); err == nil {
		t.Error("expected error when stats omit a container")
	}
	if _, _, _, err := parseDockerStatsByID([]byte(""), []string{"c1"}); err == nil {
		t.Error("expected error on empty stats")
	}
	if _, _, _, _, err := parseDockerStats([]byte("   \n")); err == nil {
		t.Error("parseDockerStats should reject empty output")
	}

	writable, err := parseDockerWritableSizes(
		[]byte("c1|10MiB (virtual 400MiB)\nc2|512KiB (virtual 100MiB)\n"),
		[]string{"c1", "c2"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(10*(1<<20) + 512*(1<<10)); writable != want {
		t.Fatalf("writable = %d, want %d", writable, want)
	}
	if _, err := parseDockerWritableSizes([]byte("c1|10MiB (virtual 400MiB)\n"), []string{"c1", "c2"}); err == nil {
		t.Error("expected error when writable size omits a container")
	}
}
