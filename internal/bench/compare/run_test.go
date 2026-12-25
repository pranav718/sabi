package compare

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

func withTestProfile(t *testing.T, rows int) string {
	t.Helper()
	name := "test-compare"
	if _, exists := Profiles[name]; exists {
		t.Fatalf("profile %q already registered", name)
	}
	Profiles[name] = rows
	t.Cleanup(func() { delete(Profiles, name) })
	return name
}

func TestNormalizeConfig(t *testing.T) {
	cfg, err := normalizeConfig(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Profile != "small" || cfg.Protocol != "http" || cfg.Sync != "batch" || cfg.Runs != MinRuns {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg.Targets, []string{TargetSabi, TargetOtelLGTM, TargetSignoz}) {
		t.Errorf("targets=%v", cfg.Targets)
	}
	if cfg.ReadyTimeout != 3*time.Minute || cfg.ReadbackTimeout != 2*time.Minute || cfg.RunTimeout != 0 {
		t.Errorf("timeouts: ready=%s readback=%s run=%s", cfg.ReadyTimeout, cfg.ReadbackTimeout, cfg.RunTimeout)
	}
	if cfg.SabiSampleInterval != 200*time.Millisecond || cfg.DockerSampleInterval != time.Second {
		t.Errorf("sample intervals: %s %s", cfg.SabiSampleInterval, cfg.DockerSampleInterval)
	}
	if cfg.SabiBinary != filepath.Join("bin", "sabi") {
		t.Errorf("sabi binary=%q", cfg.SabiBinary)
	}
	if cfg.Now == nil || cfg.Runner == nil || cfg.PortAllocator == nil {
		t.Errorf("missing injected defaults: %+v", cfg)
	}

	customNow := func() time.Time { return time.Unix(1, 0) }
	customRunner := ExecRunner{}
	customAlloc := func(int) ([]int, error) { return nil, nil }
	cfg, err = normalizeConfig(Config{
		Profile: "10m", Protocol: "all", Sync: "always", Targets: []string{" sabi ", "signoz"},
		Runs: 7, Offline: true, ReadyTimeout: time.Second, ReadbackTimeout: 2 * time.Second,
		RunTimeout: 3 * time.Second, SabiSampleInterval: time.Millisecond,
		DockerSampleInterval: 2 * time.Millisecond, SabiBinary: "custom", Flags: []string{"-x"},
		Now: customNow, Runner: customRunner, PortAllocator: customAlloc,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.Targets, []string{"sabi", "signoz"}) || cfg.Profile != "10m" || cfg.Protocol != "all" || cfg.Sync != "always" || cfg.Runs != 7 {
		t.Errorf("custom config not preserved: %+v", cfg)
	}
	if cfg.ReadyTimeout != time.Second || cfg.ReadbackTimeout != 2*time.Second || cfg.RunTimeout != 3*time.Second {
		t.Errorf("custom timeouts not preserved: %+v", cfg)
	}
	if cfg.SabiBinary != "custom" || !cfg.Offline || len(cfg.Flags) != 1 || cfg.Flags[0] != "-x" {
		t.Errorf("custom fields not preserved: %+v", cfg)
	}

	bad := []Config{
		{Profile: "missing"},
		{Protocol: "udp"},
		{Sync: "sometimes"},
		{Targets: []string{""}},
		{Targets: []string{"sabi", "unknown"}},
		{Targets: []string{"sabi", "sabi"}},
		{Targets: []string{" sabi", "sabi "}},
		{Runs: MinRuns - 1},
		{RunTimeout: -time.Second},
	}
	for _, c := range bad {
		if _, err := normalizeConfig(c); err == nil {
			t.Errorf("normalizeConfig(%+v) succeeded", c)
		}
	}
	ports, err := allocateLoopbackPorts(3)
	if err != nil || len(ports) != 3 {
		t.Fatalf("allocateLoopbackPorts(3)=%v,%v", ports, err)
	}
	seen := map[int]bool{}
	for _, p := range ports {
		if p < 1 || p > 65535 || seen[p] {
			t.Errorf("bad allocated port %d in %v", p, ports)
		}
		seen[p] = true
	}
	if _, err := allocateLoopbackPorts(0); err == nil {
		t.Error("allocateLoopbackPorts(0) succeeded")
	}
}

func TestSelectedProtocols(t *testing.T) {
	if got := selectedProtocols("http"); !reflect.DeepEqual(got, []string{"http"}) {
		t.Errorf("http: %v", got)
	}
	if got := selectedProtocols("grpc"); !reflect.DeepEqual(got, []string{"grpc"}) {
		t.Errorf("grpc: %v", got)
	}
	if got := selectedProtocols("all"); !reflect.DeepEqual(got, []string{"http", "grpc"}) {
		t.Errorf("all: %v", got)
	}
}

func TestSummarizeMetric(t *testing.T) {
	if got := summarizeMetric(nil); got != (MetricSummary{}) {
		t.Errorf("empty: %+v", got)
	}
	if got := summarizeMetric([]float64{5}); got.Median != 5 || got.Min != 5 || got.Max != 5 || got.RelSpread != 0 {
		t.Errorf("single: %+v", got)
	}
	got := summarizeMetric([]float64{40, 10, 30, 20})
	if got.Median != 25 || got.Min != 10 || got.Max != 40 {
		t.Errorf("even sorted: %+v", got)
	}
	if want := (40.0 - 10.0) / 25.0; got.RelSpread != want {
		t.Errorf("rel spread=%v, want %v", got.RelSpread, want)
	}
	got = summarizeMetric([]float64{30, 10, 20})
	if got.Median != 20 || got.Min != 10 || got.Max != 30 || got.RelSpread != 1 {
		t.Errorf("odd: %+v", got)
	}
	got = summarizeMetric([]float64{-10, -5, 0})
	if got.Median != -5 || got.RelSpread != 2 {
		t.Errorf("negative: %+v", got)
	}
	got = summarizeMetric([]float64{0, 0, 1})
	if got.Median != 0 || got.RelSpread != 1 {
		t.Errorf("zero median: %+v", got)
	}
}

type fakeDriver struct {
	env          Environment
	skipReason   string
	prepareErr   error
	runFn        func(context.Context, RunSpec, Reference) RunRecord
	prepareCalls int
}

func (d *fakeDriver) Environment() Environment { return d.env }

func (d *fakeDriver) SkipReason(context.Context) string { return d.skipReason }

func (d *fakeDriver) Prepare(context.Context) error {
	d.prepareCalls++
	return d.prepareErr
}

func (d *fakeDriver) Run(ctx context.Context, spec RunSpec, ref Reference) RunRecord {
	if d.runFn != nil {
		return d.runFn(ctx, spec, ref)
	}
	return validRunRecord(spec, ref, 1000)
}

func validRunRecord(spec RunSpec, ref Reference, sps float64) RunRecord {
	w := spec.Workload
	obs, err := expectedObserved(w)
	if err != nil {
		panic(err)
	}
	return RunRecord{
		Valid: true,
		Ingest: IngestStats{
			IngestNS: 1_000_000_000, AttemptedSpans: w.Rows, AcceptedSpans: w.Rows,
			SpansPerSecond: sps,
			Generator: Generator{
				Concurrency: 1, Batches: ref.BatchCount, Spans: w.Rows,
				ReferenceMatched: true, ReferenceSHA: ref.ReferenceSHA,
				OverheadFraction: 0.02, OTLPProtobufBytes: ref.BatchBytes,
			},
		},
		Verification: verificationFrom(SourceSabi, obs, 500),
		Resources: ResourceSummary{
			ProcessCountMin: 1, ProcessCountMax: 2, RSSBytesMax: 4096, DiskBytes: 8192, Samples: 2,
		},
	}
}

func TestRunSuccessAndAlternation(t *testing.T) {
	profile := withTestProfile(t, 16)
	now := time.Date(2026, 1, 2, 3, 4, 5, 678_900_000, time.UTC)
	workRoot := t.TempDir()
	sabi := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly}}
	otel := &fakeDriver{
		env: Environment{Target: TargetOtelLGTM, Durability: DurabilityOtelLGTM, SignalScope: SignalScopeTracesOnly},
		runFn: func(_ context.Context, spec RunSpec, ref Reference) RunRecord {
			return validRunRecord(spec, ref, 500)
		},
	}
	cfg := Config{
		Profile: profile, Protocol: "http", Sync: "batch", Targets: []string{"otel-lgtm", "sabi"},
		Runs: MinRuns, WorkRoot: workRoot, Flags: []string{"-profile", profile},
		Now: func() time.Time { return now },
		Drivers: map[string]Driver{
			TargetSabi:     sabi,
			TargetOtelLGTM: otel,
		},
	}
	report, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if sabi.prepareCalls != 1 || otel.prepareCalls != 1 {
		t.Errorf("prepare calls: sabi=%d otel=%d", sabi.prepareCalls, otel.prepareCalls)
	}
	if report.Profile != profile || report.Protocol != "http" || report.Sync != "batch" || report.SignalScope != SignalScopeTracesOnly {
		t.Errorf("report metadata: %+v", report)
	}
	if report.Seed != replay.Seed || report.BatchSize != replay.BatchSize || report.RunsPerConfig != MinRuns {
		t.Errorf("report constants: %+v", report)
	}
	if report.Profile != profile || !reflect.DeepEqual(report.Flags, cfg.Flags) {
		t.Errorf("flags/profile not recorded: %+v", report.Flags)
	}
	if !report.StartedUTC.Equal(now) {
		t.Errorf("started=%s, want %s", report.StartedUTC, now)
	}
	if report.WorkDir != "" {
		t.Errorf("work_dir should be omitted, got %q", report.WorkDir)
	}
	entries, err := os.ReadDir(workRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("invocation work directory was not removed: %v", entries)
	}

	wantAnchor := now.Add(-time.Duration((replay.Workload{Rows: 16}).SpanWindowNS()) - anchorLeadMargin).Truncate(time.Second)
	if report.Workload.Rows != 16 || report.Workload.StartNS != wantAnchor.UnixNano() {
		t.Errorf("workload=%+v, want anchor %s", report.Workload, wantAnchor)
	}
	ref, err := BuildReference(report.Workload)
	if err != nil {
		t.Fatal(err)
	}
	if report.Reference.ReferenceSHA != ref.ReferenceSHA || report.Reference.BatchCount != ref.BatchCount || report.Reference.OTLPBytes != ref.BatchBytes {
		t.Errorf("reference report=%+v, ref=%+v", report.Reference, ref)
	}
	if report.Reference.PrecomputeNS < 0 {
		t.Errorf("precompute_ns=%d", report.Reference.PrecomputeNS)
	}

	if len(report.Environments) != 2 || report.Environments[0].Target != "otel-lgtm" || report.Environments[1].Target != "sabi" {
		t.Errorf("environments=%+v", report.Environments)
	}
	for _, env := range report.Environments {
		if env.Skipped || env.SignalScope != SignalScopeTracesOnly {
			t.Errorf("unexpected environment: %+v", env)
		}
	}
	if report.Environments[0].Durability != DurabilityOtelLGTM || report.Environments[1].Durability != DurabilitySabiBatch {
		t.Errorf("environment durabilities: %+v", report.Environments)
	}
	if len(report.Summaries) != 2 {
		t.Fatalf("summaries=%+v", report.Summaries)
	}
	expectedObs, err := expectedObserved(report.Workload)
	if err != nil {
		t.Fatal(err)
	}
	digest := expectedObs.Digest()
	for _, s := range report.Summaries {
		if s.Protocol != "http" || s.ValidRuns != MinRuns || s.FailedRuns != 0 || s.Skipped {
			t.Errorf("summary counts: %+v", s)
		}
		if s.TotalSpans != 16 || s.ErrorSpans != 1 || !reflect.DeepEqual(s.ObservedDigests, []string{digest}) {
			t.Errorf("summary content: %+v", s)
		}
		for _, key := range []string{
			"readiness_ns", "ingest_ns", "spans_per_second", "readback_ns", "rss_bytes_max",
			"process_count_max", "disk_bytes", "generator_overhead_fraction",
		} {
			if _, ok := s.Metrics[key]; !ok {
				t.Errorf("summary %s missing metric %s: %+v", s.Target, key, s.Metrics)
			}
		}
	}
	if len(report.Runs) != 2*MinRuns {
		t.Fatalf("runs=%d, want %d", len(report.Runs), 2*MinRuns)
	}
	for i, rec := range report.Runs {
		if rec.Sequence != i || !rec.Valid || rec.Skipped || rec.Target == "" || rec.Protocol != "http" {
			t.Errorf("run %d invalid: %+v", i, rec)
		}
		if !rec.StartedUTC.Equal(now) {
			t.Errorf("run %d metadata: %+v", i, rec)
		}
		wantDurability := DurabilitySabiBatch
		if rec.Target == TargetOtelLGTM {
			wantDurability = DurabilityOtelLGTM
		}
		if rec.Durability != wantDurability {
			t.Errorf("run %d durability=%q, want %q", i, rec.Durability, wantDurability)
		}
		if i > 0 && report.Runs[i-1].Target == rec.Target {
			t.Errorf("runs %d and %d use the same target %s", i-1, i, rec.Target)
		}
	}
	// Both drivers ran once per iteration.
	counts := map[string]int{}
	iterations := map[int]bool{}
	for _, rec := range report.Runs {
		counts[rec.Target]++
		iterations[rec.Iteration] = true
	}
	if counts[TargetSabi] != MinRuns || counts[TargetOtelLGTM] != MinRuns || len(iterations) != MinRuns {
		t.Errorf("run distribution: counts=%v iterations=%v", counts, iterations)
	}
	if len(report.Failures) != 0 || len(report.Exclusions) != 0 {
		t.Errorf("unexpected failures/exclusions: %v / %+v", report.Failures, report.Exclusions)
	}
	cmp := report.Comparison
	if !cmp.RankingEligible || cmp.RankingMetric != RankingMetric || cmp.SignalScope != SignalScopeTracesOnly {
		t.Errorf("comparison=%+v", cmp)
	}
	if len(cmp.Ranking) != 2 || cmp.Ranking[0].Target != TargetSabi || cmp.Ranking[0].MedianSpansPerSecond != 1000 ||
		cmp.Ranking[1].Target != TargetOtelLGTM || cmp.Ranking[1].MedianSpansPerSecond != 500 {
		t.Errorf("ranking=%+v", cmp.Ranking)
	}
	if !reflect.DeepEqual(cmp.Caveats, []string{"colocated_generator", "unequal_durability"}) {
		t.Errorf("caveats=%v", cmp.Caveats)
	}
	if len(report.Warnings) != 2 || !strings.HasPrefix(report.Warnings[0], "colocated_generator") || !strings.HasPrefix(report.Warnings[1], "unequal_durability") {
		t.Errorf("warnings=%v", report.Warnings)
	}
	if report.DurationNS < 0 {
		t.Errorf("duration_ns=%d", report.DurationNS)
	}
}

func TestRunKeepWorkDir(t *testing.T) {
	profile := withTestProfile(t, 8)
	workRoot := t.TempDir()
	d := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly}}
	report, err := Run(context.Background(), Config{
		Profile: profile, Targets: []string{"sabi"}, Runs: MinRuns, KeepWorkDir: true, WorkRoot: workRoot,
		Drivers: map[string]Driver{TargetSabi: d},
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.WorkDir == "" || !strings.HasPrefix(report.WorkDir, workRoot) {
		t.Fatalf("work_dir=%q, want under %q", report.WorkDir, workRoot)
	}
	if info, err := os.Stat(report.WorkDir); err != nil || !info.IsDir() {
		t.Errorf("kept work dir is unavailable: %v", err)
	}
	if len(report.Failures) != 0 {
		t.Errorf("single target should not fail: %v", report.Failures)
	}
	if report.Comparison.RankingEligible || len(report.Comparison.Ranking) != 0 {
		t.Errorf("single target must not be ranked: %+v", report.Comparison)
	}
	if !hasExclusion(report.Exclusions, "fewer_than_two_tools", "", "http") {
		t.Errorf("missing fewer_than_two_tools exclusion: %+v", report.Exclusions)
	}
}

func hasExclusion(exclusions []Exclusion, reason, target, protocol string) bool {
	for _, e := range exclusions {
		if e.Reason == reason && e.Target == target && e.Protocol == protocol {
			return true
		}
	}
	return false
}

func TestRunSkipPrepareFailureAndInvalidRun(t *testing.T) {
	profile := withTestProfile(t, 8)

	t.Run("skip", func(t *testing.T) {
		skip := &fakeDriver{
			env: Environment{Target: TargetOtelLGTM, Durability: DurabilityOtelLGTM}, skipReason: "docker unavailable: offline",
		}
		ok := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly}}
		report, err := Run(context.Background(), Config{
			Profile: profile, Targets: []string{"otel-lgtm", "sabi"}, Runs: MinRuns,
			Drivers: map[string]Driver{TargetOtelLGTM: skip, TargetSabi: ok},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Failures) != 0 {
			t.Errorf("skip recorded failures: %v", report.Failures)
		}
		if !hasExclusion(report.Exclusions, "skipped", "otel-lgtm", "") || !hasExclusion(report.Exclusions, "fewer_than_two_tools", "", "http") {
			t.Errorf("exclusions=%+v", report.Exclusions)
		}
		if len(report.Environments) != 2 || !report.Environments[0].Skipped || report.Environments[0].SkipReason != "docker unavailable: offline" || report.Environments[0].Target != "otel-lgtm" {
			t.Errorf("environments=%+v", report.Environments)
		}
		if len(report.Runs) != MinRuns+1 || !report.Runs[0].Skipped || report.Runs[0].SkipReason != "docker unavailable: offline" {
			t.Errorf("runs=%+v", report.Runs)
		}
		if report.Runs[0].Durability != DurabilityOtelLGTM || report.Runs[0].Protocol != "http" {
			t.Errorf("skip run metadata: %+v", report.Runs[0])
		}
		if !report.Summaries[0].Skipped || report.Summaries[0].SkipReason != "docker unavailable: offline" || report.Summaries[1].Skipped {
			t.Errorf("summaries=%+v", report.Summaries)
		}
		if report.Comparison.RankingEligible || len(report.Comparison.Ranking) != 0 {
			t.Errorf("ranking must be omitted: %+v", report.Comparison)
		}
	})

	t.Run("prepare failure", func(t *testing.T) {
		bad := &fakeDriver{env: Environment{Target: TargetSignoz, Durability: DurabilitySignoz}, prepareErr: errors.New("pull failed")}
		ok := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly}}
		report, err := Run(context.Background(), Config{
			Profile: profile, Targets: []string{"signoz", "sabi"}, Runs: MinRuns,
			Drivers: map[string]Driver{TargetSignoz: bad, TargetSabi: ok},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Failures) != 1 || !strings.Contains(report.Failures[0], "signoz: prepare: pull failed") {
			t.Errorf("failures=%v", report.Failures)
		}
		if !hasExclusion(report.Exclusions, "prepare_failed", "signoz", "") || !hasExclusion(report.Exclusions, "failures_present", "", "") {
			t.Errorf("exclusions=%+v", report.Exclusions)
		}
		if len(report.Environments) != 2 || report.Environments[0].Skipped || report.Environments[0].Target != "signoz" {
			t.Errorf("environments=%+v", report.Environments)
		}
		for _, rec := range report.Runs {
			if rec.Target == TargetSignoz {
				t.Errorf("prepare failure should not schedule runs: %+v", rec)
			}
		}
		if len(report.Runs) != MinRuns || report.Summaries[0].ValidRuns != 0 || report.Summaries[0].Skipped {
			t.Errorf("runs=%d summaries=%+v", len(report.Runs), report.Summaries)
		}
		if report.Comparison.RankingEligible {
			t.Error("ranking eligible after prepare failure")
		}
	})

	t.Run("invalid run", func(t *testing.T) {
		sabi := &fakeDriver{
			env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly},
			runFn: func(_ context.Context, spec RunSpec, ref Reference) RunRecord {
				rec := validRunRecord(spec, ref, 1000)
				if spec.Iteration == 1 {
					rec.Valid = false
					rec.Failure = "verification failed"
				}
				return rec
			},
		}
		otel := &fakeDriver{env: Environment{Target: TargetOtelLGTM, Durability: DurabilityOtelLGTM}}
		report, err := Run(context.Background(), Config{
			Profile: profile, Targets: []string{"sabi", "otel-lgtm"}, Runs: MinRuns,
			Drivers: map[string]Driver{TargetSabi: sabi, TargetOtelLGTM: otel},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Failures) != 1 || !strings.Contains(report.Failures[0], "sabi/http run 2: verification failed") {
			t.Errorf("failures=%v", report.Failures)
		}
		if report.Summaries[0].Target != TargetSabi || report.Summaries[0].ValidRuns != MinRuns-1 || report.Summaries[0].FailedRuns != 1 {
			t.Errorf("summary=%+v", report.Summaries[0])
		}
		if !hasExclusion(report.Exclusions, "failures_present", "", "") || !hasExclusion(report.Exclusions, "insufficient_valid_runs", TargetSabi, "http") {
			t.Errorf("exclusions=%+v", report.Exclusions)
		}
		if report.Comparison.RankingEligible || len(report.Comparison.Ranking) != 0 {
			t.Errorf("ranking must be omitted: %+v", report.Comparison)
		}
	})

	t.Run("invalid run without reason", func(t *testing.T) {
		sabi := &fakeDriver{
			env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly},
			runFn: func(context.Context, RunSpec, Reference) RunRecord {
				return RunRecord{Valid: false}
			},
		}
		report, err := Run(context.Background(), Config{
			Profile: profile, Targets: []string{"sabi"}, Runs: MinRuns,
			Drivers: map[string]Driver{TargetSabi: sabi},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Failures) != MinRuns {
			t.Fatalf("failures=%v", report.Failures)
		}
		for _, f := range report.Failures {
			if !strings.Contains(f, "invalid run without failure reason") {
				t.Errorf("unexpected failure text: %q", f)
			}
		}
		if report.Summaries[0].ValidRuns != 0 || report.Summaries[0].FailedRuns != MinRuns {
			t.Errorf("summary=%+v", report.Summaries[0])
		}
	})

	t.Run("run-level skip without reason becomes failure", func(t *testing.T) {
		sabi := &fakeDriver{
			env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly},
			runFn: func(context.Context, RunSpec, Reference) RunRecord {
				return RunRecord{Skipped: true}
			},
		}
		report, err := Run(context.Background(), Config{
			Profile: profile, Targets: []string{"sabi"}, Runs: MinRuns,
			Drivers: map[string]Driver{TargetSabi: sabi},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Failures) != MinRuns || !strings.Contains(report.Failures[0], "driver returned skipped without a reason") {
			t.Errorf("failures=%v", report.Failures)
		}
		for _, rec := range report.Runs {
			if rec.Skipped || rec.Valid {
				t.Errorf("record should be converted to invalid: %+v", rec)
			}
		}
	})
}

func TestRunCanceledContext(t *testing.T) {
	profile := withTestProfile(t, 8)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, SignalScope: SignalScopeTracesOnly}}
	report, err := Run(ctx, Config{
		Profile: profile, Targets: []string{"sabi"}, Runs: MinRuns,
		Drivers: map[string]Driver{TargetSabi: d},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Runs) != 0 {
		t.Errorf("canceled context still produced runs: %d", len(report.Runs))
	}
	if len(report.Failures) != 1 || !strings.Contains(report.Failures[0], "context canceled") {
		t.Errorf("failures=%v", report.Failures)
	}
	if report.Comparison.RankingEligible {
		t.Error("canceled run eligible")
	}
}

func gateFixture(t *testing.T) (replay.Workload, Reference, string, Summary, Summary) {
	t.Helper()
	w := replay.Workload{Rows: 16, StartNS: 1_700_000_000_000_000_000}
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	obs, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	digest := obs.Digest()
	mk := func(target string, sps float64) Summary {
		return Summary{
			Target: target, Protocol: "http", Sync: "batch", Durability: "d-" + target,
			SignalScope: SignalScopeTracesOnly, ValidRuns: MinRuns, TotalSpans: w.Rows, ErrorSpans: w.ErrorCount(),
			ObservedDigests: []string{digest},
			Metrics: map[string]MetricSummary{
				"spans_per_second": {Median: sps, Min: sps, Max: sps},
				"ingest_ns":        {Median: 100, Min: 100, Max: 100},
				"generator_overhead_fraction": {Median: 0.01},
			},
		}
	}
	return w, ref, digest, mk("alpha", 100), mk("beta", 200)
}

func validGateRun(t *testing.T, target, protocol string, w replay.Workload, ref Reference) RunRecord {
	t.Helper()
	obs, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	return RunRecord{
		Target: target, Protocol: protocol, Durability: "d-" + target, Valid: true,
		Ingest: IngestStats{
			AttemptedSpans: w.Rows, AcceptedSpans: w.Rows,
			Generator: Generator{
				ReferenceMatched: true, ReferenceSHA: ref.ReferenceSHA, Spans: w.Rows, Batches: ref.BatchCount,
			},
		},
		Verification: verificationFrom(SourceSabi, obs, 100),
	}
}

func TestBuildComparisonGate(t *testing.T) {
	w, ref, _, alpha, beta := gateFixture(t)
	envs := []Environment{
		{Target: "alpha", Durability: "d-alpha", SignalScope: SignalScopeTracesOnly},
		{Target: "beta", Durability: "d-beta", SignalScope: SignalScopeTracesOnly},
	}

	t.Run("eligible", func(t *testing.T) {
		cmp, exclusions := buildComparison(w, ref, []string{"http"}, []Summary{alpha, beta}, nil, nil, envs, nil)
		if !cmp.RankingEligible || len(exclusions) != 0 {
			t.Fatalf("comparison=%+v exclusions=%+v", cmp, exclusions)
		}
		if len(cmp.Ranking) != 2 || cmp.Ranking[0].Target != "beta" || cmp.Ranking[0].MedianSpansPerSecond != 200 || cmp.Ranking[1].Target != "alpha" {
			t.Errorf("ranking=%+v", cmp.Ranking)
		}
		if !reflect.DeepEqual(cmp.Caveats, []string{"colocated_generator", "unequal_durability"}) {
			t.Errorf("caveats=%v", cmp.Caveats)
		}
	})

	t.Run("tie breaks by target", func(t *testing.T) {
		a, b := alpha, beta
		a.Metrics = map[string]MetricSummary{"spans_per_second": {Median: 100}}
		b.Metrics = map[string]MetricSummary{"spans_per_second": {Median: 100}}
		cmp, exclusions := buildComparison(w, ref, []string{"http"}, []Summary{b, a}, nil, nil, envs, nil)
		if !cmp.RankingEligible || len(exclusions) != 0 || len(cmp.Ranking) != 2 {
			t.Fatalf("comparison=%+v exclusions=%+v", cmp, exclusions)
		}
		if cmp.Ranking[0].Target != "alpha" || cmp.Ranking[1].Target != "beta" {
			t.Errorf("tie order=%+v", cmp.Ranking)
		}
	})

	cases := []struct {
		name   string
		mutate func(*testing.T, *[]Summary, *[]RunRecord, *[]string, *[]Environment)
		reason string
		target string
		protos []string
	}{
		{
			name: "failure",
			mutate: func(_ *testing.T, _ *[]Summary, _ *[]RunRecord, failures *[]string, _ *[]Environment) {
				*failures = append(*failures, "boom")
			},
			reason: "failures_present",
		},
		{
			name: "fewer tools",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[1].Skipped = true
			},
			reason: "fewer_than_two_tools", protos: []string{"http"},
		},
		{
			name: "missing second tool",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				*summaries = (*summaries)[:1]
			},
			reason: "fewer_than_two_tools", protos: []string{"http"},
		},
		{
			name: "insufficient valid runs",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[0].ValidRuns = MinRuns - 1
			},
			reason: "insufficient_valid_runs", target: "alpha", protos: []string{"http"},
		},
		{
			name: "summary digest mismatch",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[0].ObservedDigests = []string{"wrong"}
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "summary multiple digests",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[0].ObservedDigests = append((*summaries)[0].ObservedDigests, "other")
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "summary count mismatch",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[0].TotalSpans--
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "summary error count mismatch",
			mutate: func(_ *testing.T, summaries *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
				(*summaries)[0].ErrorSpans++
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "run unverified",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Verification.ExactTotal = false
				*runs = append(*runs, rec)
			},
			reason: "result_unverified", target: "alpha", protos: []string{"http"},
		},
		{
			name: "run digest mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Verification.ObservedDigest = "wrong"
				*runs = append(*runs, rec)
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "run counts mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Verification.TotalSpans++
				*runs = append(*runs, rec)
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "run sample traces mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Verification.SampleTraces--
				*runs = append(*runs, rec)
			},
			reason: "result_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "reference not matched",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.Generator.ReferenceMatched = false
				*runs = append(*runs, rec)
			},
			reason: "reference_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "reference sha mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.Generator.ReferenceSHA = "wrong"
				*runs = append(*runs, rec)
			},
			reason: "reference_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "attempted workload mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.AttemptedSpans--
				*runs = append(*runs, rec)
			},
			reason: "workload_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "accepted workload mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.AcceptedSpans++
				*runs = append(*runs, rec)
			},
			reason: "workload_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "generator spans mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.Generator.Spans++
				*runs = append(*runs, rec)
			},
			reason: "workload_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "generator batches mismatch",
			mutate: func(t *testing.T, _ *[]Summary, runs *[]RunRecord, _ *[]string, _ *[]Environment) {
				rec := validGateRun(t, "alpha", "http", w, ref)
				rec.Ingest.Generator.Batches++
				*runs = append(*runs, rec)
			},
			reason: "workload_mismatch", target: "alpha", protos: []string{"http"},
		},
		{
			name: "second protocol missing tools",
			mutate: func(_ *testing.T, _ *[]Summary, _ *[]RunRecord, _ *[]string, _ *[]Environment) {
			},
			reason: "fewer_than_two_tools",
			protos: []string{"http", "grpc"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			summaries := []Summary{alpha, beta}
			var runs []RunRecord
			var failures []string
			envsCopy := append([]Environment(nil), envs...)
			tc.mutate(t, &summaries, &runs, &failures, &envsCopy)
			protos := tc.protos
			if protos == nil {
				protos = []string{"http"}
			}
			cmp, exclusions := buildComparison(w, ref, protos, summaries, runs, failures, envsCopy, nil)
			if cmp.RankingEligible || len(cmp.Ranking) != 0 {
				t.Errorf("ranking should be omitted: %+v", cmp)
			}
			if tc.reason != "" {
				found := false
				for _, e := range exclusions {
					if e.Reason == tc.reason && e.Target == tc.target {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("missing exclusion reason=%q target=%q in %+v", tc.reason, tc.target, exclusions)
				}
			}
		})
	}
}

func TestBuildComparisonEmptyAndInitialExclusions(t *testing.T) {
	w := replay.Workload{Rows: 16, StartNS: 1}
	wantCaveat := []string{"colocated_generator"}
	cmp, exclusions := buildComparison(w, Reference{ReferenceSHA: "x"}, []string{"http"}, nil, nil, nil, nil, []Exclusion{{Target: "sabi", Reason: "skipped", Detail: "test"}})
	if cmp.RankingEligible || len(cmp.Ranking) != 0 {
		t.Errorf("comparison=%+v", cmp)
	}
	if !reflect.DeepEqual(cmp.Caveats, wantCaveat) {
		t.Errorf("caveats=%v", cmp.Caveats)
	}
	if !hasExclusion(exclusions, "skipped", "sabi", "") || !hasExclusion(exclusions, "fewer_than_two_tools", "", "http") {
		t.Errorf("exclusions=%+v", exclusions)
	}
	// Initial exclusions are copied, not aliased.
	if len(exclusions) != 2 {
		t.Errorf("duplicate exclusions: %+v", exclusions)
	}
}

func TestCaveatsAndWarnings(t *testing.T) {
	baseSummary := func(target string, valid int, psSpread, ingestSpread, gen float64) Summary {
		return Summary{
			Target: target, Protocol: "http", ValidRuns: valid,
			Metrics: map[string]MetricSummary{
				"spans_per_second":             {Median: 100, RelSpread: psSpread},
				"ingest_ns":                    {Median: 100, RelSpread: ingestSpread},
				"generator_overhead_fraction":  {Median: gen},
			},
		}
	}
	envs := []Environment{
		{Target: "a", Durability: "d1"},
		{Target: "b", Durability: "d1"},
		{Target: "c", Durability: "d2"},
		{Target: "skipped", Durability: "d3", Skipped: true},
		{Target: "empty", Durability: ""},
	}
	if got := caveatList(nil, nil); !reflect.DeepEqual(got, []string{"colocated_generator"}) {
		t.Errorf("empty caveats=%v", got)
	}
	if got := caveatList(nil, envs); !reflect.DeepEqual(got, []string{"colocated_generator", "unequal_durability"}) {
		t.Errorf("durability caveats=%v", got)
	}
	// Only one non-skipped non-empty durability class.
	sameEnv := []Environment{{Target: "a", Durability: "d1"}, {Target: "b", Durability: "d1"}, {Target: "c", Durability: "d1", Skipped: true}}
	if got := caveatList(nil, sameEnv); !reflect.DeepEqual(got, []string{"colocated_generator"}) {
		t.Errorf("same durability caveats=%v", got)
	}

	noisyCases := []struct {
		name  string
		ps    float64
		ing   float64
		gen   float64
		want  []string
	}{
		{"thresholds not exceeded", NoiseThreshold, NoiseThreshold, GeneratorLimit, []string{"colocated_generator"}},
		{"noisy throughput", NoiseThreshold + 0.01, 0, 0, []string{"colocated_generator", "noisy_results"}},
		{"noisy ingest", 0, NoiseThreshold + 0.01, 0, []string{"colocated_generator", "noisy_results"}},
		{"generator limited", 0, 0, GeneratorLimit + 0.01, []string{"colocated_generator", "generator_limited"}},
		{"both", 0.3, 0.4, 0.2, []string{"colocated_generator", "noisy_results", "generator_limited"}},
	}
	for _, tc := range noisyCases {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSummary("alpha", 5, tc.ps, tc.ing, tc.gen)
			got := caveatList([]Summary{s}, nil)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("caveats=%v, want %v", got, tc.want)
			}
			warnings := buildWarnings([]Summary{s}, envs)
			if len(warnings) == 0 || !strings.Contains(warnings[0], "colocated_generator") {
				t.Errorf("missing colocated warning: %v", warnings)
			}
			joined := strings.Join(warnings, "\n")
			if strings.Contains(joined, "unequal_durability") != true {
				t.Errorf("expected unequal durability warning: %v", warnings)
			}
			hasNoisy := strings.Contains(joined, "noisy_results")
			hasLimited := strings.Contains(joined, "generator_limited")
			if hasNoisy != (tc.ps > NoiseThreshold || tc.ing > NoiseThreshold) {
				t.Errorf("noisy warning present=%v warnings=%v", hasNoisy, warnings)
			}
			if hasLimited != (tc.gen > GeneratorLimit) {
				t.Errorf("generator warning present=%v warnings=%v", hasLimited, warnings)
			}
		})
	}

	// Skipped and zero-valid summaries do not trigger warnings or caveats.
	ignored := baseSummary("ignored", 0, 1, 1, 1)
	skipped := baseSummary("skipped", 5, 1, 1, 1)
	skipped.Skipped = true
	if got := caveatList([]Summary{ignored, skipped}, nil); !reflect.DeepEqual(got, []string{"colocated_generator"}) {
		t.Errorf("ignored caveats=%v", got)
	}
	warnings := buildWarnings([]Summary{ignored, skipped}, envs)
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "unequal_durability") || !strings.Contains(joined, "a+b=d1") || !strings.Contains(joined, "c=d2") {
		t.Errorf("warnings=%v", warnings)
	}
	if len(warnings) != 2 {
		t.Errorf("unexpected warnings=%v", warnings)
	}
}

func TestRunThreeTargetAndMultiProtocolAlternation(t *testing.T) {
	profile := withTestProfile(t, 16)
	workRoot := t.TempDir()
	sabi := &fakeDriver{env: Environment{Target: TargetSabi, Durability: DurabilitySabiBatch, AckDurability: AckDurabilitySabiBatch, StorageDurability: StorageDurabilitySabi, SignalScope: SignalScopeTracesOnly}}
	otel := &fakeDriver{env: Environment{Target: TargetOtelLGTM, Durability: DurabilityOtelLGTM, AckDurability: AckDurabilityCollectorBatch, StorageDurability: StorageDurabilityOtelLGTM, SignalScope: SignalScopeTracesOnly}}
	signoz := &fakeDriver{env: Environment{Target: TargetSignoz, Durability: DurabilitySignoz, AckDurability: AckDurabilityCollectorBatch, StorageDurability: StorageDurabilitySignoz, SignalScope: SignalScopeTracesOnly}}
	sabi.runFn = func(_ context.Context, spec RunSpec, ref Reference) RunRecord { return validRunRecord(spec, ref, 1200) }
	otel.runFn = func(_ context.Context, spec RunSpec, ref Reference) RunRecord { return validRunRecord(spec, ref, 800) }
	signoz.runFn = func(_ context.Context, spec RunSpec, ref Reference) RunRecord { return validRunRecord(spec, ref, 600) }

	report, err := Run(context.Background(), Config{
		Profile:  profile,
		Protocol: "all",
		Sync:     "batch",
		Targets:  []string{TargetSabi, TargetOtelLGTM, TargetSignoz},
		Runs:     MinRuns,
		WorkRoot: workRoot,
		Drivers:  map[string]Driver{TargetSabi: sabi, TargetOtelLGTM: otel, TargetSignoz: signoz},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Runs) != 3*2*MinRuns {
		t.Fatalf("runs=%d, want %d", len(report.Runs), 3*2*MinRuns)
	}
	firstByIter := map[int]string{}
	for i, rec := range report.Runs {
		if i > 0 && report.Runs[i-1].Target == rec.Target {
			t.Errorf("runs %d and %d repeat target %s consecutively", i-1, i, rec.Target)
		}
		if _, ok := firstByIter[rec.Iteration]; !ok {
			firstByIter[rec.Iteration] = rec.Target
		}
	}
	// Three targets rotate their starting position across iterations.
	wantFirst := []string{TargetSabi, TargetOtelLGTM, TargetSignoz, TargetSabi, TargetOtelLGTM}
	for iter, want := range wantFirst {
		if firstByIter[iter] != want {
			t.Errorf("iteration %d started with %s, want %s", iter, firstByIter[iter], want)
		}
	}
	if !report.Comparison.RankingEligible || report.Comparison.RankingScope != "otlp_acknowledgement_throughput" || report.Comparison.VerificationScope != VerificationScopeCountsAndSamples {
		t.Errorf("comparison metadata=%+v", report.Comparison)
	}
}

func TestRunPreservesRecoveryArtifactsOnTeardownFailure(t *testing.T) {
	profile := withTestProfile(t, 8)
	workRoot := t.TempDir()
	harness := &dockerPortHarness{grpcIndex: 1}
	defer harness.Close()
	runner := &dockerTestRunner{downErr: errors.New("down failed")}
	cfg := Config{
		Profile:              profile,
		Protocol:             "http",
		Sync:                 "batch",
		Targets:              []string{TargetOtelLGTM},
		Runs:                 MinRuns,
		Offline:              true,
		WorkRoot:             workRoot,
		Runner:               runner,
		PortAllocator:        harness.Allocate,
		ReadyTimeout:         3 * time.Second,
		ReadbackTimeout:      3 * time.Second,
		DockerSampleInterval: time.Millisecond,
	}
	// Inject a real dockerDriver (with stubbed readback) wired into Run().
	// Create a nested dir inside workRoot to mirror how Run hands invocationDir
	// to built-in drivers; using Drivers lets us test Run's outer preservation.
	var createdWorkDir string
	wrapped := &fakeDriver{
		env: Environment{
			Target: TargetOtelLGTM, SignalScope: SignalScopeTracesOnly,
			Durability: DurabilityOtelLGTM, AckDurability: AckDurabilityCollectorBatch,
			StorageDurability: StorageDurabilityOtelLGTM,
		},
	}
	wrapped.runFn = func(ctx context.Context, spec RunSpec, ref Reference) RunRecord {
		entries, err := os.ReadDir(workRoot)
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected invocation dir under workRoot: entries=%v err=%v", entries, err)
		}
		createdWorkDir = filepath.Join(workRoot, entries[0].Name())
		d := NewDockerDriver(TargetOtelLGTM, cfg, createdWorkDir).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		return d.Run(ctx, spec, ref)
	}
	cfg.Drivers = map[string]Driver{TargetOtelLGTM: wrapped}

	report, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if report.Comparison.RankingEligible {
		t.Errorf("ranking must be blocked on teardown failure")
	}
	if len(report.Failures) == 0 {
		t.Fatalf("expected teardown failures in report")
	}
	if report.WorkDir == "" || report.WorkDir != createdWorkDir {
		t.Fatalf("report.WorkDir=%q, want preserved %q", report.WorkDir, createdWorkDir)
	}
	matches, err := filepath.Glob(filepath.Join(report.WorkDir, "otel-lgtm-*", "compose.yaml"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("expected preserved compose.yaml under %s, got %v (err=%v)", report.WorkDir, matches, err)
	}
}
