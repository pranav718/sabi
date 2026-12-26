package compare

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

func recordRun(ctx context.Context, spec RunSpec, ref Reference, run func(context.Context, RunSpec, Reference, *RunRecord) error) RunRecord {
	rec := RunRecord{
		Target: spec.Target, Protocol: spec.Protocol, Sync: spec.Sync, Durability: spec.Durability,
		AckDurability: spec.AckDurability, StorageDurability: spec.StorageDurability,
		Iteration: spec.Iteration, Sequence: spec.Sequence, StartedUTC: time.Now().UTC(),
	}
	err := run(ctx, spec, ref, &rec)
	rec.Valid = err == nil
	if err != nil {
		rec.Failure = err.Error()
	}
	return rec
}

func selectedProtocols(protocol string) []string {
	switch protocol {
	case "all":
		return []string{"http", "grpc"}
	case "grpc":
		return []string{"grpc"}
	default:
		return []string{"http"}
	}
}

// ReferenceReport records the precomputed reference batches used by every run.
type ReferenceReport struct {
	ReferenceSHA string `json:"reference_sha256"`
	BatchCount   int    `json:"batch_count"`
	OTLPBytes    int64  `json:"otlp_protobuf_bytes"`
	PrecomputeNS int64  `json:"precompute_ns"`
}

// MetricSummary reports the distribution of one metric across valid runs.
type MetricSummary struct {
	Median    float64 `json:"median"`
	Min       float64 `json:"min"`
	Max       float64 `json:"max"`
	RelSpread float64 `json:"rel_spread"`
}

// Summary aggregates valid runs for one target/protocol configuration.
type Summary struct {
	Target            string                   `json:"target"`
	Protocol          string                   `json:"protocol"`
	Sync              string                   `json:"sync,omitempty"`
	Durability        string                   `json:"durability"`
	AckDurability     string                   `json:"ack_durability,omitempty"`
	StorageDurability string                   `json:"storage_durability,omitempty"`
	SignalScope       string                   `json:"signal_scope"`
	Skipped           bool                     `json:"skipped"`
	SkipReason        string                   `json:"skip_reason,omitempty"`
	ValidRuns         int                      `json:"valid_runs"`
	FailedRuns        int                      `json:"failed_runs"`
	TotalSpans        int                      `json:"total_spans"`
	ErrorSpans        int                      `json:"error_spans"`
	ObservedDigests   []string                 `json:"observed_digests,omitempty"`
	Metrics           map[string]MetricSummary `json:"metrics"`
}

// Ranked is one configuration ordered by median OTLP acknowledgement throughput.
type Ranked struct {
	Target               string  `json:"target"`
	Protocol             string  `json:"protocol"`
	MedianSpansPerSecond float64 `json:"median_spans_per_second"`
	ValidRuns            int     `json:"valid_runs"`
}

// Comparison holds the ranking gate and caveats.
type Comparison struct {
	SignalScope       string   `json:"signal_scope"`
	RankingMetric     string   `json:"ranking_metric"`
	RankingScope      string   `json:"ranking_scope"`
	VerificationScope string   `json:"verification_scope"`
	RankingEligible   bool     `json:"ranking_eligible"`
	Ranking           []Ranked `json:"ranking,omitempty"`
	Caveats           []string `json:"caveats"`
}

// Exclusion is a machine-readable reason a configuration is not ranked.
type Exclusion struct {
	Target   string `json:"target,omitempty"`
	Protocol string `json:"protocol,omitempty"`
	Reason   string `json:"reason"`
	Detail   string `json:"detail,omitempty"`
}

// Report is the complete JSON output of one comparison invocation.
type Report struct {
	Revision      string          `json:"revision"`
	Dirty         bool            `json:"dirty"`
	Go            string          `json:"go"`
	OS            string          `json:"os"`
	Arch          string          `json:"arch"`
	CPU           string          `json:"cpu_model,omitempty"`
	CPUs          int             `json:"logical_cpus"`
	Procs         int             `json:"gomaxprocs"`
	Flags         []string        `json:"flags"`
	Profile       string          `json:"profile"`
	Protocol      string          `json:"protocol"`
	Sync          string          `json:"sync"`
	SignalScope   string          `json:"signal_scope"`
	Seed          int             `json:"seed"`
	BatchSize     int             `json:"batch_size"`
	RunsPerConfig int             `json:"runs_per_configuration"`
	StartedUTC    time.Time       `json:"started_utc"`
	DurationNS    int64           `json:"duration_ns"`
	WorkDir       string          `json:"work_dir,omitempty"`
	Workload      replay.Workload `json:"workload"`
	Reference     ReferenceReport `json:"reference"`
	Environments  []Environment   `json:"environments"`
	Runs          []RunRecord     `json:"runs"`
	Summaries     []Summary       `json:"summaries"`
	Comparison    Comparison      `json:"comparison"`
	Warnings      []string        `json:"warnings"`
	Exclusions    []Exclusion     `json:"exclusions"`
	Failures      []string        `json:"failures"`
}

func runtimeReport() (revision string, dirty bool, cpu string) {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				revision = s.Value
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
	}
	switch runtime.GOOS {
	case "darwin":
		out, _ := ExecRunner{}.Run(context.Background(), "sysctl", "-n", "machdep.cpu.brand_string")
		cpu = strings.TrimSpace(string(out.Stdout))
	case "linux":
		data, _ := os.ReadFile("/proc/cpuinfo")
		for line := range strings.SplitSeq(string(data), "\n") {
			key, v, ok := strings.Cut(line, ":")
			if ok && strings.TrimSpace(key) == "model name" {
				cpu = strings.TrimSpace(v)
				break
			}
		}
	}
	return revision, dirty, cpu
}

// Run validates the configuration, replays the same workload across the
// selected targets in alternating order, verifies every readback, and builds
// the comparison report. A returned error is a setup error; run failures are
// recorded in Report.Failures.
func Run(ctx context.Context, rawCfg Config) (Report, error) {
	cfg, err := normalizeConfig(rawCfg)
	if err != nil {
		return Report{}, err
	}
	runStart := time.Now()
	started := cfg.Now().UTC()
	rows := Profiles[cfg.Profile]
	window := replay.Workload{Rows: rows}.SpanWindowNS()
	anchor := started.Add(-time.Duration(window) - anchorLeadMargin).Truncate(time.Second)
	w := replay.Workload{Rows: rows, StartNS: anchor.UnixNano()}
	ref, err := BuildReference(w)
	if err != nil {
		return Report{}, fmt.Errorf("build reference: %w", err)
	}

	var invocationDir string
	if cfg.WorkRoot == "" {
		invocationDir, err = os.MkdirTemp("", "sabi-bench-compare-*")
	} else {
		if err := os.MkdirAll(cfg.WorkRoot, 0o755); err != nil {
			return Report{}, err
		}
		invocationDir, err = os.MkdirTemp(cfg.WorkRoot, "run-*")
	}
	if err != nil {
		return Report{}, fmt.Errorf("create work directory: %w", err)
	}
	cleanupHandled := false
	defer func() {
		if !cleanupHandled && !cfg.KeepWorkDir {
			_ = os.RemoveAll(invocationDir)
		}
	}()

	revision, dirty, cpu := runtimeReport()
	report := Report{
		Revision: revision, Dirty: dirty, Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		CPU: cpu, CPUs: runtime.NumCPU(), Procs: runtime.GOMAXPROCS(0), Flags: append([]string{}, cfg.Flags...),
		Profile: cfg.Profile, Protocol: cfg.Protocol, Sync: cfg.Sync, SignalScope: SignalScopeTracesOnly,
		Seed: replay.Seed, BatchSize: replay.BatchSize, RunsPerConfig: cfg.Runs, StartedUTC: started,
		Workload: w,
		Reference: ReferenceReport{
			ReferenceSHA: ref.ReferenceSHA, BatchCount: ref.BatchCount,
			OTLPBytes: ref.BatchBytes, PrecomputeNS: ref.PrecomputeNS,
		},
		Environments: []Environment{}, Runs: []RunRecord{}, Summaries: []Summary{},
		Warnings: []string{}, Exclusions: []Exclusion{}, Failures: []string{},
	}
	if cfg.KeepWorkDir {
		report.WorkDir = invocationDir
	}
	protocols := selectedProtocols(cfg.Protocol)

	drivers := make(map[string]Driver, len(cfg.Targets))
	for _, target := range cfg.Targets {
		if cfg.Drivers != nil {
			if d, ok := cfg.Drivers[target]; ok && d != nil {
				drivers[target] = d
				continue
			}
		}
		switch target {
		case TargetSabi:
			drivers[target] = NewSabiDriver(cfg, invocationDir)
		case TargetOtelLGTM, TargetSignoz:
			drivers[target] = NewDockerDriver(target, cfg, invocationDir)
		}
	}

	type targetState struct {
		target        string
		skipped       bool
		skipReason    string
		prepareFailed bool
		env           Environment
	}
	states := make([]*targetState, 0, len(cfg.Targets))
	nextSeq := 0
	for _, target := range cfg.Targets {
		d := drivers[target]
		st := &targetState{target: target}
		skipReason := strings.TrimSpace(d.SkipReason(ctx))
		if skipReason != "" {
			st.skipped = true
			st.skipReason = skipReason
			st.env = d.Environment()
			st.env.Target = target
			st.env.Skipped = true
			st.env.SkipReason = skipReason
			report.Exclusions = append(report.Exclusions, Exclusion{Target: target, Reason: "skipped", Detail: skipReason})
			for _, proto := range protocols {
				sync := ""
				if target == TargetSabi {
					sync = cfg.Sync
				}
				report.Runs = append(report.Runs, RunRecord{
					Target: target, Protocol: proto, Sync: sync,
					Durability:        durabilityFor(target, cfg.Sync),
					AckDurability:     ackDurabilityFor(target, cfg.Sync),
					StorageDurability: storageDurabilityFor(target),
					Sequence:          nextSeq, StartedUTC: started, Skipped: true, SkipReason: skipReason,
				})
				nextSeq++
			}
		} else if err := d.Prepare(ctx); err != nil {
			st.prepareFailed = true
			st.env = d.Environment()
			st.env.Target = target
			report.Failures = append(report.Failures, fmt.Sprintf("%s: prepare: %v", target, err))
			report.Exclusions = append(report.Exclusions, Exclusion{Target: target, Reason: "prepare_failed", Detail: err.Error()})
		} else {
			st.env = d.Environment()
			st.env.Target = target
		}
		states = append(states, st)
		report.Environments = append(report.Environments, st.env)
	}

	var activeTargets []string
	for _, st := range states {
		if st.skipped || st.prepareFailed {
			continue
		}
		activeTargets = append(activeTargets, st.target)
	}
	for iter := 0; iter < cfg.Runs; iter++ {
		if ctx.Err() != nil {
			report.Failures = append(report.Failures, fmt.Sprintf("context: %v", ctx.Err()))
			break
		}
		// Rotate starting target only with 3+ targets; with 2 targets, strict
		// A,B,A,B alternation prevents back-to-back runs of the same target
		// across iteration boundaries.
		offset := 0
		if len(activeTargets) >= 3 {
			offset = iter % len(activeTargets)
		}
		for _, proto := range protocols {
			for j := 0; j < len(activeTargets); j++ {
				if ctx.Err() != nil {
					break
				}
				target := activeTargets[(offset+j)%len(activeTargets)]
				d := drivers[target]
				spec := RunSpec{
					Target: target, Protocol: proto,
					Durability:        durabilityFor(target, cfg.Sync),
					AckDurability:     ackDurabilityFor(target, cfg.Sync),
					StorageDurability: storageDurabilityFor(target),
					Iteration:         iter, Sequence: nextSeq, Workload: w,
				}
				if target == TargetSabi {
					spec.Sync = cfg.Sync
				}
				runCtx := ctx
				cancel := func() {}
				if cfg.RunTimeout > 0 {
					runCtx, cancel = context.WithTimeout(ctx, cfg.RunTimeout)
				}
				runStartAt := cfg.Now().UTC()
				rec := d.Run(runCtx, spec, ref)
				cancel()
				rec.Target = spec.Target
				rec.Protocol = spec.Protocol
				rec.Sync = spec.Sync
				rec.Durability = spec.Durability
				rec.AckDurability = spec.AckDurability
				rec.StorageDurability = spec.StorageDurability
				rec.Iteration = spec.Iteration
				rec.Sequence = spec.Sequence
				if rec.StartedUTC.IsZero() {
					rec.StartedUTC = runStartAt
				}
				if rec.Skipped && rec.SkipReason == "" {
					rec.Skipped = false
					rec.Valid = false
					rec.Failure = "driver returned skipped without a reason"
				}
				report.Runs = append(report.Runs, rec)
				nextSeq++
				if !rec.Skipped && !rec.Valid {
					fail := rec.Failure
					if fail == "" {
						fail = "invalid run without failure reason"
					}
					report.Failures = append(report.Failures, fmt.Sprintf("%s/%s run %d: %s", rec.Target, rec.Protocol, rec.Iteration+1, fail))
				}
			}
		}
	}
	if ctx.Err() != nil && !containsFailure(report.Failures, ctx.Err().Error()) {
		report.Failures = append(report.Failures, fmt.Sprintf("context: %v", ctx.Err()))
	}

	for _, st := range states {
		for _, proto := range protocols {
			summary := Summary{
				Target: st.target, Protocol: proto,
				Durability:        durabilityFor(st.target, cfg.Sync),
				AckDurability:     ackDurabilityFor(st.target, cfg.Sync),
				StorageDurability: storageDurabilityFor(st.target),
				SignalScope:       SignalScopeTracesOnly, Skipped: st.skipped, SkipReason: st.skipReason,
				Metrics: map[string]MetricSummary{},
			}
			if st.target == TargetSabi {
				summary.Sync = cfg.Sync
			}
			vals := map[string][]float64{}
			digests := map[string]bool{}
			for _, rec := range report.Runs {
				if rec.Target != st.target || rec.Protocol != proto || rec.Skipped {
					continue
				}
				if !rec.Valid {
					summary.FailedRuns++
					continue
				}
				summary.ValidRuns++
				if summary.TotalSpans == 0 && summary.ErrorSpans == 0 {
					summary.TotalSpans = rec.Verification.TotalSpans
					summary.ErrorSpans = rec.Verification.ErrorSpans
				}
				if d := rec.Verification.ObservedDigest; d != "" {
					digests[d] = true
				}
				vals["readiness_ns"] = append(vals["readiness_ns"], float64(rec.ReadinessNS))
				vals["ingest_ns"] = append(vals["ingest_ns"], float64(rec.Ingest.IngestNS))
				vals["spans_per_second"] = append(vals["spans_per_second"], rec.Ingest.SpansPerSecond)
				vals["readback_ns"] = append(vals["readback_ns"], float64(rec.Verification.ReadbackNS))
				vals["rss_bytes_max"] = append(vals["rss_bytes_max"], float64(rec.Resources.RSSBytesMax))
				vals["process_count_max"] = append(vals["process_count_max"], float64(rec.Resources.ProcessCountMax))
				vals["disk_bytes"] = append(vals["disk_bytes"], float64(rec.Resources.DiskBytes))
				vals["generator_overhead_fraction"] = append(vals["generator_overhead_fraction"], rec.Ingest.Generator.OverheadFraction)
			}
			for key, v := range vals {
				summary.Metrics[key] = summarizeMetric(v)
			}
			for d := range digests {
				summary.ObservedDigests = append(summary.ObservedDigests, d)
			}
			sort.Strings(summary.ObservedDigests)
			report.Summaries = append(report.Summaries, summary)
		}
	}

	cleanupHandled = true
	if !cfg.KeepWorkDir {
		entries, readErr := os.ReadDir(invocationDir)
		switch {
		case readErr != nil:
			report.WorkDir = invocationDir
			report.Failures = append(report.Failures, fmt.Sprintf("inspect work directory %s: %v", invocationDir, readErr))
		case len(entries) > 0 && len(report.Failures) > 0:
			// Preserve recovery artifacts (for example compose.yaml left behind
			// after a failed container teardown) instead of deleting them.
			report.WorkDir = invocationDir
		default:
			if rmErr := os.RemoveAll(invocationDir); rmErr != nil {
				report.WorkDir = invocationDir
				report.Failures = append(report.Failures, fmt.Sprintf("remove work directory %s: %v", invocationDir, rmErr))
			}
		}
	}

	report.Comparison, report.Exclusions = buildComparison(
		w, ref, protocols, report.Summaries, report.Runs, report.Failures, report.Environments, report.Exclusions,
	)
	report.Warnings = buildWarnings(report.Summaries, report.Environments)
	report.DurationNS = time.Since(runStart).Nanoseconds()
	return report, nil
}

func containsFailure(failures []string, needle string) bool {
	for _, f := range failures {
		if strings.Contains(f, needle) {
			return true
		}
	}
	return false
}

func summarizeMetric(vals []float64) MetricSummary {
	if len(vals) == 0 {
		return MetricSummary{}
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	n := len(sorted)
	median := sorted[n/2]
	if n%2 == 0 {
		median = (sorted[n/2-1] + sorted[n/2]) / 2
	}
	out := MetricSummary{Median: median, Min: sorted[0], Max: sorted[n-1]}
	if out.Max > out.Min {
		if median != 0 {
			out.RelSpread = (out.Max - out.Min) / math.Abs(median)
		} else {
			out.RelSpread = 1
		}
	}
	return out
}

func caveatList(summaries []Summary, envs []Environment) []string {
	caveats := []string{"colocated_generator"}
	durabilities := map[string]bool{}
	for _, env := range envs {
		if env.Skipped || env.Durability == "" {
			continue
		}
		durabilities[env.Durability] = true
	}
	if len(durabilities) > 1 {
		caveats = append(caveats, "unequal_durability")
	}
	noisy, limited := false, false
	for _, s := range summaries {
		if s.Skipped || s.ValidRuns == 0 {
			continue
		}
		if s.Metrics["spans_per_second"].RelSpread > NoiseThreshold || s.Metrics["ingest_ns"].RelSpread > NoiseThreshold {
			noisy = true
		}
		if s.Metrics["generator_overhead_fraction"].Median > GeneratorLimit {
			limited = true
		}
	}
	if noisy {
		caveats = append(caveats, "noisy_results")
	}
	if limited {
		caveats = append(caveats, "generator_limited")
	}
	return caveats
}

func buildComparison(w replay.Workload, ref Reference, protocols []string, summaries []Summary, runs []RunRecord, failures []string, envs []Environment, initialExclusions []Exclusion) (Comparison, []Exclusion) {
	expectedObservedResult, err := expectedObserved(w)
	expectedDigest := ""
	if err == nil {
		expectedDigest = expectedObservedResult.Digest()
	}
	exclusions := append([]Exclusion{}, initialExclusions...)
	addExclusion := func(target, protocol, reason, detail string) {
		for _, e := range exclusions {
			if e.Target == target && e.Protocol == protocol && e.Reason == reason {
				return
			}
		}
		exclusions = append(exclusions, Exclusion{Target: target, Protocol: protocol, Reason: reason, Detail: detail})
	}

	failuresBlock := len(failures) > 0
	if failuresBlock {
		addExclusion("", "", "failures_present", fmt.Sprintf("%d failure(s) recorded", len(failures)))
	}
	anyBlocked := failuresBlock
	var ranking []Ranked
	for _, proto := range protocols {
		var group []Summary
		for _, s := range summaries {
			if s.Protocol == proto && !s.Skipped {
				group = append(group, s)
			}
		}
		blocked := failuresBlock
		if len(group) < 2 {
			addExclusion("", proto, "fewer_than_two_tools", fmt.Sprintf("%d non-skipped target(s)", len(group)))
			blocked = true
		}
		for _, s := range group {
			if s.ValidRuns < MinRuns {
				addExclusion(s.Target, proto, "insufficient_valid_runs", fmt.Sprintf("%d valid run(s), need %d", s.ValidRuns, MinRuns))
				blocked = true
			}
			if len(s.ObservedDigests) != 1 || expectedDigest == "" || s.ObservedDigests[0] != expectedDigest {
				detail := fmt.Sprintf("observed digests=%v", s.ObservedDigests)
				if expectedDigest != "" {
					detail += ", expected=" + expectedDigest
				}
				addExclusion(s.Target, proto, "result_mismatch", detail)
				blocked = true
			}
			if s.ValidRuns > 0 && (s.TotalSpans != w.Rows || s.ErrorSpans != w.ErrorCount()) {
				addExclusion(s.Target, proto, "result_mismatch", fmt.Sprintf("counts=(%d,%d), want=(%d,%d)", s.TotalSpans, s.ErrorSpans, w.Rows, w.ErrorCount()))
				blocked = true
			}
			for _, rec := range runs {
				if rec.Target != s.Target || rec.Protocol != proto || rec.Skipped || !rec.Valid {
					continue
				}
				if !rec.Verification.ExactTotal || !rec.Verification.ExactErrors || !rec.Verification.SampleTracesOK || !rec.Verification.NoTruncation {
					addExclusion(s.Target, proto, "result_unverified", fmt.Sprintf("run %d verification flags incomplete", rec.Iteration+1))
					blocked = true
				}
				if expectedDigest == "" || rec.Verification.ObservedDigest != expectedDigest {
					addExclusion(s.Target, proto, "result_mismatch", fmt.Sprintf("run %d observed digest %q", rec.Iteration+1, rec.Verification.ObservedDigest))
					blocked = true
				}
				if rec.Verification.TotalSpans != w.Rows || rec.Verification.ErrorSpans != w.ErrorCount() || rec.Verification.SampleTraces != len(w.SampleTraceIDs()) {
					addExclusion(s.Target, proto, "result_mismatch", fmt.Sprintf("run %d verified counts differ", rec.Iteration+1))
					blocked = true
				}
				if !rec.Ingest.Generator.ReferenceMatched || rec.Ingest.Generator.ReferenceSHA != ref.ReferenceSHA {
					addExclusion(s.Target, proto, "reference_mismatch", fmt.Sprintf("run %d reference_matched=%v sha=%s", rec.Iteration+1, rec.Ingest.Generator.ReferenceMatched, rec.Ingest.Generator.ReferenceSHA))
					blocked = true
				}
				if rec.Ingest.AttemptedSpans != w.Rows || rec.Ingest.AcceptedSpans != w.Rows || rec.Ingest.Generator.Spans != w.Rows || rec.Ingest.Generator.Batches != ref.BatchCount {
					addExclusion(s.Target, proto, "workload_mismatch", fmt.Sprintf("run %d attempted=%d accepted=%d batches=%d", rec.Iteration+1, rec.Ingest.AttemptedSpans, rec.Ingest.AcceptedSpans, rec.Ingest.Generator.Batches))
					blocked = true
				}
			}
		}
		if blocked {
			anyBlocked = true
			continue
		}
		entries := make([]Ranked, 0, len(group))
		for _, s := range group {
			ps := s.Metrics["spans_per_second"]
			entries = append(entries, Ranked{Target: s.Target, Protocol: proto, MedianSpansPerSecond: ps.Median, ValidRuns: s.ValidRuns})
		}
		sort.SliceStable(entries, func(i, j int) bool {
			if entries[i].MedianSpansPerSecond == entries[j].MedianSpansPerSecond {
				return entries[i].Target < entries[j].Target
			}
			return entries[i].MedianSpansPerSecond > entries[j].MedianSpansPerSecond
		})
		ranking = append(ranking, entries...)
	}
	eligible := !anyBlocked && len(protocols) > 0 && len(ranking) > 0
	comparison := Comparison{
		SignalScope:       SignalScopeTracesOnly,
		RankingMetric:     RankingMetric,
		RankingScope:      "otlp_acknowledgement_throughput",
		VerificationScope: VerificationScopeCountsAndSamples,
		RankingEligible:   eligible,
		Ranking:           nil,
		Caveats:           caveatList(summaries, envs),
	}
	if eligible {
		comparison.Ranking = ranking
	}
	return comparison, exclusions
}

func buildWarnings(summaries []Summary, envs []Environment) []string {
	warnings := []string{
		"colocated_generator: single sequential sender runs on the same host over loopback as every target",
	}
	durabilities := map[string][]string{}
	for _, env := range envs {
		if env.Skipped || env.Durability == "" {
			continue
		}
		durabilities[env.Durability] = append(durabilities[env.Durability], env.Target)
	}
	if len(durabilities) > 1 {
		keys := make([]string, 0, len(durabilities))
		for k := range durabilities {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%s", strings.Join(durabilities[k], "+"), k))
		}
		warnings = append(warnings, "unequal_durability: durability classes differ ("+strings.Join(parts, ", ")+")")
	}
	for _, s := range summaries {
		if s.Skipped || s.ValidRuns == 0 {
			continue
		}
		ps := s.Metrics["spans_per_second"]
		ing := s.Metrics["ingest_ns"]
		if ps.RelSpread > NoiseThreshold || ing.RelSpread > NoiseThreshold {
			warnings = append(warnings, fmt.Sprintf("noisy_results: %s/%s spans_per_second rel_spread=%.3f ingest_ns rel_spread=%.3f (threshold %.2f)",
				s.Target, s.Protocol, ps.RelSpread, ing.RelSpread, NoiseThreshold))
		}
		if g := s.Metrics["generator_overhead_fraction"].Median; g > GeneratorLimit {
			warnings = append(warnings, fmt.Sprintf("generator_limited: %s/%s generator overhead median=%.3f (threshold %.2f)", s.Target, s.Protocol, g, GeneratorLimit))
		}
	}
	return warnings
}
