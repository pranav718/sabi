package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

const (
	soakDurationEnv       = "SABI_SOAK_DURATION"
	soakSampleIntervalEnv = "SABI_SOAK_SAMPLE_INTERVAL"
	soakReportEnv         = "SABI_SOAK_REPORT"
	maxLatencySamples     = 8192
)

type soakConfig struct {
	Duration       time.Duration
	SampleInterval time.Duration
	ReportPath     string
}

func loadSoakConfig(short bool) (soakConfig, error) {
	cfg := soakConfig{
		Duration:   3 * time.Second,
		ReportPath: strings.TrimSpace(os.Getenv(soakReportEnv)),
	}
	if short {
		cfg.Duration = time.Second
	}
	if raw := strings.TrimSpace(os.Getenv(soakDurationEnv)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid %s=%q: want positive duration", soakDurationEnv, raw)
		}
		cfg.Duration = d
	}
	if cfg.Duration >= 5*time.Minute {
		cfg.SampleInterval = 10 * time.Second
	} else {
		cfg.SampleInterval = 250 * time.Millisecond
	}
	if raw := strings.TrimSpace(os.Getenv(soakSampleIntervalEnv)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid %s=%q: want positive duration", soakSampleIntervalEnv, raw)
		}
		cfg.SampleInterval = d
	}
	return cfg, nil
}

type latencyRecorder struct {
	mu      sync.Mutex
	count   int64
	maxNS   int64
	samples []int64
}

func (l *latencyRecorder) Record(d time.Duration) {
	ns := d.Nanoseconds()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.count++
	if ns > l.maxNS {
		l.maxNS = ns
	}
	if len(l.samples) < maxLatencySamples {
		l.samples = append(l.samples, ns)
		return
	}
	idx := int((l.count - 1) % maxLatencySamples)
	l.samples[idx] = ns
}

type latencySummary struct {
	Count int64 `json:"count"`
	P50NS int64 `json:"p50_ns"`
	P95NS int64 `json:"p95_ns"`
	P99NS int64 `json:"p99_ns"`
	MaxNS int64 `json:"max_ns"`
}

func (l *latencyRecorder) Summary() latencySummary {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := latencySummary{Count: l.count, MaxNS: l.maxNS}
	if len(l.samples) == 0 {
		return out
	}
	sorted := append([]int64(nil), l.samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pct := func(p float64) int64 {
		idx := int(float64(len(sorted)-1) * p)
		return sorted[idx]
	}
	out.P50NS = pct(0.50)
	out.P95NS = pct(0.95)
	out.P99NS = pct(0.99)
	return out
}

type soakResourceSample struct {
	ElapsedNS           int64  `json:"elapsed_ns"`
	HeapAllocBytes      uint64 `json:"heap_alloc_bytes"`
	HeapInuseBytes      uint64 `json:"heap_inuse_bytes"`
	HeapObjects         uint64 `json:"heap_objects"`
	NumGoroutine        int    `json:"num_goroutine"`
	ActiveMemtableB     int64  `json:"active_memtable_bytes"`
	FlushingActive      int    `json:"flushing_active"`
	ColdDeleteQueueLen  int    `json:"cold_delete_queue_len"`
	PendingColdDeletes  int    `json:"pending_cold_deletes"`
	LocalSegments       int    `json:"local_segments"`
	ColdSegments        int    `json:"cold_segments"`
	ActiveSegmentRefs   int64  `json:"active_segment_refs"`
	MaintenanceSegments int    `json:"maintenance_segments"`
	Compactions         uint64 `json:"compactions"`
	TieredSegments      uint64 `json:"tiered_segments"`
	ExpiredSegments     uint64 `json:"expired_segments"`
}

type soakProfileReport struct {
	Go               string                    `json:"go"`
	OS               string                    `json:"os"`
	Arch             string                    `json:"arch"`
	StartedUTC       time.Time                 `json:"started_utc"`
	TargetDurationNS int64                     `json:"target_duration_ns"`
	ActualDurationNS int64                     `json:"actual_duration_ns"`
	WallDurationNS   int64                     `json:"wall_duration_ns"`
	Passed           bool                      `json:"passed"`
	LoadErrors       []string                  `json:"load_errors,omitempty"`
	Samples          []soakResourceSample      `json:"samples"`
	MaxHeapAllocB    uint64                    `json:"max_heap_alloc_bytes"`
	FinalHeapAllocB  uint64                    `json:"final_heap_alloc_bytes"`
	MaxGoroutines    int                       `json:"max_goroutines"`
	MaxColdDelQueue  int                       `json:"max_cold_delete_queue_len"`
	MaxMemtableB     int64                     `json:"max_memtable_bytes"`
	PostCloseRefs    int64                     `json:"post_close_segment_refs"`
	Compactions      uint64                    `json:"compactions"`
	TieredSegments   uint64                    `json:"tiered_segments"`
	ExpiredSegments  uint64                    `json:"expired_segments"`
	SentinelRotates  int64                     `json:"sentinel_rotations"`
	Latencies        map[string]latencySummary `json:"latencies"`
	Caveat           string                    `json:"caveat"`
}

type soakSentinel struct {
	TraceID    model.TraceID
	MetricName string
	Value      float64
}

func writeSoakSentinel(ctx context.Context, e *Engine, gen int64) (*soakSentinel, error) {
	now := e.opts.Now()
	tid := model.TraceID{0: 0xde, 1: 0xad, 12: byte(gen >> 24), 13: byte(gen >> 16), 14: byte(gen >> 8), 15: byte(gen)}
	metricName := fmt.Sprintf("soak.sentinel.gauge.%d", gen)
	val := float64(gen) + 0.5
	span := model.Span{
		TraceID:     tid,
		SpanID:      model.SpanID{1, byte(gen)},
		ServiceName: "gateway",
		Name:        "GET /soak-sentinel",
		StartTime:   now.Add(-5 * time.Millisecond).UnixNano(),
		EndTime:     now.UnixNano(),
		Kind:        model.SpanKindServer,
		Status:      model.StatusError,
	}
	logRec := model.LogRecord{
		Timestamp:    now.UnixNano(),
		ObservedTime: now.UnixNano(),
		TraceID:      tid,
		SpanID:       span.SpanID,
		Severity:     model.SeverityError,
		SeverityText: "ERROR",
		ServiceName:  "gateway",
		Body:         fmt.Sprintf("soak sentinel log %d", gen),
	}
	metric := model.MetricPoint{
		Name:        metricName,
		ServiceName: "gateway",
		Timestamp:   now.UnixNano(),
		Value:       val,
		Type:        model.MetricGauge,
		Attributes:  []model.Attribute{model.IntAttr("sentinel_gen", gen)},
	}
	if err := e.WriteSpans(ctx, []model.Span{span}); err != nil {
		return nil, err
	}
	if err := e.WriteLogs(ctx, []model.LogRecord{logRec}); err != nil {
		return nil, err
	}
	if err := e.WriteMetrics(ctx, []model.MetricPoint{metric}); err != nil {
		return nil, err
	}
	return &soakSentinel{TraceID: tid, MetricName: metricName, Value: val}, nil
}

func captureSoakSample(e *Engine, elapsed time.Duration) soakResourceSample {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	e.mu.RLock()
	var activeMem int64
	if e.active != nil {
		activeMem = e.active.ApproxBytes()
	}
	flushing := 0
	if e.flushing != nil {
		flushing = 1
	}
	localSegs := len(e.segments)
	coldSegs := len(e.coldSegments)
	var refs int64
	for _, sr := range e.segments {
		refs += int64(sr.refs.Load())
	}
	for _, cr := range e.coldSegments {
		refs += int64(cr.refs.Load())
	}
	compacting := len(e.compacting)
	pendingDeletes := len(e.pendingColdDeletes)
	e.mu.RUnlock()

	return soakResourceSample{
		ElapsedNS:           elapsed.Nanoseconds(),
		HeapAllocBytes:      ms.HeapAlloc,
		HeapInuseBytes:      ms.HeapInuse,
		HeapObjects:         ms.HeapObjects,
		NumGoroutine:        runtime.NumGoroutine(),
		ActiveMemtableB:     activeMem,
		FlushingActive:      flushing,
		ColdDeleteQueueLen:  len(e.coldDeleteCh),
		PendingColdDeletes:  pendingDeletes,
		LocalSegments:       localSegs,
		ColdSegments:        coldSegs,
		ActiveSegmentRefs:   refs,
		MaintenanceSegments: compacting,
		Compactions:         e.compactions.Load(),
		TieredSegments:      e.tieredSegments.Load(),
		ExpiredSegments:     e.expiredSegments.Load(),
	}
}

func writeProfileReport(path string, report any) error {
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(encoded, '\n'), 0o644)
}

func registerSoakCleanup(t *testing.T, path string, report *soakProfileReport) {
	// Cleanups run in reverse order. Write the verdict after all assertions,
	// including the goroutine check, even when an earlier cleanup fails.
	if path != "" {
		t.Cleanup(func() {
			report.Passed = !t.Failed()
			if err := writeProfileReport(path, report); err != nil {
				t.Errorf("write soak report %q: %v", path, err)
			}
		})
	}
	ignore := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignore) })
}

func TestMixedLoadSoakProfile(t *testing.T) {
	cfg, err := loadSoakConfig(testing.Short())
	if err != nil {
		t.Fatal(err)
	}
	var report soakProfileReport
	registerSoakCleanup(t, cfg.ReportPath, &report)

	// Keep retention active so old segments expire continuously on 1h runs while
	// rotating sentinels stay well within the retention window.
	retention := 30 * time.Second
	if cfg.Duration >= 5*time.Minute {
		retention = 2 * time.Minute
	}
	rotateEvery := retention / 4

	coldStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Rotation and the run deadline use monotonic timers. Advance data timestamps
	// and retention by the same elapsed time, even if the host sleeps.
	epoch := time.Now()
	now := func() time.Time { return epoch.Add(time.Since(epoch)) }
	e, err := Open(t.TempDir(), Options{
		Now:                         now,
		DisableBackgroundCompaction: true,
		SyncMode:                    wal.SyncBatch,
		SyncInterval:                10 * time.Millisecond,
		WALSegmentSize:              32 << 10,
		FlushBytes:                  16 << 10,
		FlushInterval:               25 * time.Millisecond,
		CompactionMinSegments:       2,
		CompactionMaxBatch:          4,
		CompactionMaxLevel:          2,
		MaintenanceInterval:         25 * time.Millisecond,
		ColdTierAfter:               150 * time.Millisecond,
		RetentionDuration:           retention,
		ObjStore:                    coldStore,
		PublishCatalog:              true,
		CatalogRetainVersions:       4,
		CatalogTTL:                  time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = e.Close()
		}
	}()

	// Start maintenance only after the explicit retention check. Otherwise a
	// background pass can tier or expire the seed between Flush and the check.
	expiredTS := now().Add(-2 * retention)
	if err := e.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, expiredTS, "legacy")}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	if removed, err := e.EnforceRetention(now()); err != nil || removed != 1 {
		t.Fatalf("seed EnforceRetention: removed=%d err=%v, want 1", removed, err)
	}

	e.wg.Add(1)
	go e.maintenanceLoop()

	var activeSentinel atomic.Pointer[soakSentinel]
	var sentinelGen atomic.Int64
	initialSentinel, err := writeSoakSentinel(t.Context(), e, sentinelGen.Add(1))
	if err != nil {
		t.Fatal(err)
	}
	activeSentinel.Store(initialSentinel)
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}

	lat := map[string]*latencyRecorder{
		"write_spans":     {},
		"write_logs":      {},
		"write_metrics":   {},
		"read_trace":      {},
		"read_span_query": {},
		"read_logs":       {},
		"read_metrics":    {},
	}

	start := time.Now()
	report = soakProfileReport{
		Go:               runtime.Version(),
		OS:               runtime.GOOS,
		Arch:             runtime.GOARCH,
		StartedUTC:       start.UTC(),
		TargetDurationNS: cfg.Duration.Nanoseconds(),
		Latencies:        make(map[string]latencySummary, len(lat)),
		Caveat:           "These are proposed gates. In-process soak validates storage concurrency, memory, queue depth, reader cleanup and latency; latency percentiles cover up to the last 8,192 samples per op while count and max cover the full run.",
	}

	var wg sync.WaitGroup
	var loadMu sync.Mutex
	var writeErrs, readErrs int
	ctx, cancel := context.WithTimeout(t.Context(), cfg.Duration)
	defer cancel()

	recordError := func(counter *int, op string, err error) {
		if ctx.Err() != nil && !isLoadErr(err) {
			return
		}
		msg := fmt.Sprintf("%s at %s: %v", op, time.Since(start), err)
		t.Log(msg)
		loadMu.Lock()
		defer loadMu.Unlock()
		*counter++
		report.LoadErrors = append(report.LoadErrors, msg)
	}

	defer func() {
		if cfg.ReportPath != "" {
			end := time.Now()
			report.ActualDurationNS = end.Sub(start).Nanoseconds()
			report.WallDurationNS = end.UTC().Sub(report.StartedUTC).Nanoseconds()
			report.SentinelRotates = sentinelGen.Load()
			for name, rec := range lat {
				report.Latencies[name] = rec.Summary()
			}
		}
	}()

	// Rotate sentinels well inside the retention window so 1h runs exercise
	// continuous retention expiration without expiring the active reader target.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(rotateEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s, err := writeSoakSentinel(ctx, e, sentinelGen.Add(1))
				if err != nil {
					recordError(&writeErrs, "rotate_sentinel", err)
					return
				}
				activeSentinel.Store(s)
			}
		}
	}()

	// Periodic resource, queue-depth, and reader-ref sampler.
	wg.Add(1)
	go func() {
		defer wg.Done()
		record := func() {
			s := captureSoakSample(e, time.Since(start))
			report.Samples = append(report.Samples, s)
		}
		record()
		ticker := time.NewTicker(cfg.SampleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				record()
				return
			case <-ticker.C:
				record()
			}
		}
	}()

	// Concurrent 3-signal writers.
	const writers = 3
	for w := range writers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			services := []string{"gateway", "checkout", "payments", "inventory"}
			for seq := 1; ctx.Err() == nil; seq++ {
				ts := now().UnixNano()
				tid := model.TraceID{0: byte(worker + 1), 1: byte(seq >> 16), 2: byte(seq >> 8), 3: byte(seq), 15: 0x22}
				spans := make([]model.Span, 8)
				for i := range spans {
					status := model.StatusOk
					if (seq+i)%10 == 0 {
						status = model.StatusError
					}
					spans[i] = model.Span{
						TraceID:     tid,
						SpanID:      model.SpanID{0: byte(worker + 1), 7: byte(i + 1)},
						ServiceName: services[(seq+i)%len(services)],
						Name:        fmt.Sprintf("op-%d", (seq+i)%8),
						StartTime:   ts - int64((8-i)*100_000),
						EndTime:     ts - int64((7-i)*100_000),
						Kind:        model.SpanKindServer,
						Status:      status,
					}
				}
				t0 := time.Now()
				if err := e.WriteSpans(ctx, spans); err != nil {
					recordError(&writeErrs, "write_spans", err)
					return
				}
				lat["write_spans"].Record(time.Since(t0))

				t1 := time.Now()
				if err := e.WriteLogs(ctx, []model.LogRecord{{
					Timestamp:    ts,
					ObservedTime: ts,
					TraceID:      tid,
					SpanID:       spans[0].SpanID,
					Severity:     model.SeverityInfo,
					ServiceName:  spans[0].ServiceName,
					Body:         "soak log batch",
				}}); err != nil {
					recordError(&writeErrs, "write_logs", err)
					return
				}
				lat["write_logs"].Record(time.Since(t1))

				t2 := time.Now()
				if err := e.WriteMetrics(ctx, []model.MetricPoint{{
					Name:        "checkout.latency_ms",
					ServiceName: spans[0].ServiceName,
					Timestamp:   ts,
					Value:       float64(seq%100) + 0.5,
					Type:        model.MetricGauge,
				}}); err != nil {
					recordError(&writeErrs, "write_metrics", err)
					return
				}
				lat["write_metrics"].Record(time.Since(t2))
				time.Sleep(time.Millisecond)
			}
		}(w)
	}

	// Concurrent multi-signal readers checking the active rotating sentinel.
	const readers = 3
	for r := range readers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			errExpr := index.Eq("status", "error")
			for ctx.Err() == nil {
				sent := activeSentinel.Load()
				switch id % 3 {
				case 0:
					t0 := time.Now()
					got, err := e.FindTraceContext(ctx, sent.TraceID)
					lat["read_trace"].Record(time.Since(t0))
					if err != nil {
						recordError(&readErrs, "read_trace", err)
						return
					}
					if len(got) != 1 {
						recordError(&readErrs, "read_trace", fmt.Errorf("sentinel %s: got %d spans, want 1", sent.MetricName, len(got)))
						return
					}
				case 1:
					t0 := time.Now()
					_, err := e.CountSpansContext(ctx, 0, 0, &errExpr)
					lat["read_span_query"].Record(time.Since(t0))
					if err != nil {
						recordError(&readErrs, "read_span_query", err)
						return
					}
					t1 := time.Now()
					logs, err := e.FindTraceLogsContext(ctx, sent.TraceID)
					lat["read_logs"].Record(time.Since(t1))
					if err != nil {
						recordError(&readErrs, "read_logs", err)
						return
					}
					if len(logs) != 1 {
						recordError(&readErrs, "read_logs", fmt.Errorf("sentinel %s: got %d logs, want 1", sent.MetricName, len(logs)))
						return
					}
				case 2:
					t0 := time.Now()
					var foundSentinel bool
					err := e.ScanMetrics(func(m model.MetricPoint) bool {
						if m.Name == sent.MetricName && m.Value == sent.Value {
							foundSentinel = true
							return false
						}
						return true
					})
					lat["read_metrics"].Record(time.Since(t0))
					if err != nil {
						recordError(&readErrs, "read_metrics", err)
						return
					}
					if !foundSentinel {
						recordError(&readErrs, "read_metrics", fmt.Errorf("missing %s=%g", sent.MetricName, sent.Value))
						return
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(r)
	}

	wg.Wait()
	actualDuration := time.Since(start)

	if writeErrs != 0 || readErrs != 0 {
		t.Errorf("soak load errors: write=%d read=%d", writeErrs, readErrs)
	}
	st := e.Stats()
	if st.WALErrors != 0 || st.FlushErrors != 0 || st.CompactionErrors != 0 || st.TierErrors != 0 || st.RetentionErrors != 0 {
		t.Errorf("engine error stats under soak: %+v", st)
	}
	if st.Compactions == 0 || st.TieredSegments == 0 {
		t.Errorf("expected compactions and cold tiering during soak, got %+v", st)
	}
	if st.ExpiredSegments == 0 {
		t.Errorf("expected retention expiration during soak, got %+v", st)
	}

	// Capture segment reader pointers before Close so we can verify zero leaked refs after Close.
	e.mu.RLock()
	localSegs := append([]*SegmentReader(nil), e.segments...)
	coldSegs := append([]*ColdSegmentReader(nil), e.coldSegments...)
	e.mu.RUnlock()

	if err := e.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	closed = true

	var postCloseRefs int64
	for _, sr := range localSegs {
		postCloseRefs += int64(sr.refs.Load())
	}
	for _, cr := range coldSegs {
		postCloseRefs += int64(cr.refs.Load())
	}
	if postCloseRefs != 0 {
		t.Errorf("post-close leaked segment refs = %d, want 0", postCloseRefs)
	}

	runtime.GC()
	var finalMS runtime.MemStats
	runtime.ReadMemStats(&finalMS)

	report.FinalHeapAllocB = finalMS.HeapAlloc
	report.PostCloseRefs = postCloseRefs
	report.Compactions = st.Compactions
	report.TieredSegments = st.TieredSegments
	report.ExpiredSegments = st.ExpiredSegments
	for _, s := range report.Samples {
		if s.HeapAllocBytes > report.MaxHeapAllocB {
			report.MaxHeapAllocB = s.HeapAllocBytes
		}
		if s.NumGoroutine > report.MaxGoroutines {
			report.MaxGoroutines = s.NumGoroutine
		}
		if s.ColdDeleteQueueLen > report.MaxColdDelQueue {
			report.MaxColdDelQueue = s.ColdDeleteQueueLen
		}
		if s.ActiveMemtableB > report.MaxMemtableB {
			report.MaxMemtableB = s.ActiveMemtableB
		}
	}

	t.Logf("soak duration=%s samples=%d compactions=%d tiered=%d expired=%d max_heap=%dB final_heap=%dB max_goroutines=%d",
		actualDuration, len(report.Samples), st.Compactions, st.TieredSegments, st.ExpiredSegments,
		report.MaxHeapAllocB, report.FinalHeapAllocB, report.MaxGoroutines)
}

func TestSoakLatencySummaryAndConfig(t *testing.T) {
	t.Setenv(soakDurationEnv, "")
	t.Setenv(soakSampleIntervalEnv, "")
	t.Setenv(soakReportEnv, "")

	shortCfg, err := loadSoakConfig(true)
	if err != nil || shortCfg.Duration != time.Second {
		t.Fatalf("short soak config = %+v err=%v", shortCfg, err)
	}
	t.Setenv(soakDurationEnv, "1h")
	hourCfg, err := loadSoakConfig(false)
	if err != nil || hourCfg.Duration != time.Hour || hourCfg.SampleInterval != 10*time.Second {
		t.Fatalf("1h soak config = %+v err=%v", hourCfg, err)
	}
	t.Setenv(soakDurationEnv, "-5s")
	if _, err := loadSoakConfig(false); err == nil {
		t.Error("expected error for negative soak duration")
	}

	var rec latencyRecorder
	for i := 1; i <= 100; i++ {
		rec.Record(time.Duration(i) * time.Millisecond)
	}
	sum := rec.Summary()
	if sum.Count != 100 || sum.MaxNS != int64(100*time.Millisecond) || sum.P50NS < int64(49*time.Millisecond) || sum.P95NS < int64(94*time.Millisecond) || sum.P99NS < int64(98*time.Millisecond) {
		t.Fatalf("unexpected latency summary: %+v", sum)
	}
}

func TestSoakLatencyFirstWrap(t *testing.T) {
	var rec latencyRecorder
	for i := 1; i <= maxLatencySamples+1; i++ {
		rec.Record(time.Duration(i))
	}
	if len(rec.samples) != maxLatencySamples || rec.samples[0] != maxLatencySamples+1 || rec.samples[1] != 2 {
		t.Fatalf("after first wrap: len=%d first two=%v", len(rec.samples), rec.samples[:2])
	}
}

func TestSoakSentinelUsesRetentionClock(t *testing.T) {
	// Separate the retention clock from wall time by more than a retention
	// window. Mixing the clocks expires all three signals before rotation.
	now := time.Now().Add(time.Hour)
	const retention = 2 * time.Minute
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e, err := Open(t.TempDir(), Options{
		Now:                         func() time.Time { return now },
		RetentionDuration:           retention,
		ColdTierAfter:               time.Second,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	sent, err := writeSoakSentinel(t.Context(), e, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	beforeRotation := now.Add(retention / 4)
	if n, err := e.TierColdSegments(t.Context(), beforeRotation); err != nil || n != 1 {
		t.Fatalf("tiered=%d err=%v", n, err)
	}
	if n, err := e.EnforceRetention(beforeRotation); err != nil || n != 0 {
		t.Errorf("expired before rotation=%d err=%v", n, err)
	}
	if got, err := e.FindTraceContext(t.Context(), sent.TraceID); err != nil || len(got) != 1 {
		t.Errorf("sentinel spans=%d err=%v", len(got), err)
	}
	if got, err := e.FindTraceLogsContext(t.Context(), sent.TraceID); err != nil || len(got) != 1 {
		t.Errorf("sentinel logs=%d err=%v", len(got), err)
	}
	found := false
	if err := e.ScanMetrics(func(m model.MetricPoint) bool {
		found = m.Name == sent.MetricName && m.Value == sent.Value
		return !found
	}); err != nil || !found {
		t.Errorf("sentinel metric found=%t err=%v", found, err)
	}
	if n, err := e.EnforceRetention(now.Add(2 * retention)); err != nil || n != 1 {
		t.Errorf("expired after retention=%d err=%v", n, err)
	}
}

func TestSoakReadErrorsReleaseViews(t *testing.T) {
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e, err := Open(t.TempDir(), Options{
		ColdTierAfter:               time.Minute,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ctx := t.Context()
	sent, err := writeSoakSentinel(ctx, e, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, err := e.TierColdSegments(ctx, time.Now().Add(time.Hour)); err != nil || n != 1 {
		t.Fatalf("tiered=%d err=%v", n, err)
	}
	if _, err := writeSoakSentinel(ctx, e, 2); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	cold, local := e.coldSegments[0], e.segments[0]
	if err := store.Delete(ctx, cold.manifestSeg.ObjectKey); err != nil {
		t.Fatal(err)
	}
	check := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, objstore.ErrNotFound) {
			t.Errorf("%s: got %v, want missing cold object", op, err)
		}
		if local.refs.Load() != 1 || cold.refs.Load() != 1 {
			t.Errorf("%s: local refs=%d cold refs=%d, want one manager each", op, local.refs.Load(), cold.refs.Load())
		}
	}
	_, err = e.FindTraceContext(ctx, sent.TraceID)
	check("trace", err)
	expr := index.Eq("status", "error")
	_, err = e.CountSpansContext(ctx, 0, 0, &expr)
	check("count", err)
	_, err = e.FindTraceLogsContext(ctx, sent.TraceID)
	check("logs", err)
	check("metrics", e.ScanMetrics(func(model.MetricPoint) bool { return true }))
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if local.refs.Load() != 0 || cold.refs.Load() != 0 {
		t.Fatalf("refs after close: local=%d cold=%d", local.refs.Load(), cold.refs.Load())
	}
}

func TestSoakReportIncludesCleanupFailure(t *testing.T) {
	const helper = "SABI_TEST_SOAK_CLEANUP_REPORT"
	if path := os.Getenv(helper); path != "" {
		// Keep a goroutine alive through VerifyNone, then release it before exit.
		stop := make(chan struct{})
		var wg sync.WaitGroup
		t.Cleanup(func() {
			close(stop)
			wg.Wait()
		})
		registerSoakCleanup(t, path, &soakProfileReport{})
		wg.Go(func() { <-stop })
		return
	}
	path := filepath.Join(t.TempDir(), "report.json")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSoakReportIncludesCleanupFailure$")
	cmd.Env = append(os.Environ(), helper+"="+path)
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "found unexpected goroutines") {
		t.Fatalf("expected cleanup failure, got %v: %s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	report := soakProfileReport{Passed: true}
	if err := json.Unmarshal(data, &report); err != nil || report.Passed {
		t.Fatalf("expected failed soak report: %s, err=%v", data, err)
	}
}

func TestWriteProfileReport(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "profile.json")
	if err := writeProfileReport(path, soakProfileReport{Passed: true}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !json.Valid(data) {
		t.Fatalf("read profile: data=%s err=%v", data, err)
	}
	for _, invalid := range []string{dir, filepath.Join(path, "child.json")} {
		if err := writeProfileReport(invalid, recoveryProfileReport{}); err == nil {
			t.Errorf("writeProfileReport(%q) succeeded", invalid)
		}
	}
}
