package storage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

const (
	recoveryProfileEnv    = "SABI_RECOVERY_PROFILE"
	recoveryKillsEnv      = "SABI_RECOVERY_KILLS"
	recoveryBatchKillsEnv = "SABI_RECOVERY_BATCH_KILLS"
	recoverySeedEnv       = "SABI_RECOVERY_SEED"
	recoveryReportEnv     = "SABI_RECOVERY_REPORT"

	recoveryHelperEnv      = "SABI_RECOVERY_HELPER"
	recoveryDirEnv         = "SABI_RECOVERY_DIR"
	recoveryColdDirEnv     = "SABI_RECOVERY_COLD_DIR"
	recoveryPhaseEnv       = "SABI_RECOVERY_PHASE"
	recoverySyncEnv        = "SABI_RECOVERY_SYNC"
	recoveryBaseNSEnv      = "SABI_RECOVERY_BASE_NS"
	recoverySyncIntervalMS = 25
)

type recoveryPhase string

const (
	recoveryPhaseWrite      recoveryPhase = "write"
	recoveryPhaseFlush      recoveryPhase = "flush"
	recoveryPhaseCompaction recoveryPhase = "compaction"
	recoveryPhaseTiering    recoveryPhase = "tiering"
)

var allRecoveryPhases = []recoveryPhase{
	recoveryPhaseWrite,
	recoveryPhaseFlush,
	recoveryPhaseCompaction,
	recoveryPhaseTiering,
}

type recoveryProfileConfig struct {
	Profile    string
	Kills      int
	BatchKills int
	Seed       uint64
	ReportPath string
}

func loadRecoveryProfileConfig(short bool) (recoveryProfileConfig, error) {
	cfg := recoveryProfileConfig{
		Profile:    "default",
		Kills:      8,
		BatchKills: 4,
		Seed:       20261225,
		ReportPath: strings.TrimSpace(os.Getenv(recoveryReportEnv)),
	}
	if short {
		cfg.Profile = "short"
		cfg.Kills = 4
		cfg.BatchKills = 2
	}
	if raw := strings.TrimSpace(os.Getenv(recoveryProfileEnv)); raw != "" {
		switch raw {
		case "short":
			cfg.Profile = "short"
			cfg.Kills = 4
			cfg.BatchKills = 2
		case "default":
			cfg.Profile = "default"
			cfg.Kills = 8
			cfg.BatchKills = 4
		case "full":
			cfg.Profile = "full"
			cfg.Kills = 200
			cfg.BatchKills = 20
		default:
			return cfg, fmt.Errorf("unknown %s=%q (want short, default or full)", recoveryProfileEnv, raw)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(recoveryKillsEnv)); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return cfg, fmt.Errorf("invalid %s=%q (want integer >= 1)", recoveryKillsEnv, raw)
		}
		cfg.Kills = n
	}
	if raw := strings.TrimSpace(os.Getenv(recoveryBatchKillsEnv)); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return cfg, fmt.Errorf("invalid %s=%q (want integer >= 0)", recoveryBatchKillsEnv, raw)
		}
		cfg.BatchKills = n
	}
	if raw := strings.TrimSpace(os.Getenv(recoverySeedEnv)); raw != "" {
		seed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return cfg, fmt.Errorf("invalid %s=%q: %w", recoverySeedEnv, raw, err)
		}
		cfg.Seed = seed
	}
	return cfg, nil
}

type signalCounts struct {
	Spans   int `json:"spans"`
	Logs    int `json:"logs"`
	Metrics int `json:"metrics"`
}

type phaseSummary struct {
	Kills         int `json:"kills"`
	ReopensOK     int `json:"reopens_ok"`
	AckedSeqs     int `json:"acked_seqs"`
	ObservedFlush int `json:"observed_flush_kills"`
	ObservedComp  int `json:"observed_compaction_kills"`
	ObservedTier  int `json:"observed_tiering_kills"`
}

type alwaysSyncSummary struct {
	Kills              int                      `json:"kills"`
	ReopensOK          int                      `json:"reopens_ok"`
	Phases             map[string]*phaseSummary `json:"phases"`
	TotalAcked         signalCounts             `json:"total_acked"`
	TotalVerified      signalCounts             `json:"total_verified"`
	LostRows           signalCounts             `json:"lost_rows"`
	DuplicateRows      signalCounts             `json:"duplicate_rows"`
	ColdPutTmpObserved int                      `json:"cold_put_tmp_observed"`
	CatalogChecksOK    int                      `json:"catalog_checks_ok"`
}

type batchSyncRun struct {
	Iteration       int          `json:"iteration"`
	Acked           signalCounts `json:"acked"`
	Recovered       signalCounts `json:"recovered"`
	Lost            signalCounts `json:"lost"`
	LossWindowNS    int64        `json:"loss_window_ns"`
	DuplicateRows   signalCounts `json:"duplicate_rows"`
	ReopenSucceeded bool         `json:"reopen_succeeded"`
}

type batchSyncSummary struct {
	Kills                 int            `json:"kills"`
	ReopensOK             int            `json:"reopens_ok"`
	SyncIntervalNS        int64          `json:"sync_interval_ns"`
	UnsyncedExposureNote  string         `json:"unsynced_exposure_note"`
	TotalAcked            signalCounts   `json:"total_acked"`
	TotalRecovered        signalCounts   `json:"total_recovered"`
	TotalLost             signalCounts   `json:"total_lost"`
	MaxLostRowsPerKill    signalCounts   `json:"max_lost_rows_per_kill"`
	MaxObservedLossWinNS  int64          `json:"max_observed_loss_window_ns"`
	DuplicateRows         signalCounts   `json:"duplicate_rows"`
	Runs                  []batchSyncRun `json:"runs"`
}

type recoveryProfileReport struct {
	Profile    string            `json:"profile"`
	Seed       uint64            `json:"seed"`
	Go         string            `json:"go"`
	OS         string            `json:"os"`
	Arch       string            `json:"arch"`
	StartedUTC time.Time         `json:"started_utc"`
	DurationNS int64             `json:"duration_ns"`
	Passed     bool              `json:"passed"`
	Caveat     string            `json:"caveat"`
	AlwaysSync alwaysSyncSummary `json:"always_sync"`
	BatchSync  batchSyncSummary  `json:"batch_sync"`
}

func phaseForIteration(iter int) recoveryPhase {
	return allRecoveryPhases[iter%len(allRecoveryPhases)]
}

func recoveryEngineOptions(phase recoveryPhase, syncMode wal.SyncMode, store objstore.Store) Options {
	opts := Options{
		SyncMode:       syncMode,
		WALSegmentSize: 2048,
	}
	if syncMode == wal.SyncBatch {
		opts.SyncInterval = recoverySyncIntervalMS * time.Millisecond
		// Larger WAL segment size avoids forcing segment-roll fsyncs on every few
		// rows during the batch-sync loss-window check.
		opts.WALSegmentSize = 64 << 10
	}
	switch phase {
	case recoveryPhaseWrite:
		opts.FlushBytes = 1 << 20
		opts.FlushInterval = time.Hour
		opts.DisableBackgroundCompaction = true
	case recoveryPhaseFlush:
		opts.FlushBytes = 1536
		opts.FlushInterval = 5 * time.Millisecond
		opts.DisableBackgroundCompaction = true
	case recoveryPhaseCompaction:
		opts.FlushBytes = 1536
		opts.FlushInterval = 5 * time.Millisecond
		opts.CompactionMinSegments = 2
		opts.MaintenanceInterval = 5 * time.Millisecond
	case recoveryPhaseTiering:
		opts.FlushBytes = 1536
		opts.FlushInterval = 5 * time.Millisecond
		opts.CompactionMinSegments = 2
		opts.MaintenanceInterval = 5 * time.Millisecond
		opts.ColdTierAfter = time.Millisecond
		opts.PublishCatalog = true
		opts.CatalogRetainVersions = 4
		opts.ObjStore = store
	}
	return opts
}

func TestRecoveryProfileHelper(t *testing.T) {
	if os.Getenv(recoveryHelperEnv) != "1" {
		return
	}
	dir := os.Getenv(recoveryDirEnv)
	phase := recoveryPhase(os.Getenv(recoveryPhaseEnv))
	syncStr := os.Getenv(recoverySyncEnv)
	if dir == "" || phase == "" {
		t.Fatal("missing recovery helper env")
	}

	syncMode := wal.SyncAlways
	if syncStr == "batch" {
		syncMode = wal.SyncBatch
	}

	var store objstore.Store
	if phase == recoveryPhaseTiering {
		coldDir := os.Getenv(recoveryColdDirEnv)
		if coldDir == "" {
			t.Fatal("missing cold dir for tiering phase")
		}
		var err error
		store, err = objstore.NewLocalStore(coldDir)
		if err != nil {
			t.Fatalf("NewLocalStore: %v", err)
		}
	}

	eng, err := Open(dir, recoveryEngineOptions(phase, syncMode, store))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	baseNS, err := strconv.ParseInt(os.Getenv(recoveryBaseNSEnv), 10, 64)
	if err != nil || baseNS <= 0 {
		t.Fatalf("invalid %s=%q: %v", recoveryBaseNSEnv, os.Getenv(recoveryBaseNSEnv), err)
	}
	base := time.Unix(0, baseNS)
	ctx := context.Background()
	for seq := 1; ; seq++ {
		ts := base.Add(time.Duration(seq) * time.Millisecond)
		span := makeTimedSpan(seq, ts, "checkout")
		logRec := makeTimedLog(seq, ts, "checkout")
		logRec.TraceID = span.TraceID
		logRec.SpanID = span.SpanID
		metric := makeTimedMetric(seq, ts, "checkout")

		// Emit per-signal ACK immediately after each individual Write succeeds so
		// even a partial final triple before SIGKILL is audited strictly.
		if err := eng.WriteSpans(ctx, []model.Span{span}); err != nil {
			t.Fatalf("WriteSpans seq %d: %v", seq, err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "ACK_S %d %d\n", seq, time.Now().UnixNano())

		if err := eng.WriteLogs(ctx, []model.LogRecord{logRec}); err != nil {
			t.Fatalf("WriteLogs seq %d: %v", seq, err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "ACK_L %d %d\n", seq, time.Now().UnixNano())

		if err := eng.WriteMetrics(ctx, []model.MetricPoint{metric}); err != nil {
			t.Fatalf("WriteMetrics seq %d: %v", seq, err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "ACK_M %d %d\n", seq, time.Now().UnixNano())

		st := eng.Stats()
		_, _ = fmt.Fprintf(os.Stdout, "STAT %d %d %d %d\n",
			seq, st.LocalSegments, st.Compactions, st.TieredSegments)
		if phase == recoveryPhaseCompaction || phase == recoveryPhaseTiering {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

type killOutcome struct {
	MaxAckedSpans   int
	MaxAckedLogs    int
	MaxAckedMetrics int
	SpanAckTimes    map[int]int64
	LogAckTimes     map[int]int64
	MetricAckTimes  map[int]int64
	LocalSegments   int
	Compactions     int
	TieredSegs      int
}

func runRecoveryKill(t *testing.T, iter int, phase recoveryPhase, syncStr, dir, coldDir string, base time.Time, target int, jitter time.Duration) killOutcome {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRecoveryProfileHelper$")
	env := append(os.Environ(),
		recoveryHelperEnv+"=1",
		recoveryDirEnv+"="+dir,
		recoveryPhaseEnv+"="+string(phase),
		recoverySyncEnv+"="+syncStr,
		recoveryBaseNSEnv+"="+strconv.FormatInt(base.UnixNano(), 10),
	)
	if coldDir != "" {
		env = append(env, recoveryColdDirEnv+"="+coldDir)
	}
	cmd.Env = env

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("iter %d (%s/%s) StdoutPipe: %v", iter, phase, syncStr, err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("iter %d (%s/%s) Start: %v", iter, phase, syncStr, err)
	}

	watchdog := time.AfterFunc(30*time.Second, func() {
		_ = cmd.Process.Kill()
	})
	defer watchdog.Stop()

	out := killOutcome{
		SpanAckTimes:   make(map[int]int64, target*2),
		LogAckTimes:    make(map[int]int64, target*2),
		MetricAckTimes: make(map[int]int64, target*2),
	}
	killed := false
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 3 {
			continue
		}
		switch fields[0] {
		case "ACK_S":
			seq, err1 := strconv.Atoi(fields[1])
			ns, err2 := strconv.ParseInt(fields[2], 10, 64)
			if err1 == nil && err2 == nil {
				out.MaxAckedSpans = seq
				out.SpanAckTimes[seq] = ns
			}
		case "ACK_L":
			seq, err1 := strconv.Atoi(fields[1])
			ns, err2 := strconv.ParseInt(fields[2], 10, 64)
			if err1 == nil && err2 == nil {
				out.MaxAckedLogs = seq
				out.LogAckTimes[seq] = ns
			}
		case "ACK_M":
			seq, err1 := strconv.Atoi(fields[1])
			ns, err2 := strconv.ParseInt(fields[2], 10, 64)
			if err1 == nil && err2 == nil {
				out.MaxAckedMetrics = seq
				out.MetricAckTimes[seq] = ns
			}
		case "STAT":
			if len(fields) < 5 {
				continue
			}
			seq, err1 := strconv.Atoi(fields[1])
			localSegs, err2 := strconv.Atoi(fields[2])
			compactions, err3 := strconv.Atoi(fields[3])
			tieredSegs, err4 := strconv.Atoi(fields[4])
			if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
				continue
			}
			out.LocalSegments = localSegs
			out.Compactions = compactions
			out.TieredSegs = tieredSegs

			if killed || seq < target {
				continue
			}
			phaseReady := false
			switch phase {
			case recoveryPhaseWrite:
				phaseReady = true
			case recoveryPhaseFlush:
				phaseReady = localSegs > 0 || seq >= target+80
			case recoveryPhaseCompaction:
				phaseReady = compactions > 0 || seq >= target+200
			case recoveryPhaseTiering:
				phaseReady = tieredSegs > 0 || seq >= target+250
			}
			if phaseReady {
				killed = true
				if jitter > 0 {
					time.Sleep(jitter)
				}
				if err := cmd.Process.Kill(); err != nil {
					t.Fatalf("iter %d (%s/%s) Kill: %v", iter, phase, syncStr, err)
				}
			}
		}
	}

	waitErr := cmd.Wait()
	if waitErr == nil {
		t.Fatalf("iter %d (%s/%s) helper exited cleanly instead of SIGKILL (stderr=%s)", iter, phase, syncStr, stderr.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("iter %d (%s/%s) unexpected wait error %v", iter, phase, syncStr, waitErr)
	}
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
		if !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
			t.Fatalf("iter %d (%s/%s) expected SIGKILL, got status=%v (stderr=%s)", iter, phase, syncStr, ws, stderr.String())
		}
	}
	minAcked := min(out.MaxAckedSpans, min(out.MaxAckedLogs, out.MaxAckedMetrics))
	if !killed || minAcked < target {
		t.Fatalf("iter %d (%s/%s) did not reach target before kill: killed=%v minAcked=%d target=%d stderr=%s",
			iter, phase, syncStr, killed, minAcked, target, stderr.String())
	}
	return out
}

type threeSignalAudit struct {
	SpanMax       int
	LogMax        int
	MetricMax     int
	SpanCount     int
	LogCount      int
	MetricCount   int
	SpanDupes     int
	LogDupes      int
	MetricDupes   int
	SpanMissing   int
	LogMissing    int
	MetricMissing int
}

func auditThreeSignals(t *testing.T, iter int, eng *Engine, base time.Time, acked signalCounts, requireExactAck bool) threeSignalAudit {
	t.Helper()
	var res threeSignalAudit

	seenSpans := make(map[int]int, acked.Spans+4)
	if err := eng.ScanSpans(func(s model.Span) bool {
		attr, ok := model.FindAttr(s.Attributes, "seq")
		if !ok {
			t.Errorf("iter %d span missing seq attribute", iter)
			return false
		}
		seq := int(attr.IntVal)
		ts := base.Add(time.Duration(seq) * time.Millisecond)
		want := makeTimedSpan(seq, ts, "checkout")
		if s.TraceID != want.TraceID || s.SpanID != want.SpanID || s.ParentSpanID != want.ParentSpanID ||
			s.ServiceName != want.ServiceName || s.Name != want.Name ||
			s.Kind != want.Kind || s.Status != want.Status || s.StatusMsg != want.StatusMsg ||
			s.StartTime != want.StartTime || s.EndTime != want.EndTime ||
			!reflect.DeepEqual(s.Attributes, want.Attributes) {
			t.Errorf("iter %d span seq %d payload mismatch: got=%+v want=%+v", iter, seq, s, want)
			return false
		}
		seenSpans[seq]++
		if seq > res.SpanMax {
			res.SpanMax = seq
		}
		return true
	}); err != nil {
		t.Fatalf("iter %d ScanSpans: %v", iter, err)
	}

	seenLogs := make(map[int]int, acked.Logs+4)
	if err := eng.ScanLogs(func(l model.LogRecord) bool {
		attr, ok := model.FindAttr(l.Attributes, "seq")
		if !ok {
			t.Errorf("iter %d log missing seq attribute", iter)
			return false
		}
		seq := int(attr.IntVal)
		ts := base.Add(time.Duration(seq) * time.Millisecond)
		wantSpan := makeTimedSpan(seq, ts, "checkout")
		want := makeTimedLog(seq, ts, "checkout")
		want.TraceID = wantSpan.TraceID
		want.SpanID = wantSpan.SpanID
		if l.TraceID != want.TraceID || l.SpanID != want.SpanID ||
			l.ServiceName != want.ServiceName || l.Body != want.Body ||
			l.Severity != want.Severity || l.SeverityText != want.SeverityText ||
			l.Timestamp != want.Timestamp || l.ObservedTime != want.ObservedTime ||
			!reflect.DeepEqual(l.Attributes, want.Attributes) {
			t.Errorf("iter %d log seq %d payload mismatch: got=%+v want=%+v", iter, seq, l, want)
			return false
		}
		seenLogs[seq]++
		if seq > res.LogMax {
			res.LogMax = seq
		}
		return true
	}); err != nil {
		t.Fatalf("iter %d ScanLogs: %v", iter, err)
	}

	seenMetrics := make(map[int]int, acked.Metrics+4)
	if err := eng.ScanMetrics(func(m model.MetricPoint) bool {
		attr, ok := model.FindAttr(m.Attributes, "seq")
		if !ok {
			t.Errorf("iter %d metric missing seq attribute", iter)
			return false
		}
		seq := int(attr.IntVal)
		ts := base.Add(time.Duration(seq) * time.Millisecond)
		want := makeTimedMetric(seq, ts, "checkout")
		if m.Name != want.Name || m.ServiceName != want.ServiceName ||
			m.Type != want.Type || m.Value != want.Value || m.Timestamp != want.Timestamp ||
			!reflect.DeepEqual(m.Attributes, want.Attributes) {
			t.Errorf("iter %d metric seq %d payload mismatch: got=%+v want=%+v", iter, seq, m, want)
			return false
		}
		seenMetrics[seq]++
		if seq > res.MetricMax {
			res.MetricMax = seq
		}
		return true
	}); err != nil {
		t.Fatalf("iter %d ScanMetrics: %v", iter, err)
	}

	checkMap := func(name string, seen map[int]int, maxSeq, maxAcked int, countOut, dupesOut, missingOut *int) {
		for seq, c := range seen {
			if seq < 1 {
				t.Fatalf("iter %d %s invalid seq %d", iter, name, seq)
			}
			if c > 1 {
				*dupesOut += c - 1
			}
		}
		*countOut = len(seen)
		// Every recovered sequence up to maxSeq must be contiguous (no holes).
		for seq := 1; seq <= maxSeq; seq++ {
			if seen[seq] != 1 {
				t.Fatalf("iter %d %s hole/duplicate at seq %d (maxSeq=%d): count=%d", iter, name, seq, maxSeq, seen[seq])
			}
		}
		// Because stdout is drained until EOF after SIGKILL and each Write* emits
		// its ACK immediately on return, at most one unacknowledged in-flight write
		// per signal can land in the WAL before its ACK line reaches stdout.
		if maxSeq > maxAcked+1 {
			t.Fatalf("iter %d %s unexpected extra sequence: maxSeq=%d > maxAcked+1 (%d)", iter, name, maxSeq, maxAcked+1)
		}
		if maxSeq < maxAcked {
			*missingOut = maxAcked - maxSeq
		}
		if requireExactAck {
			if maxSeq < maxAcked {
				t.Fatalf("iter %d %s lost acknowledged rows under always-sync: maxSeq=%d < maxAcked=%d", iter, name, maxSeq, maxAcked)
			}
			if *dupesOut != 0 {
				t.Fatalf("iter %d %s had %d duplicate rows", iter, name, *dupesOut)
			}
		}
	}

	checkMap("spans", seenSpans, res.SpanMax, acked.Spans, &res.SpanCount, &res.SpanDupes, &res.SpanMissing)
	checkMap("logs", seenLogs, res.LogMax, acked.Logs, &res.LogCount, &res.LogDupes, &res.LogMissing)
	checkMap("metrics", seenMetrics, res.MetricMax, acked.Metrics, &res.MetricCount, &res.MetricDupes, &res.MetricMissing)
	return res
}

func countColdPutTmpFiles(t *testing.T, coldDir string, store objstore.Store) int {
	t.Helper()
	// Count any mid-Put .put-*.tmp files left by SIGKILL, and assert that
	// objstore.List never exposes any .tmp file to archive readers.
	tmpCount := 0
	if err := filepath.WalkDir(coldDir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), ".put-") && strings.HasSuffix(d.Name(), ".tmp") {
			tmpCount++
		}
		return nil
	}); err != nil {
		t.Fatalf("walk cold dir %s: %v", coldDir, err)
	}
	objs, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatalf("cold store List: %v", err)
	}
	for _, obj := range objs {
		if strings.HasSuffix(obj.Key, ".tmp") || strings.Contains(obj.Key, "/.put-") {
			t.Fatalf("cold store List exposed temp artifact %q", obj.Key)
		}
	}
	return tmpCount
}

func verifyRecoveredArchiveCatalog(t *testing.T, iter int, eng *Engine, store objstore.Store) {
	t.Helper()
	storeID := eng.StoreID()
	curKey := ArchiveCatalogCurrentKey(storeID)
	// If a catalog pointer already exists on disk from before SIGKILL, it must
	// open cleanly and contain zero temp/corrupt entries.
	if _, err := store.Stat(t.Context(), curKey); err == nil {
		arch, err := OpenArchive(t.Context(), store, ArchiveOptions{StoreID: storeID})
		if err != nil {
			t.Fatalf("iter %d OpenArchive on pre-crash catalog failed: %v", iter, err)
		}
		if err := arch.Close(); err != nil {
			t.Fatalf("iter %d pre-crash archive Close: %v", iter, err)
		}
	} else if !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("iter %d stat catalog pointer: %v", iter, err)
	}

	// Post-crash catalog publication must succeed and be readable by OpenArchive.
	if eng.Stats().ColdSegments > 0 {
		cat, err := eng.PublishArchiveCatalog(t.Context())
		if err != nil {
			t.Fatalf("iter %d post-crash PublishArchiveCatalog: %v", iter, err)
		}
		if len(cat.Segments) != eng.Stats().ColdSegments {
			t.Fatalf("iter %d catalog segments=%d, want %d", iter, len(cat.Segments), eng.Stats().ColdSegments)
		}
		arch, err := OpenArchive(t.Context(), store, ArchiveOptions{StoreID: storeID})
		if err != nil {
			t.Fatalf("iter %d OpenArchive after post-crash publish: %v", iter, err)
		}
		if arch.Stats().ColdSegments != len(cat.Segments) {
			_ = arch.Close()
			t.Fatalf("iter %d reopened archive ColdSegments=%d, want %d", iter, arch.Stats().ColdSegments, len(cat.Segments))
		}
		if err := arch.Close(); err != nil {
			t.Fatalf("iter %d archive Close: %v", iter, err)
		}
	}
}

func computeBatchLossWindowNS(ackTimes map[int]int64, maxAcked, recoveredMax int) int64 {
	if recoveredMax >= maxAcked {
		return 0
	}
	ackedAt, okEnd := ackTimes[maxAcked]
	if !okEnd {
		return 0
	}
	if recoveredMax <= 0 {
		firstAt, okStart := ackTimes[1]
		if !okStart || ackedAt < firstAt {
			return 0
		}
		return ackedAt - firstAt
	}
	recAt, okRec := ackTimes[recoveredMax]
	if !okRec || ackedAt < recAt {
		return 0
	}
	return ackedAt - recAt
}

func TestRecoveryProfile(t *testing.T) {
	cfg, err := loadRecoveryProfileConfig(testing.Short())
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	report := recoveryProfileReport{
		Profile:    cfg.Profile,
		Seed:       cfg.Seed,
		Go:         runtime.Version(),
		OS:         runtime.GOOS,
		Arch:       runtime.GOARCH,
		StartedUTC: start.UTC(),
		Caveat:     "These are proposed gates. A killed process (SIGKILL) does not simulate a kernel panic or storage power failure.",
		AlwaysSync: alwaysSyncSummary{
			Phases: make(map[string]*phaseSummary, len(allRecoveryPhases)),
		},
		BatchSync: batchSyncSummary{
			SyncIntervalNS:       int64(recoverySyncIntervalMS * time.Millisecond),
			UnsyncedExposureNote: "Under SIGKILL the OS page cache preserves write() buffers, so observed loss can be 0 even though power failure may lose up to sync_interval_ns of unsynced WAL writes.",
			Runs:                 make([]batchSyncRun, 0, cfg.BatchKills),
		},
	}
	for _, p := range allRecoveryPhases {
		report.AlwaysSync.Phases[string(p)] = &phaseSummary{}
	}

	// Write the report in a defer so failed runs still emit diagnostic artifacts.
	defer func() {
		report.DurationNS = time.Since(start).Nanoseconds()
		report.Passed = !t.Failed()
		if cfg.ReportPath != "" {
			if encoded, err := json.MarshalIndent(report, "", "  "); err == nil {
				_ = os.MkdirAll(filepath.Dir(cfg.ReportPath), 0o755)
				_ = os.WriteFile(cfg.ReportPath, append(encoded, '\n'), 0o644)
			}
		}
	}()

	// 1. Always-sync kill-and-reopen profile across all 4 phases and all 3 signals.
	for iter := 0; iter < cfg.Kills; iter++ {
		phase := phaseForIteration(iter)
		dir := t.TempDir()
		coldDir := ""
		if phase == recoveryPhaseTiering {
			coldDir = t.TempDir()
		}
		target := 12 + rng.IntN(28)
		jitter := time.Duration(rng.Int64N(int64(2 * time.Millisecond)))
		if phase == recoveryPhaseCompaction || phase == recoveryPhaseTiering {
			target = 25 + rng.IntN(30)
			jitter = time.Duration(rng.Int64N(int64(6 * time.Millisecond)))
		}

		base := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
		outcome := runRecoveryKill(t, iter, phase, "always", dir, coldDir, base, target, jitter)

		var store objstore.Store
		if coldDir != "" {
			store, err = objstore.NewLocalStore(coldDir)
			if err != nil {
				t.Fatalf("iter %d NewLocalStore: %v", iter, err)
			}
			report.AlwaysSync.ColdPutTmpObserved += countColdPutTmpFiles(t, coldDir, store)
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			WALSegmentSize:              2048,
			FlushBytes:                  2048,
			FlushInterval:               time.Hour,
			CompactionMinSegments:       2,
			DisableBackgroundCompaction: true,
			PublishCatalog:              coldDir != "",
			CatalogRetainVersions:       4,
			ObjStore:                    store,
		})
		if err != nil {
			t.Fatalf("iter %d (%s) reopen after SIGKILL failed: %v", iter, phase, err)
		}

		verifyNoCrashTmpFiles(t, iter, dir)
		acked := signalCounts{
			Spans:   outcome.MaxAckedSpans,
			Logs:    outcome.MaxAckedLogs,
			Metrics: outcome.MaxAckedMetrics,
		}
		audit := auditThreeSignals(t, iter, eng, base, acked, true)

		if store != nil {
			verifyRecoveredArchiveCatalog(t, iter, eng, store)
			report.AlwaysSync.CatalogChecksOK++
		}

		// Verify post-crash writes across all three signals + flush + close.
		postSeq := max(audit.SpanMax, max(audit.LogMax, audit.MetricMax)) + 1
		ts := time.Now()
		postSpan := makeTimedSpan(postSeq, ts, "checkout")
		postLog := makeTimedLog(postSeq, ts, "checkout")
		postLog.TraceID = postSpan.TraceID
		postLog.SpanID = postSpan.SpanID
		postMetric := makeTimedMetric(postSeq, ts, "checkout")
		ctx := t.Context()
		if err := eng.WriteSpans(ctx, []model.Span{postSpan}); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash WriteSpans: %v", iter, err)
		}
		if err := eng.WriteLogs(ctx, []model.LogRecord{postLog}); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash WriteLogs: %v", iter, err)
		}
		if err := eng.WriteMetrics(ctx, []model.MetricPoint{postMetric}); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash WriteMetrics: %v", iter, err)
		}
		if err := eng.Flush(); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash Flush: %v", iter, err)
		}
		if err := eng.Close(); err != nil {
			t.Fatalf("iter %d Close: %v", iter, err)
		}

		ps := report.AlwaysSync.Phases[string(phase)]
		ps.Kills++
		ps.ReopensOK++
		ps.AckedSeqs += min(acked.Spans, min(acked.Logs, acked.Metrics))
		if outcome.LocalSegments > 0 {
			ps.ObservedFlush++
		}
		if outcome.Compactions > 0 {
			ps.ObservedComp++
		}
		if outcome.TieredSegs > 0 {
			ps.ObservedTier++
		}
		report.AlwaysSync.Kills++
		report.AlwaysSync.ReopensOK++
		report.AlwaysSync.TotalAcked.Spans += acked.Spans
		report.AlwaysSync.TotalAcked.Logs += acked.Logs
		report.AlwaysSync.TotalAcked.Metrics += acked.Metrics
		report.AlwaysSync.TotalVerified.Spans += audit.SpanCount
		report.AlwaysSync.TotalVerified.Logs += audit.LogCount
		report.AlwaysSync.TotalVerified.Metrics += audit.MetricCount
		report.AlwaysSync.LostRows.Spans += audit.SpanMissing
		report.AlwaysSync.LostRows.Logs += audit.LogMissing
		report.AlwaysSync.LostRows.Metrics += audit.MetricMissing
		report.AlwaysSync.DuplicateRows.Spans += audit.SpanDupes
		report.AlwaysSync.DuplicateRows.Logs += audit.LogDupes
		report.AlwaysSync.DuplicateRows.Metrics += audit.MetricDupes
	}

	if ps := report.AlwaysSync.Phases[string(recoveryPhaseFlush)]; ps.Kills > 0 && ps.ObservedFlush == 0 {
		t.Fatalf("flush phase ran %d kills without observing any flushed segment", ps.Kills)
	}
	if ps := report.AlwaysSync.Phases[string(recoveryPhaseCompaction)]; ps.Kills > 0 && ps.ObservedComp == 0 {
		t.Fatalf("compaction phase ran %d kills without observing any compaction", ps.Kills)
	}
	if ps := report.AlwaysSync.Phases[string(recoveryPhaseTiering)]; ps.Kills > 0 && ps.ObservedTier == 0 {
		t.Fatalf("tiering phase ran %d kills without observing any tiered segment", ps.Kills)
	}

	// 2. Separate batch-sync loss window measurement across all 3 signals.
	for iter := 0; iter < cfg.BatchKills; iter++ {
		dir := t.TempDir()
		target := 20 + rng.IntN(40)
		jitter := time.Duration(rng.Int64N(int64(5 * time.Millisecond)))
		base := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
		outcome := runRecoveryKill(t, iter, recoveryPhaseWrite, "batch", dir, "", base, target, jitter)

		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncBatch,
			SyncInterval:                recoverySyncIntervalMS * time.Millisecond,
			WALSegmentSize:              64 << 10,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatalf("batch iter %d reopen after SIGKILL failed: %v", iter, err)
		}
		verifyNoCrashTmpFiles(t, iter, dir)
		acked := signalCounts{
			Spans:   outcome.MaxAckedSpans,
			Logs:    outcome.MaxAckedLogs,
			Metrics: outcome.MaxAckedMetrics,
		}
		audit := auditThreeSignals(t, iter, eng, base, acked, false)
		if audit.SpanDupes != 0 || audit.LogDupes != 0 || audit.MetricDupes != 0 {
			_ = eng.Close()
			t.Fatalf("batch iter %d had duplicate rows: spans=%d logs=%d metrics=%d",
				iter, audit.SpanDupes, audit.LogDupes, audit.MetricDupes)
		}
		if err := eng.Close(); err != nil {
			t.Fatalf("batch iter %d Close: %v", iter, err)
		}

		lossWin := max(
			computeBatchLossWindowNS(outcome.SpanAckTimes, acked.Spans, audit.SpanMax),
			max(
				computeBatchLossWindowNS(outcome.LogAckTimes, acked.Logs, audit.LogMax),
				computeBatchLossWindowNS(outcome.MetricAckTimes, acked.Metrics, audit.MetricMax),
			),
		)
		run := batchSyncRun{
			Iteration:       iter,
			Acked:           acked,
			Recovered:       signalCounts{Spans: audit.SpanCount, Logs: audit.LogCount, Metrics: audit.MetricCount},
			Lost:            signalCounts{Spans: audit.SpanMissing, Logs: audit.LogMissing, Metrics: audit.MetricMissing},
			LossWindowNS:    lossWin,
			DuplicateRows:   signalCounts{Spans: audit.SpanDupes, Logs: audit.LogDupes, Metrics: audit.MetricDupes},
			ReopenSucceeded: true,
		}
		report.BatchSync.Runs = append(report.BatchSync.Runs, run)
		report.BatchSync.Kills++
		report.BatchSync.ReopensOK++
		report.BatchSync.TotalAcked.Spans += acked.Spans
		report.BatchSync.TotalAcked.Logs += acked.Logs
		report.BatchSync.TotalAcked.Metrics += acked.Metrics
		report.BatchSync.TotalRecovered.Spans += audit.SpanCount
		report.BatchSync.TotalRecovered.Logs += audit.LogCount
		report.BatchSync.TotalRecovered.Metrics += audit.MetricCount
		report.BatchSync.TotalLost.Spans += audit.SpanMissing
		report.BatchSync.TotalLost.Logs += audit.LogMissing
		report.BatchSync.TotalLost.Metrics += audit.MetricMissing
		if audit.SpanMissing > report.BatchSync.MaxLostRowsPerKill.Spans {
			report.BatchSync.MaxLostRowsPerKill.Spans = audit.SpanMissing
		}
		if audit.LogMissing > report.BatchSync.MaxLostRowsPerKill.Logs {
			report.BatchSync.MaxLostRowsPerKill.Logs = audit.LogMissing
		}
		if audit.MetricMissing > report.BatchSync.MaxLostRowsPerKill.Metrics {
			report.BatchSync.MaxLostRowsPerKill.Metrics = audit.MetricMissing
		}
		if lossWin > report.BatchSync.MaxObservedLossWinNS {
			report.BatchSync.MaxObservedLossWinNS = lossWin
		}
	}

	t.Logf("recovery profile=%s always_kills=%d/%d catalog_checks=%d cold_put_tmp=%d batch_kills=%d/%d max_observed_batch_loss_window=%s duration=%s",
		report.Profile, report.AlwaysSync.ReopensOK, report.AlwaysSync.Kills,
		report.AlwaysSync.CatalogChecksOK, report.AlwaysSync.ColdPutTmpObserved,
		report.BatchSync.ReopensOK, report.BatchSync.Kills,
		time.Duration(report.BatchSync.MaxObservedLossWinNS), time.Since(start))
}

func TestRecoveryProfileConfigAndHelpers(t *testing.T) {
	t.Setenv(recoveryProfileEnv, "")
	t.Setenv(recoveryKillsEnv, "")
	t.Setenv(recoveryBatchKillsEnv, "")
	t.Setenv(recoverySeedEnv, "")
	t.Setenv(recoveryReportEnv, "")

	shortCfg, err := loadRecoveryProfileConfig(true)
	if err != nil || shortCfg.Kills != 4 || shortCfg.BatchKills != 2 {
		t.Fatalf("short config = %+v err=%v", shortCfg, err)
	}
	defCfg, err := loadRecoveryProfileConfig(false)
	if err != nil || defCfg.Kills != 8 || defCfg.BatchKills != 4 {
		t.Fatalf("default config = %+v err=%v", defCfg, err)
	}
	t.Setenv(recoveryProfileEnv, "full")
	fullCfg, err := loadRecoveryProfileConfig(true)
	if err != nil || fullCfg.Kills != 200 || fullCfg.BatchKills != 20 || fullCfg.Profile != "full" {
		t.Fatalf("full config = %+v err=%v", fullCfg, err)
	}
	counts := map[recoveryPhase]int{}
	for i := 0; i < fullCfg.Kills; i++ {
		counts[phaseForIteration(i)]++
	}
	for _, p := range allRecoveryPhases {
		if counts[p] != 50 {
			t.Errorf("phase %s count=%d, want 50", p, counts[p])
		}
	}

	t.Setenv(recoveryKillsEnv, "0")
	if _, err := loadRecoveryProfileConfig(false); err == nil {
		t.Error("expected error for kills=0")
	}
	t.Setenv(recoveryKillsEnv, "")
	t.Setenv(recoveryProfileEnv, "bogus")
	if _, err := loadRecoveryProfileConfig(false); err == nil {
		t.Error("expected error for unknown profile")
	}

	ackTimes := map[int]int64{1: 1000, 2: 2000, 3: 5500}
	if got := computeBatchLossWindowNS(ackTimes, 3, 3); got != 0 {
		t.Errorf("zero loss window = %d, want 0", got)
	}
	if got := computeBatchLossWindowNS(ackTimes, 3, 2); got != 3500 {
		t.Errorf("partial loss window = %d, want 3500", got)
	}
	if got := computeBatchLossWindowNS(ackTimes, 3, 0); got != 4500 {
		t.Errorf("full loss window = %d, want 4500", got)
	}
}
