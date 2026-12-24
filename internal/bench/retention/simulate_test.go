package retention

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func TestBuildReferenceProfile(t *testing.T) {
	base := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC).UnixNano()
	makeRoot := func(id byte, svc, name string, dur time.Duration, st model.StatusCode) []model.Span {
		return []model.Span{{
			TraceID:     model.TraceID{id},
			SpanID:      model.SpanID{id},
			ServiceName: svc,
			Name:        name,
			Status:      st,
			StartTime:   base,
			EndTime:     base + int64(dur),
		}}
	}

	var traces [][]model.Span
	for i := range 100 {
		dur := time.Duration(20+i%10) * time.Millisecond
		traces = append(traces, makeRoot(byte(i+1), "gateway", "POST /checkout", dur, model.StatusOk))
	}
	// Error trace with huge latency must not inflate healthy checkout threshold.
	traces = append(traces, makeRoot(201, "gateway", "POST /checkout", 5*time.Second, model.StatusError))
	// Rare route below MinRefCount.
	traces = append(traces, makeRoot(202, "billing-admin", "POST /backfill", 30*time.Millisecond, model.StatusOk))
	// Incomplete orphan trace must be ignored in reference baseline.
	traces = append(traces, []model.Span{{
		TraceID: model.TraceID{203}, SpanID: model.SpanID{203}, ParentSpanID: model.SpanID{250},
		ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk,
		StartTime: base, EndTime: base + int64(9*time.Second),
	}})

	prof := BuildReferenceProfile(traces, ReferenceConfig{
		MinRefCount:      5,
		RareShare:        0.01,
		SlowMultiplier:   2.0,
		MinSlowThreshold: int64(50 * time.Millisecond),
	})

	if prof.TotalTraces != 102 {
		t.Fatalf("TotalTraces = %d, want 102", prof.TotalTraces)
	}
	checkout := RouteKey{Service: "gateway", Name: "POST /checkout"}
	st, ok := prof.Routes[checkout]
	if !ok || st.Rare || st.Count != 101 || st.HealthyCount != 100 {
		t.Fatalf("unexpected checkout stats: %+v (ok=%v)", st, ok)
	}
	if st.SlowThresholdNS != int64(50*time.Millisecond) {
		t.Fatalf("SlowThresholdNS = %v, want 50ms floor", time.Duration(st.SlowThresholdNS))
	}
	if !prof.IsSlow(checkout, int64(50*time.Millisecond)) || prof.IsSlow(checkout, int64(49*time.Millisecond)) {
		t.Fatal("IsSlow boundary mismatch")
	}

	rare := RouteKey{Service: "billing-admin", Name: "POST /backfill"}
	if !prof.IsRare(rare) {
		t.Fatalf("expected rare route to be marked rare: %+v", prof.Routes[rare])
	}
	if !prof.IsRare(RouteKey{Service: "unseen", Name: "GET /x"}) {
		t.Fatal("expected unseen route to be rare")
	}
}

func TestClassifyTraceAmbiguityAndReadOnlyGuard(t *testing.T) {
	base := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC).UnixNano()
	ref := ReferenceProfile{
		TotalTraces: 100,
		Routes: map[RouteKey]RouteStats{
			{Service: "gateway", Name: "POST /checkout"}: {
				Count:           100,
				HealthyCount:    100,
				Share:           1,
				SlowThresholdNS: int64(100 * time.Millisecond),
			},
		},
	}

	// Multiple roots -> ambiguous.
	multiRoot := []model.Span{
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk, StartTime: base, EndTime: base + int64(10*time.Millisecond)},
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{2}, ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk, StartTime: base + int64(time.Millisecond), EndTime: base + int64(12*time.Millisecond)},
	}
	if cls, _ := classifyTrace(multiRoot, ref, 0); cls != ClassAmbiguous {
		t.Fatalf("multi-root class = %s, want ambiguous", cls)
	}

	// Zero duration -> ambiguous.
	zeroDur := []model.Span{
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{1}, ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk, StartTime: base, EndTime: base},
	}
	if cls, _ := classifyTrace(zeroDur, ref, 0); cls != ClassAmbiguous {
		t.Fatalf("zero-dur class = %s, want ambiguous", cls)
	}

	// Zero trace ID with otherwise valid root -> ambiguous.
	zeroTID := []model.Span{
		{SpanID: model.SpanID{1}, ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk, StartTime: base, EndTime: base + int64(20*time.Millisecond)},
	}
	if cls, _ := classifyTrace(zeroTID, ref, 0); cls != ClassAmbiguous {
		t.Fatalf("zero-trace-id class = %s, want ambiguous", cls)
	}

	// Straddling eval cutoff -> ambiguous; cleanly before cutoff -> routine.
	okTrace := []model.Span{
		{TraceID: model.TraceID{3}, SpanID: model.SpanID{1}, ServiceName: "gateway", Name: "POST /checkout", Status: model.StatusOk, StartTime: base, EndTime: base + int64(20*time.Millisecond)},
	}
	if cls, _ := classifyTrace(okTrace, ref, base+int64(10*time.Millisecond)); cls != ClassAmbiguous {
		t.Fatalf("straddling class = %s, want ambiguous", cls)
	}
	if cls, _ := classifyTrace(okTrace, ref, base+int64(30*time.Millisecond)); cls != ClassRoutine {
		t.Fatalf("before-cutoff class = %s, want routine", cls)
	}

	// readOnlyStore wrapper rejects Put/Delete even over a writable store.
	rw, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ro := readOnlyStore{inner: rw}
	if err := ro.Put(t.Context(), "k", bytes.NewReader([]byte("x")), 1); !errors.Is(err, objstore.ErrReadOnly) {
		t.Fatalf("readOnlyStore.Put err = %v, want ErrReadOnly", err)
	}
	if err := ro.Delete(t.Context(), "k"); !errors.Is(err, objstore.ErrReadOnly) {
		t.Fatalf("readOnlyStore.Delete err = %v, want ErrReadOnly", err)
	}

	// Non-empty and symlinked output directories must be rejected before writing.
	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "marker"), []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := validateOutputDir(nonEmpty, ""); err == nil {
		t.Fatal("expected non-empty OutputDir error")
	}
	src := t.TempDir()
	alias := filepath.Join(t.TempDir(), "src-link")
	if err := os.Symlink(src, alias); err != nil {
		t.Fatal(err)
	}
	if err := validateOutputDir(alias, src); err == nil {
		t.Fatal("expected symlink alias OutputDir error")
	}
}

func TestSimulatePreservesLogOnlySegmentAndQuotedRareService(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	srcDir := t.TempDir()
	store, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	rareTID := model.TraceID{0xaa, 1}
	logOnlyTID := model.TraceID{0xbb, 2}
	err = eng.WriteSpans(ctx, []model.Span{{
		TraceID:     rareTID,
		SpanID:      model.SpanID{1},
		ServiceName: "billing admin",
		Name:        "POST /backfill",
		Status:      model.StatusOk,
		StartTime:   now.Add(-2 * time.Hour).UnixNano(),
		EndTime:     now.Add(-2*time.Hour + 10*time.Millisecond).UnixNano(),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	err = eng.WriteLogs(ctx, []model.LogRecord{{
		TraceID:     logOnlyTID,
		SpanID:      model.SpanID{2},
		ServiceName: "worker",
		Body:        "async audit log",
		Timestamp:   now.Add(-90 * time.Minute).UnixNano(),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if tiered != 2 {
		t.Fatalf("tiered = %d, want 2", tiered)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(t.TempDir(), "sim-out")
	rep, err := Simulate(ctx, SimConfig{
		SourceDir: srcDir,
		StoreID:   storeID,
		Now:       func() time.Time { return now },
		OutputDir: outDir,
		RareRoute: RouteKey{Service: "billing admin", Name: "POST /backfill"},
	})
	if err != nil {
		t.Fatalf("Simulate: %v", err)
	}
	if rep.SimSize.Segments != 2 {
		t.Fatalf("SimSize.Segments = %d, want 2 (log-only segment preserved)", rep.SimSize.Segments)
	}
}

func TestSimulateNonDestructiveAuditAndQueryImpact(t *testing.T) {
	ctx := t.Context()
	workCfg := WorkloadConfig{
		Segments:            4,
		RoutineTraces:       240,
		SlowTraces:          12,
		InlineErrorTraces:   10,
		LateErrorTraces:     8,
		SlowLateErrorTraces: 2,
		RareCrossFileCount:  8,
		AmbiguousTraces:     6,
		ReferenceRoutine:    120,
		ReferenceRareCount:  2,
		Seed:                7,
	}

	fixture, err := BuildReplayArchive(ctx, t.TempDir(), workCfg)
	if err != nil {
		t.Fatalf("BuildReplayArchive: %v", err)
	}
	beforeHash := snapshotDirHashes(t, fixture.StoreDir)

	outDrop := filepath.Join(t.TempDir(), "sim-drop")
	rep, err := Simulate(ctx, SimConfig{
		SourceDir:         fixture.StoreDir,
		StoreID:           fixture.StoreID,
		Now:               func() time.Time { return fixture.Now },
		OutputDir:         outDrop,
		Reference:         fixture.Reference,
		RoutineSampleRate: 0,
		ExpectedProtected: fixture.ProtectedTraceIDs,
		RareRoute:         fixture.SampleRareRoute,
		ProtectedErrorID:  fixture.SampleProtectedErrorID,
	})
	if err != nil {
		t.Fatalf("Simulate(drop): %v", err)
	}

	// Source archive must be completely untouched.
	afterHash := snapshotDirHashes(t, fixture.StoreDir)
	if !reflect.DeepEqual(beforeHash, afterHash) {
		t.Fatal("source archive was modified during simulation")
	}

	// Ground-truth classification & cross-file counts.
	if rep.TotalTraces != fixture.TotalTraces || rep.TotalSpans != fixture.TotalSpans {
		t.Fatalf("totals = (%d traces, %d spans), want (%d, %d)",
			rep.TotalTraces, rep.TotalSpans, fixture.TotalTraces, fixture.TotalSpans)
	}
	if rep.LateErrorTraces != workCfg.LateErrorTraces+workCfg.SlowLateErrorTraces || rep.LateErrorFlipsFromRoutine != workCfg.LateErrorTraces {
		t.Fatalf("late errors = %d, flips = %d, want (%d, %d)",
			rep.LateErrorTraces, rep.LateErrorFlipsFromRoutine,
			workCfg.LateErrorTraces+workCfg.SlowLateErrorTraces, workCfg.LateErrorTraces)
	}
	if rep.CrossFileTraces != len(fixture.CrossFileTraceIDs) {
		t.Fatalf("CrossFileTraces = %d, want %d", rep.CrossFileTraces, len(fixture.CrossFileTraceIDs))
	}
	if rep.CrossFileProtectedTraces != len(fixture.CrossFileTraceIDs) {
		t.Fatalf("CrossFileProtectedTraces = %d, want %d", rep.CrossFileProtectedTraces, len(fixture.CrossFileTraceIDs))
	}
	if rep.SlowTraces != len(fixture.SlowTraceIDs) {
		t.Fatalf("SlowTraces = %d, want %d", rep.SlowTraces, len(fixture.SlowTraceIDs))
	}
	if rep.RareTraces != len(fixture.RareTraceIDs) {
		t.Fatalf("RareTraces = %d, want %d", rep.RareTraces, len(fixture.RareTraceIDs))
	}
	if rep.AmbiguousTraces != len(fixture.AmbiguousTraceIDs) {
		t.Fatalf("AmbiguousTraces = %d, want %d", rep.AmbiguousTraces, len(fixture.AmbiguousTraceIDs))
	}
	if rep.ErrorTraces != len(fixture.InlineErrorIDs)+len(fixture.LateErrorIDs) {
		t.Fatalf("ErrorTraces = %d, want %d", rep.ErrorTraces, len(fixture.InlineErrorIDs)+len(fixture.LateErrorIDs))
	}
	if rep.RoutineTraces != len(fixture.RoutineTraceIDs) || rep.RoutineSampledTraces != 0 {
		t.Fatalf("routine = (%d total, %d sampled), want (%d, 0)",
			rep.RoutineTraces, rep.RoutineSampledTraces, len(fixture.RoutineTraceIDs))
	}

	// Protected-trace ID audit: zero lost IDs and zero missing spans.
	if rep.Audit.ExpectedCount != len(fixture.ProtectedTraceIDs) ||
		rep.Audit.RetainedCount != len(fixture.ProtectedTraceIDs) ||
		len(rep.Audit.LostTraceIDs) != 0 ||
		len(rep.Audit.IncompleteTraceIDs) != 0 ||
		rep.Audit.MissingSpans != 0 ||
		rep.Audit.CrossFileMissingSpans != 0 {
		t.Fatalf("protected audit failed: %+v", rep.Audit)
	}

	// Actual byte/index accounting must be exact and match disk sizes.
	assertExactSizeStats(t, "orig", fixture.StoreDir, rep.OrigSize)
	assertExactSizeStats(t, "sim", outDrop, rep.SimSize)
	if rep.SimSize.TotalBytes >= rep.OrigSize.TotalBytes || rep.SavedBytes <= 0 || rep.SavedPct <= 50 {
		t.Fatalf("expected >50%% savings, got orig=%d sim=%d saved=%d (%.1f%%)",
			rep.OrigSize.TotalBytes, rep.SimSize.TotalBytes, rep.SavedBytes, rep.SavedPct)
	}

	// Query impacts: error, rare, and protected error stay exact; volume, p95, bucket, dropped routine lose detail.
	wantLoss := map[string]bool{
		"total_count":           true,
		"error_count":           false,
		"gateway_count":         true,
		"gateway_p95_duration":  true,
		"bucket_count":          true,
		"rare_route_lookup":     false,
		"protected_error_trace": false,
		"dropped_routine_trace": true,
	}
	if len(rep.QueryImpacts) != len(wantLoss) {
		t.Fatalf("got %d query impacts, want %d: %+v", len(rep.QueryImpacts), len(wantLoss), rep.QueryImpacts)
	}
	for _, qi := range rep.QueryImpacts {
		want, ok := wantLoss[qi.Name]
		if !ok {
			t.Fatalf("unexpected query impact %q", qi.Name)
		}
		if qi.LosesDetail != want {
			t.Fatalf("query %s LosesDetail=%v, want %v (orig=%s sim=%s detail=%s)",
				qi.Name, qi.LosesDetail, want, qi.OrigResult, qi.SimResult, qi.Detail)
		}
	}

	// Deterministic sampling at 10% repeats identically and retains some routine traces.
	repA, err := Simulate(ctx, SimConfig{
		SourceDir:         fixture.StoreDir,
		StoreID:           fixture.StoreID,
		Now:               func() time.Time { return fixture.Now },
		OutputDir:         filepath.Join(t.TempDir(), "sim-10a"),
		Reference:         fixture.Reference,
		RoutineSampleRate: 0.10,
		SampleSeed:        123,
		ExpectedProtected: fixture.ProtectedTraceIDs,
	})
	if err != nil {
		t.Fatalf("Simulate(10pct A): %v", err)
	}
	repB, err := Simulate(ctx, SimConfig{
		SourceDir:         fixture.StoreDir,
		StoreID:           fixture.StoreID,
		Now:               func() time.Time { return fixture.Now },
		OutputDir:         filepath.Join(t.TempDir(), "sim-10b"),
		Reference:         fixture.Reference,
		RoutineSampleRate: 0.10,
		SampleSeed:        123,
		ExpectedProtected: fixture.ProtectedTraceIDs,
	})
	if err != nil {
		t.Fatalf("Simulate(10pct B): %v", err)
	}
	if repA.RoutineSampledTraces == 0 || repA.RoutineSampledTraces != repB.RoutineSampledTraces || repA.SimSize != repB.SimSize {
		t.Fatalf("non-deterministic 10%% sampling: A=(sampled=%d size=%+v) B=(sampled=%d size=%+v)",
			repA.RoutineSampledTraces, repA.SimSize, repB.RoutineSampledTraces, repB.SimSize)
	}
	if len(repA.Audit.LostTraceIDs) != 0 || repA.Audit.CrossFileMissingSpans != 0 {
		t.Fatalf("10%% audit failed: %+v", repA.Audit)
	}

	// 100% routine retention loses zero query detail.
	repAll, err := Simulate(ctx, SimConfig{
		SourceDir:         fixture.StoreDir,
		StoreID:           fixture.StoreID,
		Now:               func() time.Time { return fixture.Now },
		OutputDir:         filepath.Join(t.TempDir(), "sim-all"),
		Reference:         fixture.Reference,
		RoutineSampleRate: 1.0,
		ExpectedProtected: fixture.ProtectedTraceIDs,
	})
	if err != nil {
		t.Fatalf("Simulate(100pct): %v", err)
	}
	for _, qi := range repAll.QueryImpacts {
		if qi.LosesDetail {
			t.Fatalf("100%% retention unexpectedly lost detail on %s: %+v", qi.Name, qi)
		}
	}
}

func assertExactSizeStats(t *testing.T, label, dir string, st ArchiveSizeStats) {
	t.Helper()
	if st.SpanIndexBytes <= 0 || st.FooterBytes <= 0 || st.CatalogBytes <= 0 || st.DataBlockBytes <= 0 {
		t.Fatalf("%s size stats missing components: %+v", label, st)
	}
	if st.IndexBytes != st.SpanIndexBytes+st.LogIndexBytes+st.FooterBytes {
		t.Fatalf("%s IndexBytes mismatch: %+v", label, st)
	}
	if st.DataBlockBytes+st.IndexBytes != st.SegmentBytes {
		t.Fatalf("%s SegmentBytes mismatch: %+v", label, st)
	}
	if st.SegmentBytes+st.CatalogBytes != st.TotalBytes {
		t.Fatalf("%s TotalBytes mismatch: %+v", label, st)
	}
	var diskTotal int64
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		diskTotal += info.Size()
		return nil
	}); err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if diskTotal != st.TotalBytes {
		t.Fatalf("%s disk total = %d, stats TotalBytes = %d", label, diskTotal, st.TotalBytes)
	}
}

func snapshotDirHashes(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	out := make(map[string][32]byte)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = sha256.Sum256(raw)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", dir, err)
	}
	return out
}
