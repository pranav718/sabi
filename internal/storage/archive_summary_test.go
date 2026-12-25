package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func dirSHA256Map(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(raw)
		out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return out
}

func makeTraceID(tag byte, seq uint16) model.TraceID {
	return model.TraceID{tag, byte(seq >> 8), byte(seq), 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d}
}

func makeSpanID(b byte) model.SpanID {
	return model.SpanID{0, 0, 0, 0, 0, 0, 0, b}
}

type failPutStore struct {
	objstore.Store
	failMatch string
	failErr   error
}

func (f *failPutStore) Unwrap() objstore.Store {
	return f.Store
}

func (f *failPutStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if f.failMatch != "" && strings.Contains(key, f.failMatch) {
		return f.failErr
	}
	return f.Store.Put(ctx, key, r, size)
}

func TestHistBinBoundsStrict(t *testing.T) {
	rel := DefaultSummaryRelError
	samples := []int64{
		0, 1, 2, 3, 5, 10, 100, 999, 1000,
		1_000_000, 10_000_000, 50_000_000, 123_456_789,
		1_000_000_000, 60_000_000_000, 1 << 50,
	}
	for b := 0; b < 300; b++ {
		boundary := int64(math.Pow(1+rel, float64(b)))
		if boundary > 0 {
			samples = append(samples, boundary-1, boundary, boundary+1)
		}
	}
	for _, d := range samples {
		b := model.HistBinIndex(d, rel)
		lo, hi := model.HistBinBounds(b, rel)
		if float64(d) < lo || float64(d) > hi {
			t.Fatalf("duration %d -> bin %d bounds [%g, %g] do not contain duration", d, b, lo, hi)
		}
		if d == 0 && b != -1 {
			t.Fatalf("duration 0 mapped to bin %d, want -1", b)
		}
	}
}

func TestBuildSummarizedArchiveCrossSegmentProtectionAndImmutability(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour).Truncate(time.Minute)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}

	// Build 3 source segments:
	// - 20 routine traces (2 spans each, 10ms) to anchor p95=10ms & common shape
	// - 1 cross-segment error trace (spans in seg 1, 2, 3; only seg 3 span has StatusError)
	// - 1 cross-segment slow trace (spans in seg 1 & 2; 250ms >> 10ms)
	// - 1 rare trace (extra downstream call shape)
	// - ambiguous traces: missing root, multiple roots, orphan, cycle, zero duration, zero TraceID
	// - unassociated log (zero TraceID), protected trace log, dropped trace log, and metrics
	var seg1Spans, seg2Spans, seg3Spans []model.Span
	var seg1Logs, seg2Logs []model.LogRecord
	var seg1Metrics []model.MetricPoint

	routineIDs := make([]model.TraceID, 20)
	for i := range 20 {
		tid := makeTraceID(0x10, uint16(i+1))
		routineIDs[i] = tid
		ts := base.Add(time.Duration(i%3) * time.Minute).Add(time.Duration(i) * time.Second).UnixNano()
		root := model.Span{
			TraceID: tid, SpanID: makeSpanID(1), ServiceName: "gateway", Name: "POST /checkout",
			StartTime: ts, EndTime: ts + int64(10*time.Millisecond), Status: model.StatusOk,
		}
		child := model.Span{
			TraceID: tid, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1),
			ServiceName: "payments", Name: "charge",
			StartTime: ts + int64(2*time.Millisecond), EndTime: ts + int64(8*time.Millisecond), Status: model.StatusOk,
		}
		seg1Spans = append(seg1Spans, root)
		seg2Spans = append(seg2Spans, child)
		if i == 0 {
			seg1Logs = append(seg1Logs, model.LogRecord{
				Timestamp: ts, TraceID: tid, SpanID: makeSpanID(1), ServiceName: "gateway", Body: "dropped trace log",
			})
		}
	}

	// Cross-segment error trace across seg 1, seg 2, seg 3.
	errTID := makeTraceID(0x20, 1)
	errTS := base.Add(30 * time.Second).UnixNano()
	seg1Spans = append(seg1Spans, model.Span{
		TraceID: errTID, SpanID: makeSpanID(1), ServiceName: "gateway", Name: "POST /checkout",
		StartTime: errTS, EndTime: errTS + int64(12*time.Millisecond), Status: model.StatusOk,
	})
	seg2Spans = append(seg2Spans, model.Span{
		TraceID: errTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1),
		ServiceName: "payments", Name: "charge",
		StartTime: errTS + int64(2*time.Millisecond), EndTime: errTS + int64(10*time.Millisecond), Status: model.StatusOk,
	})
	seg3Spans = append(seg3Spans, model.Span{
		TraceID: errTID, SpanID: makeSpanID(3), ParentSpanID: makeSpanID(2),
		ServiceName: "db", Name: "INSERT ledger",
		StartTime: errTS + int64(4*time.Millisecond), EndTime: errTS + int64(9*time.Millisecond), Status: model.StatusError,
	})
	seg2Logs = append(seg2Logs, model.LogRecord{
		Timestamp: errTS + int64(5*time.Millisecond), TraceID: errTID, SpanID: makeSpanID(2),
		ServiceName: "payments", Body: "protected error trace log",
	})

	// Cross-segment slow trace (250ms).
	slowTID := makeTraceID(0x30, 1)
	slowTS := base.Add(time.Minute + 10*time.Second).UnixNano()
	seg1Spans = append(seg1Spans, model.Span{
		TraceID: slowTID, SpanID: makeSpanID(1), ServiceName: "gateway", Name: "POST /checkout",
		StartTime: slowTS, EndTime: slowTS + int64(250*time.Millisecond), Status: model.StatusOk,
	})
	seg2Spans = append(seg2Spans, model.Span{
		TraceID: slowTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1),
		ServiceName: "payments", Name: "charge",
		StartTime: slowTS + int64(5*time.Millisecond), EndTime: slowTS + int64(240*time.Millisecond), Status: model.StatusOk,
	})

	// Rare shape trace.
	rareTID := makeTraceID(0x40, 1)
	rareTS := base.Add(2*time.Minute + 5*time.Second).UnixNano()
	seg1Spans = append(seg1Spans, model.Span{
		TraceID: rareTID, SpanID: makeSpanID(1), ServiceName: "gateway", Name: "POST /checkout",
		StartTime: rareTS, EndTime: rareTS + int64(10*time.Millisecond), Status: model.StatusOk,
	})
	seg3Spans = append(seg3Spans, model.Span{
		TraceID: rareTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1),
		ServiceName: "fraud", Name: "manual-review",
		StartTime: rareTS + int64(2*time.Millisecond), EndTime: rareTS + int64(7*time.Millisecond), Status: model.StatusOk,
	})

	// Ambiguous traces.
	missingRootTID := makeTraceID(0x50, 1)
	multiRootTID := makeTraceID(0x50, 2)
	orphanTID := makeTraceID(0x50, 3)
	cycleTID := makeTraceID(0x50, 4)
	zeroDurTID := makeTraceID(0x50, 5)
	ambTS := base.Add(45 * time.Second).UnixNano()
	seg2Spans = append(seg2Spans,
		// Missing root
		model.Span{TraceID: missingRootTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(99), ServiceName: "svc", Name: "op", StartTime: ambTS, EndTime: ambTS + 1000},
		// Multiple roots
		model.Span{TraceID: multiRootTID, SpanID: makeSpanID(1), ServiceName: "svc", Name: "r1", StartTime: ambTS, EndTime: ambTS + 1000},
		model.Span{TraceID: multiRootTID, SpanID: makeSpanID(2), ServiceName: "svc", Name: "r2", StartTime: ambTS, EndTime: ambTS + 1000},
		// Orphan/disconnected
		model.Span{TraceID: orphanTID, SpanID: makeSpanID(1), ServiceName: "svc", Name: "root", StartTime: ambTS, EndTime: ambTS + 1000},
		model.Span{TraceID: orphanTID, SpanID: makeSpanID(3), ParentSpanID: makeSpanID(88), ServiceName: "svc", Name: "orphan", StartTime: ambTS, EndTime: ambTS + 1000},
		// Cycle (root + cycle component)
		model.Span{TraceID: cycleTID, SpanID: makeSpanID(1), ServiceName: "svc", Name: "root", StartTime: ambTS, EndTime: ambTS + 1000},
		model.Span{TraceID: cycleTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(3), ServiceName: "svc", Name: "c1", StartTime: ambTS, EndTime: ambTS + 1000},
		model.Span{TraceID: cycleTID, SpanID: makeSpanID(3), ParentSpanID: makeSpanID(2), ServiceName: "svc", Name: "c2", StartTime: ambTS, EndTime: ambTS + 1000},
		// Zero duration
		model.Span{TraceID: zeroDurTID, SpanID: makeSpanID(1), ServiceName: "svc", Name: "zero", StartTime: ambTS, EndTime: ambTS},
		// Zero TraceID
		model.Span{TraceID: model.TraceID{}, SpanID: makeSpanID(7), ServiceName: "svc", Name: "untraced", StartTime: ambTS, EndTime: ambTS + 1000},
	)

	// Unassociated log + metric.
	seg1Logs = append(seg1Logs, model.LogRecord{
		Timestamp: errTS, ServiceName: "gateway", Body: "unassociated log",
	})
	seg1Metrics = append(seg1Metrics, model.MetricPoint{
		Timestamp: errTS, Name: "req.count", ServiceName: "gateway", Type: model.MetricSum, Value: 42,
	})

	storeID, srcCat := publishArchiveFixture(t, srcStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{
		{spans: seg1Spans, logs: seg1Logs, metrics: seg1Metrics},
		{spans: seg2Spans, logs: seg2Logs},
		{spans: seg3Spans},
	})

	srcHashesBefore := dirSHA256Map(t, srcDir)

	// Reject overlapping/aliased source and target stores.
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: srcStore, TargetStore: srcStore, SourceStoreID: storeID, Now: func() time.Time { return now },
	}); !errors.Is(err, ErrSummaryTargetOverlap) {
		t.Fatalf("same store err = %v, want ErrSummaryTargetOverlap", err)
	}
	nestedStore, err := objstore.NewLocalStore(filepath.Join(srcDir, "nested"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: srcStore, TargetStore: nestedStore, SourceStoreID: storeID, Now: func() time.Time { return now },
	}); !errors.Is(err, ErrSummaryTargetOverlap) {
		t.Fatalf("nested store err = %v, want ErrSummaryTargetOverlap", err)
	}
	_ = os.RemoveAll(filepath.Join(srcDir, "nested"))
	srcHashesBefore = dirSHA256Map(t, srcDir)

	res, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: storeID,
		TargetStore:   dstStore,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}

	// Source archive must remain byte-for-byte untouched.
	srcHashesAfter := dirSHA256Map(t, srcDir)
	if !reflect.DeepEqual(srcHashesBefore, srcHashesAfter) {
		t.Fatalf("source archive modified!\nbefore=%v\nafter=%v", srcHashesBefore, srcHashesAfter)
	}

	if res.Catalog.Generation != 1 || res.Catalog.Summary == nil {
		t.Fatalf("unexpected catalog: %+v", res.Catalog)
	}
	if res.Summary.SourceGeneration != srcCat.Generation {
		t.Fatalf("SourceGeneration = %d, want %d", res.Summary.SourceGeneration, srcCat.Generation)
	}
	if res.Summary.DroppedTraces != 20 {
		t.Fatalf("DroppedTraces = %d, want 20", res.Summary.DroppedTraces)
	}

	// Reopen summarized archive via fresh read-only local store (simulating restart).
	roDst, err := objstore.NewReadOnlyLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	arch, err := OpenArchive(ctx, roDst, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive(summarized): %v", err)
	}
	defer arch.Close()

	sum := arch.ArchiveSummary()
	if sum == nil {
		t.Fatal("expected non-nil ArchiveSummary")
	}

	// Every protected trace and example must be completely intact across segment boundaries.
	wantProtected := map[model.TraceID]int{
		errTID:         3,
		slowTID:        2,
		rareTID:        2,
		missingRootTID: 1,
		multiRootTID:   2,
		orphanTID:      2,
		cycleTID:       3,
		zeroDurTID:     1,
	}
	for tid, wantSpans := range wantProtected {
		got, err := arch.FindTraceContext(ctx, tid)
		if err != nil || len(got) != wantSpans {
			t.Fatalf("FindTrace(%s): len=%d err=%v, want %d", tid, len(got), err, wantSpans)
		}
	}
	for _, ex := range sum.Examples {
		got, err := arch.FindTraceContext(ctx, ex.TraceID)
		if err != nil || len(got) != ex.SpanCount {
			t.Fatalf("example %+v: FindTrace len=%d err=%v", ex, len(got), err)
		}
	}
	// Zero TraceID span retained too.
	zeroSpans, err := arch.FindTraceContext(ctx, model.TraceID{})
	if err != nil || len(zeroSpans) != 1 {
		t.Fatalf("zero TraceID spans: len=%d err=%v, want 1", len(zeroSpans), err)
	}

	// Dropped routine traces must return ErrTraceSummarized.
	for _, tid := range routineIDs {
		if _, err := arch.FindTraceContext(ctx, tid); !errors.Is(err, ErrTraceSummarized) {
			t.Fatalf("dropped routine trace %s err = %v, want ErrTraceSummarized", tid, err)
		}
	}
	// Unassociated log + protected trace log preserved; dropped trace log removed.
	var logs []model.LogRecord
	if err := arch.ScanLogs(func(l model.LogRecord) bool { logs = append(logs, l); return true }); err != nil {
		t.Fatal(err)
	}
	if len(logs) != 2 {
		t.Fatalf("expected 2 retained logs (unassociated + protected), got %d: %+v", len(logs), logs)
	}
	// Metrics preserved.
	var metrics []model.MetricPoint
	if err := arch.ScanMetrics(func(m model.MetricPoint) bool { metrics = append(metrics, m); return true }); err != nil {
		t.Fatal(err)
	}
	if len(metrics) != 1 || metrics[0].Value != 42 {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
}

func TestArchiveSummaryRollbackLateSpansAndCorruption(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour).Truncate(time.Minute)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create source engine so we can append a late segment later.
	srcEng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    srcStore,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srcEng.Close()

	// Write 12 routine traces across 2 segments. Trace #1 will receive a late error span later!
	lateTID := makeTraceID(0x77, 1)
	var s1, s2 []model.Span
	for i := range 12 {
		tid := makeTraceID(0x77, uint16(i+1))
		ts := base.Add(time.Duration(i) * time.Second).UnixNano()
		s1 = append(s1, model.Span{
			TraceID: tid, SpanID: makeSpanID(1), ServiceName: "api", Name: "GET /items",
			StartTime: ts, EndTime: ts + int64(10*time.Millisecond), Status: model.StatusOk,
		})
		s2 = append(s2, model.Span{
			TraceID: tid, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1),
			ServiceName: "db", Name: "SELECT",
			StartTime: ts + int64(2*time.Millisecond), EndTime: ts + int64(8*time.Millisecond), Status: model.StatusOk,
		})
	}
	for _, batch := range [][]model.Span{s1, s2} {
		if err := srcEng.WriteSpans(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if err := srcEng.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srcEng.TierColdSegments(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := srcEng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := srcEng.StoreID()

	// Gen 1 summary: lateTID is routine -> dropped!
	res1, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: storeID,
		TargetStore:   dstStore,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("gen 1 BuildSummarizedArchive: %v", err)
	}
	if res1.Catalog.Generation != 1 || res1.Summary.DroppedTraces != 12 || res1.Summary.TotalSpans != 24 {
		t.Fatalf("gen 1 unexpected summary: %+v", res1.Summary)
	}

	// Failed mid-publish (fail when writing CURRENT) must leave gen 1 completely intact.
	boom := errors.New("injected put failure")
	_, err = BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: storeID,
		TargetStore:   &failPutStore{Store: dstStore, failMatch: "catalog/CURRENT", failErr: boom},
		Now:           func() time.Time { return now },
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected injected error, got %v", err)
	}
	archAfterFail, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive after failed publish: %v", err)
	}
	if archAfterFail.ArchiveCatalog().Generation != 1 {
		t.Fatalf("generation after failed publish = %d, want 1", archAfterFail.ArchiveCatalog().Generation)
	}
	_ = archAfterFail.Close()

	// Late span arrives in a new source segment for lateTID turning it into an error trace!
	lateTS := base.Add(5 * time.Second).UnixNano()
	if err := srcEng.WriteSpans(ctx, []model.Span{{
		TraceID: lateTID, SpanID: makeSpanID(3), ParentSpanID: makeSpanID(2),
		ServiceName: "cache", Name: "GET",
		StartTime: lateTS, EndTime: lateTS + int64(3*time.Millisecond), Status: model.StatusError,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := srcEng.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := srcEng.TierColdSegments(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := srcEng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}

	// Rebuild summarized archive: consumes gen 3 (gen 2 was reserved by the failed CURRENT write),
	// promotes lateTID with ALL 3 spans across segments intact, and keeps gen 1 rollbackable.
	res2, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: storeID,
		TargetStore:   dstStore,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("gen 2 BuildSummarizedArchive: %v", err)
	}
	if res2.Catalog.Generation != 3 || res2.Summary.TotalSpans != 25 || res2.Summary.ProtectedTraces != 1 || res2.Summary.DroppedTraces != 11 {
		t.Fatalf("gen 3 unexpected summary: %+v", res2.Summary)
	}

	arch2, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive gen 3: %v", err)
	}
	gotLate, err := arch2.FindTraceContext(ctx, lateTID)
	if err != nil || len(gotLate) != 3 {
		t.Fatalf("gen 3 late error trace spans = %d, err = %v; want 3", len(gotLate), err)
	}
	_ = arch2.Close()

	// Rollback from gen 3 back to gen 1 cleanly!
	rbCat, err := RollbackArchiveCatalog(ctx, dstStore, storeID, 1)
	if err != nil {
		t.Fatalf("RollbackArchiveCatalog(1): %v", err)
	}
	if rbCat.Generation != 1 {
		t.Fatalf("rollback gen = %d, want 1", rbCat.Generation)
	}
	archRB, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive after rollback: %v", err)
	}
	if archRB.ArchiveCatalog().Generation != 1 || archRB.ArchiveSummary().TotalSpans != 24 {
		t.Fatalf("post-rollback archive mismatch: cat=%+v sum=%+v", archRB.ArchiveCatalog(), archRB.ArchiveSummary())
	}
	if _, err := archRB.FindTraceContext(ctx, lateTID); !errors.Is(err, ErrTraceSummarized) {
		t.Fatalf("post-rollback lateTID err = %v, want ErrTraceSummarized", err)
	}
	_ = archRB.Close()

	// Rollback to missing generation fails cleanly with ErrArchiveNotFound.
	if _, err := RollbackArchiveCatalog(ctx, dstStore, storeID, 99); !errors.Is(err, ErrArchiveNotFound) {
		t.Fatalf("rollback missing gen err = %v, want ErrArchiveNotFound", err)
	}

	// Corrupt gen 3 summary CRC -> RollbackArchiveCatalog(3) must reject with ErrArchiveCorrupt!
	sum3Key := ArchiveSummaryVersionKey(storeID, 3)
	if err := dstStore.Put(ctx, sum3Key, bytes.NewReader([]byte(`{"corrupt":true}`)), 16); err != nil {
		t.Fatal(err)
	}
	if _, err := RollbackArchiveCatalog(ctx, dstStore, storeID, 3); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("rollback corrupt summary err = %v, want ErrArchiveCorrupt", err)
	}
	// Delete gen 1 summary -> OpenArchive must fail with ErrArchiveIncomplete.
	sum1Key := ArchiveSummaryVersionKey(storeID, 1)
	sum1Raw, err := readObjectBytes(ctx, dstStore, sum1Key, maxSummaryBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := dstStore.Delete(ctx, sum1Key); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }}); !errors.Is(err, ErrArchiveIncomplete) {
		t.Fatalf("OpenArchive missing summary err = %v, want ErrArchiveIncomplete", err)
	}
	// Restore with bad version (recomputing CRC in catalog) -> ErrArchiveCorrupt.
	var badSum ArchiveSummary
	if err := json.Unmarshal(sum1Raw, &badSum); err != nil {
		t.Fatal(err)
	}
	badSum.Version = 99
	badSumBytes, _ := json.Marshal(&badSum)
	if err := dstStore.Put(ctx, sum1Key, bytes.NewReader(badSumBytes), int64(len(badSumBytes))); err != nil {
		t.Fatal(err)
	}
	// First check CRC mismatch -> ErrArchiveCorrupt.
	if _, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }}); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("OpenArchive bad summary CRC err = %v, want ErrArchiveCorrupt", err)
	}
	// Update catalog CRC to match badSum -> version check must still return ErrArchiveCorrupt.
	cat1 := *res1.Catalog
	cat1.Summary = &ArchiveSummaryRef{
		SummaryKey:   sum1Key,
		SummaryCRC32: crc32.Checksum(badSumBytes, segCastagnoli),
		WindowStart:  res1.Summary.WindowStart,
		WindowEnd:    res1.Summary.WindowEnd,
	}
	cat1Bytes, _ := json.Marshal(&cat1)
	cat1Key := ArchiveCatalogVersionKey(storeID, 1)
	if err := dstStore.Put(ctx, cat1Key, bytes.NewReader(cat1Bytes), int64(len(cat1Bytes))); err != nil {
		t.Fatal(err)
	}
	ptr1 := ArchivePointer{
		Version: ArchiveCatalogSummaryVersion, StoreID: storeID, Generation: 1,
		CatalogKey: cat1Key, PublishedAt: cat1.PublishedAt, CRC32: crc32.Checksum(cat1Bytes, segCastagnoli),
	}
	ptr1Bytes, _ := json.Marshal(&ptr1)
	if err := dstStore.Put(ctx, ArchiveCatalogCurrentKey(storeID), bytes.NewReader(ptr1Bytes), int64(len(ptr1Bytes))); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenArchive(ctx, dstStore, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }}); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("OpenArchive bad summary version err = %v, want ErrArchiveCorrupt", err)
	}
}

func TestBuildSummarizedArchiveGuardsAndRollbackVerification(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour).Truncate(time.Minute)

	parent := t.TempDir()
	srcDir := filepath.Join(parent, "Source")
	dstDir := filepath.Join(parent, "Target")
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}

	// Build source archive with 6 rare-share traces (>= MinRefCount=5, 6/656=0.91% < 1% share)
	// and a TTL so expired rollback and rare-share threshold are independently verified.
	var spans []model.Span
	var rareIDs []model.TraceID
	for i := range 650 {
		tid := makeTraceID(0x81, uint16(i+1))
		ts := base.Add(time.Duration(i%40) * time.Second).UnixNano()
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: makeSpanID(1), ServiceName: "checkout", Name: "POST /orders",
			StartTime: ts, EndTime: ts + int64(5*time.Millisecond), Status: model.StatusOk,
		})
	}
	for i := range 6 {
		tid := makeTraceID(0x82, uint16(i+1))
		ts := base.Add(time.Duration(i) * time.Second).UnixNano()
		rareIDs = append(rareIDs, tid)
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: makeSpanID(1), ServiceName: "billing-admin", Name: "POST /backfill",
			StartTime: ts, EndTime: ts + int64(5*time.Millisecond), Status: model.StatusOk,
		})
	}
	droppedWithOutsideLog := makeTraceID(0x81, 1)
	outsideLog := model.LogRecord{
		Timestamp:   base.Add(50 * time.Second).UnixNano(),
		TraceID:     droppedWithOutsideLog,
		SpanID:      makeSpanID(1),
		ServiceName: "checkout",
		Body:        "outside-window log",
	}
	storeID, _ := publishArchiveFixture(t, srcStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: spans, logs: []model.LogRecord{outsideLog}}})

	// 1. Unverified wrapper without Unwrap() and symlink/case aliases must be rejected.
	wrapped := struct{ objstore.Store }{srcStore}
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: wrapped, TargetStore: dstStore, SourceStoreID: storeID, Now: func() time.Time { return now },
	}); !errors.Is(err, ErrSummaryTargetOverlap) {
		t.Fatalf("unverified wrapper err = %v, want ErrSummaryTargetOverlap", err)
	}
	aliasDir := filepath.Join(parent, "source")
	if fi, err := os.Stat(aliasDir); err == nil && fi.IsDir() {
		caseStore, err := objstore.NewLocalStore(aliasDir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
			SourceStore: srcStore, TargetStore: caseStore, SourceStoreID: storeID, Now: func() time.Time { return now },
		}); !errors.Is(err, ErrSummaryTargetOverlap) {
			t.Fatalf("case-aliased dir err = %v, want ErrSummaryTargetOverlap", err)
		}
	}

	// 2. Unsupported histogram precision RelError=1e-10 must fail cleanly.
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: srcStore, TargetStore: dstStore, SourceStoreID: storeID,
		RelError: 1e-10, Now: func() time.Time { return now },
	}); err == nil {
		t.Fatal("expected error for unsupported RelError=1e-10")
	}

	// 3. Valid build preserves all 6 rare-share traces (>= MinRefCount & < 1% share) with v2 catalog
	// and keeps logs timestamped outside [WindowStart, WindowEnd].
	res1, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: srcStore, TargetStore: dstStore, SourceStoreID: storeID,
		WindowStart: base.UnixNano(), WindowEnd: base.Add(41 * time.Second).UnixNano(),
		CatalogTTL: time.Minute, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	if res1.Catalog.Version != ArchiveCatalogSummaryVersion {
		t.Fatalf("summarized catalog version = %d, want %d", res1.Catalog.Version, ArchiveCatalogSummaryVersion)
	}
	roDst, err := objstore.NewReadOnlyLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	arch1, err := OpenArchive(ctx, roDst, ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	for _, tid := range rareIDs {
		if got, err := arch1.FindTraceContext(ctx, tid); err != nil || len(got) != 1 {
			t.Fatalf("rare trace %s lost: len=%d err=%v", tid, len(got), err)
		}
	}
	// Log timestamped outside [WindowStart, WindowEnd] remains queryable even when its trace's spans were dropped.
	outsideLogs, outsideMatched, err := arch1.QueryLogsLimitContext(ctx, LogQuery{
		MinTime: base.Add(45 * time.Second).UnixNano(),
		MaxTime: base.Add(55 * time.Second).UnixNano(),
		Limit:   10,
	})
	if err != nil || outsideMatched != 1 || len(outsideLogs) != 1 || outsideLogs[0].Body != "outside-window log" {
		t.Fatalf("outside-window log = (%d, matched=%d, err=%v), want 1", len(outsideLogs), outsideMatched, err)
	}
	// Never-written TraceID returns empty nil error (NOT ErrTraceSummarized).
	absentID := makeTraceID(0xee, 99)
	if got, err := arch1.FindTraceContext(ctx, absentID); err != nil || len(got) != 0 {
		t.Fatalf("absent trace = (%d, %v), want (0, nil)", len(got), err)
	}
	_ = arch1.Close()

	// 4. Re-summarizing an already-summarized archive must fail with ErrAlreadySummarized.
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: dstStore, TargetStore: srcStore, SourceStoreID: storeID, Now: func() time.Time { return now },
	}); !errors.Is(err, ErrAlreadySummarized) {
		t.Fatalf("already-summarized err = %v, want ErrAlreadySummarized", err)
	}

	// 5. Expired rollback must reject with ErrArchiveExpired.
	if _, err := RollbackArchiveCatalogAt(ctx, dstStore, storeID, 1, func() time.Time { return now.Add(2 * time.Minute) }); !errors.Is(err, ErrArchiveExpired) {
		t.Fatalf("expired rollback err = %v, want ErrArchiveExpired", err)
	}

	// 6. Flipping one byte in span.index rejects rollback before updating CURRENT.
	res2, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: srcStore, TargetStore: dstStore, SourceStoreID: storeID, Now: func() time.Time { return now },
	})
	if err != nil || res2.Catalog.Generation != 2 {
		t.Fatalf("gen 2 build = (%+v, %v)", res2.Catalog, err)
	}
	seg1Key := res1.Catalog.Segments[0].ObjectKey
	segRaw, err := readObjectBytes(ctx, dstStore, seg1Key, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	cr1 := OpenColdSegmentReader(dstStore, res1.Catalog, res1.Catalog.Segments[0], func() time.Time { return now })
	segMeta, err := cr1.Meta(ctx)
	cr1.DecRef()
	if err != nil {
		t.Fatal(err)
	}
	spanIdxBlk := segMeta.Blocks[colSpanIndex]
	if spanIdxBlk.Length == 0 {
		t.Fatal("expected non-empty span.index block")
	}
	corruptSeg := slices.Clone(segRaw)
	corruptSeg[spanIdxBlk.Offset] ^= 0xff
	if err := dstStore.Put(ctx, seg1Key, bytes.NewReader(corruptSeg), int64(len(corruptSeg))); err != nil {
		t.Fatal(err)
	}
	if _, err := RollbackArchiveCatalogAt(ctx, dstStore, storeID, 1, func() time.Time { return now }); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("corrupt span.index rollback err = %v, want ErrCorruptSegment", err)
	}

	// 7. Tampering historical catalog v-1.json fails checksum check against v-1.ptr.json.
	if err := dstStore.Put(ctx, seg1Key, bytes.NewReader(segRaw), int64(len(segRaw))); err != nil {
		t.Fatal(err)
	}
	v1Key := ArchiveCatalogVersionKey(storeID, 1)
	badCat := *res1.Catalog
	badCat.Summary = nil
	badCatBytes, _ := json.Marshal(&badCat)
	if err := dstStore.Put(ctx, v1Key, bytes.NewReader(badCatBytes), int64(len(badCatBytes))); err != nil {
		t.Fatal(err)
	}
	if _, err := RollbackArchiveCatalogAt(ctx, dstStore, storeID, 1, func() time.Time { return now }); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("tampered catalog rollback err = %v, want ErrArchiveCorrupt", err)
	}

	// 8. Lock acquisition is independent of TMPDIR, propagates file errors, and retained multi-span
	// traces with zero logs under OmittedCapped return nil logs (never ErrTraceUncertainInSummary).
	t.Setenv("TMPDIR", t.TempDir())
	unlockCheck, err := acquireTargetBuildLock(ctx, dstStore, storeID)
	if err != nil {
		t.Fatalf("acquireTargetBuildLock under new TMPDIR: %v", err)
	}
	unlockCheck()
	if _, err := os.Stat(filepath.Join(dstDir, "stores", storeID, "catalog", ".archive.lock")); err != nil {
		t.Fatalf("expected lock file in store dir: %v", err)
	}

	blockedDir := t.TempDir()
	blockedStore, err := objstore.NewLocalStore(blockedDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(blockedDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(blockedDir, 0o755) })
	if _, err := acquireTargetBuildLock(ctx, blockedStore, storeID); err == nil {
		t.Fatal("expected lock error on read-only directory")
	}

	// Read-only target store must fail with ErrReadOnly without creating lock dirs/files.
	roOnlyDir := t.TempDir()
	roOnlyStore, err := objstore.NewReadOnlyLocalStore(roOnlyDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquireTargetBuildLock(ctx, roOnlyStore, storeID); !errors.Is(err, objstore.ErrReadOnly) {
		t.Fatalf("acquireTargetBuildLock on ReadOnlyLocalStore err = %v, want ErrReadOnly", err)
	}
	if entries, err := os.ReadDir(roOnlyDir); err != nil || len(entries) != 0 {
		t.Fatalf("ReadOnlyLocalStore mutated on lock attempt: entries=%v err=%v", entries, err)
	}

	// Capped omission set + HasDroppedLogs on a retained 2-span trace with 0 logs returns (nil, nil).
	cappedDir := t.TempDir()
	cappedStore, err := objstore.NewLocalStore(cappedDir)
	if err != nil {
		t.Fatal(err)
	}
	cappedTID := makeTraceID(0x91, 1)
	cappedDroppedTID := makeTraceID(0x91, 2)
	cappedSpans := []model.Span{
		{TraceID: cappedTID, SpanID: makeSpanID(1), ServiceName: "api", Name: "GET /ok", StartTime: base.UnixNano(), EndTime: base.Add(200 * time.Millisecond).UnixNano(), Status: model.StatusError},
		{TraceID: cappedTID, SpanID: makeSpanID(2), ParentSpanID: makeSpanID(1), ServiceName: "db", Name: "SELECT", StartTime: base.UnixNano(), EndTime: base.Add(50 * time.Millisecond).UnixNano(), Status: model.StatusOk},
	}
	for i := range 6 {
		cappedSpans = append(cappedSpans, model.Span{
			TraceID: makeTraceID(0x91, uint16(i+2)), SpanID: makeSpanID(byte(i + 3)), ServiceName: "api", Name: "GET /ok",
			StartTime: base.UnixNano(), EndTime: base.Add(5 * time.Millisecond).UnixNano(), Status: model.StatusOk,
		})
	}
	cappedStoreID, _ := publishArchiveFixture(t, cappedStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{
		spans: cappedSpans,
		logs:  []model.LogRecord{{Timestamp: base.UnixNano(), TraceID: cappedDroppedTID, SpanID: makeSpanID(3), ServiceName: "api", Body: "dropped"}},
	}})
	cappedTargetDir := t.TempDir()
	cappedTarget, err := objstore.NewLocalStore(cappedTargetDir)
	if err != nil {
		t.Fatal(err)
	}
	sumRes, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore: cappedStore, TargetStore: cappedTarget, SourceStoreID: cappedStoreID, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Mark summary as OmittedCapped and verify retained 2-span cappedTID returns empty logs cleanly.
	modSum := *sumRes.Summary
	modSum.OmittedCapped = true
	modSumBytes, _ := json.Marshal(&modSum)
	if err := cappedTarget.Put(ctx, sumRes.Catalog.Summary.SummaryKey, bytes.NewReader(modSumBytes), int64(len(modSumBytes))); err != nil {
		t.Fatal(err)
	}
	modCat := *sumRes.Catalog
	modCat.Summary.SummaryCRC32 = crc32.Checksum(modSumBytes, segCastagnoli)
	modCatBytes, _ := json.Marshal(&modCat)
	modCatKey := ArchiveCatalogVersionKey(cappedStoreID, modCat.Generation)
	if err := cappedTarget.Put(ctx, modCatKey, bytes.NewReader(modCatBytes), int64(len(modCatBytes))); err != nil {
		t.Fatal(err)
	}
	modPtr := ArchivePointer{
		Version: ArchiveCatalogSummaryVersion, StoreID: cappedStoreID, Generation: modCat.Generation,
		CatalogKey: modCatKey, PublishedAt: modCat.PublishedAt, CRC32: crc32.Checksum(modCatBytes, segCastagnoli),
	}
	modPtrBytes, _ := json.Marshal(&modPtr)
	if err := cappedTarget.Put(ctx, ArchiveCatalogCurrentKey(cappedStoreID), bytes.NewReader(modPtrBytes), int64(len(modPtrBytes))); err != nil {
		t.Fatal(err)
	}
	cappedArch, err := OpenArchive(ctx, cappedTarget, ArchiveOptions{StoreID: cappedStoreID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer cappedArch.Close()
	if logs, err := cappedArch.FindTraceLogsContext(ctx, cappedTID); err != nil || len(logs) != 0 {
		t.Fatalf("retained 2-span 0-log trace under OmittedCapped = (%d, %v), want (0, nil)", len(logs), err)
	}
}

func TestRollbackPreventsRetentionAndDeferredColdDeletion(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	storeDir := t.TempDir()
	store, err := objstore.NewLocalStore(storeDir)
	if err != nil {
		t.Fatal(err)
	}

	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		RetentionDuration:           30 * time.Minute,
		ColdTierAfter:               time.Minute,
		ObjStore:                    store,
		PublishCatalog:              true,
		CatalogRetainVersions:       4,
		DisableBackgroundCompaction: true,
		Now:                         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	oldTID := makeTraceID(0xa1, 1)
	newTID := makeTraceID(0xa1, 2)
	oldTime := now.Add(-2 * time.Hour)
	newTime := now.Add(-5 * time.Minute)

	if err := eng.WriteSpans(ctx, []model.Span{{
		TraceID: oldTID, SpanID: makeSpanID(1), ServiceName: "checkout", Name: "POST /old",
		StartTime: oldTime.UnixNano(), EndTime: oldTime.Add(5 * time.Millisecond).UnixNano(), Status: model.StatusOk,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteSpans(ctx, []model.Span{{
		TraceID: newTID, SpanID: makeSpanID(2), ServiceName: "checkout", Name: "POST /new",
		StartTime: newTime.UnixNano(), EndTime: newTime.Add(5 * time.Millisecond).UnixNano(), Status: model.StatusOk,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	if tiered, err := eng.TierColdSegments(ctx, now); err != nil || tiered != 2 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	cat1, err := eng.PublishArchiveCatalog(ctx)
	if err != nil || cat1.Generation != 1 || len(cat1.Segments) != 2 {
		t.Fatalf("PublishArchiveCatalog gen 1: cat=%+v err=%v", cat1, err)
	}
	expiredKey := cat1.Segments[0].ObjectKey

	// Hold an active reader reference on the expiring cold segment so retention
	// publishes gen 2 while deferring deletion of expiredKey until reader release.
	eng.mu.RLock()
	var held *ColdSegmentReader
	for _, cr := range eng.coldSegments {
		if cr.manifestSeg.ObjectKey == expiredKey {
			if !cr.IncRef() {
				eng.mu.RUnlock()
				t.Fatal("failed to pin cold segment reader")
			}
			held = cr
			break
		}
	}
	eng.mu.RUnlock()
	if held == nil {
		t.Fatalf("cold segment %s not found", expiredKey)
	}

	removed, err := eng.EnforceRetention(now)
	if err != nil || removed != 1 {
		held.DecRef()
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}

	// Roll back CURRENT to generation 1 before the slow reader releases its ref.
	rolled, err := RollbackArchiveCatalogAt(ctx, store, eng.StoreID(), 1, func() time.Time { return now })
	if err != nil || rolled.Generation != 1 {
		held.DecRef()
		t.Fatalf("RollbackArchiveCatalogAt gen 1: rolled=%+v err=%v", rolled, err)
	}

	// Release the slow reader, triggering deferred async cold deletion via coldDeleteLoop.
	held.DecRef()

	// Also call deleteColdObjects synchronously on expiredKey to exercise both paths.
	if err := eng.deleteColdObjects([]string{expiredKey}); err != nil {
		t.Fatalf("deleteColdObjects while referenced by CURRENT: %v", err)
	}
	// Give coldDeleteLoop time to process the async queue entry, then verify expiredKey survived.
	time.Sleep(100 * time.Millisecond)
	if _, err := store.Stat(ctx, expiredKey); err != nil {
		t.Fatalf("rollback-referenced cold object %s was deleted: %v", expiredKey, err)
	}

	arch, err := OpenArchive(ctx, store, ArchiveOptions{StoreID: eng.StoreID(), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("OpenArchive after rollback + deferred delete: %v", err)
	}
	defer arch.Close()
	got, err := arch.FindTraceContext(ctx, oldTID)
	if err != nil || len(got) != 1 {
		t.Fatalf("rolled-back archive FindTraceContext(%s) = (%d, %v), want (1, nil)", oldTID, len(got), err)
	}
}

func TestPreserveLegacyCatalogPointerRejectsTampering(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour)

	srcStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spans := []model.Span{
		{TraceID: makeTraceID(0xb1, 1), SpanID: makeSpanID(1), ServiceName: "api", Name: "GET /ok", StartTime: base.UnixNano(), EndTime: base.Add(5 * time.Millisecond).UnixNano(), Status: model.StatusOk},
		{TraceID: makeTraceID(0xb1, 2), SpanID: makeSpanID(2), ServiceName: "api", Name: "GET /ok", StartTime: base.UnixNano(), EndTime: base.Add(200 * time.Millisecond).UnixNano(), Status: model.StatusError},
	}
	srcID, _ := publishArchiveFixture(t, srcStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: spans}})
	dstID, _ := publishArchiveFixture(t, dstStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: spans}})

	// Simulate pre-P19 layout (no v-1.ptr.json) and tamper v-1.json.
	if err := dstStore.Delete(ctx, ArchiveCatalogPointerVersionKey(dstID, 1)); err != nil {
		t.Fatal(err)
	}
	v1Key := ArchiveCatalogVersionKey(dstID, 1)
	raw, err := readObjectBytes(ctx, dstStore, v1Key, maxArchiveCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, ' ')
	if err := dstStore.Put(ctx, v1Key, bytes.NewReader(raw), int64(len(raw))); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: srcID,
		TargetStore:   dstStore,
		TargetStoreID: dstID,
		Now:           func() time.Time { return now },
	}); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("tampered legacy target BuildSummarizedArchive err = %v, want ErrArchiveCorrupt", err)
	}

	// Also verify changing only legacy CURRENT pointer version (with valid CRC) is rejected.
	if err := dstStore.Put(ctx, v1Key, bytes.NewReader(raw[:len(raw)-1]), int64(len(raw)-1)); err != nil {
		t.Fatal(err)
	}
	curKey := ArchiveCatalogCurrentKey(dstID)
	curRaw, err := readObjectBytes(ctx, dstStore, curKey, maxArchivePointerBytes)
	if err != nil {
		t.Fatal(err)
	}
	var badPtr ArchivePointer
	if err := json.Unmarshal(curRaw, &badPtr); err != nil {
		t.Fatal(err)
	}
	badPtr.Version = ArchiveCatalogSummaryVersion
	badPtrBytes, _ := json.Marshal(&badPtr)
	if err := dstStore.Put(ctx, curKey, bytes.NewReader(badPtrBytes), int64(len(badPtrBytes))); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: srcID,
		TargetStore:   dstStore,
		TargetStoreID: dstID,
		Now:           func() time.Time { return now },
	}); !errors.Is(err, ErrArchiveCorrupt) {
		t.Fatalf("version-mismatched legacy pointer BuildSummarizedArchive err = %v, want ErrArchiveCorrupt", err)
	}
}

func TestReopenedWriterAfterRollbackPreservesSummaryHistory(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour)

	writerDataDir := t.TempDir()
	srcStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var spans []model.Span
	for i := range 20 {
		spans = append(spans, model.Span{
			TraceID: makeTraceID(0xc1, uint16(i+1)), SpanID: makeSpanID(1),
			ServiceName: "checkout", Name: "POST /orders",
			StartTime: base.Add(time.Duration(i) * time.Second).UnixNano(),
			EndTime:   base.Add(time.Duration(i)*time.Second + 10*time.Millisecond).UnixNano(),
			Status:    model.StatusOk,
		})
	}
	spans = append(spans, model.Span{
		TraceID: makeTraceID(0xc1, 99), SpanID: makeSpanID(1),
		ServiceName: "checkout", Name: "POST /orders",
		StartTime: base.Add(30 * time.Second).UnixNano(),
		EndTime:   base.Add(30*time.Second + 200*time.Millisecond).UnixNano(),
		Status:    model.StatusError,
	})

	srcID, _ := publishArchiveFixture(t, srcStore, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: spans}})

	openWriter := func() *Engine {
		eng, err := Open(writerDataDir, Options{
			SyncMode:                    wal.SyncOff,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Minute,
			ObjStore:                    store,
			PublishCatalog:              true,
			DisableBackgroundCompaction: true,
			Now:                         func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return eng
	}

	eng := openWriter()
	if err := eng.WriteSpans(ctx, spans); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(ctx, now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments gen 1: tiered=%d err=%v", tiered, err)
	}
	cat1, err := eng.PublishArchiveCatalog(ctx)
	if err != nil || cat1.Generation != 1 {
		t.Fatalf("PublishArchiveCatalog gen 1: cat=%+v err=%v", cat1, err)
	}
	storeID := eng.StoreID()
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Create summarized generation 2 in the same store, then roll back CURRENT to generation 1.
	sumRes, err := BuildSummarizedArchive(ctx, SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: srcID,
		TargetStore:   store,
		TargetStoreID: storeID,
		Now:           func() time.Time { return now },
	})
	if err != nil || sumRes.Catalog.Generation != 2 {
		t.Fatalf("BuildSummarizedArchive: res=%+v err=%v", sumRes.Catalog, err)
	}
	if _, err := RollbackArchiveCatalogAt(ctx, store, storeID, 1, func() time.Time { return now }); err != nil {
		t.Fatalf("RollbackArchiveCatalogAt gen 1: %v", err)
	}

	// Seed a distinct object at the legacy segment-2 path to verify TierColdSegments also
	// refuses to overwrite an existing distinct cold segment object.
	legacySeg2Key := coldObjectKey(storeID, 2)
	sentinel := []byte("pre-existing-cold-object-sentinel")
	if err := store.Put(ctx, legacySeg2Key, bytes.NewReader(sentinel), int64(len(sentinel))); err != nil {
		t.Fatal(err)
	}

	// Reopen the original writer, ingest and tier a new segment, and publish.
	eng2 := openWriter()
	if err := eng2.WriteSpans(ctx, []model.Span{{
		TraceID: makeTraceID(0xc2, 1), SpanID: makeSpanID(1),
		ServiceName: "checkout", Name: "POST /after-rollback",
		StartTime: base.Add(time.Minute).UnixNano(),
		EndTime:   base.Add(time.Minute + 5*time.Millisecond).UnixNano(),
		Status:    model.StatusOk,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := eng2.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng2.TierColdSegments(ctx, now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments reopened writer: tiered=%d err=%v", tiered, err)
	}
	cat3, err := eng2.PublishArchiveCatalog(ctx)
	if err != nil {
		t.Fatalf("PublishArchiveCatalog reopened writer: %v", err)
	}
	if cat3.Generation != 3 {
		t.Fatalf("reopened writer catalog generation = %d, want 3 (must not overwrite summary gen 2)", cat3.Generation)
	}
	if err := eng2.Close(); err != nil {
		t.Fatal(err)
	}

	// Sentinel at legacy segment-2 path must remain untouched.
	gotSentinel, err := readObjectBytes(ctx, store, legacySeg2Key, 1024)
	if err != nil || !bytes.Equal(gotSentinel, sentinel) {
		t.Fatalf("existing cold object %s was overwritten: got=%q err=%v", legacySeg2Key, gotSentinel, err)
	}

	// Rolling back to summarized generation 2 must still succeed and remain summarized.
	rolled2, err := RollbackArchiveCatalogAt(ctx, store, storeID, 2, func() time.Time { return now })
	if err != nil {
		t.Fatalf("RollbackArchiveCatalogAt gen 2 after writer publish: %v", err)
	}
	if rolled2.Version != ArchiveCatalogSummaryVersion || rolled2.Summary == nil {
		t.Fatalf("generation 2 lost summary metadata: %+v", rolled2)
	}
}

func TestArchiveLockHonorsContextCancellationAndClose(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Minute,
		ObjStore:                    store,
		PublishCatalog:              true,
		DisableBackgroundCompaction: true,
		Now:                         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Hold the local archive lock externally.
	extUnlock, err := store.LockFile(pathLockKeyForCatalog(eng.StoreID()))
	if err != nil {
		t.Fatal(err)
	}
	defer extUnlock()

	pubCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := eng.PublishArchiveCatalog(pubCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("PublishArchiveCatalog under held lock err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("PublishArchiveCatalog took %v to honor 100ms timeout", elapsed)
	}

	// Verify a second queued publisher on the same engine honors its own deadline
	// without waiting for the first publisher, and Close() unblocks cleanly.
	pub1Ctx, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	pubDone := make(chan error, 1)
	go func() {
		_, err := eng.PublishArchiveCatalog(pub1Ctx)
		pubDone <- err
	}()
	time.Sleep(30 * time.Millisecond)

	pub2Ctx, cancel2 := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel2()
	qStart := time.Now()
	if _, err := eng.PublishArchiveCatalog(pub2Ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued PublishArchiveCatalog err = %v, want context.DeadlineExceeded", err)
	}
	if qElapsed := time.Since(qStart); qElapsed > 500*time.Millisecond {
		t.Fatalf("queued PublishArchiveCatalog took %v to honor 50ms deadline", qElapsed)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- eng.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Engine.Close under held archive lock: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Engine.Close hung while archive lock was held externally")
	}
	select {
	case err := <-pubDone:
		if err == nil {
			t.Fatal("expected PublishArchiveCatalog to fail on Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PublishArchiveCatalog did not unblock on Engine.Close")
	}
}
