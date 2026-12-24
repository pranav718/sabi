package storage_test

import (
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wal"
)

func TestRetentionReplayCrossFileArchiveScenarios(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	seg1Start := now.Add(-4 * time.Hour)
	seg2Start := now.Add(-3 * time.Hour)

	objDir := t.TempDir()
	rwStore, err := objstore.NewLocalStore(objDir)
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}

	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  4 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    rwStore,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	makeID := func(b byte) model.TraceID {
		return model.TraceID{0x5a, 0xb1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, b}
	}
	makeSID := func(b byte) model.SpanID {
		return model.SpanID{0, 0, 0, 0, 0, 0, 0, b}
	}

	// (a) Late-error cross-file trace: healthy root + child in segment 1, late error child in segment 2.
	lateErrTID := makeID(1)
	lateRootID := makeSID(11)
	lateMidID := makeSID(12)
	lateErrID := makeSID(13)

	// (b1) Rare cross-file trace (root-first): root in segment 1, child in segment 2.
	rareRootFirstTID := makeID(2)
	rareRF_RootID := makeSID(21)
	rareRF_ChildID := makeSID(22)

	// (b2) Rare cross-file trace (child-first): child in segment 1, root in segment 2.
	rareChildFirstTID := makeID(3)
	rareCF_RootID := makeSID(31)
	rareCF_ChildID := makeSID(32)

	// (c) Ambiguous / incomplete orphan trace across segments (missing root).
	orphanTID := makeID(4)
	missingRootID := makeSID(99)
	orphanChild1ID := makeSID(41)
	orphanChild2ID := makeSID(42)

	// Routine background span in each segment so segments represent real multi-trace cold files.
	routine1TID := makeID(101)
	routine2TID := makeID(102)

	seg1Spans := []model.Span{
		{
			TraceID: routine1TID, SpanID: makeSID(101),
			ServiceName: "gateway", Name: "POST /checkout", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.UnixNano(), EndTime: seg1Start.Add(20 * time.Millisecond).UnixNano(),
		},
		{
			TraceID: lateErrTID, SpanID: lateRootID,
			ServiceName: "gateway", Name: "POST /checkout", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.Add(time.Second).UnixNano(), EndTime: seg1Start.Add(time.Second + 25*time.Millisecond).UnixNano(),
		},
		{
			TraceID: lateErrTID, SpanID: lateMidID, ParentSpanID: lateRootID,
			ServiceName: "checkout", Name: "POST /orders", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.Add(time.Second + 2*time.Millisecond).UnixNano(), EndTime: seg1Start.Add(time.Second + 22*time.Millisecond).UnixNano(),
		},
		{
			TraceID: rareRootFirstTID, SpanID: rareRF_RootID,
			ServiceName: "billing-admin", Name: "POST /backfill", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.Add(2 * time.Second).UnixNano(), EndTime: seg1Start.Add(2*time.Second + 80*time.Millisecond).UnixNano(),
		},
		{
			TraceID: rareChildFirstTID, SpanID: rareCF_ChildID, ParentSpanID: rareCF_RootID,
			ServiceName: "tax-reconcile", Name: "POST /adjust", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.Add(3*time.Second + 5*time.Millisecond).UnixNano(), EndTime: seg1Start.Add(3*time.Second + 35*time.Millisecond).UnixNano(),
		},
		{
			TraceID: orphanTID, SpanID: orphanChild1ID, ParentSpanID: missingRootID,
			ServiceName: "inventory", Name: "POST /reserve", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg1Start.Add(4 * time.Second).UnixNano(), EndTime: seg1Start.Add(4*time.Second + 15*time.Millisecond).UnixNano(),
		},
	}

	seg2Spans := []model.Span{
		{
			TraceID: routine2TID, SpanID: makeSID(102),
			ServiceName: "gateway", Name: "POST /checkout", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg2Start.UnixNano(), EndTime: seg2Start.Add(20 * time.Millisecond).UnixNano(),
		},
		{
			TraceID: lateErrTID, SpanID: lateErrID, ParentSpanID: lateMidID,
			ServiceName: "payments", Name: "POST /charge", Kind: model.SpanKindServer, Status: model.StatusError,
			StatusMsg: "upstream timeout",
			StartTime: seg2Start.Add(time.Second).UnixNano(), EndTime: seg2Start.Add(time.Second + 18*time.Millisecond).UnixNano(),
		},
		{
			TraceID: rareRootFirstTID, SpanID: rareRF_ChildID, ParentSpanID: rareRF_RootID,
			ServiceName: "ledger-audit", Name: "POST /reconcile", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg2Start.Add(2 * time.Second).UnixNano(), EndTime: seg2Start.Add(2*time.Second + 30*time.Millisecond).UnixNano(),
		},
		{
			TraceID: rareChildFirstTID, SpanID: rareCF_RootID,
			ServiceName: "billing-admin", Name: "POST /backfill", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg2Start.Add(3 * time.Second).UnixNano(), EndTime: seg2Start.Add(3*time.Second + 90*time.Millisecond).UnixNano(),
		},
		{
			TraceID: orphanTID, SpanID: orphanChild2ID, ParentSpanID: orphanChild1ID,
			ServiceName: "shipping", Name: "POST /rates", Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime: seg2Start.Add(4 * time.Second).UnixNano(), EndTime: seg2Start.Add(4*time.Second + 12*time.Millisecond).UnixNano(),
		},
	}

	for _, batch := range [][]model.Span{seg1Spans, seg2Spans} {
		if err := eng.WriteSpans(ctx, batch); err != nil {
			t.Fatalf("WriteSpans: %v", err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		t.Fatalf("TierColdSegments: %v", err)
	}
	if tiered != 2 {
		t.Fatalf("tiered = %d, want 2", tiered)
	}
	cat, err := eng.PublishArchiveCatalog(ctx)
	if err != nil {
		t.Fatalf("PublishArchiveCatalog: %v", err)
	}
	storeID := eng.StoreID()
	if err := eng.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	if len(cat.Segments) != 2 {
		t.Fatalf("catalog segments = %d, want 2", len(cat.Segments))
	}

	roStore, err := objstore.NewReadOnlyLocalStore(objDir)
	if err != nil {
		t.Fatalf("NewReadOnlyLocalStore: %v", err)
	}

	arch, err := storage.OpenArchive(ctx, roStore, storage.ArchiveOptions{
		StoreID: storeID,
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("OpenArchive: %v", err)
	}
	defer arch.Close()

	exec := query.NewExecutor(arch)

	// (a) Late-error cross-file trace: status=error locates trace, FindTrace/trace_id returns all 3 spans.
	errRes, err := exec.Execute("status=error", query.ExecOptions{})
	if err != nil {
		t.Fatalf("Execute status=error: %v", err)
	}
	if len(errRes.Spans) != 1 || errRes.Spans[0].TraceID != lateErrTID || errRes.Spans[0].SpanID != lateErrID {
		t.Fatalf("status=error spans = %+v, want single late error span", errRes.Spans)
	}

	lateSpans, err := arch.FindTrace(errRes.Spans[0].TraceID)
	if err != nil {
		t.Fatalf("FindTrace(lateErr): %v", err)
	}
	if len(lateSpans) != 3 {
		t.Fatalf("FindTrace(lateErr) len = %d, want 3", len(lateSpans))
	}
	lateQRes, err := exec.Execute("trace_id="+lateErrTID.String(), query.ExecOptions{})
	if err != nil {
		t.Fatalf("Execute trace_id(lateErr): %v", err)
	}
	if len(lateQRes.Spans) != 3 || lateQRes.Matched != 3 {
		t.Fatalf("query trace_id(lateErr) = %d (matched %d), want 3", len(lateQRes.Spans), lateQRes.Matched)
	}
	lateTree := trace.BuildTree(lateSpans)
	if len(lateTree.Roots) != 1 || lateTree.OrphanCount != 0 || lateTree.CycleCount != 0 || lateTree.TotalSpans != 3 {
		t.Fatalf("late error tree incomplete: roots=%d orphans=%d cycles=%d total=%d",
			len(lateTree.Roots), lateTree.OrphanCount, lateTree.CycleCount, lateTree.TotalSpans)
	}
	if lateTree.Roots[0].Span.SpanID != lateRootID || lateTree.Roots[0].Span.Status != model.StatusOk {
		t.Fatalf("unexpected late error root: %+v", lateTree.Roots[0].Span)
	}

	// (b) Rare cross-file traces: both root-first and child-first flush orders stitch cleanly.
	rareCases := []struct {
		name   string
		tid    model.TraceID
		rootID model.SpanID
	}{
		{name: "root-first", tid: rareRootFirstTID, rootID: rareRF_RootID},
		{name: "child-first", tid: rareChildFirstTID, rootID: rareCF_RootID},
	}
	for _, tc := range rareCases {
		got, err := arch.FindTrace(tc.tid)
		if err != nil {
			t.Fatalf("FindTrace(%s): %v", tc.name, err)
		}
		if len(got) != 2 {
			t.Fatalf("FindTrace(%s) len = %d, want 2", tc.name, len(got))
		}
		qRes, err := exec.Execute("trace_id="+tc.tid.String(), query.ExecOptions{})
		if err != nil {
			t.Fatalf("Execute trace_id(%s): %v", tc.name, err)
		}
		if len(qRes.Spans) != 2 || qRes.Matched != 2 {
			t.Fatalf("query trace_id(%s) len = %d (matched %d), want 2", tc.name, len(qRes.Spans), qRes.Matched)
		}
		tree := trace.BuildTree(got)
		if len(tree.Roots) != 1 || tree.OrphanCount != 0 || tree.CycleCount != 0 || tree.TotalSpans != 2 {
			t.Fatalf("%s tree incomplete: roots=%d orphans=%d cycles=%d total=%d",
				tc.name, len(tree.Roots), tree.OrphanCount, tree.CycleCount, tree.TotalSpans)
		}
		if tree.Roots[0].Span.SpanID != tc.rootID {
			t.Fatalf("%s root = %s, want %s", tc.name, tree.Roots[0].Span.SpanID, tc.rootID)
		}
	}
	rareSvcRes, err := exec.Execute(`service=billing-admin name="POST /backfill"`, query.ExecOptions{})
	if err != nil {
		t.Fatalf("Execute rare service query: %v", err)
	}
	if len(rareSvcRes.Spans) != 2 {
		t.Fatalf("rare service query returned %d spans, want 2", len(rareSvcRes.Spans))
	}

	// (c) Ambiguous / incomplete orphan trace across segments: preserved intact without dropping or erroring.
	orphanSpans, err := arch.FindTrace(orphanTID)
	if err != nil {
		t.Fatalf("FindTrace(orphan): %v", err)
	}
	if len(orphanSpans) != 2 {
		t.Fatalf("FindTrace(orphan) len = %d, want 2", len(orphanSpans))
	}
	orphanQRes, err := exec.Execute("trace_id="+orphanTID.String(), query.ExecOptions{})
	if err != nil {
		t.Fatalf("Execute trace_id(orphan): %v", err)
	}
	if len(orphanQRes.Spans) != 2 || orphanQRes.Matched != 2 {
		t.Fatalf("query trace_id(orphan) len = %d (matched %d), want 2", len(orphanQRes.Spans), orphanQRes.Matched)
	}
	orphanTree := trace.BuildTree(orphanSpans)
	if orphanTree.TotalSpans != 2 || orphanTree.OrphanCount != 1 || len(orphanTree.Roots) != 1 || !orphanTree.Roots[0].Orphan {
		t.Fatalf("unexpected orphan tree: total=%d orphans=%d roots=%d rootOrphan=%v",
			orphanTree.TotalSpans, orphanTree.OrphanCount, len(orphanTree.Roots), orphanTree.Roots[0].Orphan)
	}
}
