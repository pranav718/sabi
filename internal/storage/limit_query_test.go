package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func TestColdQuerySpansLimitSkipsExtraGranulesAndSegments(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	makeBatch := func(segBase int) []model.Span {
		spans := make([]model.Span, SpanGranuleRows+16)
		for i := range spans {
			spans[i] = model.Span{
				TraceID:     model.TraceID{0: byte(segBase), 14: byte(i >> 8), 15: byte(i)},
				SpanID:      model.SpanID{0: byte(segBase), 6: byte(i >> 8), 7: byte(i + 1)},
				ServiceName: "checkout",
				Name:        "order",
				StartTime:   int64(1000 + segBase*10000 + i),
				EndTime:     int64(1050 + segBase*10000 + i),
				Status:      model.StatusOk,
			}
		}
		return spans
	}

	dir1, meta1, err := WriteSegmentData(root, 1, makeBatch(1), nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir2, meta2, err := WriteSegmentData(root, 2, makeBatch(2), nil, nil, 2, 2)
	if err != nil {
		t.Fatal(err)
	}

	cr1 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(dir1), segmentDataFile),
		SpanCount: meta1.SpanCount, MinTime: meta1.MinTime, MaxTime: meta1.MaxTime, Tier: TierCold,
	})
	cr2 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(dir2), segmentDataFile),
		SpanCount: meta2.SpanCount, MinTime: meta2.MinTime, MaxTime: meta2.MaxTime, Tier: TierCold,
	})

	ctx := t.Context()
	if _, err := cr1.SpanIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cr2.SpanIndex(ctx); err != nil {
		t.Fatal(err)
	}

	// Single-segment limit=5 must only issue 1 coalesced range read for granule 0.
	calls := store.rngCalls.Load()
	expr := index.Eq("service", "checkout")
	got, matched, err := cr1.QuerySpansLimit(ctx, 0, 0, &expr, 5)
	if err != nil || len(got) != 5 || matched != int(meta1.SpanCount) {
		t.Fatalf("cr1 QuerySpansLimit: err=%v len=%d matched=%d", err, len(got), matched)
	}
	if delta := store.rngCalls.Load() - calls; delta != 1 {
		t.Fatalf("expected 1 range read for limit=5 in granule 0, got %d", delta)
	}

	// Multi-tier Engine limit=5 satisfied by cr1 must perform 0 column reads on cr2.
	e := &Engine{
		active:       NewMemtable(),
		coldSegments: []*ColdSegmentReader{cr1, cr2},
	}
	calls = store.rngCalls.Load()
	got, matched, err = e.QuerySpansLimitContext(ctx, 0, 0, &expr, 5)
	if err != nil || len(got) != 5 || matched != int(meta1.SpanCount+meta2.SpanCount) {
		t.Fatalf("engine QuerySpansLimit: err=%v len=%d matched=%d", err, len(got), matched)
	}
	if delta := store.rngCalls.Load() - calls; delta != 1 {
		t.Fatalf("expected 1 total cold range read across 2 segments for limit=5, got %d", delta)
	}

	// Unfiltered limit=0 returns 0 spans, exact total count, and 0 range reads.
	calls = store.rngCalls.Load()
	got, matched, err = e.QuerySpansLimitContext(ctx, 0, 0, nil, 0)
	if err != nil || len(got) != 0 || matched != int(meta1.SpanCount+meta2.SpanCount) {
		t.Fatalf("limit=0: err=%v len=%d matched=%d", err, len(got), matched)
	}
	if store.rngCalls.Load() != calls {
		t.Fatalf("expected 0 range reads for unfiltered count-only limit=0, got %d", store.rngCalls.Load()-calls)
	}
}

func TestEngineQuerySpansLimitAcrossTiersAndTimeFilter(t *testing.T) {
	e, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	for i := range 6 {
		sp := model.Span{
			TraceID:     model.TraceID{byte(i + 1)},
			SpanID:      model.SpanID{byte(i + 1)},
			ServiceName: "api",
			Name:        "req",
			StartTime:   int64(100 + i*100),
			EndTime:     int64(110 + i*100),
			Status:      model.StatusOk,
		}
		if err := e.WriteSpans(t.Context(), []model.Span{sp}); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			if err := e.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}

	expr := index.Eq("service", "api")
	got, matched, err := e.QuerySpansLimitContext(t.Context(), 200, 500, &expr, 2)
	if err != nil || len(got) != 2 || matched != 4 {
		t.Fatalf("time-filtered limit pushdown: err=%v len=%d matched=%d want matched=4", err, len(got), matched)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := e.QuerySpansLimitContext(canceled, 0, 0, nil, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestRecentRootsSearchByTimeWithinBudget(t *testing.T) {
	e, err := Open(t.TempDir(), Options{FlushBytes: 64 << 20, FlushInterval: time.Hour, SyncMode: wal.SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	write := func(spans []model.Span) {
		t.Helper()
		if err := e.WriteSpans(t.Context(), spans); err != nil {
			t.Fatal(err)
		}
		if err := e.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	root := func(i int) model.Span {
		return model.Span{
			TraceID: model.TraceID{byte(i >> 16), byte(i >> 8), byte(i)}, SpanID: model.SpanID{1},
			ServiceName: "web", Name: "checkout", StartTime: int64(i), EndTime: int64(i + 1),
		}
	}
	write([]model.Span{root(90000)})
	older := make([]model.Span, 17*SpanGranuleRows)
	for i := range older {
		older[i] = root(i + 1)
	}
	write(older)
	for _, start := range []int{5, 90001} {
		ids, _, err := e.RecentTraceIDsContext(t.Context(), root(start), 1, 1)
		if err != nil || len(ids) != 1 || ids[0] != root(start-1).TraceID {
			t.Fatalf("latest request before %d: %v, %v", start, ids, err)
		}
	}
}

func TestQueryViewExcludesIrrelevantSegments(t *testing.T) {
	e := new(Engine)
	for _, m := range []ManifestSegment{
		{ID: 1, MinTime: 1, MaxTime: 9, SpanCount: 1, LogCount: 1, MetricCount: 1},
		{ID: 2, MinTime: 2, MaxTime: 10, SpanCount: 1},
		{ID: 3, MinTime: 20, MaxTime: 21, LogCount: 1},
		{ID: 4, MinTime: 10, MaxTime: 20, MetricCount: 1},
		{ID: 5, MinTime: 21, MaxTime: 25, SpanCount: 1, LogCount: 1, MetricCount: 1},
		{ID: 6, MinTime: 10, MaxTime: 20},
	} {
		sr := &SegmentReader{meta: SegmentMeta{ID: m.ID, MinTime: m.MinTime, MaxTime: m.MaxTime, SpanCount: m.SpanCount, LogCount: m.LogCount, MetricCount: m.MetricCount}}
		sr.refs.Store(1)
		e.segments = append(e.segments, sr)
		e.coldSegments = append(e.coldSegments, NewColdSegmentReader(nil, m))
	}
	for _, tc := range []struct {
		signal     byte
		start, end int64
		want       []uint64
	}{
		{batchTagSpans, 10, 20, []uint64{2}},
		{batchTagLogs, 10, 20, []uint64{3}},
		{batchTagMetrics, 10, 20, []uint64{4}},
		{batchTagMetrics, 10, 10, []uint64{4}},
		{batchTagMetrics, 20, 20, []uint64{4}},
		{batchTagSpans, 0, 10, []uint64{1, 2}},
		{batchTagLogs, 20, 0, []uint64{3, 5}},
		{batchTagMetrics, 0, 0, []uint64{1, 4, 5}},
		{0, 0, 0, []uint64{1, 2, 3, 4, 5, 6}},
	} {
		local, cold, _, _, err := e.acquireQueryView(tc.signal, tc.start, tc.end)
		if err != nil || len(local) != len(tc.want) || len(cold) != len(tc.want) {
			t.Fatalf("%+v: got %d local and %d cold, err=%v", tc, len(local), len(cold), err)
		}
		for i, id := range tc.want {
			if local[i].meta.ID != id || cold[i].manifestSeg.ID != id {
				t.Errorf("%+v: index %d got local %d and cold %d", tc, i, local[i].meta.ID, cold[i].manifestSeg.ID)
			}
		}
		releaseSegments(local)
		releaseColdSegments(cold)
	}
	for i, sr := range e.segments {
		if sr.refs.Load() != 1 || e.coldSegments[i].refs.Load() != 1 {
			t.Fatal("unbalanced query references")
		}
	}
}

func TestQueryViewPreservesArchiveChecks(t *testing.T) {
	store := &archiveCatalogStore{cat: &ArchiveCatalog{ExpiresAt: 1}, now: func() time.Time { return time.Unix(1, 0) }}
	for _, m := range []ManifestSegment{
		{},
		{MinTime: 1, MaxTime: 99, SpanCount: 1, LogCount: 1, MetricCount: 1},
	} {
		cr := NewColdSegmentReader(store, m)
		e := &Engine{coldSegments: []*ColdSegmentReader{cr}}
		_, _, spans := e.QuerySpansLimitContext(t.Context(), 100, 0, nil, 1)
		_, _, logs := e.QueryLogsLimitContext(t.Context(), LogQuery{MinTime: 100, Limit: 1})
		_, _, metrics := e.QueryMetricsLimitContext(t.Context(), MetricQuery{MinTime: 100, Limit: 1})
		_, _, traces := e.FindTraceCandidatesContext(t.Context(), []model.TraceID{{1}}, 1, 1)
		for op, err := range map[string]error{"spans": spans, "logs": logs, "metrics": metrics, "traces": traces} {
			if !errors.Is(err, ErrArchiveExpired) {
				t.Errorf("%s: expected archive expiry for %+v, got %v", op, m, err)
			}
		}
		cr.DecRef()
		if n := cr.refs.Load(); n != 0 {
			t.Errorf("archive reader refs=%d", n)
		}
	}
}

func TestRecentRootsTiesAtLimit(t *testing.T) {
	e := &Engine{active: NewMemtable()}
	var spans []model.Span
	for i := 100; i > 0; i-- {
		spans = append(spans, model.Span{TraceID: model.TraceID{byte(i)}, StartTime: 10})
	}
	// An older duplicate must not displace the first root. A later one moves
	// a formerly excluded ID to the front without consuming an extra slot.
	spans = append(spans, model.Span{TraceID: model.TraceID{1}, StartTime: 9}, model.Span{TraceID: model.TraceID{100}, StartTime: 11})
	e.active.InsertSpans(1, spans)
	for _, limit := range []int{0, 1, 20, 100} {
		got, limited, err := e.RecentTraceIDsContext(t.Context(), model.Span{StartTime: 12}, 1, limit)
		if err != nil || len(got) != limit || limited != (limit < 100) {
			t.Fatalf("limit %d: %d IDs, limited=%v, err=%v", limit, len(got), limited, err)
		}
		for i, id := range got {
			want := byte(i)
			if i == 0 {
				want = 100
			}
			if id != (model.TraceID{want}) {
				t.Fatalf("limit %d, position %d: got %v, want %d", limit, i, id, want)
			}
		}
	}
}
