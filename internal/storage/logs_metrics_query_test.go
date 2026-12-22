package storage

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func TestSegmentReadLogsByRowsAndUnordered(t *testing.T) {
	dir := t.TempDir()
	logs := []model.LogRecord{
		{Timestamp: 100, ServiceName: "auth", Severity: model.SeverityInfo, Body: "login ok", TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, Attributes: []model.Attribute{model.StringAttr("k", "v0")}},
		{Timestamp: 200, ServiceName: "pay", Severity: model.SeverityError, Body: "card declined", TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, Attributes: []model.Attribute{model.StringAttr("k", "v1")}},
		{Timestamp: 300, ServiceName: "cart", Severity: model.SeverityWarn, Body: "slow redis", TraceID: model.TraceID{3}, SpanID: model.SpanID{3}, Attributes: []model.Attribute{model.StringAttr("k", "v2")}},
	}
	segDir, _, err := WriteSegmentData(dir, 1, nil, logs, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(segDir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	got, err := sr.ReadLogsByRows([]uint32{2, 0, 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Body != "slow redis" || got[1].Body != "login ok" || got[2].Body != "slow redis" {
		t.Fatalf("unexpected reordered logs: %+v", got)
	}
	got[0].Attributes[0].StrVal = "mutated"
	if got[2].Attributes[0].StrVal != "v2" {
		t.Fatalf("duplicate row lookup aliased attributes slice: %+v", got[2].Attributes)
	}
	if _, err := sr.ReadLogsByRows([]uint32{3}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("expected ErrCorruptSegment for out-of-range row, got %v", err)
	}
}

func TestQueryLogsAcrossTiersAndLimitPushdown(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	traceA := model.TraceID{0xaa, 1}
	coldDir1, meta1, err := WriteSegmentData(root, 1, nil, []model.LogRecord{
		{Timestamp: 1000, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe timeout", TraceID: traceA, SpanID: model.SpanID{1}},
		{ObservedTime: 1100, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe retry failed", TraceID: traceA, SpanID: model.SpanID{2}},
		{Timestamp: 1200, ServiceName: "auth", Severity: model.SeverityInfo, Body: "session issued", SpanID: model.SpanID{3}},
	}, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	coldDir2, meta2, err := WriteSegmentData(root, 2, nil, []model.LogRecord{
		{Timestamp: 2000, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe timeout secondary", SpanID: model.SpanID{4}},
	}, nil, 2, 2)
	if err != nil {
		t.Fatal(err)
	}

	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteLogs(t.Context(), []model.LogRecord{
		{Timestamp: 3000, ServiceName: "pay", Severity: model.SeverityError, Body: "stripe circuit open", TraceID: traceA, SpanID: model.SpanID{5}},
		{Timestamp: 3100, ServiceName: "edge", Severity: model.SeverityWarn, Body: "high latency", SpanID: model.SpanID{6}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(t.Context(), []model.LogRecord{
		{Timestamp: 4000, ServiceName: "pay", Severity: model.SeverityInfo, Body: "stripe recovered", SpanID: model.SpanID{7}},
	}); err != nil {
		t.Fatal(err)
	}

	cr1 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(coldDir1), segmentDataFile),
		LogCount:  meta1.LogCount, MinTime: meta1.MinTime, MaxTime: meta1.MaxTime, Tier: TierCold,
	})
	cr2 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(coldDir2), segmentDataFile),
		LogCount:  meta2.LogCount, MinTime: meta2.MinTime, MaxTime: meta2.MaxTime, Tier: TierCold,
	})
	ctx := t.Context()
	if _, err := cr1.LogIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cr2.LogIndex(ctx); err != nil {
		t.Fatal(err)
	}
	eng.mu.Lock()
	eng.coldSegments = []*ColdSegmentReader{cr1, cr2}
	eng.mu.Unlock()
	defer func() {
		eng.mu.Lock()
		eng.coldSegments = nil
		eng.mu.Unlock()
	}()

	got, matched, err := eng.QueryLogsLimitContext(ctx, LogQuery{
		Service:  "pay",
		Severity: "error",
		Body:     "stripe",
		Limit:    -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if matched != 4 || len(got) != 4 {
		t.Fatalf("got len=%d matched=%d, want 4", len(got), matched)
	}

	// TraceID + observed-timestamp time window filter.
	gotTrace, matchedTrace, err := eng.QueryLogsLimitContext(ctx, LogQuery{
		MinTime: 1050,
		MaxTime: 1500,
		TraceID: traceA,
		Limit:   -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if matchedTrace != 1 || len(gotTrace) != 1 || gotTrace[0].ObservedTime != 1100 {
		t.Fatalf("unexpected trace+time logs: matched=%d got=%+v", matchedTrace, gotTrace)
	}

	// Limit=1 satisfied in local+active; cr1 exact match only reads 1 row group, cr2 reads 0 columns.
	callsBefore := store.rngCalls.Load()
	gotLim, matchedLim, err := eng.QueryLogsLimitContext(ctx, LogQuery{
		Service: "pay",
		Limit:   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotLim) != 1 || matchedLim != 5 {
		t.Fatalf("got len=%d matched=%d, want len=1 matched=5", len(gotLim), matchedLim)
	}
	if delta := store.rngCalls.Load() - callsBefore; delta != 0 {
		t.Fatalf("expected 0 cold column range reads when active+local satisfy limit=1 and indexes are cached, got %d", delta)
	}
}

func TestLegacySegmentQueryLogsFallback(t *testing.T) {
	dir := t.TempDir()
	segDir, _, err := WriteSegmentData(dir, 1, nil, []model.LogRecord{
		{Timestamp: 10, ServiceName: "auth", Severity: model.SeverityError, Body: "bad token"},
		{Timestamp: 20, ServiceName: "auth", Severity: model.SeverityInfo, Body: "ok"},
	}, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(segDir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	delete(sr.meta.Blocks, colLogIndex)

	lq := LogQuery{Service: "auth", Severity: "error"}
	got, matched, err := sr.QueryLogsLimit(lq, lq.indexExpr(), 5)
	if err != nil {
		t.Fatal(err)
	}
	if matched != 1 || len(got) != 1 || got[0].Body != "bad token" {
		t.Fatalf("unexpected legacy fallback result: matched=%d got=%+v", matched, got)
	}
}

func TestQueryMetricsAcrossTiersAndLimits(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	coldDir1, meta1, err := WriteSegmentData(root, 1, nil, nil, []model.MetricPoint{
		{Timestamp: 1000, Name: "http.requests", ServiceName: "Edge", Type: model.MetricSum, Value: 10},
		{Timestamp: 1500, Name: "http.latency", ServiceName: "Edge", Type: model.MetricHistogram, Value: 42.5},
	}, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	coldDir2, meta2, err := WriteSegmentData(root, 2, nil, nil, []model.MetricPoint{
		{Timestamp: 2000, Name: "http.requests", ServiceName: "Edge", Type: model.MetricSum, Value: 20},
	}, 2, 2)
	if err != nil {
		t.Fatal(err)
	}

	eng, err := Open(t.TempDir(), Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if err := eng.WriteMetrics(t.Context(), []model.MetricPoint{
		{Timestamp: 3000, Name: "http.requests", ServiceName: "edge", Type: model.MetricSum, Value: 30},
	}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteMetrics(t.Context(), []model.MetricPoint{
		{Timestamp: 4000, Name: "http.requests", ServiceName: "edge", Type: model.MetricSum, Value: 40},
		{Timestamp: 4100, Name: "db.conns", ServiceName: "pay", Type: model.MetricGauge, Value: 8},
	}); err != nil {
		t.Fatal(err)
	}

	cr1 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey:   filepath.Join(filepath.Base(coldDir1), segmentDataFile),
		MetricCount: meta1.MetricCount, MinTime: meta1.MinTime, MaxTime: meta1.MaxTime, Tier: TierCold,
	})
	cr2 := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey:   filepath.Join(filepath.Base(coldDir2), segmentDataFile),
		MetricCount: meta2.MetricCount, MinTime: meta2.MinTime, MaxTime: meta2.MaxTime, Tier: TierCold,
	})
	eng.mu.Lock()
	eng.coldSegments = []*ColdSegmentReader{cr1, cr2}
	eng.mu.Unlock()
	defer func() {
		eng.mu.Lock()
		eng.coldSegments = nil
		eng.mu.Unlock()
	}()

	ctx := t.Context()
	got, matched, err := eng.QueryMetricsLimitContext(ctx, MetricQuery{
		Name:    "http.requests",
		Service: "edge",
		Limit:   -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if matched != 4 || len(got) != 4 {
		t.Fatalf("got len=%d matched=%d, want 4", len(got), matched)
	}
	if got[0].Timestamp != 1000 || got[3].Timestamp != 4000 {
		t.Fatalf("unexpected sorted metric timestamps: %+v", got)
	}

	// Unfiltered limit=2 satisfied in active+local skips reading both cold segments.
	callsBefore := store.rngCalls.Load()
	gotLim, matchedLim, err := eng.QueryMetricsLimitContext(ctx, MetricQuery{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotLim) != 2 || matchedLim != 6 {
		t.Fatalf("got len=%d matched=%d, want len=2 matched=6", len(gotLim), matchedLim)
	}
	if delta := store.rngCalls.Load() - callsBefore; delta != 0 {
		t.Fatalf("expected 0 cold reads for unfiltered limit=2 satisfied locally, got %d", delta)
	}
}
