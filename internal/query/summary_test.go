package query_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func buildSummaryQueryFixture(t *testing.T) (
	fullArch *storage.Engine,
	sumArch *storage.Engine,
	base time.Time,
	windowStart, windowEnd int64,
	droppedTID model.TraceID,
) {
	t.Helper()
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	base = now.Add(-2 * time.Hour).Truncate(time.Minute)

	srcStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	eng, err := storage.Open(t.TempDir(), storage.Options{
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
	defer eng.Close()

	// Summarized window covers minutes [0, 3) => [base, base+3m-1ns].
	// Add unsummarized spans in minute 3 ([base+3m, base+4m)) to verify hybrid exact + bounded queries.
	windowStart = base.UnixNano()
	windowEnd = base.Add(3*time.Minute).UnixNano() - 1

	var seg1, seg2 []model.Span
	routes := []string{"/v1/pay", "/v1/orders"}

	// 40 routine traces inside [base, base+3m) with varied durations (10ms..49ms).
	for i := range 40 {
		tid := model.TraceID{0x11, byte(i + 1)}
		if i == 0 {
			droppedTID = tid
		}
		minute := i % 3
		ts := base.Add(time.Duration(minute)*time.Minute + time.Duration(i)*time.Second).UnixNano()
		dur := time.Duration(10+i) * time.Millisecond
		route := routes[i%len(routes)]
		seg1 = append(seg1, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "checkout", Name: "POST " + route,
			StartTime: ts, EndTime: ts + dur.Nanoseconds(), Status: model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("route", route),
				model.IntAttr("tenant.id", int64(i%5)),
				model.IntAttr("http.response.body.size", int64(100+i)),
			},
		})
		seg2 = append(seg2, model.Span{
			TraceID: tid, SpanID: model.SpanID{2}, ParentSpanID: model.SpanID{1},
			ServiceName: "payments", Name: "charge",
			StartTime: ts + int64(time.Millisecond), EndTime: ts + int64(time.Millisecond) + (dur / 2).Nanoseconds(),
			Status: model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("route", route),
				model.IntAttr("tenant.id", int64(i%5)),
			},
		})
	}

	// 2 error traces inside summarized window.
	for i := range 2 {
		tid := model.TraceID{0x22, byte(i + 1)}
		ts := base.Add(time.Duration(i)*time.Minute + 5*time.Second).UnixNano()
		seg1 = append(seg1, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "checkout", Name: "POST /v1/pay",
			StartTime: ts, EndTime: ts + int64(120*time.Millisecond), Status: model.StatusOk,
			Attributes: []model.Attribute{model.StringAttr("route", "/v1/pay")},
		})
		seg2 = append(seg2, model.Span{
			TraceID: tid, SpanID: model.SpanID{2}, ParentSpanID: model.SpanID{1},
			ServiceName: "payments", Name: "charge",
			StartTime: ts + int64(5*time.Millisecond), EndTime: ts + int64(110*time.Millisecond),
			Status:     model.StatusError,
			Attributes: []model.Attribute{model.StringAttr("route", "/v1/pay")},
		})
	}

	// 4 unsummarized traces strictly after windowEnd (minute 3).
	for i := range 4 {
		tid := model.TraceID{0x33, byte(i + 1)}
		ts := base.Add(3*time.Minute + time.Duration(i*5)*time.Second).UnixNano()
		dur := time.Duration(25+i*10) * time.Millisecond
		seg2 = append(seg2, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "checkout", Name: "POST /v1/pay",
			StartTime: ts, EndTime: ts + dur.Nanoseconds(), Status: model.StatusOk,
			Attributes: []model.Attribute{model.StringAttr("route", "/v1/pay")},
		})
	}

	for _, batch := range [][]model.Span{seg1, seg2} {
		if err := eng.WriteSpans(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := eng.TierColdSegments(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()

	res, err := storage.BuildSummarizedArchive(ctx, storage.SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: storeID,
		TargetStore:   dstStore,
		WindowStart:   windowStart,
		WindowEnd:     windowEnd,
		RelError:      0.05,
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	if res.Summary.DroppedTraces == 0 {
		t.Fatalf("expected routine traces to be dropped, got %+v", res.Summary)
	}

	fullArch, err = storage.OpenArchive(ctx, srcStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	sumArch, err = storage.OpenArchive(ctx, dstStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = fullArch.Close()
		_ = sumArch.Close()
	})
	return fullArch, sumArch, base, windowStart, windowEnd, droppedTID
}

func TestSummarizedArchiveQueryReconciliationAndGuards(t *testing.T) {
	fullArch, sumArch, base, winStart, winEnd, droppedTID := buildSummaryQueryFixture(t)
	fullExec := query.NewExecutor(fullArch)
	sumExec := query.NewExecutor(sumArch)

	// 1. Exact reconciliation across unbounded, window-only, and hybrid (summarized + unsummarized) queries.
	exactQueries := []struct {
		q    string
		opts query.ExecOptions
	}{
		{"| count()", query.ExecOptions{}},
		{"| count()", query.ExecOptions{MinTime: winStart, MaxTime: winEnd}},
		{"status=error | count()", query.ExecOptions{}},
		{"service=checkout | count() by name", query.ExecOptions{}},
		{`route="/v1/pay" | count() by status`, query.ExecOptions{}},
		{"service=checkout | sum(duration)", query.ExecOptions{}},
		{"service=checkout | avg(duration)", query.ExecOptions{}},
		{"service=checkout | min(duration)", query.ExecOptions{}},
		{"service=checkout | max(duration)", query.ExecOptions{}},
		{"| bucket(1m) count()", query.ExecOptions{MinTime: base.UnixNano(), MaxTime: base.Add(4 * time.Minute).UnixNano()}},
		{"| bucket(1m) count() by service", query.ExecOptions{MinTime: base.UnixNano(), MaxTime: base.Add(4 * time.Minute).UnixNano()}},
		{"| bucket(1m) avg(duration) by service", query.ExecOptions{MinTime: base.UnixNano(), MaxTime: base.Add(4 * time.Minute).UnixNano()}},
	}
	for _, tc := range exactQueries {
		want, err := fullExec.Execute(tc.q, tc.opts)
		if err != nil {
			t.Fatalf("full %q: %v", tc.q, err)
		}
		got, err := sumExec.Execute(tc.q, tc.opts)
		if err != nil {
			t.Fatalf("sum %q: %v", tc.q, err)
		}
		if !got.Summarized || got.Approximate || got.SummaryWindow == nil {
			t.Fatalf("%q: expected Summarized=true Approximate=false, got %+v", tc.q, got)
		}
		if got.Matched != want.Matched {
			t.Fatalf("%q: matched=%d, want %d", tc.q, got.Matched, want.Matched)
		}
		if len(got.Groups) != len(want.Groups) {
			t.Fatalf("%q: groups len=%d, want %d", tc.q, len(got.Groups), len(want.Groups))
		}
		for i := range want.Groups {
			if got.Groups[i].Group != want.Groups[i].Group || got.Groups[i].Count != want.Groups[i].Count ||
				math.Abs(got.Groups[i].Value-want.Groups[i].Value) > 1e-6 {
				t.Fatalf("%q group[%d]: got=%+v want=%+v", tc.q, i, got.Groups[i], want.Groups[i])
			}
		}
		if len(got.Series) != len(want.Series) {
			t.Fatalf("%q: series len=%d, want %d", tc.q, len(got.Series), len(want.Series))
		}
		for i := range want.Series {
			if got.Series[i].Group != want.Series[i].Group || len(got.Series[i].Points) != len(want.Series[i].Points) {
				t.Fatalf("%q series[%d] mismatch", tc.q, i)
			}
			for j := range want.Series[i].Points {
				gp, wp := got.Series[i].Points[j], want.Series[i].Points[j]
				if gp.Count != wp.Count || gp.Valid != wp.Valid || math.Abs(gp.Value-wp.Value) > 1e-6 {
					t.Fatalf("%q series[%d].point[%d]: got=%+v want=%+v", tc.q, i, j, gp, wp)
				}
			}
		}
	}

	// 2. Bounded percentiles: provable ApproxLow <= exact <= ApproxHigh for unbucketed & bucketed.
	for _, q := range []string{
		"| p50(duration)",
		"| p95(duration)",
		"| p99(duration)",
		"service=checkout | p95(duration) by name",
	} {
		want, err := fullExec.Execute(q, query.ExecOptions{})
		if err != nil {
			t.Fatalf("full %q: %v", q, err)
		}
		got, err := sumExec.Execute(q, query.ExecOptions{})
		if err != nil {
			t.Fatalf("sum %q: %v", q, err)
		}
		if !got.Summarized || !got.Approximate || got.SummaryWindow == nil {
			t.Fatalf("%q: expected Summarized=true Approximate=true, got %+v", q, got)
		}
		if len(got.Groups) != len(want.Groups) || len(got.Groups) == 0 {
			t.Fatalf("%q: groups len=%d want=%d", q, len(got.Groups), len(want.Groups))
		}
		wantByGroup := make(map[string]float64, len(want.Groups))
		for _, g := range want.Groups {
			wantByGroup[g.Group] = g.Value
		}
		for _, g := range got.Groups {
			exact := wantByGroup[g.Group]
			if !g.HasBounds || g.ApproxRelError != 0.05 {
				t.Fatalf("%q group %q missing bounds: %+v", q, g.Group, g)
			}
			if exact < g.ApproxLow || exact > g.ApproxHigh {
				t.Fatalf("%q group %q exact=%g outside [%g, %g]", q, g.Group, exact, g.ApproxLow, g.ApproxHigh)
			}
		}
	}

	for _, q := range []string{
		"| bucket(1m) p50(duration)",
		"| bucket(1m) p95(duration) by service",
		"| bucket(1m) p99(duration)",
	} {
		opts := query.ExecOptions{MinTime: base.UnixNano(), MaxTime: base.Add(4 * time.Minute).UnixNano()}
		want, err := fullExec.Execute(q, opts)
		if err != nil {
			t.Fatalf("full %q: %v", q, err)
		}
		got, err := sumExec.Execute(q, opts)
		if err != nil {
			t.Fatalf("sum %q: %v", q, err)
		}
		if !got.Summarized || !got.Approximate {
			t.Fatalf("%q: expected Summarized=true Approximate=true", q)
		}
		for i := range want.Series {
			for j, wp := range want.Series[i].Points {
				gp := got.Series[i].Points[j]
				if gp.Count != wp.Count || gp.Valid != wp.Valid {
					t.Fatalf("%q point[%d][%d] count/valid mismatch: got=%+v want=%+v", q, i, j, gp, wp)
				}
				if wp.Valid {
					if gp.HasBounds {
						if wp.Value < gp.ApproxLow || wp.Value > gp.ApproxHigh {
							t.Fatalf("%q point[%d][%d] exact=%g outside [%g, %g]", q, i, j, wp.Value, gp.ApproxLow, gp.ApproxHigh)
						}
					} else if math.Abs(gp.Value-wp.Value) > 1e-6 {
						t.Fatalf("%q point[%d][%d] exact=%g, want %g", q, i, j, gp.Value, wp.Value)
					}
				}
			}
		}
	}

	// 3. Protected example trace lookups succeed completely; dropped routine trace returns ErrTraceSummarized.
	for _, ex := range sumArch.ArchiveSummary().Examples {
		tq := "trace_id=" + ex.TraceID.String()
		want, err := fullExec.Execute(tq, query.ExecOptions{})
		if err != nil {
			t.Fatalf("full %s: %v", tq, err)
		}
		got, err := sumExec.Execute(tq, query.ExecOptions{})
		if err != nil {
			t.Fatalf("sum %s: %v", tq, err)
		}
		if len(got.Spans) != len(want.Spans) {
			t.Fatalf("example %s spans=%d want=%d", ex.TraceID, len(got.Spans), len(want.Spans))
		}
	}
	if _, err := sumExec.Execute("trace_id="+droppedTID.String(), query.ExecOptions{}); !errors.Is(err, storage.ErrTraceSummarized) {
		t.Fatalf("dropped trace_id query err = %v, want ErrTraceSummarized", err)
	}

	// 4. Non-aggregated span scan marks Summarized=true and SummaryWindow.
	scanRes, err := sumExec.Execute("service=checkout", query.ExecOptions{})
	if err != nil {
		t.Fatalf("span scan: %v", err)
	}
	if !scanRes.Summarized || scanRes.SummaryWindow == nil {
		t.Fatalf("expected Summarized=true on span scan, got %+v", scanRes)
	}

	// 5. Uncovered attribute aggregations and sub-minute slices are guarded with ErrSummaryQueryUnsupported.
	guarded := []struct {
		q    string
		opts query.ExecOptions
	}{
		{"tenant.id=5 | count()", query.ExecOptions{}},
		{"duration>10ms | p95(duration)", query.ExecOptions{}},
		{"| count() by tenant.id", query.ExecOptions{}},
		{"| avg(http.response.body.size)", query.ExecOptions{}},
		{"| bucket(10s) count()", query.ExecOptions{MinTime: base.UnixNano(), MaxTime: base.Add(3 * time.Minute).UnixNano()}},
		{"| count()", query.ExecOptions{MinTime: base.Add(30 * time.Second).UnixNano(), MaxTime: winEnd}},
	}
	for _, tc := range guarded {
		if _, err := sumExec.Execute(tc.q, tc.opts); !errors.Is(err, query.ErrSummaryQueryUnsupported) {
			t.Fatalf("guarded %q err = %v, want ErrSummaryQueryUnsupported", tc.q, err)
		}
	}
}

func TestSummarizedArchiveBoundaryMultiRouteOverflowAndExpiry(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	base := now.Add(-2 * time.Hour).Truncate(time.Minute)
	winStart := base.UnixNano()
	winEnd := base.Add(time.Minute).UnixNano() - 1

	srcDir, dstDir := t.TempDir(), t.TempDir()
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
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

	var spans []model.Span
	// 1 span starting before winStart and ending inside winStart.
	spans = append(spans, model.Span{
		TraceID: model.TraceID{0x10, 1}, SpanID: model.SpanID{1}, ServiceName: "svc", Name: "op",
		StartTime: base.Add(-2 * time.Second).UnixNano(), EndTime: base.Add(2 * time.Second).UnixNano(),
		Status: model.StatusOk,
		Attributes: []model.Attribute{
			model.StringAttr("route", "aaa"),
			model.StringAttr("ROUTE", "bbb"),
		},
	})
	// 6 interior routine traces inside minute 0 with multi-valued route attributes.
	for i := range 6 {
		tid := model.TraceID{0x11, byte(i + 1)}
		ts := base.Add(time.Duration(10+i) * time.Second).UnixNano()
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "svc", Name: "op",
			StartTime: ts, EndTime: ts + int64((10+i)*int(time.Millisecond)),
			Status: model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("route", "aaa"),
				model.StringAttr("ROUTE", "bbb"),
			},
		})
	}
	// 4 spans starting at second 59 (inside window) and ending at second 61 (after winEnd).
	for i := range 4 {
		tid := model.TraceID{0x12, byte(i + 1)}
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "svc", Name: "op",
			StartTime: base.Add(59 * time.Second).UnixNano(), EndTime: base.Add(61 * time.Second).UnixNano(),
			Status: model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("route", "aaa"),
				model.StringAttr("ROUTE", "bbb"),
			},
		})
	}
	if err := eng.WriteSpans(ctx, spans); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if tiered != 1 {
		t.Fatalf("tiered = %d, want 1", tiered)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	_ = eng.Close()

	res, err := storage.BuildSummarizedArchive(ctx, storage.SummaryArchiveConfig{
		SourceStore: srcStore, SourceStoreID: storeID, TargetStore: dstStore,
		WindowStart: winStart, WindowEnd: winEnd, CatalogTTL: time.Minute,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	if res.Summary.DroppedTraces == 0 || len(res.Catalog.Segments) == 0 {
		t.Fatalf("expected non-empty dropped traces and segments, got %+v", res.Summary)
	}

	curNow := now
	fullArch, err := storage.OpenArchive(ctx, srcStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	sumArch, err := storage.OpenArchive(ctx, dstStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return curNow }})
	if err != nil {
		t.Fatal(err)
	}
	defer fullArch.Close()
	defer sumArch.Close()

	fullExec := query.NewExecutor(fullArch)
	sumExec := query.NewExecutor(sumArch)

	// Crossing window edges & minute boundaries + multi-valued normalized route matching must reconcile.
	for _, tc := range []struct {
		q       string
		opts    query.ExecOptions
		wantSum bool
	}{
		{"| count()", query.ExecOptions{MinTime: winStart}, true},
		{"| count()", query.ExecOptions{MinTime: winEnd + int64(time.Second)}, false},
		{"| bucket(1m) count()", query.ExecOptions{MinTime: winStart, MaxTime: base.Add(2 * time.Minute).UnixNano()}, true},
		{"route=bbb | count()", query.ExecOptions{}, true},
		{"| sum(duration)", query.ExecOptions{}, true},
	} {
		want, err := fullExec.Execute(tc.q, tc.opts)
		if err != nil {
			t.Fatalf("full %q: %v", tc.q, err)
		}
		got, err := sumExec.Execute(tc.q, tc.opts)
		if err != nil {
			t.Fatalf("sum %q: %v", tc.q, err)
		}
		if got.Summarized != tc.wantSum || got.Matched != want.Matched {
			t.Fatalf("%q: got=(matched=%d sum=%v) want=(matched=%d sum=%v)", tc.q, got.Matched, got.Summarized, want.Matched, tc.wantSum)
		}
		if len(want.Groups) > 0 && math.Abs(got.Groups[0].Value-want.Groups[0].Value) > math.Abs(want.Groups[0].Value)*1e-9 {
			t.Fatalf("%q val=%g, want=%g", tc.q, got.Groups[0].Value, want.Groups[0].Value)
		}
	}

	// Advancing clock past CatalogTTL must make summary-only queries fail with ErrArchiveExpired.
	curNow = now.Add(2 * time.Minute)
	if _, err := sumExec.Execute("| count()", query.ExecOptions{}); !errors.Is(err, storage.ErrArchiveExpired) {
		t.Fatalf("expired sum count() err = %v, want ErrArchiveExpired", err)
	}
}

func TestSummarizedArchiveLargeDurationSumNoOverflow(t *testing.T) {
	ctx := t.Context()
	base := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	const largeDur = int64(3_000_000_000_000_000_000)
	now := time.Unix(0, base.UnixNano()+largeDur).Add(2 * time.Hour)

	srcDir, dstDir := t.TempDir(), t.TempDir()
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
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

	var spans []model.Span
	for i := range 10 {
		tid := model.TraceID{0x20, byte(i + 1)}
		ts := base.Add(time.Duration(i) * time.Second).UnixNano()
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "svc", Name: "op",
			StartTime: ts, EndTime: ts + int64(5*time.Millisecond), Status: model.StatusOk,
		})
	}
	for i := range 4 {
		tid := model.TraceID{0x21, byte(i + 1)}
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{1}, ServiceName: "svc", Name: "op",
			StartTime: base.UnixNano(), EndTime: base.UnixNano() + largeDur, Status: model.StatusOk,
		})
	}
	if err := eng.WriteSpans(ctx, spans); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if tiered != 1 {
		t.Fatalf("tiered = %d, want 1", tiered)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	_ = eng.Close()

	res, err := storage.BuildSummarizedArchive(ctx, storage.SummaryArchiveConfig{
		SourceStore: srcStore, SourceStoreID: storeID, TargetStore: dstStore,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	if res.Summary.DroppedTraces != 10 {
		t.Fatalf("DroppedTraces = %d, want 10", res.Summary.DroppedTraces)
	}

	fullArch, err := storage.OpenArchive(ctx, srcStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	sumArch, err := storage.OpenArchive(ctx, dstStore, storage.ArchiveOptions{StoreID: storeID, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer fullArch.Close()
	defer sumArch.Close()

	want, err := query.NewExecutor(fullArch).Execute("| sum(duration)", query.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := query.NewExecutor(sumArch).Execute("| sum(duration)", query.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Summarized || got.Matched != 14 || got.Groups[0].Value <= 0 || math.Abs(got.Groups[0].Value-want.Groups[0].Value) > math.Abs(want.Groups[0].Value)*1e-9 {
		t.Fatalf("large sum = %+v, want %+v", got.Groups, want.Groups)
	}
}
