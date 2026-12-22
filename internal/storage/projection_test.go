package storage

import (
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/topology"
)

func projectionFixture(t testing.TB, spans []model.Span) (*Engine, *ColdSegmentReader, *countingStore) {
	t.Helper()
	cr, store := coldReaderFor(t, spans, nil, nil)
	cr.manifestSeg.MinTime, cr.manifestSeg.MaxTime = cr.meta.MinTime, cr.meta.MaxTime
	e := &Engine{active: NewMemtable(), coldSegments: []*ColdSegmentReader{cr}}
	return e, cr, store
}

func TestProjectionParity(t *testing.T) {
	spans := coldSpans(SpanGranuleRows + 13)
	for i := range spans {
		s := &spans[i]
		if i%3 == 0 {
			s.ServiceName = "PaY"
		}
		if i%7 == 0 {
			s.ServiceName = ""
		}
		s.EndTime = s.StartTime + int64(i%11) - 1
		if i > 0 && i%2 == 1 {
			s.TraceID = spans[i-1].TraceID
			s.ParentSpanID = spans[i-1].SpanID
		}
		if i%2 == 0 {
			s.Attributes = []model.Attribute{model.StringAttr("request_id", "abc")}
		}
	}
	ctx := t.Context()
	e, cr, _ := projectionFixture(t, spans)
	dir, _, err := WriteSegmentData(t.TempDir(), 2, spans, nil, nil, 3, 4)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	e.segments = []*SegmentReader{sr}
	e.flushing = NewMemtable()
	e.flushing.InsertSpans(5, spans[:2])
	e.active.InsertSpans(6, spans[len(spans)-2:])
	service := index.Eq("service", "pay")
	missing := index.Eq("name", "missing")
	unindexed := index.Eq("attr.request_id", "abc")
	start := spans[0].StartTime
	for _, w := range [][2]int64{{0, 0}, {start + 5, start + 10}, {start + SpanGranuleRows, 0}, {0, start}, {start + 99999, 0}} {
		lo, hi := w[0], w[1]
		all, err := e.QuerySpans(lo, hi, nil)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, s := range all {
			if s.ServiceName != "" && !slices.Contains(names, s.ServiceName) {
				names = append(names, s.ServiceName)
			}
		}
		slices.Sort(names)
		got, err := e.ServiceNamesContext(ctx, lo, hi)
		if err != nil || !slices.Equal(got, names) {
			t.Fatalf("services %v: %v want %v, %v", w, got, names, err)
		}
		graph, err := e.TopologySpansContext(ctx, lo, hi)
		if err != nil || !reflect.DeepEqual(topology.BuildWindow(graph, lo, hi), topology.BuildWindow(all, lo, hi)) {
			t.Fatalf("graph mismatch %v: %v", w, err)
		}
		for _, expr := range []*index.Expr{nil, &service, &missing, &unindexed} {
			checkProjection(t, e, lo, hi, expr)
		}
	}
	sr.spanIdx = nil
	cr.spanIdx = nil
	checkProjection(t, e, start+50, start+80, &service)
}

func checkProjection(t *testing.T, e *Engine, lo, hi int64, expr *index.Expr) {
	t.Helper()
	want, err := e.QuerySpans(lo, hi, expr)
	if err != nil {
		t.Fatal(err)
	}
	count, err := e.CountSpans(lo, hi, expr)
	if err != nil || count != len(want) {
		t.Fatalf("count for %v: %d want %d, %v", expr, count, len(want), err)
	}
	durs, err := e.SpanDurations(lo, hi, expr)
	if err != nil || len(durs) != len(want) {
		t.Fatalf("duration count for %v: %d want %d, %v", expr, len(durs), len(want), err)
	}
	for i := range want {
		if durs[i] != float64(want[i].DurationNanos()) {
			t.Fatalf("duration %d: %g want %d", i, durs[i], want[i].DurationNanos())
		}
	}
}

func TestDurationOverflow(t *testing.T) {
	spans := coldSpans(2)
	spans[0].StartTime, spans[0].EndTime = math.MinInt64, math.MaxInt64
	spans[1].StartTime, spans[1].EndTime = math.MaxInt64, math.MinInt64
	e, _, _ := projectionFixture(t, spans)
	checkProjection(t, e, 0, 0, nil)
}

func TestColdProjectionColumns(t *testing.T) {
	ctx := t.Context()
	spans := coldSpans(SpanGranuleRows + 2)
	spans[SpanGranuleRows].ServiceName = "other"
	e, cr, store := projectionFixture(t, spans)
	expr := index.Eq("service", "other")
	calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
	check := func(wantCalls int64, cols ...string) {
		t.Helper()
		var wantBytes int64
		for _, col := range cols {
			wantBytes += int64(cr.meta.Blocks[col].Length)
		}
		reads, n := store.rngCalls.Load(), store.rngBytes.Load()
		if reads-calls != wantCalls || n-bytes != wantBytes {
			t.Fatalf("got %d reads, %d bytes, want %d reads, %d bytes", reads-calls, n-bytes, wantCalls, wantBytes)
		}
		calls, bytes = reads, n
	}
	if n, err := e.CountSpans(0, 0, &expr); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	check(0)
	if d, err := e.SpanDurations(0, 0, &expr); err != nil || len(d) != 1 {
		t.Fatal(d, err)
	}
	check(1, granuleBlockName(colSpanDuration, 1))
	if _, err := e.ServiceNamesContext(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	check(2, granuleBlockName(colSpanService, 0), granuleBlockName(colSpanService, 1))
	if _, err := e.CountSpans(spans[1].StartTime, 0, &expr); err != nil {
		t.Fatal(err)
	}
	check(1, granuleBlockName(colSpanStartTS, 1), granuleBlockName(colSpanDuration, 1))
	if _, err := e.TopologySpansContext(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	var cols []string
	for g := range 2 {
		for _, col := range []string{colSpanTraceID, colSpanStartTS, colSpanDuration, colSpanSpanID, colSpanParentID, colSpanService, colSpanName, colSpanStatusMsg, colSpanKindStatus} {
			cols = append(cols, granuleBlockName(col, g))
		}
	}
	check(2, cols...)

	for i := range spans[:SpanGranuleRows] {
		spans[i].StatusMsg = spans[i].TraceID.String()
	}
	e, cr, store = projectionFixture(t, spans[:SpanGranuleRows])
	calls, bytes = store.rngCalls.Load(), store.rngBytes.Load()
	if _, err := e.TopologySpansContext(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	var required []string
	for _, col := range []string{colSpanTraceID, colSpanStartTS, colSpanDuration, colSpanSpanID, colSpanParentID, colSpanService, colSpanKindStatus} {
		required = append(required, granuleBlockName(col, 0))
	}
	check(2, required...)
}

func TestProjectionErrors(t *testing.T) {
	e, cr, store := projectionFixture(t, coldSpans(3))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.CountSpansContext(ctx, 0, 0, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cr.store = rangeHook{store, func(b []byte) ([]byte, error) { return b[:len(b)-1], nil }}
	if _, err := e.ServiceNamesContext(t.Context(), 0, 0); !errors.Is(err, ErrCorruptSegment) {
		t.Fatal(err)
	}
	cr.store = rangeHook{store, func(b []byte) ([]byte, error) { b[0] ^= 1; return b, nil }}
	if _, err := e.SpanDurations(0, 0, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatal(err)
	}
	cr.store = rangeHook{store, func([]byte) ([]byte, error) { return nil, context.DeadlineExceeded }}
	if _, err := e.TopologySpansContext(t.Context(), 0, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
