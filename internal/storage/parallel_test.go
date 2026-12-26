package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func TestParallelColdReaderGranulesAndOrder(t *testing.T) {
	spans, wantTrace := placedTraceSpans(4*SpanGranuleRows, 4)
	for i := range spans {
		if i%5 == 0 {
			spans[i].StatusMsg = spans[i].TraceID.String()
		}
	}
	for i := range wantTrace {
		for j := range spans {
			if spans[j].SpanID == wantTrace[i].SpanID {
				wantTrace[i] = spans[j]
				break
			}
		}
	}

	reader, counted := coldReaderFor(t, spans, nil, nil)
	lat := &latencyStore{inner: counted, rtt: 2 * time.Millisecond}
	reader.store = lat
	ctx := t.Context()

	gotTrace, err := reader.FindSpansByTraceID(ctx, wantTrace[0].TraceID)
	if err != nil || !reflect.DeepEqual(gotTrace, wantTrace) {
		t.Fatalf("FindSpansByTraceID mismatch: len=%d want=%d err=%v", len(gotTrace), len(wantTrace), err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent granule reads in FindSpansByTraceID, got maxInflight=%d", lat.maxInflight.Load())
	}

	lat.maxInflight.Store(0)
	gotAll, err := reader.ReadSpans(ctx)
	if err != nil || !reflect.DeepEqual(gotAll, spans) {
		t.Fatalf("ReadSpans mismatch: len=%d err=%v", len(gotAll), err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent granule reads in ReadSpans, got maxInflight=%d", lat.maxInflight.Load())
	}

	lat.maxInflight.Store(0)
	rowIDs := []uint32{1, SpanGranuleRows + 2, 2*SpanGranuleRows + 3, 3*SpanGranuleRows + 4}
	gotRows, err := reader.ReadSpansByRows(ctx, rowIDs)
	if err != nil || len(gotRows) != len(rowIDs) {
		t.Fatalf("ReadSpansByRows: len=%d err=%v", len(gotRows), err)
	}
	for i, r := range rowIDs {
		if !reflect.DeepEqual(gotRows[i], spans[r]) {
			t.Fatalf("ReadSpansByRows[%d] mismatch", i)
		}
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent granule reads in ReadSpansByRows, got maxInflight=%d", lat.maxInflight.Load())
	}
}

func TestParallelColdEngineMultiSegmentParity(t *testing.T) {
	spans := interleavedSpans(512)
	local, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	lat := &latencyStore{inner: local, rtt: 2 * time.Millisecond}

	var cold []*ColdSegmentReader
	const parts = 4
	chunkSize := len(spans) / parts
	for p := range parts {
		part := spans[p*chunkSize : (p+1)*chunkSize]
		root := t.TempDir()
		dir, meta, err := WriteSegmentData(root, uint64(p+1), part, nil, nil, uint64(p+1), uint64(p+1))
		if err != nil {
			t.Fatal(err)
		}
		key := filepath.Join(filepath.Base(dir), segmentDataFile)
		data, err := objstore.NewLocalStore(root)
		if err != nil {
			t.Fatal(err)
		}
		st, err := data.Stat(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		rc, err := data.Get(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		err = local.Put(t.Context(), key, rc, st.Size)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		cr := NewColdSegmentReader(lat, ManifestSegment{
			ObjectKey: key, Tier: TierCold,
			MinTime: meta.MinTime, MaxTime: meta.MaxTime, SizeBytes: st.Size,
			SpanCount: meta.SpanCount, LogCount: meta.LogCount, MetricCount: meta.MetricCount,
		})
		if _, err := cr.SpanIndex(t.Context()); err != nil {
			t.Fatal(err)
		}
		cold = append(cold, cr)
	}

	e := &Engine{coldSegments: cold, active: NewMemtable()}
	ctx := t.Context()

	lat.maxInflight.Store(0)
	gotAll, err := e.QuerySpansContext(ctx, 0, 0, nil)
	if err != nil || !reflect.DeepEqual(gotAll, spans) {
		t.Fatalf("QuerySpansContext mismatch: len=%d err=%v", len(gotAll), err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent segment reads in QuerySpansContext, got maxInflight=%d", lat.maxInflight.Load())
	}

	targetID := spans[0].TraceID
	var wantTrace []model.Span
	for i := range spans {
		if spans[i].TraceID == targetID {
			wantTrace = append(wantTrace, spans[i])
		}
	}
	lat.maxInflight.Store(0)
	gotTrace, err := e.FindTraceContext(ctx, targetID)
	if err != nil || !reflect.DeepEqual(gotTrace, wantTrace) {
		t.Fatalf("FindTraceContext mismatch: len=%d want=%d err=%v", len(gotTrace), len(wantTrace), err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent segment reads in FindTraceContext, got maxInflight=%d", lat.maxInflight.Load())
	}

	secondID := spans[len(spans)-1].TraceID
	second, err := e.FindTraceContext(ctx, secondID)
	if err != nil {
		t.Fatal(err)
	}
	lat.maxInflight.Store(0)
	batch, limited, err := e.FindTraceCandidatesContext(ctx, []model.TraceID{secondID, targetID}, len(spans), len(spans))
	if err != nil || limited || !reflect.DeepEqual(batch, [][]model.Span{second, wantTrace}) {
		t.Fatalf("candidate order or contents changed across cold segments: %v", err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatal("candidate reads did not overlap across cold segments")
	}

	lat.maxInflight.Store(0)
	svcs, err := e.ServiceNamesContext(ctx, 0, 0)
	if err != nil || len(svcs) == 0 {
		t.Fatalf("ServiceNamesContext: %v %v", svcs, err)
	}
	if lat.maxInflight.Load() < 2 {
		t.Fatalf("expected concurrent reads in ServiceNamesContext, got maxInflight=%d", lat.maxInflight.Load())
	}

	expr := index.Eq("service", "payments")
	durs, err := e.SpanDurationsContext(ctx, 0, 0, &expr)
	if err != nil || len(durs) != 512 {
		t.Fatalf("SpanDurationsContext: len=%d err=%v", len(durs), err)
	}
	var wantDurs []float64
	for i := range spans {
		if spans[i].ServiceName == "payments" {
			wantDurs = append(wantDurs, float64(spans[i].DurationNanos()))
		}
	}
	if !slices.Equal(durs, wantDurs) {
		t.Fatal("SpanDurationsContext order/value mismatch across parallel cold segments")
	}
}

func TestParallelDoWaitsAndCancelsOnError(t *testing.T) {
	wantErr := errors.New("boom")
	var inflight atomic.Int32
	err := parallelDo(t.Context(), 4, 8, func(ctx context.Context, i int) error {
		inflight.Add(1)
		defer inflight.Add(-1)
		if i == 0 {
			return wantErr
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("got %v, want %v", err, wantErr)
	}
	if rem := inflight.Load(); rem != 0 {
		t.Fatalf("parallelDo returned with %d workers still running", rem)
	}
}

func TestTraceLimitAcrossGranulesAndMemory(t *testing.T) {
	spans, trace := placedTraceSpans(2*SpanGranuleRows, 2)
	e, _, _ := projectionFixture(t, spans)
	id := trace[0].TraceID
	if got, err := e.FindTraceLimitContext(t.Context(), id, len(trace)-1); !errors.Is(err, ErrTraceLimit) || got != nil {
		t.Fatalf("partial cold trace: %d spans, %v", len(got), err)
	}
	e.active.InsertSpans(1, []model.Span{{TraceID: id, SpanID: model.SpanID{42}}})
	if _, err := e.FindTraceLimitContext(t.Context(), id, len(trace)); !errors.Is(err, ErrTraceLimit) {
		t.Fatalf("combined trace exceeded limit: %v", err)
	}
	if got, err := e.FindTraceLimitContext(t.Context(), id, len(trace)+1); err != nil || len(got) != len(trace)+1 {
		t.Fatalf("trace at limit: %d spans, %v", len(got), err)
	}
}
