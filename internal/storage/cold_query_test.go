package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func TestColdWindowCountProjection(t *testing.T) {
	spans := coldSpans(SpanGranuleRows + 12)
	for i := range spans {
		spans[i].EndTime = spans[i].StartTime + 2
		if i%2 == 0 {
			spans[i].ServiceName = "api"
		}
	}
	spans[SpanGranuleRows].Attributes = []model.Attribute{model.StringAttr("request_id", "abc")}
	cr, store := coldReaderFor(t, spans, nil, nil)
	start, end := spans[SpanGranuleRows-2].StartTime, spans[SpanGranuleRows+3].StartTime
	var timeBytes int64
	for g := range int(cr.meta.SpanGranules) {
		for _, col := range []string{colSpanStartTS, colSpanDuration} {
			timeBytes += int64(cr.meta.Blocks[granuleBlockName(col, g)].Length)
		}
	}
	exact := index.Eq("service", "api")
	residual := index.Eq("attr.request_id", "abc")
	// The two spans ending at and just after start overlap this window too.
	for _, tc := range []struct {
		expr    *index.Expr
		want    int
		project bool
	}{{nil, 8, true}, {&exact, 4, true}, {&residual, 1, false}} {
		before := store.rngBytes.Load()
		rows, count, err := cr.QuerySpansLimit(t.Context(), start, end, tc.expr, 0)
		if err != nil || len(rows) != 0 || count != tc.want {
			t.Fatalf("expr=%v rows=%d count=%d want=%d err=%v", tc.expr, len(rows), count, tc.want, err)
		}
		if n := store.rngBytes.Load() - before; tc.project && n != timeBytes {
			t.Fatalf("expr=%v read %d bytes, want only %d time column bytes", tc.expr, n, timeBytes)
		}
	}
	cr.store = rangeHook{store, func(b []byte) ([]byte, error) { b[0] ^= 1; return b, nil }}
	if _, _, err := cr.QuerySpansLimit(t.Context(), start, end, nil, 0); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("corrupt time column: %v", err)
	}
}

func TestColdUnfilteredLogRanges(t *testing.T) {
	cr, store, _ := coldFixture(t)
	before := store.rngCalls.Load()
	logs, count, err := cr.QueryLogsLimit(t.Context(), LogQuery{}, nil, 1)
	if err != nil || len(logs) != 1 || logs[0].Body != "log event 0" || count != 128 {
		t.Fatalf("logs=%v count=%d err=%v", logs, count, err)
	}
	if n := store.rngCalls.Load() - before; n != 1 {
		t.Fatalf("got %d ranges, want only the log data", n)
	}
	q := LogQuery{traceIDs: map[model.TraceID]bool{}}
	if _, count, err := cr.QueryLogsLimit(t.Context(), q, nil, 1); err != nil || count != 0 {
		t.Fatalf("empty trace set: count=%d err=%v", count, err)
	}
	ms := cr.manifestSeg
	ms.LogCount++
	bad := NewColdSegmentReader(store, ms)
	if _, _, err := bad.QueryLogsLimit(t.Context(), LogQuery{}, nil, 0); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("manifest/footer count mismatch: %v", err)
	}
}

func TestColdArchiveFooterHint(t *testing.T) {
	store, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	id, _ := publishArchiveFixture(t, store, now, []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{{spans: coldSpans(3)}})
	cat, err := OpenArchiveCatalog(t.Context(), store, id, now)
	if err != nil {
		t.Fatal(err)
	}
	seg := cat.Segments[0]
	hint := seg.FooterLen
	if hint == 0 {
		t.Fatal("missing footer length in published catalog")
	}
	for _, tc := range []struct {
		hint   uint32
		ranges int64
	}{{0, 2}, {hint, 1}, {hint - 1, 2}, {hint + 1, 1}, {^uint32(0), 2}} {
		seg.FooterLen = tc.hint
		counted := &countingStore{inner: store}
		cr := OpenColdSegmentReader(counted, cat, seg, nil)
		n, err := cr.FooterBytes(t.Context())
		if err != nil || n != int64(hint)+segmentTrailerSize || counted.rngCalls.Load() != tc.ranges {
			t.Fatalf("hint=%d footer=%d ranges=%d err=%v", tc.hint, n, counted.rngCalls.Load(), err)
		}
	}
	seg.FooterLen = hint
	corrupt := rangeHook{store, func(b []byte) ([]byte, error) {
		b[0] ^= 1
		return b, nil
	}}
	if _, err := OpenColdSegmentReader(corrupt, cat, seg, nil).Meta(t.Context()); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("corrupt hinted footer: %v", err)
	}
}

func TestCatalogFitsWithoutFooterHints(t *testing.T) {
	cat := ArchiveCatalog{Segments: []ArchiveSegment{{ID: 1}}}
	legacy, err := json.Marshal(cat)
	if err != nil {
		t.Fatal(err)
	}
	cat.Segments[0].FooterLen = 512
	got, err := cat.marshalForUpload(int64(len(legacy)))
	if err != nil || !bytes.Equal(got, legacy) || cat.Segments[0].FooterLen != 0 {
		t.Fatalf("expected catalog without hints, got %s, err=%v", got, err)
	}
}

func TestColdRangeBudgetPerQuery(t *testing.T) {
	cr, store, spans := coldFixture(t)
	slow := &latencyStore{inner: store, rtt: time.Second}
	cr.store = slow
	e := &Engine{active: NewMemtable()}
	for range maxColdReadWorkers {
		e.coldSegments = append(e.coldSegments, cr)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 2)
		for i := 1; i <= 2; i++ {
			go func() {
				_, err := e.ServiceNamesContext(ctx, spans[1].StartTime, 0)
				done <- err
			}()
			synctest.Wait()
			if n := slow.inflight.Load(); n != int64(i*maxColdReadWorkers) {
				t.Errorf("%d queries: got %d in flight, want %d", i, n, i*maxColdReadWorkers)
			}
		}
		cancel()
		for range 2 {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel with queued ranges: %v", err)
			}
		}
	})
}
