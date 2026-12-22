package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

func isLoadErr(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

func TestSustainedMixedTierLoad(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t, goleak.IgnoreCurrent()) })

	coldStore, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e, err := Open(t.TempDir(), Options{
		SyncMode:              wal.SyncBatch,
		SyncInterval:          5 * time.Millisecond,
		WALSegmentSize:        32 << 10,
		FlushBytes:            16 << 10,
		FlushInterval:         20 * time.Millisecond,
		CompactionMinSegments: 2,
		CompactionMaxBatch:    4,
		CompactionMaxLevel:    2,
		MaintenanceInterval:   20 * time.Millisecond,
		ObjStore:              coldStore,
		ColdTierAfter:         150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})

	now := time.Now()
	sentinelTrace := model.TraceID{0: 0xfa, 15: 0xce}
	sentinelSpans := []model.Span{
		{
			TraceID:     sentinelTrace,
			SpanID:      model.SpanID{1},
			ServiceName: "gateway",
			Name:        "GET /sentinel",
			StartTime:   now.Add(-20 * time.Millisecond).UnixNano(),
			EndTime:     now.Add(-10 * time.Millisecond).UnixNano(),
			Kind:        model.SpanKindServer,
			Status:      model.StatusError,
			Events:      []model.SpanEvent{{Name: "timeout", Timestamp: now.Add(-12 * time.Millisecond).UnixNano()}},
		},
		{
			TraceID:      sentinelTrace,
			SpanID:       model.SpanID{2},
			ParentSpanID: model.SpanID{1},
			ServiceName:  "ledger",
			Name:         "commit",
			StartTime:    now.Add(-18 * time.Millisecond).UnixNano(),
			EndTime:      now.Add(-11 * time.Millisecond).UnixNano(),
			Kind:         model.SpanKindClient,
			Status:       model.StatusOk,
		},
	}
	if err := e.WriteSpans(t.Context(), sentinelSpans); err != nil {
		t.Fatal(err)
	}
	if err := e.WriteLogs(t.Context(), []model.LogRecord{{
		Timestamp:    now.Add(-15 * time.Millisecond).UnixNano(),
		ObservedTime: now.Add(-14 * time.Millisecond).UnixNano(),
		TraceID:      sentinelTrace,
		SpanID:       model.SpanID{1},
		Severity:     model.SeverityError,
		SeverityText: "ERROR",
		ServiceName:  "gateway",
		Body:         "sentinel timeout",
	}}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var wg sync.WaitGroup
	var writeErrs atomic.Int64
	var readErrs atomic.Int64

	const writers = 3
	for w := range writers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			services := []string{"gateway", "checkout", "payments", "inventory"}
			seq := 0
			for ctx.Err() == nil {
				tid := model.TraceID{0: byte(worker + 1), 1: byte(seq >> 8), 2: byte(seq), 15: 0x11}
				ts := time.Now().UnixNano()
				batch := make([]model.Span, 16)
				for i := range batch {
					status := model.StatusOk
					if (seq+i)%5 == 0 {
						status = model.StatusError
					}
					batch[i] = model.Span{
						TraceID:     tid,
						SpanID:      model.SpanID{0: byte(worker + 1), 7: byte(i + 1)},
						ServiceName: services[(seq+i)%len(services)],
						Name:        fmt.Sprintf("op-%d", (seq+i)%16),
						StartTime:   ts - int64((16-i)*100_000),
						EndTime:     ts - int64((15-i)*100_000),
						Kind:        model.SpanKindServer,
						Status:      status,
						Attributes:  []model.Attribute{model.IntAttr("worker", int64(worker))},
					}
				}
				if err := e.WriteSpans(ctx, batch); err != nil {
					if isLoadErr(err) {
						writeErrs.Add(1)
					}
					return
				}
				if err := e.WriteLogs(ctx, []model.LogRecord{{
					Timestamp:   ts,
					TraceID:     tid,
					SpanID:      batch[0].SpanID,
					Severity:    model.SeverityInfo,
					ServiceName: batch[0].ServiceName,
					Body:        "processed",
				}}); err != nil {
					if isLoadErr(err) {
						writeErrs.Add(1)
					}
					return
				}
				seq++
			}
		}(w)
	}

	const readers = 3
	for r := range readers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			errExpr := index.Eq("status", "error")
			record := func(err error) bool {
				if err == nil {
					return false
				}
				if isLoadErr(err) {
					readErrs.Add(1)
				}
				return true
			}
			for ctx.Err() == nil {
				switch id % 3 {
				case 0:
					spans, err := e.FindTraceContext(ctx, sentinelTrace)
					if record(err) {
						return
					}
					if len(spans) != 2 {
						readErrs.Add(1)
						return
					}
					logs, err := e.FindTraceLogsContext(ctx, sentinelTrace)
					if record(err) {
						return
					}
					if len(logs) != 1 {
						readErrs.Add(1)
						return
					}
				case 1:
					if _, err := e.CountSpansContext(ctx, 0, 0, &errExpr); record(err) {
						return
					}
					if _, err := e.ServiceNamesContext(ctx, 0, 0); record(err) {
						return
					}
				case 2:
					if _, err := e.QuerySpansContext(ctx, 0, 0, &errExpr); record(err) {
						return
					}
					if _, err := e.TopologySpansContext(ctx, 0, 0); record(err) {
						return
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(r)
	}

	// Keep concurrent writers & readers running until both compaction and cold tiering are exercised.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := e.Stats()
		if st.Compactions > 0 && st.TieredSegments > 0 && st.ColdSegments > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if writeErrs.Load() != 0 || readErrs.Load() != 0 {
		t.Fatalf("unexpected load errors: write=%d read=%d", writeErrs.Load(), readErrs.Load())
	}
	st := e.Stats()
	if st.WALErrors != 0 || st.FlushErrors != 0 || st.CompactionErrors != 0 || st.TierErrors != 0 {
		t.Fatalf("unexpected engine error stats under sustained load: %+v", st)
	}
	if st.Compactions == 0 || st.TieredSegments == 0 || st.ColdSegments == 0 {
		t.Fatalf("expected compactions and cold tiering during load, got %+v", st)
	}

	spans, err := e.FindTraceContext(t.Context(), sentinelTrace)
	if err != nil || len(spans) != 2 {
		t.Fatalf("post-load sentinel spans mismatch: err=%v spans=%+v", err, spans)
	}
	foundEvent := false
	for i := range spans {
		if spans[i].SpanID == (model.SpanID{1}) && len(spans[i].Events) == 1 {
			foundEvent = true
		}
	}
	if !foundEvent {
		t.Fatalf("sentinel event lost after compaction/tiering: %+v", spans)
	}
	logs, err := e.FindTraceLogsContext(t.Context(), sentinelTrace)
	if err != nil || len(logs) != 1 || logs[0].Body != "sentinel timeout" {
		t.Fatalf("post-load sentinel logs mismatch: err=%v logs=%+v", err, logs)
	}
}
