package storage

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func TestQueryViewsDuringCompactionAndRetention(t *testing.T) {
	local, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &faultColdStore{Store: local}
	e, err := Open(t.TempDir(), Options{
		SyncMode: wal.SyncOff, FlushInterval: time.Hour, DisableBackgroundCompaction: true,
		CompactionMinSegments: 2, CompactionMaxBatch: 2, ObjStore: store,
		ColdTierAfter: time.Hour, RetentionDuration: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	now := time.Unix(100000, 0)
	id := model.TraceID{42}
	old := now.Add(-3 * time.Hour)
	for i, ts := range []time.Time{old, now, now.Add(time.Second)} {
		s := makeTimedSpan(i+1, ts, "web")
		s.TraceID = id
		if err := e.WriteSpans(t.Context(), []model.Span{s}); err != nil {
			t.Fatal(err)
		}
		if err := e.WriteMetrics(t.Context(), []model.MetricPoint{makeTimedMetric(i+1, ts, "web")}); err != nil {
			t.Fatal(err)
		}
		if err := e.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := e.TierColdSegments(t.Context(), now); err != nil || n != 1 {
		t.Fatalf("tiered %d: %v", n, err)
	}
	inputs, cold := slices.Clone(e.segments), e.coldSegments[0]
	if _, err := cold.SpanIndex(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Pin each query at its first data range, after it owns both tiers.
	// Warm metadata above so no reader needs another reader's blocked load.
	type onRangeKey struct{}
	resume := make(chan struct{})
	store.onRange = func(ctx context.Context, _ string) error {
		arrived, ok := ctx.Value(onRangeKey{}).(func())
		if !ok {
			return errors.New("cold read lost its query context")
		}
		arrived()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-resume:
			return nil
		}
	}
	queries := []func(context.Context) ([]int64, error){
		func(ctx context.Context) ([]int64, error) {
			traces, limited, err := e.FindTraceCandidatesContext(ctx, []model.TraceID{id}, 3, 3)
			if err != nil {
				return nil, err
			}
			if limited || len(traces) != 1 {
				return nil, errors.New("expected one complete trace")
			}
			return spanTimes(traces[0]), nil
		},
		func(ctx context.Context) ([]int64, error) {
			spans, n, err := e.QuerySpansLimitContext(ctx, 0, 0, nil, 3)
			if err == nil && n != len(spans) {
				return nil, errors.New("wrong span count")
			}
			return spanTimes(spans), err
		},
		func(ctx context.Context) ([]int64, error) {
			points, n, err := e.QueryMetricsLimitContext(ctx, MetricQuery{Limit: 3})
			if err == nil && n != len(points) {
				return nil, errors.New("wrong metric count")
			}
			var times []int64
			for _, point := range points {
				times = append(times, point.Timestamp)
			}
			return times, err
		},
	}

	want := []int64{old.UnixNano(), now.UnixNano(), now.Add(time.Second).UnixNano()}
	var ready, readers, maintenance sync.WaitGroup
	var cancellations []context.CancelFunc
	rng := rand.New(rand.NewPCG(26, 1))
	for i, query := range queries {
		for _, rank := range rng.Perm(4) {
			ready.Add(1)
			arrived := sync.OnceFunc(ready.Done)
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), onRangeKey{}, arrived))
			if rank < 2 {
				cancellations = append(cancellations, cancel)
			}
			readers.Go(func() {
				defer cancel()
				defer arrived()
				got, err := query(ctx)
				if rank < 2 {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("query %d: expected cancellation, got %v", i, err)
					}
					return
				}
				slices.Sort(got)
				if err != nil || !slices.Equal(got, want) {
					t.Errorf("query %d: snapshot %v, want %v, err=%v", i, got, want, err)
				}
			})
		}
	}
	ready.Wait()
	maintenance.Go(func() {
		if ok, err := e.CompactOnce(); err != nil || !ok {
			t.Errorf("compaction: ok=%v err=%v", ok, err)
		}
	})
	maintenance.Go(func() {
		if n, err := e.EnforceRetention(now); err != nil || n != 1 {
			t.Errorf("expired %d: %v", n, err)
		}
	})
	for _, cancel := range cancellations {
		cancel()
	}
	maintenance.Wait()
	close(resume)
	readers.Wait()
	store.onRange = nil
	for i, query := range queries {
		got, err := query(t.Context())
		slices.Sort(got)
		if err != nil || !slices.Equal(got, want[1:]) {
			t.Errorf("query %d after maintenance: got %v, want %v, err=%v", i, got, want[1:], err)
		}
	}
	outputs := e.segments
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if n := cold.refs.Load(); n != 0 {
		t.Errorf("expired segment refs=%d", n)
	}
	for _, sr := range append(inputs, outputs...) {
		if n := sr.refs.Load(); n != 0 {
			t.Errorf("local segment %d refs=%d", sr.meta.ID, n)
		}
	}
}

func spanTimes(spans []model.Span) []int64 {
	var times []int64
	for _, span := range spans {
		times = append(times, span.StartTime)
	}
	return times
}
