package storage

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/topology"
	"github.com/pranav718/sabi/internal/wal"
)

type latencyStore struct {
	inner       objstore.Store
	rtt         time.Duration
	inflight    atomic.Int64
	maxInflight atomic.Int64
	onPut       func(context.Context) error
}

func (l *latencyStore) enter(ctx context.Context) error {
	cur := l.inflight.Add(1)
	for {
		prev := l.maxInflight.Load()
		if cur <= prev || l.maxInflight.CompareAndSwap(prev, cur) {
			break
		}
	}
	if l.rtt <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(l.rtt)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (l *latencyStore) leave() {
	l.inflight.Add(-1)
}

func (l *latencyStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if l.onPut != nil {
		if err := l.onPut(ctx); err != nil {
			return err
		}
	}
	if err := l.enter(ctx); err != nil {
		l.leave()
		return err
	}
	defer l.leave()
	return l.inner.Put(ctx, key, r, size)
}

func (l *latencyStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := l.enter(ctx); err != nil {
		l.leave()
		return nil, err
	}
	defer l.leave()
	return l.inner.Get(ctx, key)
}

func (l *latencyStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := l.enter(ctx); err != nil {
		l.leave()
		return nil, err
	}
	defer l.leave()
	return l.inner.GetRange(ctx, key, offset, length)
}

func (l *latencyStore) Delete(ctx context.Context, key string) error {
	if err := l.enter(ctx); err != nil {
		l.leave()
		return err
	}
	defer l.leave()
	return l.inner.Delete(ctx, key)
}

func (l *latencyStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if err := l.enter(ctx); err != nil {
		l.leave()
		return nil, err
	}
	defer l.leave()
	return l.inner.List(ctx, prefix)
}

func (l *latencyStore) Stat(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	if err := l.enter(ctx); err != nil {
		l.leave()
		return objstore.ObjectInfo{}, err
	}
	defer l.leave()
	return l.inner.Stat(ctx, key)
}

func TestEngineCloseCancelsSlowColdStore(t *testing.T) {
	local, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	var once atomic.Bool
	store := &latencyStore{
		inner: local,
		onPut: func(ctx context.Context) error {
			if once.CompareAndSwap(false, true) {
				close(entered)
			}
			<-ctx.Done()
			return ctx.Err()
		},
	}

	eng, err := Open(t.TempDir(), Options{
		SyncMode:            wal.SyncOff,
		FlushBytes:          64,
		FlushInterval:       5 * time.Millisecond,
		MaintenanceInterval: 5 * time.Millisecond,
		ColdTierAfter:       time.Millisecond,
		ObjStore:            store,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Add(-time.Hour)
	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, ts, "api")}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		_ = eng.Close()
		t.Fatal("maintenance loop did not start cold upload")
	}

	done := make(chan error, 1)
	go func() {
		done <- eng.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Engine.Close blocked on slow cold store upload")
	}
	if st := eng.Stats(); st.Degraded {
		t.Fatalf("unexpected degraded state after shutdown cancel: %+v", st)
	}
}

func benchmarkColdLatencyTrace(b *testing.B, spans, target []model.Span, rtt time.Duration) {
	b.Helper()
	reader, counted := coldReaderFor(b, spans, nil, nil)
	lat := &latencyStore{inner: counted, rtt: rtt}
	reader.store = lat
	ctx := b.Context()
	calls, bytes := counted.rngCalls.Load(), counted.rngBytes.Load()
	b.ResetTimer()
	for b.Loop() {
		got, err := reader.FindSpansByTraceID(ctx, target[0].TraceID)
		if err != nil || len(got) != len(target) {
			b.Fatalf("len=%d err=%v", len(got), err)
		}
	}
	b.ReportMetric(float64(counted.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
	b.ReportMetric(float64(counted.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
	b.ReportMetric(float64(lat.maxInflight.Load()), "max-inflight")
}

func BenchmarkColdObjectLatency(b *testing.B) {
	const rtt = 2 * time.Millisecond
	for _, groups := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("trace/granules=%d", groups), func(b *testing.B) {
			spans, target := placedTraceSpans(32*SpanGranuleRows, groups)
			benchmarkColdLatencyTrace(b, spans, target, rtt)
		})
	}

	b.Run("trace/interleaved", func(b *testing.B) {
		spans := interleavedSpans(1024)
		var target []model.Span
		for _, s := range spans {
			if s.TraceID == spans[0].TraceID {
				target = append(target, s)
			}
		}
		benchmarkColdLatencyTrace(b, spans, target, rtt)
	})

	for _, name := range []string{"count", "p99", "services", "topology"} {
		b.Run("projected/"+name, func(b *testing.B) {
			e, cr, counted := projectionFixture(b, interleavedSpans(1024))
			lat := &latencyStore{inner: counted, rtt: rtt}
			cr.store = lat
			ctx := b.Context()
			exec := query.NewExecutor(e)
			q := "service=payments | count()"
			if name == "p99" {
				q = "service=payments | p99(duration)"
			}
			calls, bytes := counted.rngCalls.Load(), counted.rngBytes.Load()
			b.ResetTimer()
			for b.Loop() {
				switch name {
				case "count", "p99":
					r, err := exec.Execute(q, query.ExecOptions{})
					if err != nil || r.Matched != 1024 {
						b.Fatal(r, err)
					}
				case "services":
					if names, err := e.ServiceNamesContext(ctx, 0, 0); err != nil || len(names) == 0 {
						b.Fatal(names, err)
					}
				case "topology":
					spans, err := e.TopologySpansContext(ctx, 0, 0)
					if err != nil {
						b.Fatal(err)
					}
					topology.BuildWindow(spans, 0, 0)
				}
			}
			b.ReportMetric(float64(counted.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
			b.ReportMetric(float64(counted.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
			b.ReportMetric(float64(lat.maxInflight.Load()), "max-inflight")
		})
	}
}
