package storage

import (
	"context"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/wal"
)

func TestEngineIndexedQueryMatchesBruteForce(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:      wal.SyncOff,
		FlushBytes:    1 << 20,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	rng := rand.New(rand.NewPCG(101, 202))
	ctx := context.Background()
	var targetTrace model.TraceID

	for seg := 0; seg < 3; seg++ {
		batch := make([]model.Span, 200)
		for i := range batch {
			s := makeSpan(seg*200 + i + 1)
			fillRandBytes(rng, s.TraceID[:])
			fillRandBytes(rng, s.SpanID[:])
			if seg == 1 && i >= 10 && i < 14 {
				if i == 10 {
					targetTrace = s.TraceID
				} else {
					s.TraceID = targetTrace
				}
			}
			batch[i] = s
		}
		if err := eng.WriteSpans(ctx, batch); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
		if seg < 2 {
			if err := eng.Flush(); err != nil {
				t.Fatalf("Flush failed: %v", err)
			}
		}
	}

	foundTrace, err := eng.FindTrace(targetTrace)
	if err != nil {
		t.Fatalf("FindTrace failed: %v", err)
	}
	if len(foundTrace) != 4 {
		t.Fatalf("FindTrace len = %d, want 4", len(foundTrace))
	}

	expr := index.AndExpr(
		index.Eq("service", "checkout"),
		index.Eq("status", "error"),
		index.Eq("http.method", "POST"),
	)
	got, err := eng.QuerySpans(0, 0, &expr)
	if err != nil {
		t.Fatalf("QuerySpans failed: %v", err)
	}

	var want []model.Span
	if err := eng.ScanSpans(func(s model.Span) bool {
		if index.MatchSpan(&s, expr) {
			want = append(want, s)
		}
		return true
	}); err != nil {
		t.Fatalf("ScanSpans failed: %v", err)
	}

	if len(got) != len(want) {
		t.Fatalf("QuerySpans len = %d, brute-force len = %d", len(got), len(want))
	}
}

func buildSpanEngine(b *testing.B, numSegments, spansPerSeg int) (*Engine, model.TraceID, int64) {
	b.Helper()

	dir := b.TempDir()
	segDir := dir + "/segments"

	services := []string{"gateway", "checkout", "payments", "inventory", "auth", "search", "cart", "shipping"}
	routes := []string{"/v1/orders", "/v1/checkout", "/v1/pay", "/v1/items", "/v1/verify", "/v1/search"}

	targetSeg := numSegments * 6 / 10
	incidentSeg := numSegments*6/10 + 1
	if incidentSeg >= numSegments {
		incidentSeg = numSegments - 1
	}

	var mu sync.Mutex
	var targetTrace model.TraceID
	var firstErr error
	var totalBytes int64

	sem := make(chan struct{}, runtime.NumCPU())
	var wg sync.WaitGroup

	for seg := 0; seg < numSegments; seg++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(seg int) {
			defer wg.Done()
			defer func() { <-sem }()

			rng := rand.New(rand.NewPCG(77, uint64(seg+1)*9973))
			spans := make([]model.Span, spansPerSeg)
			var curTrace model.TraceID
			var foundTarget model.TraceID
			baseTS := int64(1733400000000000000) + int64(seg)*60_000_000_000

			for i := 0; i < spansPerSeg; i++ {
				if i%4 == 0 {
					fillRandBytes(rng, curTrace[:])
				}
				var sid model.SpanID
				fillRandBytes(rng, sid[:])

				status := model.StatusOk
				if (seg == incidentSeg && i%2000 == 0) || (seg != incidentSeg && i%5000 == 0) {
					status = model.StatusError
				}
				svc := services[i%len(services)]
				route := routes[i%len(routes)]
				if seg == incidentSeg && i%2000 == 0 {
					svc = "checkout"
					route = "/v1/pay"
				}

				spans[i] = model.Span{
					TraceID:     curTrace,
					SpanID:      sid,
					ServiceName: svc,
					Name:        "POST " + route,
					StartTime:   baseTS + int64(i)*1_000_000,
					EndTime:     baseTS + int64(i)*1_000_000 + 2_000_000,
					Kind:        model.SpanKindServer,
					Status:      status,
					Attributes: []model.Attribute{
						model.StringAttr("route", route),
						model.StringAttr("http.method", "POST"),
					},
				}
				if seg == targetSeg && i == spansPerSeg/2 {
					foundTarget = curTrace
				}
			}

			lsn := uint64(seg + 1)
			segPath, _, err := WriteSegmentData(segDir, lsn, spans, nil, nil, lsn, lsn)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			sr, err := OpenSegment(segPath)
			var sz int64
			if err == nil {
				sz = sr.SizeBytes()
				_ = sr.Close()
			}
			mu.Lock()
			totalBytes += sz
			if seg == targetSeg {
				targetTrace = foundTarget
			}
			mu.Unlock()
		}(seg)
	}
	wg.Wait()
	if firstErr != nil {
		b.Fatal(firstErr)
	}

	eng, err := Open(dir, Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = eng.Close() })

	if _, err := eng.FindTrace(targetTrace); err != nil {
		b.Fatal(err)
	}
	return eng, targetTrace, totalBytes
}

func BenchmarkTraceLookup1M(b *testing.B) {
	eng, targetTrace, _ := buildSpanEngine(b, 20, 50000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spans, err := eng.FindTrace(targetTrace)
		if err != nil {
			b.Fatal(err)
		}
		if len(spans) != 4 {
			b.Fatalf("found %d spans, want 4", len(spans))
		}
	}
}

func BenchmarkMultiFilter1M(b *testing.B) {
	eng, _, _ := buildSpanEngine(b, 20, 50000)
	expr := index.AndExpr(
		index.Eq("service", "checkout"),
		index.Eq("status", "error"),
		index.Eq("route", "/v1/pay"),
	)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spans, err := eng.QuerySpans(0, 0, &expr)
		if err != nil {
			b.Fatal(err)
		}
		if len(spans) == 0 {
			b.Fatal("expected matching spans")
		}
	}
}

func BenchmarkTraceLookup10M(b *testing.B) {
	eng, targetTrace, diskBytes := buildSpanEngine(b, 200, 50000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spans, err := eng.FindTrace(targetTrace)
		if err != nil {
			b.Fatal(err)
		}
		if len(spans) != 4 {
			b.Fatalf("found %d spans, want 4", len(spans))
		}
	}
	b.ReportMetric(float64(diskBytes)/(1024*1024), "MB_disk")
}

func BenchmarkMultiFilter10M(b *testing.B) {
	eng, _, diskBytes := buildSpanEngine(b, 200, 50000)
	expr := index.AndExpr(
		index.Eq("service", "checkout"),
		index.Eq("status", "error"),
		index.Eq("route", "/v1/pay"),
	)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spans, err := eng.QuerySpans(0, 0, &expr)
		if err != nil {
			b.Fatal(err)
		}
		if len(spans) == 0 {
			b.Fatal("expected matching spans")
		}
	}
	b.ReportMetric(float64(diskBytes)/(1024*1024), "MB_disk")
}
