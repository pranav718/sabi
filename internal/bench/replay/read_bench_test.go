package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wire"
)

// BenchmarkTraceReadsDuringWrites rotates through distinct trace IDs over
// loopback HTTP. The writer appends unrelated traces through the server's sink.
func BenchmarkTraceReadsDuringWrites(b *testing.B) {
	for _, workload := range []string{"active", "local", "interleaved", "wide"} {
		b.Run(workload, func(b *testing.B) {
			benchmarkTraceReads(b, workload)
		})
	}
}

func benchmarkTraceReads(b *testing.B, workload string) {
	const batch = 16
	traces := 4096
	if workload == "wide" {
		// Spread reads over 32 granules, twice the cache's page limit.
		traces = 32768
	}
	w := Workload{Rows: traces * SpansPerTrace, StartNS: 1_733_400_000_000_000_000}
	// Isolate active reads from persisted reads even on longer runs.
	e, err := storage.Open(b.TempDir(), storage.Options{FlushBytes: 64 << 20, FlushInterval: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := e.Close(); err != nil {
			b.Error(err)
		}
	}()
	srv := api.New(e, 256)
	defer srv.Close()
	hs := httptest.NewServer(srv)
	defer hs.Close()
	client := hs.Client()
	client.Timeout = 10 * time.Second
	client.Transport.(*http.Transport).MaxIdleConnsPerHost = 128

	urls := make([]string, traces)
	want := make([][]byte, traces)
	seed := make([]model.Span, 0, BatchSize)
	for i := range traces {
		id := traceID(i)
		spans, err := w.ExpectedTrace(id)
		if err != nil {
			b.Fatal(err)
		}
		if workload == "interleaved" {
			// Each operation now falls in a different 4,096-row granule.
			for j := range spans {
				s := &spans[j]
				s.StartTime = w.StartNS + int64(i+j*traces)*500
				s.EndTime = s.StartTime + int64(time.Millisecond)
				if j == 0 {
					s.EndTime += int64(10 * time.Millisecond)
				}
				s.Attributes = append(s.Attributes,
					model.StringAttr("http.request.method", "POST"), model.StringAttr("http.route", "/checkout"),
					model.StringAttr("request.id", id.String()), model.StringAttr("service.version", "1.3.2"),
					model.IntAttr("tenant.id", int64(i%64)), model.IntAttr("cart.items", int64(1+i%12)),
					model.IntAttr("http.response.body.size", int64((i*317+j)%8192)), model.BoolAttr("user.guest", i%5 == 0))
			}
		}
		seed = append(seed, spans...)
		if len(seed) >= BatchSize || i == traces-1 {
			if err := e.WriteSpans(b.Context(), seed); err != nil {
				b.Fatal(err)
			}
			seed = seed[:0]
		}
		urls[i] = hs.URL + "/api/traces/" + id.String()
		want[i], err = json.Marshal(wire.Tree(trace.BuildTree(spans)))
		if err != nil {
			b.Fatal(err)
		}
	}
	if workload != "active" {
		if err := e.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	read := func(i int) error {
		resp, err := client.Get(urls[i])
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK || !bytes.Equal(body, want[i]) {
			return fmt.Errorf("trace %d: HTTP %d, got %d bytes, want %d bytes", i, resp.StatusCode, len(body), len(want[i]))
		}
		return nil
	}
	for i := range 32 {
		if err := read(i * 127); err != nil {
			b.Fatal(err)
		}
	}

	latency := make([]time.Duration, b.N)
	var seq, completed atomic.Int64
	ctx, cancel := context.WithCancel(b.Context())
	reading := make(chan struct{})
	done := make(chan struct{})
	var written int
	var writes []time.Duration
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	go func() {
		defer close(done)
		<-reading
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			first := w.Rows + written
			next := Workload{Rows: first + batch, StartNS: w.StartNS}
			spans := ingest.NormalizeTraces(next.Batch(first))
			start := time.Now()
			if err := srv.WriteSpans(b.Context(), spans); err != nil {
				b.Error(err)
				return
			}
			if completed.Load() < int64(b.N) {
				writes = append(writes, time.Since(start))
			}
			written += len(spans)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := int(seq.Add(1)) - 1
			if n == 0 {
				close(reading)
			}
			start := time.Now()
			err := read(n * 317 % traces)
			latency[n] = time.Since(start)
			if err != nil {
				b.Error(err)
				return
			}
			completed.Add(1)
		}
	})
	cancel()
	<-done
	b.StopTimer()
	if completed.Load() != int64(b.N) {
		b.Fatalf("read %d/%d", completed.Load(), b.N)
	}
	// Calibration iterations can finish in less than one writer tick.
	if b.Elapsed() >= 100*time.Millisecond && len(writes) < 2 {
		b.Fatalf("only %d writes completed during the read interval", len(writes))
	}
	wantSegments := 1
	if workload == "active" {
		wantSegments = 0
	}
	if stats := e.Stats(); stats.Degraded || stats.LocalSegments != wantSegments || stats.ColdSegments != 0 {
		b.Fatalf("unexpected storage state: %+v", stats)
	}
	count, err := e.CountSpansContext(b.Context(), 0, 0, nil)
	if err != nil || count != w.Rows+written {
		b.Fatalf("stored %d spans, want %d, err=%v", count, w.Rows+written, err)
	}
	slices.Sort(latency)
	slices.Sort(writes)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
	b.ReportMetric(float64(latency[(b.N-1)*95/100].Microseconds()), "p95-us")
	b.ReportMetric(float64(latency[(b.N-1)*99/100].Microseconds()), "p99-us")
	if len(writes) > 0 {
		b.ReportMetric(float64(writes[(len(writes)-1)*95/100].Microseconds()), "write-p95-us")
	}
	b.ReportMetric(float64(len(writes)*batch), "overlapping-spans")
}
