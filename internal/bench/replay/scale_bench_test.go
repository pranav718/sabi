package replay

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wal"
)

// BenchmarkScale loads the database once. Each iteration measures one search,
// one trace and one automatic explanation through the in-process HTTP handler.
// SABI_SCALE_SPANS=1000000 go test ./internal/bench/replay -run '^$' -bench '^BenchmarkScale$' -benchtime=100x
func BenchmarkScale(b *testing.B) {
	rows := 40_000
	if v := os.Getenv("SABI_SCALE_SPANS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 2000 || n > 10_000_000 || n%SpansPerTrace != 0 {
			b.Fatalf("SABI_SCALE_SPANS must be a multiple of %d between 2000 and 10000000", SpansPerTrace)
		}
		rows = n
	}
	w := Workload{Rows: rows, StartNS: 1_733_400_000_000_000_000}
	e, err := storage.Open(b.TempDir(), storage.Options{
		SyncMode: wal.SyncBatch, FlushBytes: 64 << 20, FlushInterval: time.Hour,
		DisableBackgroundCompaction: true,
	})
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
	// Include generation, normalization, writes and all flushes. Sample the
	// process heap at batch boundaries, on both sides of each flush.
	var mem runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&mem)
	initial := mem.TotalAlloc
	peak := mem.HeapAlloc
	sample := func() {
		runtime.ReadMemStats(&mem)
		peak = max(peak, mem.HeapAlloc)
	}
	segmentRows := min(50_000, rows/2/BatchSize*BatchSize)
	var pending int
	start := time.Now()
	for first := 0; first < rows; first += BatchSize {
		spans := ingest.NormalizeTraces(w.Batch(first))
		if len(spans) != min(BatchSize, rows-first) {
			b.Fatalf("short batch at %d", first)
		}
		if err := srv.WriteSpans(b.Context(), spans); err != nil {
			b.Fatal(err)
		}
		sample()
		pending += len(spans)
		if pending >= segmentRows || first+len(spans) == rows {
			if err := e.Flush(); err != nil {
				b.Fatal(err)
			}
			pending = 0
			sample()
		}
	}
	elapsed := time.Since(start)
	allocated := mem.TotalAlloc - initial
	runtime.GC()
	runtime.ReadMemStats(&mem)
	steady := mem.HeapAlloc
	stats := e.Stats()
	count, err := e.CountSpansContext(b.Context(), 0, 0, nil)
	if err != nil || count != rows || stats.LocalSegments < 2 || stats.Degraded || stats.LastError != "" {
		b.Fatalf("stored %d/%d: %+v, %v", count, rows, stats, err)
	}
	var search, lookup, explain []time.Duration
	request := func(path string, out any) time.Duration {
		r := httptest.NewRequestWithContext(b.Context(), "GET", path, nil)
		rec := httptest.NewRecorder()
		start := time.Now()
		srv.ServeHTTP(rec, r)
		took := time.Since(start)
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), out) != nil {
			b.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		return took
	}
	for b.Loop() {
		var result struct {
			Matched int
			Spans   []json.RawMessage
		}
		search = append(search, request("/api/search?q=status%3Derror&limit=50", &result))
		if result.Matched != w.ErrorCount() || len(result.Spans) != min(50, w.ErrorCount()) {
			b.Fatalf("search matched %d, returned %d", result.Matched, len(result.Spans))
		}
		// Leave room for the twenty earlier requests needed by automatic explain.
		n := 20 + (len(lookup)*7919)%(rows/SpansPerTrace-20)
		id := traceID(n).String()
		path := "/api/traces/" + id
		var tree struct {
			ID    string `json:"trace_id"`
			Total int    `json:"total_spans"`
		}
		lookup = append(lookup, request(path, &tree))
		if tree.ID != id || tree.Total != SpansPerTrace {
			b.Fatalf("trace %s: %+v", id, tree)
		}
		var report trace.Explanation
		explain = append(explain, request(path+"/explain", &report))
		if report.TraceID != id || report.ReferenceID == "" || report.Baseline == nil || report.Baseline.Samples+report.Baseline.Excluded != 20 {
			b.Fatalf("explain %s: %+v", id, report)
		}
	}
	b.ReportMetric(float64(rows), "spans")
	b.ReportMetric(float64(rows)/elapsed.Seconds(), "spans/s")
	b.ReportMetric(float64(peak), "peak-heap-B")
	b.ReportMetric(float64(steady), "steady-heap-B")
	b.ReportMetric(float64(allocated)/float64(rows), "ingest-B/span")
	b.ReportMetric(float64(stats.LocalSegments), "segments")
	b.ReportMetric(float64(stats.LocalBytes), "segment-B")
	for name, samples := range map[string][]time.Duration{"search": search, "trace": lookup, "explain": explain} {
		slices.Sort(samples)
		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(samples[(len(samples)*p+99)/100-1])/1e3, fmt.Sprintf("%s-p%d-us", name, p))
		}
	}
}
