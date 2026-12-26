package storage

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func BenchmarkSparseCandidates(b *testing.B) {
	spans := coldSpans(4 * SpanGranuleRows)
	rng := rand.New(rand.NewPCG(42, 99))
	for i := range spans {
		fillRandBytes(rng, spans[i].TraceID[:])
	}
	e, cr, store := projectionFixture(b, spans)
	var ids []model.TraceID
	var want [][]model.Span
	for i := range 20 {
		s := spans[i*len(spans)/20]
		ids = append(ids, s.TraceID)
		child := s
		child.ParentSpanID = s.SpanID
		child.SpanID = model.SpanID{0xff, byte(i)}
		e.active.InsertSpans(uint64(i+1), []model.Span{child})
		want = append(want, []model.Span{s, child})
	}
	read := func() {
		got, limited, err := e.FindTraceCandidatesContext(b.Context(), ids, 10, 200)
		if err != nil || limited || !reflect.DeepEqual(got, want) {
			b.Fatalf("unexpected traces: %d, limited=%v, err=%v", len(got), limited, err)
		}
	}
	// The index and footer are warm. Serve the exact same object via the S3
	// client so the counters include HTTP attempts and response bodies.
	f, err := store.Get(b.Context(), cr.manifestSeg.ObjectKey)
	if err != nil {
		b.Fatal(err)
	}
	data, err := io.ReadAll(f)
	f.Close()
	if err != nil {
		b.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond)
		http.ServeContent(w, r, "data.col", time.Time{}, bytes.NewReader(data))
	}))
	defer server.Close()
	s3, err := objstore.NewS3Store(objstore.S3Config{
		Endpoint: server.URL, Bucket: "bench", PathStyle: true, HTTPClient: server.Client(),
	})
	if err != nil {
		b.Fatal(err)
	}
	cr.store = s3
	read()
	before := s3.RangeStats()
	for b.Loop() {
		read()
	}
	after := s3.RangeStats()
	if after.FullResponses != before.FullResponses || after.Attempts <= before.Attempts {
		b.Fatalf("expected partial responses: %+v -> %+v", before, after)
	}
	b.ReportMetric(float64(after.Attempts-before.Attempts)/float64(b.N), "attempts/op")
	b.ReportMetric(float64(after.BodyBytes-before.BodyBytes)/float64(b.N), "body-B/op")
}

func BenchmarkReadPaths(b *testing.B) {
	const n = 4 * MetricGranuleRows
	spans := coldSpans(n)
	logs := make([]model.LogRecord, n)
	metrics := make([]model.MetricPoint, n)
	for i := range n {
		ts := time.Unix(1234, int64(i))
		logs[i] = makeTimedLog(i, ts, "gateway")
		metrics[i] = makeTimedMetric(i, ts, "gateway")
		if i%100 == 0 {
			metrics[i].Name = "rare"
		}
	}
	dir, _, err := WriteSegmentData(b.TempDir(), 1, spans, logs, metrics, 1, 2)
	if err != nil {
		b.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer sr.Close()
	cr, store := coldReaderFor(b, spans, logs, metrics)
	for _, tier := range []string{"local", "cold"} {
		e := &Engine{active: NewMemtable()}
		if tier == "cold" {
			e.coldSegments = []*ColdSegmentReader{cr}
		} else {
			e.segments = []*SegmentReader{sr}
		}
		b.Run(tier, func(b *testing.B) {
			b.Run("spans", func(b *testing.B) {
				expr := index.Eq("service", "gateway")
				for b.Loop() {
					got, count, err := e.QuerySpansLimitContext(b.Context(), 0, 0, &expr, 50)
					if err != nil || count != n || len(got) != 50 {
						b.Fatal(count, len(got), err)
					}
				}
			})
			b.Run("logs", func(b *testing.B) {
				for b.Loop() {
					got, count, err := e.QueryLogsLimitContext(b.Context(), LogQuery{Service: "gateway", Limit: 50})
					if err != nil || count != n || len(got) != 50 {
						b.Fatal(count, len(got), err)
					}
				}
			})
			for _, name := range []string{"rare", "missing"} {
				b.Run("metrics-"+name, func(b *testing.B) {
					want := 0
					if name == "rare" {
						want = (n + 99) / 100
					}
					calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
					for b.Loop() {
						got, count, err := e.QueryMetricsLimitContext(b.Context(), MetricQuery{Name: name, Limit: 50})
						if err != nil || count != want || len(got) != min(50, want) {
							b.Fatal(count, len(got), err)
						}
					}
					if tier == "cold" {
						b.ReportMetric(float64(store.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
						b.ReportMetric(float64(store.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
					}
				})
			}
			b.Run("scan", func(b *testing.B) {
				for b.Loop() {
					var count int
					err := e.ScanMetrics(func(m model.MetricPoint) bool { count++; return true })
					if err != nil || count != n {
						b.Fatal(count, err)
					}
				}
			})
		})
	}
}
