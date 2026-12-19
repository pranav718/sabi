package query

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func benchmarkSpans() []model.Span {
	rng := rand.New(rand.NewPCG(21, 42))
	services := []string{"gateway", "checkout", "auth", "inventory", "billing", "shipping", "catalog", "payments"}
	routes := []string{"/cart", "/orders", "/products", "/login", "/payment", "/health"}
	spans := make([]model.Span, 16384)
	for i := range spans {
		route := routes[rng.IntN(len(routes))]
		start := int64(1733400000000000000) + int64(i)*int64(time.Millisecond)
		duration := int64(rng.ExpFloat64() * float64(75*time.Millisecond))
		s := &spans[i]
		binary.BigEndian.PutUint64(s.TraceID[8:], uint64(i/8+1))
		binary.BigEndian.PutUint64(s.SpanID[:], uint64(i+1))
		s.ServiceName = services[rng.IntN(len(services))]
		s.Name = "GET " + route
		s.StartTime, s.EndTime = start, start+duration
		s.Kind, s.Status = model.SpanKindServer, model.StatusOk
		if rng.IntN(20) == 0 {
			s.Status, s.StatusMsg = model.StatusError, "upstream timeout"
		}
		s.Attributes = []model.Attribute{
			model.StringAttr("http.method", "GET"),
			model.StringAttr("route", route),
			model.IntAttr("response.size", rng.Int64N(65536)),
		}
	}
	return spans
}

type queryTestStore []model.Span

func (s queryTestStore) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	if minTime != 0 || maxTime != 0 || expr != nil {
		panic("unexpected pushdown")
	}
	return s, nil
}

func (s queryTestStore) FindTrace(model.TraceID) ([]model.Span, error) {
	panic("unexpected trace lookup")
}

func BenchmarkExecuteAggregation(b *testing.B) {
	spans := benchmarkSpans()
	exec := NewExecutor(queryTestStore(spans))
	for _, tc := range []struct {
		name, query string
		groups      int
	}{
		{"Count", "| count()", 1},
		{"CountByTrace", "| count() by trace_id | limit 10", 10},
		{"AvgByService", "| avg(duration) by service", 8},
		{"SumByRoute", "| sum(response.size) by route", 6},
		{"P99", "| p99(duration)", 1},
		{"P95ByRoute", "| p95(duration) by route", 6},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r, err := exec.Execute(tc.query, ExecOptions{})
				if err != nil || r.Matched != len(spans) || len(r.Groups) != tc.groups {
					b.Fatalf("result = %+v, error = %v", r, err)
				}
			}
		})
	}
}

func BenchmarkExecuteStorage(b *testing.B) {
	eng, err := storage.Open(b.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()
	spans := benchmarkSpans()
	if err := eng.WriteSpans(context.Background(), spans[:len(spans)/2]); err != nil {
		b.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := eng.WriteSpans(context.Background(), spans[len(spans)/2:]); err != nil {
		b.Fatal(err)
	}
	exec := NewExecutor(eng)
	slow := 0
	for i := range spans {
		if spans[i].DurationNanos() >= int64(20*time.Millisecond) {
			slow++
		}
	}
	for _, tc := range []struct {
		name, query     string
		matched, groups int
	}{
		{"FilteredAvgByService", "duration>=20ms | avg(duration) by service", slow, 8},
		{"P99ByRoute", "| p99(duration) by route", len(spans), 6},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r, err := exec.Execute(tc.query, ExecOptions{})
				if err != nil || r.Matched != tc.matched || len(r.Groups) != tc.groups {
					b.Fatalf("result = %+v, error = %v", r, err)
				}
			}
		})
	}
}

type batchStore struct{ queryTestStore }

func (s batchStore) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	rows, err := s.queryTestStore.QuerySpans(minTime, maxTime, expr)
	return slices.Clone(rows), err
}

func BenchmarkGroupCount(b *testing.B) {
	spans := benchmarkSpans()
	exec := NewExecutor(queryTestStore(spans))
	for _, tc := range []struct {
		name, query string
		n           int
	}{
		{"TraceTop10", "| count() by trace_id | limit 10", 10},
		{"TraceAll", "| count() by trace_id", 2048},
		{"Service", "| count() by service", 8},
		{"TraceTop1000", "| count() by trace_id | limit 1000", 1000},
		{"SpanTop10", "| count() by span_id | limit 10", 10},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r, err := exec.Execute(tc.query, ExecOptions{MaxGroups: len(spans)})
				if err != nil || len(r.Groups) != tc.n {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPostFilter(b *testing.B) {
	data := benchmarkSpans()
	exec := NewExecutor(batchStore{data})
	for _, tc := range []struct{ name, q string }{
		{"Route", `route~"cart" | count()`},
		{"SpanID", `span_id="0000000000000001" | count()`},
		{"Duration", `duration>20ms | count()`},
		{"Numeric", `response.size>=4096 | limit 10`},
		{"Mixed", `(duration>20ms OR route~"cart") response.size>=4096 | count()`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			q, err := Parse(tc.q)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for i := range data {
				if MatchSpan(&data[i], q.Filter) {
					n++
				}
			}
			if n == 0 {
				b.Fatal("expected matches")
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err := exec.Execute(tc.q, ExecOptions{})
				if err != nil || got.Matched != n {
					b.Fatalf("matched=%v err=%v expected %d", got, err, n)
				}
			}
		})
	}
}
