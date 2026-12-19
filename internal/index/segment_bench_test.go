package index

import (
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func benchmarkIndexSpans(n int, unique bool) []model.Span {
	spans := make([]model.Span, n)
	routes := []string{"/v1/pay", "/orders", "/items", "/checkout", "/user", "/cart"}
	services := []string{"checkout", "Auth", "orders", "inventory", "gateway"}
	for i := range spans {
		s := &spans[i]
		binary.LittleEndian.PutUint64(s.TraceID[:], uint64(i/4+1))
		s.ServiceName = services[i%len(services)]
		route := routes[i%len(routes)]
		s.Name = "POST " + route
		s.Status = model.StatusOk
		s.Kind = model.SpanKindServer
		if i%101 == 0 {
			s.Status = model.StatusError
			s.StatusMsg = "Connection refused"
		}
		s.Attributes = []model.Attribute{model.StringAttr("route", route), model.StringAttr("http.method", "POST")}
		if unique {
			id := strconv.Itoa(i)
			s.Name += "/" + id
			s.Attributes = append(s.Attributes, model.StringAttr("request_id", id), model.IntAttr("bytes", int64(i)))
		}
	}
	return spans
}

func BenchmarkBuildSegmentIndex(b *testing.B) {
	for _, tc := range []struct {
		name             string
		unique, shuffled bool
	}{{"Repeated", false, false}, {"Unique", true, false}, {"Shuffled", false, true}} {
		b.Run(tc.name, func(b *testing.B) {
			spans := benchmarkIndexSpans(8192, tc.unique)
			if tc.shuffled {
				for i := 0; i < len(spans); i += 2 {
					a := spans[i].Attributes
					a[0], a[1] = a[1], a[0]
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				idx := BuildSpanIndexWithGranules(spans, DefaultMaxFieldCardinality, 4096)
				if idx.RowCount != uint32(len(spans)) {
					b.Fatal(idx.RowCount)
				}
			}
		})
	}
	b.Run("Logs", func(b *testing.B) {
		logs := make([]model.LogRecord, 8192)
		for i := range logs {
			logs[i] = model.LogRecord{Body: "upstream CHECKOUT request timed out after 100ms", ServiceName: "gateway", Attributes: []model.Attribute{model.IntAttr("status.code", 504), model.StringAttr("zone", "east")}}
		}
		b.ReportAllocs()
		for b.Loop() {
			idx := BuildLogIndex(logs, DefaultMaxFieldCardinality)
			if idx.RowCount != uint32(len(logs)) {
				b.Fatal(idx.RowCount)
			}
		}
	})
}

func BenchmarkSegmentQuery(b *testing.B) {
	spans := benchmarkIndexSpans(50000, false)
	idx := BuildSpanIndexWithGranules(spans, DefaultMaxFieldCardinality, 4096)
	for _, tc := range []struct {
		name string
		expr Expr
	}{
		{"MultiFilter", AndExpr(Eq("service", "checkout"), Eq("status", "error"), Eq("route", "/v1/pay"))},
		{"RareLast", AndExpr(Eq("service", "checkout"), Eq("route", "/v1/pay"), Eq("status", "error"))},
		{"MissingService", AndExpr(Eq("service", "unknown"), Eq("status", "error"), Eq("route", "/v1/pay"))},
		{"Token", Contains("name", "POST pay")},
		{"AnyError", OrExpr(Eq("status", "error"), Eq("service", "unknown"))},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var want int
			for i := range spans {
				if MatchSpan(&spans[i], tc.expr) {
					want++
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				got, exact := idx.EvalRows(tc.expr)
				if !exact || len(got) != want {
					b.Fatalf("len=%d, exact=%v, want %d", len(got), exact, want)
				}
			}
		})
	}
}

func BenchmarkMatchSpanContains(b *testing.B) {
	for _, tc := range []struct {
		name, target, query string
		want                bool
	}{
		{"HTTP", "POST /v1/checkout", "post checkout", true},
		{"Status", "upstream service refused request", "request refused", true},
		{"Miss", "no matching response", "timeout", false},
		{"Unicode", "GET /Café/MÜNCHEN", "café", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := model.Span{Name: tc.target}
			expr := Contains("name", tc.query)
			b.ReportAllocs()
			for b.Loop() {
				if MatchSpan(&s, expr) != tc.want {
					b.Fatal(tc.name)
				}
			}
		})
	}
}

func BenchmarkPreparedContains(b *testing.B) {
	for _, tc := range []struct{ name, target, query string }{
		{"HTTP", "POST /v1/checkout", "post checkout"},
		{"Status", "upstream service refused request", "request refused"},
		{"Unicode", "GET /Café/MÜNCHEN", "café"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tokens := Tokenize(tc.query)
			b.ReportAllocs()
			for b.Loop() {
				if !ContainsTokens(tc.target, tokens) {
					b.Fatal(tc.name)
				}
			}
		})
	}
}
