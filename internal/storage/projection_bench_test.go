package storage

import (
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/topology"
)

func BenchmarkColdProjection(b *testing.B) {
	e, _, store := projectionFixture(b, interleavedSpans(1024))
	ctx := b.Context()
	for _, name := range []string{"count", "p99", "services", "topology"} {
		for _, mode := range []string{"full", "projected"} {
			b.Run(name+"/"+mode, func(b *testing.B) {
				var source query.SpanStore = e
				if mode == "full" {
					source = struct{ query.SpanStore }{e}
				}
				exec := query.NewExecutor(source)
				q := "service=payments | count()"
				if name == "p99" {
					q = "service=payments | p99(duration)"
				}
				calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
				b.ReportAllocs()
				for b.Loop() {
					switch name {
					case "count", "p99":
						r, err := exec.Execute(q, query.ExecOptions{})
						if err != nil || r.Matched != 1024 {
							b.Fatal(r, err)
						}
					case "services":
						if mode == "projected" {
							if names, err := e.ServiceNamesContext(ctx, 0, 0); err != nil || len(names) == 0 {
								b.Fatal(names, err)
							}
							continue
						}
						spans, err := e.QuerySpans(0, 0, nil)
						if err != nil {
							b.Fatal(err)
						}
						names := make(map[string]struct{})
						for i := range spans {
							if name := spans[i].ServiceName; name != "" {
								names[name] = struct{}{}
							}
						}
						list := make([]string, 0, len(names))
						for name := range names {
							list = append(list, name)
						}
						slices.Sort(list)
					case "topology":
						var spans []model.Span
						var err error
						if mode == "full" {
							spans, err = e.QuerySpansContext(ctx, 0, 0, nil)
						} else {
							spans, err = e.TopologySpansContext(ctx, 0, 0)
						}
						if err != nil {
							b.Fatal(err)
						}
						topology.BuildWindow(spans, 0, 0)
					}
				}
				b.ReportMetric(float64(store.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
				b.ReportMetric(float64(store.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
			})
		}
	}
}
