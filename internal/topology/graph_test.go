package topology

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

func span(trace, id, parent byte, service string, start, end int64) model.Span {
	return model.Span{TraceID: model.TraceID{trace}, SpanID: model.SpanID{id}, ParentSpanID: model.SpanID{parent}, ServiceName: service, StartTime: start, EndTime: end}
}

func TestTopologyEdges(t *testing.T) {
	const second = int64(time.Second)
	spans := []model.Span{
		span(1, 2, 1, "store", second, second+100),
		span(2, 2, 1, "store", second, second+200),
		span(3, 2, 1, "store", second, second+300),
		span(3, 1, 0, "worker", second, 2*second),
		span(2, 1, 0, "api", second, 2*second),
		span(1, 1, 0, "api", second, 2*second),
		span(1, 3, 2, "store", second, second+50),
	}
	spans[1].Status = model.StatusError
	spans[3].Status = model.StatusError
	original := slices.Clone(spans)
	g := BuildWindow(spans, second, 3*second)
	if !reflect.DeepEqual(original, spans) {
		t.Fatal("input was mutated")
	}
	if len(g.Nodes) != 3 || g.Nodes[0].Service != "api" || g.Nodes[1].Service != "store" || g.Nodes[2].Service != "worker" {
		t.Fatal(g.Nodes)
	}
	if g.Nodes[1].Count != 4 || g.Nodes[1].Errors != 1 || g.Nodes[1].ErrorRate != 0.25 || g.Nodes[1].PerSecond != 2 {
		t.Fatal(g.Nodes[1])
	}
	want := []Edge{
		{"api", "store", Stats{Count: 2, Errors: 1, ErrorRate: .5, PerSecond: 1, P50NS: 150, P95NS: 195, P99NS: 199}},
		{"worker", "store", Stats{Count: 1, PerSecond: .5, P50NS: 300, P95NS: 300, P99NS: 300}},
	}
	if !slices.Equal(g.Edges, want) {
		t.Fatalf("edges %+v, want %+v", g.Edges, want)
	}
	slices.Reverse(spans)
	if !reflect.DeepEqual(g, BuildWindow(spans, second, 3*second)) {
		t.Fatal("order-dependent graph")
	}
	if got := Build(spans).Edges[0].PerSecond; got != 2 {
		t.Fatalf("observed rate %v", got)
	}
}

func TestTopologyIncompleteAndReplayedSpans(t *testing.T) {
	spans := []model.Span{
		span(1, 1, 0, "api", 10, 40),
		span(1, 1, 0, "other", 20, 30),
		span(1, 2, 1, "db", 12, 25),
		span(1, 2, 1, "db", 12, 25),
		span(1, 0, 1, "db", 12, 25),
		span(0, 1, 0, "api", 10, 40),
		span(0, 2, 1, "db", 12, 25),
		span(2, 2, 1, "db", 12, 25),
		span(1, 3, 1, "", 12, 25),
	}
	g := Build(spans)
	if len(g.Nodes) != 2 || g.Nodes[0].Count != 2 || g.Nodes[1].Count != 4 {
		t.Fatal(g.Nodes)
	}
	if len(g.Edges) != 1 || g.Edges[0].Source != "api" || g.Edges[0].Count != 1 {
		t.Fatal(g.Edges)
	}
	slices.Reverse(spans)
	if !reflect.DeepEqual(g, Build(spans)) {
		t.Fatal("duplicate resolution changed")
	}
}

func TestTopologyWindow(t *testing.T) {
	spans := []model.Span{span(1, 1, 0, "api", 1, 3), span(1, 2, 1, "db", 4, 5), span(1, 3, 2, "queue", 6, 7)}
	g := BuildWindow(spans, 5, 5)
	if len(g.Nodes) != 1 || g.Nodes[0].Service != "db" || g.Nodes[0].PerSecond != 0 || len(g.Edges) != 0 {
		t.Fatal(g)
	}
	if g := BuildWindow(spans, 0, 4); len(g.Edges) != 1 || g.Edges[0].Source != "api" {
		t.Fatal(g)
	}
	if g := BuildWindow(spans, 5, 0); len(g.Edges) != 1 || g.Edges[0].Source != "db" {
		t.Fatal(g)
	}
	data, err := json.Marshal(Build(nil))
	if err != nil || string(data) != `{"nodes":[],"edges":[]}` {
		t.Fatalf("empty graph: %s, %v", data, err)
	}
}
