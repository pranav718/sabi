package topology

import (
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

type Graph struct {
	Nodes []Node `json:"nodes"`
	Edges []Edge `json:"edges"`
}

type Node struct {
	Service string `json:"service"`
	Stats
}

type Edge struct {
	Source string `json:"source"`
	Target string `json:"target"`
	Stats
}

type Stats struct {
	Count     int     `json:"count"`
	Errors    int     `json:"errors"`
	PerSecond float64 `json:"per_second"`
	ErrorRate float64 `json:"error_rate"`
	P50NS     float64 `json:"p50_ns"`
	P95NS     float64 `json:"p95_ns"`
	P99NS     float64 `json:"p99_ns"`
}

type spanKey struct {
	trace model.TraceID
	span  model.SpanID
}

type link struct {
	source, target string
}

type samples struct {
	errors    int
	durations []int64
}

func observe[K comparable](groups map[K]*samples, key K, s *model.Span) {
	b := groups[key]
	if b == nil {
		b = &samples{}
		groups[key] = b
	}
	if s.Status == model.StatusError {
		b.errors++
	}
	b.durations = append(b.durations, s.DurationNanos())
}

func (b *samples) stats(seconds float64) Stats {
	n := len(b.durations)
	slices.Sort(b.durations)
	percentile := func(p float64) float64 {
		rank := p * float64(n-1)
		lo := int(rank)
		hi := min(lo+1, n-1)
		return float64(b.durations[lo]) + (rank-float64(lo))*float64(b.durations[hi]-b.durations[lo])
	}
	stats := Stats{
		Count: n, Errors: b.errors, ErrorRate: float64(b.errors) / float64(n),
		P50NS: percentile(.5), P95NS: percentile(.95), P99NS: percentile(.99),
	}
	if seconds > 0 {
		stats.PerSecond = float64(n) / seconds
	}
	return stats
}

func earlier(a, b *model.Span) bool {
	return cmp.Or(
		cmp.Compare(a.StartTime, b.StartTime),
		cmp.Compare(a.EndTime, b.EndTime),
		cmp.Compare(a.ServiceName, b.ServiceName),
		bytes.Compare(a.ParentSpanID[:], b.ParentSpanID[:]),
		cmp.Compare(a.Status, b.Status),
	) < 0
}

func Build(spans []model.Span) Graph {
	return BuildWindow(spans, 0, 0)
}

func BuildWindow(spans []model.Span, start, end int64) Graph {
	nodes := make(map[string]*samples)
	edges := make(map[link]*samples)
	var first, last int64
	addNode := func(s *model.Span) {
		if len(nodes) == 0 {
			first, last = s.StartTime, s.StartTime
		}
		first = min(first, s.StartTime)
		last = max(last, s.StartTime, s.EndTime)
		observe(nodes, s.ServiceName, s)
	}

	byID := make(map[spanKey]*model.Span, len(spans))
	for i := range spans {
		s := &spans[i]
		if s.ServiceName == "" || (start != 0 && max(s.StartTime, s.EndTime) < start) || (end != 0 && s.StartTime > end) {
			continue
		}
		if s.TraceID.IsZero() || s.SpanID.IsZero() {
			addNode(s)
			continue
		}
		k := spanKey{s.TraceID, s.SpanID}
		if prev := byID[k]; prev == nil || earlier(s, prev) {
			byID[k] = s
		}
	}
	for _, s := range byID {
		addNode(s)
		if s.ParentSpanID.IsZero() {
			continue
		}
		parent := byID[spanKey{s.TraceID, s.ParentSpanID}]
		if parent != nil && parent.ServiceName != s.ServiceName {
			observe(edges, link{parent.ServiceName, s.ServiceName}, s)
		}
	}
	if start != 0 {
		first = start
	}
	if end != 0 {
		last = end
	}
	seconds := float64(last-first) / float64(time.Second)
	g := Graph{Nodes: make([]Node, 0, len(nodes)), Edges: make([]Edge, 0, len(edges))}
	for service, b := range nodes {
		g.Nodes = append(g.Nodes, Node{service, b.stats(seconds)})
	}
	for k, b := range edges {
		g.Edges = append(g.Edges, Edge{k.source, k.target, b.stats(seconds)})
	}
	slices.SortFunc(g.Nodes, func(a, b Node) int { return cmp.Compare(a.Service, b.Service) })
	slices.SortFunc(g.Edges, func(a, b Edge) int { return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Target, b.Target)) })
	return g
}
