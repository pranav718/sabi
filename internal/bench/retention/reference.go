package retention

import (
	"math"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/trace"
)

const (
	defaultMinRefCount      = 5
	defaultRareShare        = 0.01
	defaultSlowMultiplier   = 2.0
	defaultMinSlowThreshold = int64(50 * time.Millisecond)
)

// RouteKey identifies a trace entry route by root service and operation name.
type RouteKey struct {
	Service string
	Name    string
}

// ReferenceConfig controls how slow and rare routes are derived from a fixed reference window.
type ReferenceConfig struct {
	MinRefCount      int
	RareShare        float64
	SlowMultiplier   float64
	MinSlowThreshold int64
}

func (c ReferenceConfig) withDefaults() ReferenceConfig {
	if c.MinRefCount <= 0 {
		c.MinRefCount = defaultMinRefCount
	}
	if c.RareShare <= 0 {
		c.RareShare = defaultRareShare
	}
	if c.SlowMultiplier <= 0 {
		c.SlowMultiplier = defaultSlowMultiplier
	}
	if c.MinSlowThreshold <= 0 {
		c.MinSlowThreshold = defaultMinSlowThreshold
	}
	return c
}

// RouteStats summarizes a route's volume and latency in the fixed reference window.
type RouteStats struct {
	Route           RouteKey
	Count           int
	HealthyCount    int
	Share           float64
	MedianNS        int64
	P95NS           int64
	SlowThresholdNS int64
	Rare            bool
}

// ReferenceProfile freezes slow/rare thresholds derived strictly before evaluating target segments.
type ReferenceProfile struct {
	Config      ReferenceConfig
	TotalTraces int
	Routes      map[RouteKey]RouteStats
}

// BuildReferenceProfile computes per-route slow and rare thresholds from complete reference traces.
// Latency percentiles prefer healthy traces and fall back to all valid traces for error-only routes.
func BuildReferenceProfile(traces [][]model.Span, cfg ReferenceConfig) ReferenceProfile {
	cfg = cfg.withDefaults()

	type accum struct {
		count       int
		healthyDurs []float64
		allDurs     []float64
	}
	byRoute := make(map[RouteKey]*accum)
	total := 0

	for _, spans := range traces {
		info := inspectTrace(spans, 0)
		if info.ambiguous {
			continue
		}
		total++
		acc := byRoute[info.route]
		if acc == nil {
			acc = &accum{}
			byRoute[info.route] = acc
		}
		acc.count++
		dur := float64(info.rootDurNS)
		acc.allDurs = append(acc.allDurs, dur)
		if !info.hasError {
			acc.healthyDurs = append(acc.healthyDurs, dur)
		}
	}

	routes := make(map[RouteKey]RouteStats, len(byRoute))
	for rk, acc := range byRoute {
		durs := acc.healthyDurs
		if len(durs) == 0 {
			durs = acc.allDurs
		}
		medianNS := int64(math.Round(query.Percentile(durs, 50)))
		p95NS := int64(math.Round(query.Percentile(durs, 95)))
		multNS := int64(math.Round(float64(medianNS) * cfg.SlowMultiplier))
		threshold := max(p95NS, multNS, cfg.MinSlowThreshold)
		share := float64(acc.count) / float64(total)

		routes[rk] = RouteStats{
			Route:           rk,
			Count:           acc.count,
			HealthyCount:    len(acc.healthyDurs),
			Share:           share,
			MedianNS:        medianNS,
			P95NS:           p95NS,
			SlowThresholdNS: threshold,
			Rare:            acc.count < cfg.MinRefCount || share < cfg.RareShare,
		}
	}

	return ReferenceProfile{
		Config:      cfg,
		TotalTraces: total,
		Routes:      routes,
	}
}

// IsRare reports whether route was unseen or below the rare thresholds in the reference window.
func (p ReferenceProfile) IsRare(route RouteKey) bool {
	st, ok := p.Routes[route]
	return !ok || st.Rare
}

// IsSlow reports whether durNS meets or exceeds the route's frozen slow threshold.
func (p ReferenceProfile) IsSlow(route RouteKey, durNS int64) bool {
	st, ok := p.Routes[route]
	if ok {
		return durNS >= st.SlowThresholdNS
	}
	floor := p.Config.MinSlowThreshold
	if floor <= 0 {
		floor = defaultMinSlowThreshold
	}
	return durNS >= floor
}

type traceInspection struct {
	hasError  bool
	ambiguous bool
	route     RouteKey
	rootDurNS int64
	minStart  int64
	maxEnd    int64
}

func inspectTrace(spans []model.Span, evalCutoff int64) traceInspection {
	if len(spans) == 0 {
		return traceInspection{ambiguous: true}
	}

	var out traceInspection
	seen := make(map[model.SpanID]struct{}, len(spans))
	badID := false
	badDur := false

	for i := range spans {
		s := &spans[i]
		if s.Status == model.StatusError {
			out.hasError = true
		}
		if i == 0 || s.StartTime < out.minStart {
			out.minStart = s.StartTime
		}
		end := s.EndTime
		if end < s.StartTime {
			end = s.StartTime
		}
		if i == 0 || end > out.maxEnd {
			out.maxEnd = end
		}
		if s.EndTime <= s.StartTime {
			badDur = true
		}
		if s.TraceID.IsZero() || s.SpanID.IsZero() {
			badID = true
		} else if _, dup := seen[s.SpanID]; dup {
			badID = true
		} else {
			seen[s.SpanID] = struct{}{}
		}
	}

	tree := trace.BuildTree(spans)
	straddles := evalCutoff > 0 && out.minStart < evalCutoff && out.maxEnd > evalCutoff
	if badID || badDur || straddles || len(tree.Roots) != 1 || tree.OrphanCount > 0 || tree.CycleCount > 0 {
		out.ambiguous = true
		return out
	}

	root := tree.Roots[0]
	if !root.Span.ParentSpanID.IsZero() || root.Span.DurationNanos() <= 0 {
		out.ambiguous = true
		return out
	}
	if countConnected(root) != len(spans) {
		out.ambiguous = true
		return out
	}

	out.route = RouteKey{
		Service: root.Span.ServiceName,
		Name:    root.Span.Name,
	}
	out.rootDurNS = root.Span.DurationNanos()
	return out
}

func countConnected(root *trace.SpanNode) int {
	n := 0
	stack := []*trace.SpanNode{root}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		n++
		stack = append(stack, cur.Children...)
	}
	return n
}
