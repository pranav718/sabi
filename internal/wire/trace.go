package wire

import "github.com/pranav718/sabi/internal/trace"

type spanNode struct {
	SpanData
	Depth             int        `json:"depth"`
	DisplayStart      int64      `json:"display_start_ns,string"`
	DisplayEnd        int64      `json:"display_end_ns,string"`
	Orphan            bool       `json:"orphan,omitempty"`
	CycleBroken       bool       `json:"cycle_broken,omitempty"`
	ClockSkewAdjusted bool       `json:"clock_skew_adjusted,omitempty"`
	Children          []spanNode `json:"children"`
}

func nodes(in []*trace.SpanNode) []spanNode {
	out := make([]spanNode, len(in))
	for i, n := range in {
		out[i] = spanNode{SpanData: Span(n.Span), Depth: n.Depth, DisplayStart: n.DisplayStart, DisplayEnd: n.DisplayEnd, Orphan: n.Orphan, CycleBroken: n.CycleBroken, ClockSkewAdjusted: n.ClockSkewAdjusted, Children: nodes(n.Children)}
	}
	return out
}

func Tree(t *trace.TraceTree) map[string]any {
	return map[string]any{
		"trace_id": t.TraceID.String(), "total_spans": t.TotalSpans, "duration_ns": t.DurationNanos,
		"orphan_count": t.OrphanCount, "cycle_count": t.CycleCount, "skew_count": t.SkewCount,
		"roots": nodes(t.Roots),
	}
}

type diffNode struct {
	Service      string     `json:"service"`
	Name         string     `json:"name"`
	Kind         string     `json:"kind"`
	Depth        int        `json:"depth"`
	BaseCount    int        `json:"base_count"`
	TargetCount  int        `json:"target_count"`
	CountDelta   int        `json:"count_delta"`
	BaseTotal    int64      `json:"base_total_ns"`
	TargetTotal  int64      `json:"target_total_ns"`
	TotalDelta   int64      `json:"total_delta_ns"`
	BaseAvg      int64      `json:"base_avg_ns"`
	TargetAvg    int64      `json:"target_avg_ns"`
	BaseErrors   int        `json:"base_errors"`
	TargetErrors int        `json:"target_errors"`
	Children     []diffNode `json:"children"`
}

func changes(in []*trace.DiffNode) []diffNode {
	out := make([]diffNode, len(in))
	for i, n := range in {
		out[i] = diffNode{Service: n.ServiceName, Name: n.Name, Kind: n.Kind.String(), Depth: n.Depth,
			BaseCount: n.BaseCount, TargetCount: n.TargetCount, CountDelta: n.CountDelta,
			BaseTotal: n.BaseTotalNs, TargetTotal: n.TargetTotalNs, TotalDelta: n.TotalDeltaNs,
			BaseAvg: n.BaseAvgNs, TargetAvg: n.TargetAvgNs, BaseErrors: n.BaseErrors, TargetErrors: n.TargetErrors,
			Children: changes(n.Children)}
	}
	return out
}

func Diff(d *trace.TraceDiff) map[string]any {
	return map[string]any{
		"base_trace_id": d.BaseTraceID.String(), "target_trace_id": d.TargetTraceID.String(),
		"base_duration_ns": d.BaseDurationNs, "target_duration_ns": d.TargetDurationNs, "duration_delta_ns": d.DurationDeltaNs,
		"base_spans": d.BaseSpans, "target_spans": d.TargetSpans,
		"regressions": d.Regressions, "n_plus_one_count": d.NPlusOneCount, "added_count": d.AddedCount, "removed_count": d.RemovedCount,
		"roots": changes(d.Roots),
	}
}
