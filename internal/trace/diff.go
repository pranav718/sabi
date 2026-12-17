package trace

import (
	"fmt"
	"strings"

	"github.com/pranav718/sabi/internal/model"
)

type DiffKind uint8

const (
	DiffSame DiffKind = iota
	DiffRegression
	DiffImprovement
	DiffNPlusOne
	DiffAdded
	DiffRemoved
	DiffErrorSpike
)

func (k DiffKind) String() string {
	switch k {
	case DiffRegression:
		return "regression"
	case DiffImprovement:
		return "improvement"
	case DiffNPlusOne:
		return "n+1"
	case DiffAdded:
		return "added"
	case DiffRemoved:
		return "removed"
	case DiffErrorSpike:
		return "error"
	default:
		return "same"
	}
}

type DiffNode struct {
	ServiceName   string
	Name          string
	Depth         int
	BaseCount     int
	TargetCount   int
	CountDelta    int
	BaseTotalNs   int64
	TargetTotalNs int64
	TotalDeltaNs  int64
	BaseAvgNs     int64
	TargetAvgNs   int64
	BaseErrors    int
	TargetErrors  int
	Kind          DiffKind
	Children      []*DiffNode
}

type TraceDiff struct {
	BaseTraceID      model.TraceID
	TargetTraceID    model.TraceID
	BaseDurationNs   int64
	TargetDurationNs int64
	DurationDeltaNs  int64
	BaseSpans        int
	TargetSpans      int
	Roots            []*DiffNode
	Regressions      int
	NPlusOneCount    int
	AddedCount       int
	RemovedCount     int
}

func DiffSpans(base, target []model.Span) *TraceDiff {
	return DiffTrees(BuildTree(base), BuildTree(target))
}

func DiffTrees(base, target *TraceTree) *TraceDiff {
	if base == nil {
		base = &TraceTree{}
	}
	if target == nil {
		target = &TraceTree{}
	}

	diff := &TraceDiff{
		BaseTraceID:      base.TraceID,
		TargetTraceID:    target.TraceID,
		BaseDurationNs:   base.DurationNanos,
		TargetDurationNs: target.DurationNanos,
		DurationDeltaNs:  target.DurationNanos - base.DurationNanos,
		BaseSpans:        base.TotalSpans,
		TargetSpans:      target.TotalSpans,
	}

	diff.Roots = alignLevel(base.Roots, target.Roots, 0, diff)
	return diff
}

type spanKey struct {
	service string
	name    string
}

type spanGroup struct {
	key      spanKey
	nodes    []*SpanNode
	totalNs  int64
	errors   int
	children []*SpanNode
}

func groupSiblings(nodes []*SpanNode) ([]spanKey, map[spanKey]*spanGroup) {
	order := make([]spanKey, 0, len(nodes))
	groups := make(map[spanKey]*spanGroup, len(nodes))

	for _, n := range nodes {
		k := spanKey{service: n.Span.ServiceName, name: n.Span.Name}
		g, ok := groups[k]
		if !ok {
			g = &spanGroup{key: k}
			groups[k] = g
			order = append(order, k)
		}
		g.nodes = append(g.nodes, n)
		g.totalNs += n.Span.DurationNanos()
		if n.Span.Status == model.StatusError {
			g.errors++
		}
		if len(n.Children) > 0 {
			g.children = append(g.children, n.Children...)
		}
	}
	return order, groups
}

func alignLevel(baseNodes, targetNodes []*SpanNode, depth int, summary *TraceDiff) []*DiffNode {
	baseOrder, baseGroups := groupSiblings(baseNodes)
	targetOrder, targetGroups := groupSiblings(targetNodes)

	mergedOrder := make([]spanKey, 0, len(baseOrder)+len(targetOrder))
	seen := make(map[spanKey]struct{}, len(baseOrder)+len(targetOrder))
	for _, k := range baseOrder {
		mergedOrder = append(mergedOrder, k)
		seen[k] = struct{}{}
	}
	for _, k := range targetOrder {
		if _, ok := seen[k]; !ok {
			mergedOrder = append(mergedOrder, k)
			seen[k] = struct{}{}
		}
	}

	out := make([]*DiffNode, 0, len(mergedOrder))
	for _, k := range mergedOrder {
		bg := baseGroups[k]
		tg := targetGroups[k]

		dn := &DiffNode{
			ServiceName: k.service,
			Name:        k.name,
			Depth:       depth,
		}
		if bg != nil {
			dn.BaseCount = len(bg.nodes)
			dn.BaseTotalNs = bg.totalNs
			dn.BaseErrors = bg.errors
			if dn.BaseCount > 0 {
				dn.BaseAvgNs = dn.BaseTotalNs / int64(dn.BaseCount)
			}
		}
		if tg != nil {
			dn.TargetCount = len(tg.nodes)
			dn.TargetTotalNs = tg.totalNs
			dn.TargetErrors = tg.errors
			if dn.TargetCount > 0 {
				dn.TargetAvgNs = dn.TargetTotalNs / int64(dn.TargetCount)
			}
		}
		dn.CountDelta = dn.TargetCount - dn.BaseCount
		dn.TotalDeltaNs = dn.TargetTotalNs - dn.BaseTotalNs
		dn.Kind = classifyDiff(dn)

		switch dn.Kind {
		case DiffRegression:
			summary.Regressions++
		case DiffNPlusOne:
			summary.NPlusOneCount++
			summary.Regressions++
		case DiffAdded:
			summary.AddedCount++
		case DiffRemoved:
			summary.RemovedCount++
		}

		var bChildren, tChildren []*SpanNode
		if bg != nil {
			bChildren = bg.children
		}
		if tg != nil {
			tChildren = tg.children
		}
		if len(bChildren) > 0 || len(tChildren) > 0 {
			dn.Children = alignLevel(bChildren, tChildren, depth+1, summary)
		}
		out = append(out, dn)
	}
	return out
}

func classifyDiff(dn *DiffNode) DiffKind {
	if dn.BaseCount == 0 && dn.TargetCount > 0 {
		return DiffAdded
	}
	if dn.BaseCount > 0 && dn.TargetCount == 0 {
		return DiffRemoved
	}
	if dn.BaseCount > 0 && dn.TargetCount >= dn.BaseCount*3 && dn.CountDelta >= 3 {
		return DiffNPlusOne
	}
	if dn.TargetErrors > dn.BaseErrors {
		return DiffErrorSpike
	}

	threshold := max(int64(1_000_000), dn.BaseTotalNs/20)
	if dn.TotalDeltaNs >= threshold || (dn.BaseTotalNs == 0 && dn.TotalDeltaNs > 0) {
		return DiffRegression
	}
	if -dn.TotalDeltaNs >= threshold {
		return DiffImprovement
	}
	return DiffSame
}

func FormatDiff(d *TraceDiff) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Trace Diff: %s -> %s\n", d.BaseTraceID.String(), d.TargetTraceID.String())
	fmt.Fprintf(&b, "Duration:   %s -> %s (%s)\n", formatDurationNs(d.BaseDurationNs), formatDurationNs(d.TargetDurationNs), formatSignedDurationNs(d.DurationDeltaNs))
	fmt.Fprintf(&b, "Spans:      %d -> %d (%+d)\n", d.BaseSpans, d.TargetSpans, d.TargetSpans-d.BaseSpans)
	for _, r := range d.Roots {
		formatDiffNode(&b, r, "", true)
	}
	return b.String()
}

func formatDiffNode(b *strings.Builder, n *DiffNode, prefix string, isLast bool) {
	branch := "+- "
	nextPrefix := prefix + "   "
	if !isLast {
		branch = "|- "
		nextPrefix = prefix + "|  "
	}

	tag := strings.ToUpper(n.Kind.String())
	countPart := fmt.Sprintf("x%d->x%d", n.BaseCount, n.TargetCount)
	if n.BaseCount == n.TargetCount {
		countPart = fmt.Sprintf("x%d", n.TargetCount)
	}

	fmt.Fprintf(b, "%s%s[%s] %s %s (%s, %s -> %s, %s)\n",
		prefix,
		branch,
		tag,
		n.ServiceName,
		n.Name,
		countPart,
		formatDurationNs(n.BaseTotalNs),
		formatDurationNs(n.TargetTotalNs),
		formatSignedDurationNs(n.TotalDeltaNs),
	)

	for i, c := range n.Children {
		formatDiffNode(b, c, nextPrefix, i == len(n.Children)-1)
	}
}

func formatDurationNs(ns int64) string {
	ms := float64(ns) / 1e6
	return fmt.Sprintf("%.1fms", ms)
}

func formatSignedDurationNs(ns int64) string {
	ms := float64(ns) / 1e6
	if ns >= 0 {
		return fmt.Sprintf("+%.1fms", ms)
	}
	return fmt.Sprintf("%.1fms", ms)
}
