package trace

import (
	"fmt"
	"math"
	"slices"
	"strconv"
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
	Overflow         bool `json:"-"`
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
		Overflow:         base.DurationNanos < 0 || target.DurationNanos < 0,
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

type spanStats struct {
	count    int
	totalNs  int64
	errors   int
	children []*SpanNode
}

func (s *spanStats) add(n *SpanNode, summary *TraceDiff) {
	s.count++
	if d := n.Span.DurationNanos(); d > math.MaxInt64-s.totalNs {
		summary.Overflow = true
		s.totalNs = math.MaxInt64
	} else {
		s.totalNs += d
	}
	if n.Span.Status == model.StatusError {
		s.errors++
	}
	if s.children == nil {
		s.children = slices.Clip(n.Children)
	} else {
		s.children = append(s.children, n.Children...)
	}
}

type spanGroup struct {
	key          spanKey
	base, target spanStats
}

func alignLevel(baseNodes, targetNodes []*SpanNode, depth int, summary *TraceDiff) []*DiffNode {
	var index map[spanKey]int
	groups := make([]spanGroup, 0, 4)
	group := func(n *SpanNode) *spanGroup {
		k := spanKey{service: n.Span.ServiceName, name: n.Span.Name}
		if index == nil {
			for i := range groups {
				if groups[i].key == k {
					return &groups[i]
				}
			}
			if len(groups) == 4 {
				index = make(map[spanKey]int)
				for i := range groups {
					index[groups[i].key] = i
				}
			}
		} else if i, ok := index[k]; ok {
			return &groups[i]
		}
		if index != nil {
			index[k] = len(groups)
		}
		groups = append(groups, spanGroup{key: k})
		return &groups[len(groups)-1]
	}
	for _, n := range baseNodes {
		group(n).base.add(n, summary)
	}
	for _, n := range targetNodes {
		group(n).target.add(n, summary)
	}

	out := make([]*DiffNode, len(groups))
	nodes := make([]DiffNode, len(groups))
	for i := range groups {
		g := &groups[i]
		nodes[i] = DiffNode{
			ServiceName:   g.key.service,
			Name:          g.key.name,
			Depth:         depth,
			BaseCount:     g.base.count,
			TargetCount:   g.target.count,
			BaseTotalNs:   g.base.totalNs,
			TargetTotalNs: g.target.totalNs,
			BaseErrors:    g.base.errors,
			TargetErrors:  g.target.errors,
		}
		dn := &nodes[i]
		if dn.BaseCount > 0 {
			dn.BaseAvgNs = dn.BaseTotalNs / int64(dn.BaseCount)
		}
		if dn.TargetCount > 0 {
			dn.TargetAvgNs = dn.TargetTotalNs / int64(dn.TargetCount)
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

		if len(g.base.children) > 0 || len(g.target.children) > 0 {
			dn.Children = alignLevel(g.base.children, g.target.children, depth+1, summary)
		}
		out[i] = dn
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
	fmt.Fprintf(&b, "Duration:   %.1fms -> %.1fms (%+.1fms)\n", milliseconds(d.BaseDurationNs), milliseconds(d.TargetDurationNs), milliseconds(d.DurationDeltaNs))
	fmt.Fprintf(&b, "Spans:      %d -> %d (%+d)\n", d.BaseSpans, d.TargetSpans, d.TargetSpans-d.BaseSpans)
	for i, r := range d.Roots {
		formatDiffNode(&b, r, "", i == len(d.Roots)-1)
	}
	return b.String()
}

func formatDiffNode(b *strings.Builder, n *DiffNode, prefix string, isLast bool) {
	branch := "+- "
	indent := "   "
	if !isLast {
		branch = "|- "
		indent = "|  "
	}

	b.WriteString(prefix)
	b.WriteString(branch)
	b.WriteByte('[')
	b.WriteString(strings.ToUpper(n.Kind.String()))
	b.WriteString("] ")
	b.WriteString(n.ServiceName)
	b.WriteByte(' ')
	b.WriteString(n.Name)
	b.WriteString(" (x")
	b.WriteString(strconv.Itoa(n.BaseCount))
	if n.BaseCount != n.TargetCount {
		b.WriteString("->x")
		b.WriteString(strconv.Itoa(n.TargetCount))
	}
	b.WriteString(", ")
	writeDuration(b, n.BaseTotalNs)
	b.WriteString(" -> ")
	writeDuration(b, n.TargetTotalNs)
	b.WriteString(", ")
	if n.TotalDeltaNs >= 0 {
		b.WriteByte('+')
	}
	writeDuration(b, n.TotalDeltaNs)
	b.WriteString(")\n")

	if len(n.Children) > 0 {
		nextPrefix := prefix + indent
		for i, c := range n.Children {
			formatDiffNode(b, c, nextPrefix, i == len(n.Children)-1)
		}
	}
}

func milliseconds(ns int64) float64 {
	return float64(ns) / 1e6
}

func writeDuration(b *strings.Builder, ns int64) {
	var buf [24]byte
	b.Write(strconv.AppendFloat(buf[:0], milliseconds(ns), 'f', 1, 64))
	b.WriteString("ms")
}
