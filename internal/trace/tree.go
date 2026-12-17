package trace

import (
	"bytes"
	"sort"

	"github.com/pranav718/sabi/internal/model"
)

type SpanNode struct {
	Span              model.Span
	Children          []*SpanNode
	Depth             int
	DisplayStart      int64
	DisplayEnd        int64
	Orphan            bool
	CycleBroken       bool
	ClockSkewAdjusted bool
}

func (n *SpanNode) DisplayDurationNanos() int64 {
	if n.DisplayEnd <= n.DisplayStart {
		return 0
	}
	return n.DisplayEnd - n.DisplayStart
}

type TraceTree struct {
	TraceID       model.TraceID
	Roots         []*SpanNode
	TotalSpans    int
	OrphanCount   int
	CycleCount    int
	SkewCount     int
	StartTime     int64
	EndTime       int64
	DurationNanos int64
}

func BuildTree(spans []model.Span) *TraceTree {
	tree := &TraceTree{TotalSpans: len(spans)}
	if len(spans) == 0 {
		return tree
	}

	nodes := make([]*SpanNode, len(spans))
	for i := range spans {
		nodes[i] = &SpanNode{Span: spans[i]}
		if tree.TraceID.IsZero() && !spans[i].TraceID.IsZero() {
			tree.TraceID = spans[i].TraceID
		}
	}

	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Span.StartTime != nodes[j].Span.StartTime {
			return nodes[i].Span.StartTime < nodes[j].Span.StartTime
		}
		return bytes.Compare(nodes[i].Span.SpanID[:], nodes[j].Span.SpanID[:]) < 0
	})

	byID := make(map[model.SpanID]*SpanNode, len(nodes))
	for _, n := range nodes {
		if !n.Span.SpanID.IsZero() {
			if _, exists := byID[n.Span.SpanID]; !exists {
				byID[n.Span.SpanID] = n
			}
		}
	}

	parentOf := make(map[*SpanNode]*SpanNode, len(nodes))
	for _, n := range nodes {
		pid := n.Span.ParentSpanID
		if pid.IsZero() {
			continue
		}
		if pid == n.Span.SpanID {
			n.CycleBroken = true
			tree.CycleCount++
			continue
		}
		parent, ok := byID[pid]
		if !ok {
			n.Orphan = true
			tree.OrphanCount++
			continue
		}
		parentOf[n] = parent
	}

	state := make(map[*SpanNode]uint8, len(nodes))
	for _, n := range nodes {
		if state[n] != 0 {
			continue
		}
		var path []*SpanNode
		cur := n
		for cur != nil && state[cur] == 0 {
			state[cur] = 1
			path = append(path, cur)
			next := parentOf[cur]
			if next != nil && state[next] == 1 {
				delete(parentOf, cur)
				cur.CycleBroken = true
				tree.CycleCount++
				break
			}
			cur = next
		}
		for _, p := range path {
			state[p] = 2
		}
	}

	for _, n := range nodes {
		parent := parentOf[n]
		if parent == nil {
			tree.Roots = append(tree.Roots, n)
		} else {
			parent.Children = append(parent.Children, n)
		}
	}

	sortNodes(tree.Roots)

	hasTime := false
	for _, root := range tree.Roots {
		root.Depth = 0
		root.DisplayStart = root.Span.StartTime
		root.DisplayEnd = root.Span.StartTime + root.Span.DurationNanos()
		applyClockSkew(root, tree)

		if !hasTime {
			tree.StartTime = root.DisplayStart
			tree.EndTime = root.DisplayEnd
			hasTime = true
		} else {
			if root.DisplayStart < tree.StartTime {
				tree.StartTime = root.DisplayStart
			}
			if root.DisplayEnd > tree.EndTime {
				tree.EndTime = root.DisplayEnd
			}
		}
	}

	if hasTime && tree.EndTime > tree.StartTime {
		tree.DurationNanos = tree.EndTime - tree.StartTime
	}
	return tree
}

func sortNodes(nodes []*SpanNode) {
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Span.StartTime != nodes[j].Span.StartTime {
			return nodes[i].Span.StartTime < nodes[j].Span.StartTime
		}
		return bytes.Compare(nodes[i].Span.SpanID[:], nodes[j].Span.SpanID[:]) < 0
	})
	for _, n := range nodes {
		if len(n.Children) > 0 {
			sortNodes(n.Children)
		}
	}
}

func applyClockSkew(parent *SpanNode, tree *TraceTree) {
	for _, child := range parent.Children {
		child.Depth = parent.Depth + 1
		dur := child.Span.DurationNanos()
		ds := child.Span.StartTime
		de := ds + dur
		skewed := false

		if ds < parent.DisplayStart {
			ds = parent.DisplayStart
			de = ds + dur
			skewed = true
		}
		if parent.DisplayEnd > parent.DisplayStart && de > parent.DisplayEnd {
			if ds > parent.DisplayEnd {
				ds = parent.DisplayEnd
			}
			de = parent.DisplayEnd
			skewed = true
		}

		child.DisplayStart = ds
		child.DisplayEnd = de
		if skewed {
			child.ClockSkewAdjusted = true
			tree.SkewCount++
		}
		applyClockSkew(child, tree)
	}
}
