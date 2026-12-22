package trace

import (
	"bytes"
	"cmp"
	"slices"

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

	order := make([]int, len(spans))
	for i := range spans {
		order[i] = i
		if tree.TraceID.IsZero() && !spans[i].TraceID.IsZero() {
			tree.TraceID = spans[i].TraceID
		}
	}
	slices.SortFunc(order, func(i, j int) int {
		if c := cmp.Compare(spans[i].StartTime, spans[j].StartTime); c != 0 {
			return c
		}
		return bytes.Compare(spans[i].SpanID[:], spans[j].SpanID[:])
	})

	nodes := make([]SpanNode, len(spans))
	byID := make(map[model.SpanID]int, len(nodes))
	for i, index := range order {
		nodes[i].Span = spans[index]
		id := spans[index].SpanID
		if !id.IsZero() {
			if _, exists := byID[id]; !exists {
				byID[id] = i
			}
		}
	}

	type link struct {
		parent, walkID, childCount int
	}
	links := make([]link, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		links[i].parent = -1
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
		links[i].parent = parent
		links[parent].childCount++
	}

	for i := range nodes {
		walkID := i + 1
		for cur := i; cur >= 0 && links[cur].walkID == 0; cur = links[cur].parent {
			links[cur].walkID = walkID
			if parent := links[cur].parent; parent >= 0 && links[parent].walkID == walkID {
				links[cur].parent = -1
				links[parent].childCount--
				nodes[cur].CycleBroken = true
				tree.CycleCount++
				break
			}
		}
	}

	remaining := make([]*SpanNode, len(nodes))
	for i, link := range links {
		if count := link.childCount; count > 0 {
			nodes[i].Children = remaining[:0:count]
			remaining = remaining[count:]
		}
	}
	tree.Roots = remaining[:0]
	for i, link := range links {
		parent := link.parent
		if parent < 0 {
			tree.Roots = append(tree.Roots, &nodes[i])
		} else {
			nodes[parent].Children = append(nodes[parent].Children, &nodes[i])
		}
	}

	hasTime := false
	for _, root := range tree.Roots {
		root.Depth = 0
		root.DisplayStart = root.Span.StartTime
		root.DisplayEnd = root.Span.StartTime + root.Span.DurationNanos()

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
		applyClockSkew(root, tree)
	}

	if hasTime && tree.EndTime > tree.StartTime {
		tree.DurationNanos = tree.EndTime - tree.StartTime
	}
	return tree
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
		if de > tree.EndTime {
			tree.EndTime = de
		}
		if skewed {
			child.ClockSkewAdjusted = true
			tree.SkewCount++
		}
		applyClockSkew(child, tree)
	}
}
