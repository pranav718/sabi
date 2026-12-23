package trace

import "math"

func childCoverage(n *SpanNode) int64 {
	var covered uint64
	until := n.DisplayStart
	for _, child := range n.Children {
		start := max(until, child.DisplayStart)
		end := min(n.DisplayEnd, child.DisplayEnd)
		if end > start {
			covered += uint64(end) - uint64(start)
			until = end
		}
	}
	return int64(min(covered, math.MaxInt64))
}
