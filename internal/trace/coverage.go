package trace

func childCoverage(n *SpanNode) int64 {
	duration := n.Span.DurationNanos()
	var covered, until int64
	// Use each parent's own timeline. Display times may be clipped by an ancestor.
	for _, child := range n.Children {
		start := max(child.Span.StartTime, n.Span.StartTime) - n.Span.StartTime
		if start < 0 || start >= duration {
			break
		}
		end := start + min(child.Span.DurationNanos(), duration-start)
		covered += max(0, end-max(until, start))
		until = max(until, end)
	}
	return covered
}
