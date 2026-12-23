package trace

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/pranav718/sabi/internal/model"
)

type Baseline struct {
	StartNS    int64       `json:"start_ns,string"`
	EndNS      int64       `json:"end_ns,string"`
	Samples    int         `json:"samples"`
	MedianNS   int64       `json:"median_ns"`
	Excluded   int         `json:"excluded"`
	Comparison *Comparison `json:"comparison,omitempty"`
}

func SelectBaseline(target *TraceTree, candidates [][]model.Span, start int64) (Baseline, *TraceTree) {
	b := Baseline{StartNS: start, EndNS: target.StartTime, Excluded: len(candidates)}
	if len(target.Roots) != 1 || !target.Roots[0].Span.ParentSpanID.IsZero() {
		return b, nil
	}

	var healthy []*TraceTree
	for _, spans := range candidates {
		if tree := healthyTrace(&target.Roots[0].Span, start, spans); tree != nil {
			healthy = append(healthy, tree)
		}
	}
	b.Samples = len(healthy)
	b.Excluded -= b.Samples
	if b.Samples == 0 {
		return b, nil
	}

	slices.SortFunc(healthy, func(a, b *TraceTree) int {
		return cmp.Compare(a.DurationNanos, b.DurationNanos)
	})
	lo := healthy[(b.Samples-1)/2].DurationNanos
	hi := healthy[b.Samples/2].DurationNanos
	b.MedianNS = lo + (hi-lo)/2
	if b.Samples < 3 {
		return b, nil
	}

	// Both middle durations are equally close, even when the median is half a nanosecond.
	var ref *TraceTree
	for _, t := range healthy {
		if t.DurationNanos != lo && t.DurationNanos != hi {
			continue
		}
		if ref == nil || t.StartTime > ref.StartTime ||
			t.StartTime == ref.StartTime && bytes.Compare(t.TraceID[:], ref.TraceID[:]) < 0 {
			ref = t
		}
	}
	b.Comparison = compareSignals(target, healthy, b.MedianNS)
	return b, ref
}

func healthyTrace(target *model.Span, start int64, spans []model.Span) *TraceTree {
	if len(spans) == 0 || spans[0].TraceID.IsZero() || spans[0].TraceID == target.TraceID {
		return nil
	}
	for i := range spans {
		s := &spans[i]
		if s.TraceID != spans[0].TraceID || s.StartTime < start || s.EndTime >= target.StartTime || s.Status == model.StatusError {
			return nil
		}
	}
	tree := BuildTree(spans)
	if !completeTrace(tree) {
		return nil
	}
	root := &tree.Roots[0].Span
	if root.ServiceName != target.ServiceName || root.Name != target.Name || root.DurationNanos() == 0 {
		return nil
	}
	return tree
}

func completeTrace(tree *TraceTree) bool {
	var check Explanation
	return check.checkTree(tree, "trace") == nil && len(check.Warnings) == 0
}
