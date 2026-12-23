package trace

import (
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func baselineRequest(id byte, start, duration int64) []model.Span {
	return []model.Span{{
		TraceID: model.TraceID{id}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "checkout",
		StartTime: start, EndTime: start + duration,
	}}
}

func TestSelectBaseline(t *testing.T) {
	target := BuildTree(baselineRequest(9, 100, 40))
	failed := baselineRequest(4, 40, 8)
	failed = append(failed, model.Span{
		TraceID: failed[0].TraceID, SpanID: model.SpanID{2}, ParentSpanID: failed[0].SpanID,
		StartTime: 41, EndTime: 42, Status: model.StatusError,
	})
	broken := baselineRequest(5, 50, 9)
	broken[0].ParentSpanID = model.SpanID{42}
	other := baselineRequest(6, 60, 12)
	other[0].Name = "Checkout"
	candidates := [][]model.Span{
		baselineRequest(1, 10, 2), baselineRequest(2, 20, 6), baselineRequest(3, 30, 4),
		failed, broken, other, baselineRequest(7, 99, 2), baselineRequest(8, 5, 4), baselineRequest(9, 80, 3),
	}
	start := candidates[0][0].StartTime
	b, ref := SelectBaseline(target, candidates, start)
	if b.Samples != 3 || b.Excluded != 6 || b.MedianNS != 4 || ref == nil || ref.TraceID != (model.TraceID{3}) {
		t.Fatalf("baseline %+v, reference %v", b, ref)
	}
	if _, ref := SelectBaseline(target, candidates[1:], start); ref != nil {
		t.Fatal("selected a reference from only two healthy requests")
	}
}

func TestBaselineMedianTie(t *testing.T) {
	target := BuildTree(baselineRequest(9, 100, 40))
	candidates := [][]model.Span{
		baselineRequest(1, 10, 6), baselineRequest(3, 20, 6),
		baselineRequest(2, 20, 7), baselineRequest(4, 30, 8),
	}
	for range 2 {
		b, ref := SelectBaseline(target, candidates, 0)
		if b.MedianNS != 6 || ref == nil || ref.TraceID != (model.TraceID{2}) {
			t.Fatalf("baseline %+v, reference %v", b, ref)
		}
		slices.Reverse(candidates)
	}
}
