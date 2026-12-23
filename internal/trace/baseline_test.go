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

func TestBaselineCountsRequestsWithEvidence(t *testing.T) {
	request := func(id byte, duration int64) []model.Span {
		spans := baselineRequest(id, int64(id)*100, duration)
		if duration >= 20 {
			spans[0].Events = []model.SpanEvent{{Name: "retry"}, {Name: "retry"}, {Name: "private"}}
			spans[0].Attributes = []model.Attribute{model.StringAttr("db.system", "postgresql"), model.StringAttr("db.statement", "private")}
		}
		return spans
	}
	target := BuildTree(request(7, 20))
	target.Roots[0].Span.Attributes = append(target.Roots[0].Span.Attributes, model.StringAttr("http.method", "POST"))
	prior := [][]model.Span{request(1, 10), request(2, 10), request(3, 10), request(4, 10)}
	b, _ := SelectBaseline(target, prior, 0)
	if c := b.Comparison; c == nil || c.Slow != 1 || c.Typical != 4 || len(c.Differences) != 0 {
		t.Fatalf("single slow request: %+v", c)
	}
	b, _ = SelectBaseline(target, append(prior, request(5, 20), request(6, 30)), 0)
	id := target.Roots[0].Span.SpanID.String()
	want := []Difference{{Label: "db.system=postgresql", Slow: 3, SpanID: id}, {Label: "event=retry", Slow: 3, SpanID: id}}
	if c := b.Comparison; c == nil || c.Slow != 3 || c.Typical != 4 || !slices.Equal(c.Differences, want) {
		t.Fatalf("comparison: %+v", c)
	}
}
