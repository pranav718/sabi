package trace

import (
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

func checkoutTrace(calls int) *TraceTree {
	const ms = int64(time.Millisecond)
	id := model.TraceID{1, byte(calls)}
	root := model.Span{
		TraceID: id, SpanID: model.SpanID{1}, ServiceName: "checkout", Name: "POST /checkout",
		StartTime: ms, EndTime: 101 * ms, Status: model.StatusOk,
	}
	spans := []model.Span{root}
	for i := range calls {
		start := root.StartTime + int64(i)*5*ms
		spans = append(spans, model.Span{
			TraceID: id, SpanID: model.SpanID{byte(i + 2)}, ParentSpanID: root.SpanID,
			ServiceName: "db", Name: "query", Status: model.StatusOk,
			StartTime: start, EndTime: start + 10*ms,
		})
	}
	return BuildTree(spans)
}

func TestCheckoutParallelCalls(t *testing.T) {
	report, err := Explain(checkoutTrace(12), checkoutTrace(1))
	if err != nil {
		t.Fatal(err)
	}
	root, db := report.Operations[0], report.Operations[1]
	if db.Calls-db.ReferenceCalls != 11 || len(db.SpanIDs) != 12 || db.TotalNS != 120e6 || report.DurationNS != report.ReferenceDurationNS {
		t.Fatalf("unexpected query comparison: %+v", db)
	}
	if root.CoveredNS != 65e6 || root.UncoveredNS != 35e6 {
		t.Fatalf("unexpected checkout coverage: %+v", root)
	}
}

func TestChildCoverage(t *testing.T) {
	id := model.TraceID{1}
	parent := makeTestSpan(id, 1, 0, "checkout", "order", 100, 100, model.StatusOk)
	tree := BuildTree([]model.Span{
		parent,
		makeTestSpan(id, 3, 1, "db", "query", 130, 60, model.StatusOk),
		makeTestSpan(id, 2, 1, "db", "query", 100, 70, model.StatusOk),
	})
	if got := time.Duration(childCoverage(tree.Roots[0])); got != 90*time.Millisecond {
		t.Fatalf("overlapping calls covered %s, want 90ms", got)
	}

	tree = BuildTree([]model.Span{
		parent,
		makeTestSpan(id, 2, 1, "db", "query", 90, 30, model.StatusOk),
		makeTestSpan(id, 3, 1, "db", "query", 180, 40, model.StatusOk),
		makeTestSpan(id, 4, 3, "db", "read", 180, 40, model.StatusOk),
	})
	report, err := Explain(tree, nil)
	if err != nil || report.Operations[0].CoveredNS != 50e6 || report.Operations[1].UncoveredNS != 30e6 || len(report.Warnings) == 0 {
		t.Fatalf("clock adjustment: %+v, %v", report, err)
	}
}
