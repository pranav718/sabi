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
	diff := DiffTrees(checkoutTrace(1), checkoutTrace(12))
	db := diff.Roots[0].Children[0]
	if db.CountDelta != 11 || db.TargetTotalNs <= diff.TargetDurationNs || diff.DurationDeltaNs != 0 {
		t.Fatalf("extra calls=%d, query time=%d, checkout time=%d, change=%d",
			db.CountDelta, db.TargetTotalNs, diff.TargetDurationNs, diff.DurationDeltaNs)
	}
}
