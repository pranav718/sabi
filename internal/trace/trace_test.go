package trace

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

func makeTestSpan(tid model.TraceID, id, parent byte, svc, name string, startMs, durMs int64, status model.StatusCode) model.Span {
	var sid, pid model.SpanID
	sid[7] = id
	if parent != 0 {
		pid[7] = parent
	}
	base := int64(1733400000000000000)
	start := base + startMs*int64(time.Millisecond)
	return model.Span{
		TraceID:      tid,
		SpanID:       sid,
		ParentSpanID: pid,
		ServiceName:  svc,
		Name:         name,
		StartTime:    start,
		EndTime:      start + durMs*int64(time.Millisecond),
		Status:       status,
	}
}

func TestBuildTreeSimple(t *testing.T) {
	tid, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	spans := []model.Span{
		makeTestSpan(tid, 3, 2, "postgres", "SELECT orders", 12, 8, model.StatusOk),
		makeTestSpan(tid, 1, 0, "gateway", "POST /checkout", 0, 50, model.StatusOk),
		makeTestSpan(tid, 2, 1, "checkout", "createOrder", 5, 35, model.StatusOk),
	}

	tree := BuildTree(spans)
	if tree.TotalSpans != 3 || len(tree.Roots) != 1 {
		t.Fatalf("TotalSpans=%d Roots=%d, want 3 and 1", tree.TotalSpans, len(tree.Roots))
	}
	root := tree.Roots[0]
	if root.Span.ServiceName != "gateway" || root.Depth != 0 || len(root.Children) != 1 {
		t.Fatalf("unexpected root: %+v", root)
	}
	child := root.Children[0]
	if child.Span.ServiceName != "checkout" || child.Depth != 1 || len(child.Children) != 1 {
		t.Fatalf("unexpected child: %+v", child)
	}
	grand := child.Children[0]
	if grand.Span.ServiceName != "postgres" || grand.Depth != 2 {
		t.Fatalf("unexpected grandchild: %+v", grand)
	}
	if tree.DurationNanos != 50*int64(time.Millisecond) {
		t.Fatalf("DurationNanos = %d, want 50ms", tree.DurationNanos)
	}
}

func TestBuildTreeOrphans(t *testing.T) {
	tid, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	spans := []model.Span{
		makeTestSpan(tid, 1, 0, "gateway", "GET /items", 0, 20, model.StatusOk),
		makeTestSpan(tid, 2, 99, "inventory", "SELECT stock", 5, 10, model.StatusOk),
	}

	tree := BuildTree(spans)
	if tree.OrphanCount != 1 || len(tree.Roots) != 2 {
		t.Fatalf("OrphanCount=%d Roots=%d, want 1 and 2", tree.OrphanCount, len(tree.Roots))
	}
	if !tree.Roots[1].Orphan || tree.Roots[1].Span.ServiceName != "inventory" {
		t.Fatalf("expected second root to be orphan inventory, got %+v", tree.Roots[1])
	}
}

func TestBuildTreeCycle(t *testing.T) {
	tid, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	spans := []model.Span{
		makeTestSpan(tid, 1, 3, "svc-a", "op-a", 0, 10, model.StatusOk),
		makeTestSpan(tid, 2, 1, "svc-b", "op-b", 1, 8, model.StatusOk),
		makeTestSpan(tid, 3, 2, "svc-c", "op-c", 2, 5, model.StatusOk),
		makeTestSpan(tid, 4, 4, "svc-self", "self-loop", 3, 2, model.StatusOk),
	}

	tree := BuildTree(spans)
	if tree.TotalSpans != 4 {
		t.Fatalf("TotalSpans = %d, want 4", tree.TotalSpans)
	}
	if tree.CycleCount < 2 {
		t.Fatalf("CycleCount = %d, want >= 2", tree.CycleCount)
	}

	var visited int
	var walk func(n *SpanNode)
	walk = func(n *SpanNode) {
		visited++
		for _, c := range n.Children {
			walk(c)
		}
	}
	for _, r := range tree.Roots {
		walk(r)
	}
	if visited != 4 {
		t.Fatalf("visited %d nodes, want 4", visited)
	}
}

func TestClockSkewClamp(t *testing.T) {
	tid, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	parent := makeTestSpan(tid, 1, 0, "gateway", "GET /", 100, 20, model.StatusOk)
	earlyChild := makeTestSpan(tid, 2, 1, "auth", "verify", 85, 10, model.StatusOk)
	lateChild := makeTestSpan(tid, 3, 1, "db", "query", 110, 25, model.StatusOk)

	rawEarlyStart := earlyChild.StartTime
	rawLateEnd := lateChild.EndTime

	tree := BuildTree([]model.Span{parent, earlyChild, lateChild})
	if tree.SkewCount != 2 {
		t.Fatalf("SkewCount = %d, want 2", tree.SkewCount)
	}
	root := tree.Roots[0]
	if len(root.Children) != 2 {
		t.Fatalf("len(Children) = %d, want 2", len(root.Children))
	}

	c0 := root.Children[0]
	if !c0.ClockSkewAdjusted || c0.DisplayStart != root.DisplayStart {
		t.Fatalf("earlyChild not clamped: %+v vs root %+v", c0, root)
	}
	if c0.Span.StartTime != rawEarlyStart {
		t.Fatalf("raw StartTime was mutated")
	}

	c1 := root.Children[1]
	if !c1.ClockSkewAdjusted || c1.DisplayEnd != root.DisplayEnd {
		t.Fatalf("lateChild not clamped: %+v vs root %+v", c1, root)
	}
	if c1.Span.EndTime != rawLateEnd {
		t.Fatalf("raw EndTime was mutated")
	}
}

func TestDiffIdentical(t *testing.T) {
	tid, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	spans := []model.Span{
		makeTestSpan(tid, 1, 0, "gateway", "POST /orders", 0, 30, model.StatusOk),
		makeTestSpan(tid, 2, 1, "postgres", "INSERT order", 5, 10, model.StatusOk),
	}

	diff := DiffSpans(spans, spans)
	if diff.DurationDeltaNs != 0 || diff.Regressions != 0 || diff.NPlusOneCount != 0 {
		t.Fatalf("expected identical diff, got %+v", diff)
	}
	if diff.Roots[0].Kind != DiffSame || diff.Roots[0].Children[0].Kind != DiffSame {
		t.Fatalf("expected DiffSame on all nodes, got %+v", diff.Roots[0])
	}
}

func TestDiffLatencyRegression(t *testing.T) {
	fastID, _ := model.ParseTraceID("11111111111111111111111111111111")
	slowID, _ := model.ParseTraceID("22222222222222222222222222222222")

	fast := []model.Span{
		makeTestSpan(fastID, 1, 0, "gateway", "POST /orders", 0, 20, model.StatusOk),
		makeTestSpan(fastID, 2, 1, "postgres", "SELECT user", 2, 5, model.StatusOk),
	}
	slow := []model.Span{
		makeTestSpan(slowID, 1, 0, "gateway", "POST /orders", 0, 100, model.StatusOk),
		makeTestSpan(slowID, 2, 1, "postgres", "SELECT user", 2, 85, model.StatusOk),
	}

	diff := DiffSpans(fast, slow)
	if diff.DurationDeltaNs != 80*int64(time.Millisecond) {
		t.Fatalf("DurationDeltaNs = %d, want 80ms", diff.DurationDeltaNs)
	}
	dbNode := diff.Roots[0].Children[0]
	if dbNode.Kind != DiffRegression || dbNode.TotalDeltaNs != 80*int64(time.Millisecond) {
		t.Fatalf("unexpected db diff node: %+v", dbNode)
	}
}

func TestDiffNPlusOne(t *testing.T) {
	fastID, _ := model.ParseTraceID("11111111111111111111111111111111")
	slowID, _ := model.ParseTraceID("22222222222222222222222222222222")

	fast := []model.Span{
		makeTestSpan(fastID, 1, 0, "checkout", "POST /orders", 0, 15, model.StatusOk),
		makeTestSpan(fastID, 2, 1, "postgres", "SELECT item", 2, 4, model.StatusOk),
	}
	slow := []model.Span{
		makeTestSpan(slowID, 1, 0, "checkout", "POST /orders", 0, 120, model.StatusOk),
	}
	for i := 0; i < 15; i++ {
		slow = append(slow, makeTestSpan(slowID, byte(10+i), 1, "postgres", "SELECT item", int64(2+i*5), 4, model.StatusOk))
	}

	diff := DiffSpans(fast, slow)
	if diff.NPlusOneCount != 1 {
		t.Fatalf("NPlusOneCount = %d, want 1", diff.NPlusOneCount)
	}
	dbNode := diff.Roots[0].Children[0]
	if dbNode.Kind != DiffNPlusOne || dbNode.BaseCount != 1 || dbNode.TargetCount != 15 {
		t.Fatalf("unexpected N+1 node: %+v", dbNode)
	}
}

func TestDiffMissingAndExtraSpans(t *testing.T) {
	fastID, _ := model.ParseTraceID("11111111111111111111111111111111")
	slowID, _ := model.ParseTraceID("22222222222222222222222222222222")

	fast := []model.Span{
		makeTestSpan(fastID, 1, 0, "gateway", "GET /product", 0, 10, model.StatusOk),
		makeTestSpan(fastID, 2, 1, "redis", "GET product:1", 2, 2, model.StatusOk),
	}
	slow := []model.Span{
		makeTestSpan(slowID, 1, 0, "gateway", "GET /product", 0, 60, model.StatusOk),
		makeTestSpan(slowID, 2, 1, "postgres", "SELECT product", 2, 50, model.StatusOk),
	}

	diff := DiffSpans(fast, slow)
	if diff.RemovedCount != 1 || diff.AddedCount != 1 {
		t.Fatalf("Removed=%d Added=%d, want 1 each", diff.RemovedCount, diff.AddedCount)
	}
	children := diff.Roots[0].Children
	if len(children) != 2 || children[0].Kind != DiffRemoved || children[1].Kind != DiffAdded {
		t.Fatalf("unexpected children diff: %+v %+v", children[0], children[1])
	}
}

func TestDiffGolden(t *testing.T) {
	fastID, _ := model.ParseTraceID("11111111111111111111111111111111")
	slowID, _ := model.ParseTraceID("22222222222222222222222222222222")

	fast := []model.Span{
		makeTestSpan(fastID, 1, 0, "gateway", "POST /checkout", 0, 25, model.StatusOk),
		makeTestSpan(fastID, 2, 1, "auth", "POST /verify", 1, 3, model.StatusOk),
		makeTestSpan(fastID, 3, 1, "checkout", "createOrder", 5, 18, model.StatusOk),
		makeTestSpan(fastID, 4, 3, "redis", "GET cart:42", 6, 2, model.StatusOk),
		makeTestSpan(fastID, 5, 3, "postgres", "SELECT item", 9, 4, model.StatusOk),
	}

	slow := []model.Span{
		makeTestSpan(slowID, 1, 0, "gateway", "POST /checkout", 0, 140, model.StatusOk),
		makeTestSpan(slowID, 2, 1, "auth", "POST /verify", 1, 3, model.StatusOk),
		makeTestSpan(slowID, 3, 1, "checkout", "createOrder", 5, 130, model.StatusOk),
	}
	for i := 0; i < 10; i++ {
		slow = append(slow, makeTestSpan(slowID, byte(10+i), 3, "postgres", "SELECT item", int64(6+i*8), 8, model.StatusOk))
	}
	slow = append(slow, makeTestSpan(slowID, 30, 3, "payments", "POST /charge-retry", 90, 40, model.StatusOk))

	got := FormatDiff(DiffSpans(fast, slow))
	wantBytes, err := os.ReadFile(filepath.Join("testdata", "diff_regression.golden"))
	if err != nil {
		t.Fatalf("read golden failed: %v", err)
	}
	if got != string(wantBytes) {
		t.Fatalf("golden mismatch:\n--- got ---\n%s--- want ---\n%s", got, string(wantBytes))
	}
}
