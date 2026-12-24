package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/run"
)

func TestCheckCheckout(t *testing.T) {
	t.Chdir(t.TempDir())
	capture := func(file string, trace byte, calls int) {
		root := model.Span{
			TraceID: model.TraceID{trace}, SpanID: model.SpanID{1},
			ServiceName: "web", Name: "POST /checkout", StartTime: 1, EndTime: 100,
		}
		spans := []model.Span{root}
		for i := range calls {
			spans = append(spans, model.Span{
				TraceID: root.TraceID, ParentSpanID: root.SpanID, SpanID: model.SpanID{byte(i + 2)},
				ServiceName: "db", Name: "SELECT order", StartTime: 2, EndTime: 2 + int64(trace),
			})
		}
		var r run.Recorder
		if err := r.WriteSpans(t.Context(), spans); err != nil {
			t.Fatal(err)
		}
		s := r.Summary()
		s.Workload = "checkout"
		if err := saveRun(file, s); err != nil {
			t.Fatal(err)
		}
	}
	capture("before", 1, 1)
	capture("control", 2, 1)
	capture("after", 3, 12)
	if out, err := runCLICmd(t.Context(), "check", "before", "control", "--fail-on", "extra-calls"); err != nil || !strings.Contains(out, "0 extra calls") {
		t.Fatalf("control: %s %v", out, err)
	}
	if out, err := runCLICmd(t.Context(), "check", "before", "after"); err != nil || !strings.Contains(out, "11 extra calls") {
		t.Fatalf("report: %s %v", out, err)
	}
	out, err := runCLICmd(t.Context(), "check", "before", "after", "--json", "--fail-on", "extra-calls")
	var result run.Comparison
	if err != exitStatus(2) || json.Unmarshal([]byte(out), &result) != nil || result.ExtraCalls != 11 {
		t.Fatalf("gate: %s %v", out, err)
	}
	if err := saveRun("empty", run.Summary{Version: 1, Workload: "checkout", Incomplete: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLICmd(t.Context(), "check", "before", "empty"); err == nil || err == exitStatus(2) {
		t.Fatalf("expected input error, got %v", err)
	}
}
