package wire

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestLogWireConversion(t *testing.T) {
	empty := Logs(nil)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", empty)
	}

	raw, err := json.Marshal(Log(model.LogRecord{
		ObservedTime: 42,
		Severity:     model.SeverityFatal,
		ServiceName:  "edge",
		Body:         "panic",
		Attributes: []model.Attribute{
			model.StringAttr("k", "first"),
			model.StringAttr("k", "dup"),
			model.FloatAttr("nan", math.NaN()),
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["trace_id"]; ok {
		t.Fatalf("expected zero trace_id omitted: %v", got)
	}
	if _, ok := got["span_id"]; ok {
		t.Fatalf("expected zero span_id omitted: %v", got)
	}
	if got["observed_ns"] != "42" || got["severity"] != "FATAL" {
		t.Fatalf("unexpected wire log: %v", got)
	}
	attrs := got["attributes"].(map[string]any)
	if attrs["k"] != "first" || attrs["nan"] != "NaN" {
		t.Fatalf("unexpected wire attrs: %v", attrs)
	}
}
