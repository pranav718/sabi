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

func TestSpanEventsAndLinksWire(t *testing.T) {
	plain, err := json.Marshal(Span(model.Span{TraceID: model.TraceID{1}, SpanID: model.SpanID{2}, ServiceName: "svc", Name: "op"}))
	if err != nil {
		t.Fatal(err)
	}
	var plainMap map[string]any
	if err := json.Unmarshal(plain, &plainMap); err != nil {
		t.Fatal(err)
	}
	if _, ok := plainMap["events"]; ok {
		t.Fatal("expected empty events omitted")
	}
	if _, ok := plainMap["links"]; ok {
		t.Fatal("expected empty links omitted")
	}

	s := Span(model.Span{
		TraceID:     model.TraceID{1},
		SpanID:      model.SpanID{2},
		ServiceName: "svc",
		Name:        "op",
		Events: []model.SpanEvent{{
			Name:       "cache.miss",
			Timestamp:  123,
			Attributes: []model.Attribute{model.IntAttr("ttl", 5)},
		}},
		Links: []model.SpanLink{{
			TraceID:    model.TraceID{9},
			SpanID:     model.SpanID{8},
			TraceState: "congo=t61rcWkgMzE",
			Attributes: []model.Attribute{model.BoolAttr("primary", true)},
		}},
	})
	if len(s.Events) != 1 || s.Events[0].Name != "cache.miss" || s.Events[0].Timestamp != 123 || s.Events[0].Attributes["ttl"] != int64(5) {
		t.Fatalf("unexpected wire events: %+v", s.Events)
	}
	if len(s.Links) != 1 || s.Links[0].TraceState != "congo=t61rcWkgMzE" || s.Links[0].Attributes["primary"] != true {
		t.Fatalf("unexpected wire links: %+v", s.Links)
	}
}

func TestMetricWireConversion(t *testing.T) {
	empty := Metrics(nil)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", empty)
	}

	raw, err := json.Marshal(Metric(model.MetricPoint{
		Name:        "http.requests",
		ServiceName: "checkout",
		Type:        model.MetricSum,
		Timestamp:   1700,
		Value:       math.Inf(1),
		Attributes:  []model.Attribute{model.IntAttr("status", 200)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got["name"] != "http.requests" || got["service"] != "checkout" || got["type"] != "sum" {
		t.Fatalf("unexpected metric fields: %v", got)
	}
	if got["timestamp_ns"] != "1700" || got["value"] != "+Inf" {
		t.Fatalf("unexpected timestamp/value: %v", got)
	}
	attrs := got["attributes"].(map[string]any)
	if attrs["status"] != float64(200) {
		t.Fatalf("unexpected metric attrs: %v", attrs)
	}
}
