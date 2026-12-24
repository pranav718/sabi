package replay

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/pranav718/sabi/internal/model"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

const (
	BatchSize     = 1000
	Seed          = 718
	spansPerTrace = 4
)

var operations = [...]string{"POST /checkout", "cart.read", "inventory.reserve", "orders.insert"}

type Workload struct {
	Rows    int   `json:"spans"`
	StartNS int64 `json:"start_unix_ns"`
}

func traceID(n int) (id model.TraceID) {
	r := rand.NewPCG(Seed, uint64(n))
	binary.BigEndian.PutUint64(id[:], r.Uint64())
	binary.BigEndian.PutUint64(id[8:], uint64(n+1))
	return id
}

func spanID(i int) (id model.SpanID) {
	binary.BigEndian.PutUint64(id[:], uint64(i+1))
	return id
}

func (w Workload) span(i int) model.Span {
	n, part := i/spansPerTrace, i%spansPerTrace
	start := w.StartNS + int64(n+part*3)*int64(time.Millisecond)
	s := model.Span{
		TraceID: traceID(n), SpanID: spanID(i), StartTime: start,
		Name: operations[part], ServiceName: "checkout", Status: model.StatusOk,
		Kind: model.SpanKindServer, EndTime: start + int64(12*time.Millisecond),
	}
	if part != 0 {
		s.Kind = model.SpanKindClient
		s.ParentSpanID = spanID(i - part)
		s.EndTime = start + int64(100+n%2500)*int64(time.Microsecond)
	} else if n%100 == 0 {
		s.Status = model.StatusError
	}
	return s
}

func (w Workload) Batch(first int) *collector.ExportTraceServiceRequest {
	spans := make([]*trace.Span, min(BatchSize, w.Rows-first))
	for j := range spans {
		s := w.span(first + j)
		sp := &trace.Span{
			TraceId: s.TraceID[:], SpanId: s.SpanID[:], Name: s.Name,
			StartTimeUnixNano: uint64(s.StartTime), EndTimeUnixNano: uint64(s.EndTime),
			Kind: trace.Span_SpanKind(s.Kind), Status: &trace.Status{Code: trace.Status_StatusCode(s.Status)},
		}
		if !s.ParentSpanID.IsZero() {
			sp.ParentSpanId = s.ParentSpanID[:]
		}
		spans[j] = sp
	}
	return &collector.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource: &resource.Resource{Attributes: []*common.KeyValue{{
			Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "checkout"}},
		}}},
		ScopeSpans: []*trace.ScopeSpans{{Spans: spans}},
	}}}
}

func (w Workload) checkSpan(s model.Span) error {
	id := binary.BigEndian.Uint64(s.SpanID[:])
	if id == 0 || id > uint64(w.Rows) {
		return fmt.Errorf("unexpected span ID %s", s.SpanID)
	}
	want := w.span(int(id) - 1)
	if s.TraceID != want.TraceID || s.ParentSpanID != want.ParentSpanID || s.Name != want.Name ||
		s.ServiceName != want.ServiceName || s.Kind != want.Kind || s.Status != want.Status ||
		s.StartTime != want.StartTime || s.EndTime != want.EndTime {
		return fmt.Errorf("wrong data for span %s", s.SpanID)
	}
	return nil
}

func (w Workload) counts() map[string]int {
	return map[string]int{
		"| count()":              w.Rows,
		"status=error | count()": (w.Rows + 399) / 400,
	}
}
