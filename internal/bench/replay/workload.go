package replay

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"reflect"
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
	serviceName   = "checkout"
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
		Name: operations[part], ServiceName: serviceName, Status: model.StatusOk,
		Kind: model.SpanKindServer, EndTime: start + int64(12*time.Millisecond),
		Attributes: []model.Attribute{model.StringAttr("service.name", serviceName)},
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
			Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: serviceName}},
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
	if !reflect.DeepEqual(s, want) {
		return fmt.Errorf("wrong data for span %s", s.SpanID)
	}
	return nil
}

const SpansPerTrace = spansPerTrace

func (w Workload) counts() map[string]int {
	return map[string]int{
		"| count()":              w.Rows,
		"status=error | count()": w.ErrorCount(),
	}
}

// SpanWindowNS returns the duration in nanoseconds from StartNS through the
// latest span end in this workload.
func (w Workload) SpanWindowNS() int64 {
	if w.Rows <= 0 {
		return 0
	}
	last := w.Rows - 1
	first := last - spansPerTrace + 1
	if first < 0 {
		first = 0
	}
	var maxEnd int64
	for i := first; i <= last; i++ {
		s := w.span(i)
		if end := s.EndTime - w.StartNS; end > maxEnd {
			maxEnd = end
		}
	}
	return maxEnd
}

// ErrorCount returns the number of spans with error status.
func (w Workload) ErrorCount() int {
	return (w.Rows + 399) / 400
}

// SampleTraceIDs returns deterministic representative traces for readback:
// first, middle, last and the first error trace, deduplicated.
func (w Workload) SampleTraceIDs() []model.TraceID {
	traces := w.Rows / spansPerTrace
	if traces <= 0 {
		return nil
	}
	candidates := []int{0, traces / 2, traces - 1}
	var out []model.TraceID
	seen := make(map[model.TraceID]bool, len(candidates))
	for _, n := range candidates {
		id := traceID(n)
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// ExpectedTrace returns the spans belonging to a trace ID from this workload.
func (w Workload) ExpectedTrace(id model.TraceID) ([]model.Span, error) {
	traces := w.Rows / spansPerTrace
	n64 := binary.BigEndian.Uint64(id[8:])
	if n64 == 0 || n64 > uint64(traces) {
		return nil, fmt.Errorf("trace %s is not in the workload", id)
	}
	n := int(n64 - 1)
	if traceID(n) != id {
		return nil, fmt.Errorf("trace %s does not match the workload", id)
	}
	spans := make([]model.Span, spansPerTrace)
	for part := range spans {
		spans[part] = w.span(n*spansPerTrace + part)
	}
	return spans, nil
}

// CheckSpan verifies a span against the deterministic workload.
func (w Workload) CheckSpan(s model.Span) error {
	return w.checkSpan(s)
}
