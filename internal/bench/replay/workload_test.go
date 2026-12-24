package replay

import (
	"testing"

	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"google.golang.org/protobuf/proto"
)

func TestWorkload(t *testing.T) {
	w := Workload{Rows: 2004, StartNS: 1700000000000000000}
	seen := make(map[model.SpanID]bool)
	traces := make(map[model.TraceID]int)
	errors := 0
	for i := 0; i < w.Rows; i += BatchSize {
		req := w.Batch(i)
		if !proto.Equal(req, w.Batch(i)) {
			t.Fatal("non-deterministic batch")
		}
		for _, s := range ingest.NormalizeTraces(req) {
			if err := w.checkSpan(s); err != nil {
				t.Fatal(err)
			}
			if seen[s.SpanID] {
				t.Fatalf("duplicate span %s", s.SpanID)
			}
			seen[s.SpanID] = true
			traces[s.TraceID]++
			if s.Status == model.StatusError {
				errors++
			}
		}
	}
	if len(seen) != w.Rows || errors != 6 || errors != w.counts()["status=error | count()"] {
		t.Fatalf("got %d spans, %d errors", len(seen), errors)
	}
	for id, n := range traces {
		if n != 4 {
			t.Fatalf("trace %s has %d spans", id, n)
		}
	}
}

func TestCheckSpanDetectsDroppedFields(t *testing.T) {
	w := Workload{Rows: 4, StartNS: 1700000000000000000}
	span := ingest.NormalizeTraces(w.Batch(0))[0]
	if err := w.checkSpan(span); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*model.Span){
		"resource attribute": func(s *model.Span) { s.Attributes = nil },
		"status message":     func(s *model.Span) { s.StatusMsg = "changed" },
		"event":              func(s *model.Span) { s.Events = []model.SpanEvent{{Name: "changed"}} },
		"link":               func(s *model.Span) { s.Links = []model.SpanLink{{TraceState: "changed"}} },
	} {
		t.Run(name, func(t *testing.T) {
			changed := span
			changed.Attributes = append([]model.Attribute(nil), span.Attributes...)
			changed.Events = append([]model.SpanEvent(nil), span.Events...)
			changed.Links = append([]model.SpanLink(nil), span.Links...)
			mutate(&changed)
			if err := w.checkSpan(changed); err == nil {
				t.Fatalf("accepted span with changed %s", name)
			}
		})
	}
}
