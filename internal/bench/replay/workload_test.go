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
