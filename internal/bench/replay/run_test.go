package replay

import (
	"context"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
)

func TestReadbackDetectsWrongAnswer(t *testing.T) {
	w := Workload{Rows: 4, StartNS: 1700000000000000000}
	for _, test := range []struct {
		name string
		last model.Span
		want string
	}{
		{"duplicate", w.span(2), "duplicate"},
		{"wrong name", model.Span{SpanID: spanID(3)}, "wrong data"},
		{"unknown", w.span(4), "unexpected span"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e, err := storage.Open(t.TempDir(), storage.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if err := e.WriteSpans(t.Context(), []model.Span{w.span(0), w.span(1), w.span(2)}); err != nil {
				t.Fatal(err)
			}
			var r Result
			if err := r.measure(t.Context(), w, query.NewExecutor(e)); err == nil {
				t.Fatal("accepted wrong count")
			}
			if err := e.WriteSpans(t.Context(), []model.Span{test.last}); err != nil {
				t.Fatal(err)
			}
			if _, err := w.audit(t.Context(), e); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestNoRateOnFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := Run(ctx, Workload{Rows: 4}, "grpc", "always")
	if r.Valid || r.Failure == "" || r.SpansPerSecond != 0 || r.Compression != 0 {
		t.Fatalf("invalid report: %+v", r)
	}
}
