package storage

import (
	"testing"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

func benchmarkLayoutQueries(b *testing.B, spans []model.Span, traceID, boundaryID model.TraceID, since int64) {
	b.Helper()
	var wantTrace, wantBoundary, wantErrors, wantService []model.Span
	var totalErrors int
	for i := range spans {
		s := &spans[i]
		if s.TraceID == traceID {
			wantTrace = append(wantTrace, *s)
		}
		if s.TraceID == boundaryID {
			wantBoundary = append(wantBoundary, *s)
		}
		if s.Status == model.StatusError {
			totalErrors++
			if s.StartTime >= since || s.EndTime >= since {
				wantErrors = append(wantErrors, *s)
			}
		}
		if s.ServiceName == "payments" {
			wantService = append(wantService, *s)
		}
	}
	if len(wantTrace) != 16 || len(wantBoundary) != 16 || len(wantService) != len(spans)/16 {
		b.Fatalf("unexpected results: trace=%d boundary=%d service=%d", len(wantTrace), len(wantBoundary), len(wantService))
	}
	if len(wantErrors) == 0 || len(wantErrors) == totalErrors {
		b.Fatalf("expected a subset of errors, got %d/%d", len(wantErrors), totalErrors)
	}

	reader, store := coldReaderFor(b, spans, nil, nil)
	b.Run("trace", func(b *testing.B) {
		benchmarkColdLookup(b, reader, store, wantTrace)
	})
	b.Run("boundary", func(b *testing.B) {
		benchmarkColdLookup(b, reader, store, wantBoundary)
	})
	b.Run("errors-5m", func(b *testing.B) {
		ctx := b.Context()
		expr := index.Eq("status", "error")
		benchmarkColdRead(b, store, wantErrors, func() ([]model.Span, error) {
			return reader.QuerySpans(ctx, since, 0, &expr)
		})
	})
	b.Run("service", func(b *testing.B) {
		ctx := b.Context()
		expr := index.Eq("service", "payments")
		benchmarkColdRead(b, store, wantService, func() ([]model.Span, error) {
			return reader.QuerySpans(ctx, 0, 0, &expr)
		})
	})
}
