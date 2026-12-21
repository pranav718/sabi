package storage

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func benchmarkColdRead(b *testing.B, store *countingStore, want []model.Span, read func() ([]model.Span, error)) {
	b.Helper()
	got, err := read()
	if err != nil {
		b.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		b.Fatalf("cold read returned different spans: got %d, want %d", len(got), len(want))
	}

	b.ReportAllocs()
	calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
	for b.Loop() {
		rows, err := read()
		if err != nil || len(rows) != len(want) {
			b.Fatalf("got %d spans, want %d: %v", len(rows), len(want), err)
		}
	}
	b.ReportMetric(float64(store.rngCalls.Load()-calls)/float64(b.N), "ranges/op")
	b.ReportMetric(float64(store.rngBytes.Load()-bytes)/float64(b.N), "read-B/op")
}

func benchmarkColdLookup(b *testing.B, reader *ColdSegmentReader, store *countingStore, want []model.Span) {
	b.Helper()
	ctx := b.Context()
	benchmarkColdRead(b, store, want, func() ([]model.Span, error) {
		return reader.FindSpansByTraceID(ctx, want[0].TraceID)
	})
}

func BenchmarkColdTraceSize(b *testing.B) {
	for _, n := range []int{SpanGranuleRows + 13, 2 * SpanGranuleRows, 8 * SpanGranuleRows, 32 * SpanGranuleRows} {
		b.Run(fmt.Sprintf("spans=%d", n), func(b *testing.B) {
			spans := coldSpans(n)
			reader, store := coldReaderFor(b, spans, nil, nil)
			b.Run("trace", func(b *testing.B) {
				benchmarkColdLookup(b, reader, store, spans[55:56])
			})
			if n == SpanGranuleRows+13 {
				b.Run("tail", func(b *testing.B) {
					benchmarkColdLookup(b, reader, store, spans[SpanGranuleRows:SpanGranuleRows+1])
				})
			}
			b.Run("scan", func(b *testing.B) {
				ctx := b.Context()
				benchmarkColdRead(b, store, spans, func() ([]model.Span, error) {
					return reader.ReadSpans(ctx)
				})
			})
		})
	}
}

func placedTraceSpans(n, groups int) ([]model.Span, []model.Span) {
	const start, length = 55, 16
	spans := coldSpans(n)
	target := slices.Clone(spans[start : start+length])
	perGroup := length / groups
	for i := range target {
		src := start + i
		dst := start + (i/perGroup)*SpanGranuleRows + i%perGroup
		target[i].TraceID = target[0].TraceID
		spans[src] = spans[dst]
		spans[dst] = target[i]
	}
	return spans, target
}

func TestColdTracePlacement(t *testing.T) {
	for _, groups := range []int{1, 4, 16} {
		t.Run(fmt.Sprintf("granules=%d", groups), func(t *testing.T) {
			spans, want := placedTraceSpans(groups*SpanGranuleRows, groups)
			for g := range groups {
				rows := spans[g*SpanGranuleRows : (g+1)*SpanGranuleRows]
				var matches int
				for i := range rows {
					if rows[i].TraceID == want[0].TraceID {
						matches++
					}
				}
				if matches != len(want)/groups {
					t.Fatalf("granule %d has %d matching spans, want %d", g, matches, len(want)/groups)
				}
			}
			reader, store := coldReaderFor(t, spans, nil, nil)
			calls, bytes := store.rngCalls.Load(), store.rngBytes.Load()
			got, err := reader.FindSpansByTraceID(t.Context(), want[0].TraceID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("cold lookup changed trace contents or order")
			}
			if n := store.rngCalls.Load() - calls; n != int64(2*groups) {
				t.Fatalf("trace ranges: got %d, want %d", n, 2*groups)
			}
			wantBytes := reader.meta.Blocks[colSpanIndex].Offset - uint64(len(segmentHeaderMagic))
			if n := store.rngBytes.Load() - bytes; n != int64(wantBytes) {
				t.Fatalf("trace bytes: got %d, want %d", n, wantBytes)
			}
		})
	}
}

func BenchmarkColdTracePlacement(b *testing.B) {
	for _, groups := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("granules=%d", groups), func(b *testing.B) {
			spans, target := placedTraceSpans(32*SpanGranuleRows, groups)
			reader, store := coldReaderFor(b, spans, nil, nil)
			benchmarkColdLookup(b, reader, store, target)
		})
	}
}

func BenchmarkColdTraceInterleaved(b *testing.B) {
	spans := interleavedSpans(1024)
	var target []model.Span
	for _, span := range spans {
		if span.TraceID == spans[0].TraceID {
			target = append(target, span)
		}
	}
	reader, store := coldReaderFor(b, spans, nil, nil)
	benchmarkColdLookup(b, reader, store, target)
}
