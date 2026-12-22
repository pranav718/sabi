package storage

import (
	"bytes"
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

type spanLayout string

const (
	byTime        spanLayout = "time"
	byTrace       spanLayout = "trace"
	byMinuteTrace spanLayout = "minute-trace"
)

func (layout spanLayout) order(spans []model.Span) []model.Span {
	spans = sortAndDedupSpans(spans)
	if layout == byTime {
		return spans
	}
	slices.SortStableFunc(spans, func(a, b model.Span) int {
		if layout == byMinuteTrace {
			if c := cmp.Compare(a.StartTime/int64(time.Minute), b.StartTime/int64(time.Minute)); c != 0 {
				return c
			}
		}
		return bytes.Compare(a.TraceID[:], b.TraceID[:])
	})
	return spans
}

func TestSpanLayoutOrder(t *testing.T) {
	minute := int64(time.Minute)
	spans := []model.Span{
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, StartTime: minute},
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, StartTime: 1},
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{3}, StartTime: 2},
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{4}, StartTime: minute + 1},
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{2}, StartTime: minute + 2},
	}
	for layout, want := range map[spanLayout][]byte{
		byTime:        {2, 3, 1, 4},
		byTrace:       {3, 1, 2, 4},
		byMinuteTrace: {3, 2, 1, 4},
	} {
		var got []byte
		for _, span := range layout.order(slices.Clone(spans)) {
			got = append(got, span.SpanID[0])
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s order: got %v, want %v", layout, got, want)
		}
	}
}

func BenchmarkSpanLayout(b *testing.B) {
	spans := layoutSpans()
	_, end := computeTimeRange(spans, nil, nil)
	since := end - int64(5*time.Minute)
	for _, layout := range []spanLayout{byTime, byTrace, byMinuteTrace} {
		b.Run(string(layout), func(b *testing.B) {
			ordered := layout.order(slices.Clone(spans))
			benchmarkLayoutQueries(b, ordered, spans[requestsPerBurst*16].TraceID, spans[0].TraceID, since)
			b.Run("compact", func(b *testing.B) {
				benchmarkLayoutCompaction(b, spans, layout)
			})
		})
	}
}

func benchmarkLayoutCompaction(b *testing.B, spans []model.Span, layout spanLayout) {
	root := b.TempDir()
	var inputs []*SegmentReader
	const parts = 4
	arrival := slices.Clone(spans)
	slices.SortStableFunc(arrival, func(a, b model.Span) int {
		return cmp.Compare(a.EndTime, b.EndTime)
	})
	for chunk := range slices.Chunk(arrival, len(arrival)/parts) {
		id := uint64(len(inputs) + 1)
		dir, _, err := WriteSegmentData(root, id, chunk, nil, nil, id, id)
		if err != nil {
			b.Fatal(err)
		}
		sr, err := OpenSegment(dir)
		if err != nil {
			b.Fatal(err)
		}
		defer sr.Close()
		inputs = append(inputs, sr)
	}
	var raw int
	var buf []byte
	for i := range spans {
		var err error
		buf, err = model.EncodeSpan(buf[:0], &spans[i])
		if err != nil {
			b.Fatal(err)
		}
		raw += len(buf)
	}
	var size int64
	b.ReportAllocs()
	for b.Loop() {
		var merged []model.Span
		for _, sr := range inputs {
			part, err := sr.ReadSpans()
			if err != nil {
				b.Fatal(err)
			}
			merged = append(merged, part...)
		}
		merged = layout.order(merged)
		dir, _, err := WriteSegmentData(root, parts+1, merged, nil, nil, 1, parts)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if len(merged) != len(spans) {
			b.Fatalf("merged %d spans, want %d", len(merged), len(spans))
		}
		st, err := os.Stat(filepath.Join(dir, segmentDataFile))
		if err != nil {
			b.Fatal(err)
		}
		size = st.Size()
		if err := os.RemoveAll(dir); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(size), "segment-B")
	b.ReportMetric(float64(raw)/float64(size), "compression-ratio")
	b.ReportMetric(float64(len(spans))*float64(b.N)/b.Elapsed().Seconds(), "spans/s")
}
