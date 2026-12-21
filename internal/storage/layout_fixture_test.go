package storage

import (
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

const requestsPerBurst = 384

func layoutSpans() []model.Span {
	return interleavedSpansAt(12*requestsPerBurst, func(i int) int64 {
		burst := time.Duration(i/requestsPerBurst) * 55 * time.Second
		offset := int64(i%requestsPerBurst) * interleavedSpacing
		return interleavedBaseTime - int64(100*time.Millisecond) + int64(burst) + offset
	})
}

func TestLayoutTracePlacement(t *testing.T) {
	spans := layoutSpans()
	for layout, wantSplit := range map[spanLayout]int{byTime: 4608, byTrace: 0, byMinuteTrace: 362} {
		first := make(map[model.TraceID]int)
		split := make(map[model.TraceID]bool)
		for i, span := range layout.order(slices.Clone(spans)) {
			g := i / SpanGranuleRows
			if start, ok := first[span.TraceID]; !ok {
				first[span.TraceID] = g
			} else if start != g {
				split[span.TraceID] = true
			}
		}
		if len(first) != 12*requestsPerBurst || len(split) != wantSplit {
			t.Errorf("%s: %d traces, %d split across granules, want %d", layout, len(first), len(split), wantSplit)
		}
	}
}
