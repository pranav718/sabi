package changes

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
)

const DefaultWindow = 15 * time.Minute

func Read(ctx context.Context, engine *storage.Engine, now time.Time, width time.Duration) (Report, error) {
	w, err := CompletedWindows(now, width)
	if err != nil {
		return Report{}, err
	}
	if sum, ok, err := engine.ArchiveSummaryDataContext(ctx); err != nil {
		return Report{}, err
	} else if ok && sum.DroppedTraces > 0 && w.EndNS > sum.WindowStart && w.StartNS <= sum.WindowEnd {
		return Report{}, storage.ErrSummaryQueryUnsupported
	}
	spans, matched, err := engine.QuerySpansLimitContext(ctx, w.StartNS, w.EndNS-1, nil, maxSpans)
	if err != nil {
		return Report{}, err
	}
	if matched != len(spans) {
		return Report{}, ErrLimit
	}

	// Keep all spans from the same read view, including traces split across tiers.
	slices.SortFunc(spans, func(a, b model.Span) int {
		return bytes.Compare(a.TraceID[:], b.TraceID[:])
	})
	var traces [][]model.Span
	for start := 0; start < len(spans); {
		end := start + 1
		for end < len(spans) && spans[end].TraceID == spans[start].TraceID {
			end++
		}
		traces = append(traces, spans[start:end:end])
		start = end
	}
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	report, err := w.Detect(traces)
	if err != nil {
		return Report{}, err
	}
	return report, ctx.Err()
}
