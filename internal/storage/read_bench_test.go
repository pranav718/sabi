package storage

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func BenchmarkTieredReads(b *testing.B) {
	const segments, rows = 128, 128
	root := b.TempDir()
	store, err := objstore.NewLocalStore(root)
	if err != nil {
		b.Fatal(err)
	}
	e := new(Engine)
	defer func() {
		releaseSegments(e.segments)
		releaseColdSegments(e.coldSegments)
	}()
	for g := range segments {
		spans := make([]model.Span, rows)
		logs := make([]model.LogRecord, rows)
		metrics := make([]model.MetricPoint, rows)
		for i := range rows {
			n := g*rows + i + 1
			ts := time.Unix(int64(n), 0)
			spans[i] = makeTimedSpan(n, ts, "gateway")
			logs[i] = makeTimedLog(n, ts, "gateway")
			metrics[i] = makeTimedMetric(n, ts, "gateway")
			if n == segments*rows {
				metrics[i].Name = "sentinel"
			}
		}
		dir, m, err := WriteSegmentData(root, uint64(g+1), spans, logs, metrics, 1, 2)
		if err != nil {
			b.Fatal(err)
		}
		if g < segments/2 {
			cr := NewColdSegmentReader(store, ManifestSegment{
				ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile), Tier: TierCold,
				MinTime: m.MinTime, MaxTime: m.MaxTime, SpanCount: rows, LogCount: rows, MetricCount: rows,
			})
			e.coldSegments = append(e.coldSegments, cr)
		} else {
			sr, err := OpenSegment(dir)
			if err != nil {
				b.Fatal(err)
			}
			e.segments = append(e.segments, sr)
		}
	}
	ctx := b.Context()
	b.Run("ScanMetrics", func(b *testing.B) {
		for b.Loop() {
			n := 0
			found := false
			err := e.ScanMetrics(func(p model.MetricPoint) bool {
				n++
				found = p.Name == "sentinel"
				return !found
			})
			if err != nil || n != segments*rows || !found {
				b.Fatalf("visited %d found %t: %v", n, found, err)
			}
		}
	})
	query := func(b *testing.B, q MetricQuery) {
		for b.Loop() {
			pts, n, err := e.QueryMetricsLimitContext(ctx, q)
			if err != nil || n != 1 || len(pts) != 1 || pts[0].Name != "sentinel" {
				b.Fatalf("matched %d: %v", n, err)
			}
		}
	}
	b.Run("QueryMetricsWide", func(b *testing.B) { query(b, MetricQuery{Name: "sentinel", Limit: 1}) })
	// Only metadata is needed for the non-overlapping historical segments.
	for len(e.segments) < 2200 {
		sr := &SegmentReader{meta: SegmentMeta{MinTime: 1, MaxTime: 2, SpanCount: rows, LogCount: rows, MetricCount: rows}}
		sr.refs.Store(1)
		e.segments = append(e.segments, sr)
		e.coldSegments = append(e.coldSegments, NewColdSegmentReader(store, ManifestSegment{MinTime: 1, MaxTime: 2, SpanCount: rows, LogCount: rows, MetricCount: rows}))
	}
	b.Run("Acquire", func(b *testing.B) {
		for b.Loop() {
			local, cold, _, _, err := e.acquireReadView()
			if err != nil || len(local) != 2200 || len(cold) != 2200 {
				b.Fatal("incomplete view", err)
			}
			releaseSegments(local)
			releaseColdSegments(cold)
		}
	})
	const since = segments * rows * int64(time.Second)
	b.Run("QueryMetricsNarrow", func(b *testing.B) { query(b, MetricQuery{MinTime: since, Limit: 1}) })
	b.Run("QueryLogsNarrow", func(b *testing.B) {
		for b.Loop() {
			logs, n, err := e.QueryLogsLimitContext(ctx, LogQuery{MinTime: since, Limit: 1})
			if err != nil || n != 1 || len(logs) != 1 || logs[0].Timestamp != since {
				b.Fatalf("matched %d: %v", n, err)
			}
		}
	})
	b.Run("QuerySpansNarrow", func(b *testing.B) {
		for b.Loop() {
			spans, err := e.QuerySpansContext(ctx, since, 0, nil)
			if err != nil || len(spans) != 1 || spans[0].StartTime != since {
				b.Fatalf("matched %d: %v", len(spans), err)
			}
		}
	})
}
