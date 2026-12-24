package retention

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func BenchmarkTraceRetentionReplay(b *testing.B) {
	ctx := b.Context()
	fixture, err := BuildReplayArchive(ctx, b.TempDir(), WorkloadConfig{
		Segments:           4,
		RoutineTraces:      1800,
		SlowTraces:         40,
		InlineErrorTraces:  40,
		LateErrorTraces:    20,
		RareCrossFileCount: 16,
		AmbiguousTraces:    12,
		ReferenceRoutine:   250,
		ReferenceRareCount: 2,
		Seed:               42,
	})
	if err != nil {
		b.Fatalf("BuildReplayArchive: %v", err)
	}

	cases := []struct {
		name string
		rate float64
	}{
		{name: "routine-drop", rate: 0},
		{name: "routine-10pct", rate: 0.10},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			outRoot := b.TempDir()
			cfg := func(outDir string) SimConfig {
				return SimConfig{
					SourceDir:         fixture.StoreDir,
					StoreID:           fixture.StoreID,
					Now:               func() time.Time { return fixture.Now },
					OutputDir:         outDir,
					Reference:         fixture.Reference,
					RoutineSampleRate: tc.rate,
					SampleSeed:        42,
					ExpectedProtected: fixture.ProtectedTraceIDs,
					RareRoute:         fixture.SampleRareRoute,
					ProtectedErrorID:  fixture.SampleProtectedErrorID,
				}
			}
			var last Report
			var iter int

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				iter++
				rep, err := Simulate(ctx, cfg(filepath.Join(outRoot, fmt.Sprintf("run-%d", iter))))
				if err != nil {
					b.Fatalf("Simulate: %v", err)
				}
				if len(rep.Audit.LostTraceIDs) != 0 || len(rep.Audit.IncompleteTraceIDs) != 0 || rep.Audit.MissingSpans != 0 {
					b.Fatalf("protected trace loss: %+v", rep.Audit)
				}
				last = rep
			}
			b.StopTimer()

			// Measure heap delta over the full replay from a settled GC baseline outside b.Loop().
			runtime.GC()
			memRep, err := Simulate(ctx, cfg(filepath.Join(outRoot, "heap-probe")))
			if err != nil {
				b.Fatalf("Simulate(heap-probe): %v", err)
			}
			last.PeakHeapDeltaBytes = memRep.PeakHeapDeltaBytes

			detailLost := 0
			for _, qi := range last.QueryImpacts {
				if qi.LosesDetail {
					detailLost++
				}
			}
			b.ReportMetric(last.SavedPct, "saved-pct")
			b.ReportMetric(float64(last.OrigSize.TotalBytes), "orig-B")
			b.ReportMetric(float64(last.SimSize.TotalBytes), "sim-B")
			b.ReportMetric(float64(last.OrigSize.IndexBytes), "orig-idx-B")
			b.ReportMetric(float64(last.SimSize.IndexBytes), "sim-idx-B")
			b.ReportMetric(float64(last.PeakHeapDeltaBytes), "peak-heap-B")
			b.ReportMetric(float64(last.LateErrorFlipsFromRoutine), "late-flips")
			b.ReportMetric(float64(len(last.Audit.LostTraceIDs)), "lost-protected")
			b.ReportMetric(float64(detailLost), "detail-lost")
			if testing.Verbose() {
				b.Logf("audit=%+v totalTraces=%d totalSpans=%d keptSpans=%d origCat=%d simCat=%d",
					last.Audit, last.TotalTraces, last.TotalSpans, last.KeptSpans, last.OrigSize.CatalogBytes, last.SimSize.CatalogBytes)
				for _, qi := range last.QueryImpacts {
					b.Logf("query[%s] lost=%v orig=%q sim=%q detail=%q", qi.Name, qi.LosesDetail, qi.OrigResult, qi.SimResult, qi.Detail)
				}
			}
		})
	}
}
