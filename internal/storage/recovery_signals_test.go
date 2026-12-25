package storage

import (
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/wal"
)

func TestAuditThreeSignalsDetectsCompleteAndCorruptStates(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := eng.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	ctx := t.Context()
	for seq := 1; seq <= 3; seq++ {
		ts := base.Add(time.Duration(seq) * time.Millisecond)
		sp := makeTimedSpan(seq, ts, "checkout")
		lg := makeTimedLog(seq, ts, "checkout")
		lg.TraceID = sp.TraceID
		lg.SpanID = sp.SpanID
		mt := makeTimedMetric(seq, ts, "checkout")
		if err := eng.WriteSpans(ctx, []model.Span{sp}); err != nil {
			t.Fatal(err)
		}
		if err := eng.WriteLogs(ctx, []model.LogRecord{lg}); err != nil {
			t.Fatal(err)
		}
		if err := eng.WriteMetrics(ctx, []model.MetricPoint{mt}); err != nil {
			t.Fatal(err)
		}
	}
	// Add a partial 4th triple (span+log written before SIGKILL, metric not yet written).
	ts4 := base.Add(4 * time.Millisecond)
	sp4 := makeTimedSpan(4, ts4, "checkout")
	lg4 := makeTimedLog(4, ts4, "checkout")
	lg4.TraceID = sp4.TraceID
	lg4.SpanID = sp4.SpanID
	if err := eng.WriteSpans(ctx, []model.Span{sp4}); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteLogs(ctx, []model.LogRecord{lg4}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	// Exact per-signal ACK counts (4 spans, 4 logs, 3 metrics) pass under always-sync.
	audit := auditThreeSignals(t, 0, eng, base, signalCounts{Spans: 4, Logs: 4, Metrics: 3}, true)
	if audit.SpanCount != 4 || audit.LogCount != 4 || audit.MetricCount != 3 ||
		audit.SpanMissing != 0 || audit.LogMissing != 0 || audit.MetricMissing != 0 ||
		audit.SpanDupes != 0 || audit.LogDupes != 0 || audit.MetricDupes != 0 {
		t.Fatalf("unexpected exact audit: %+v", audit)
	}

	// Non-exact mode (batch-sync) reports exact per-signal missing counts without failing.
	batchAudit := auditThreeSignals(t, 1, eng, base, signalCounts{Spans: 6, Logs: 5, Metrics: 5}, false)
	if batchAudit.SpanMissing != 2 || batchAudit.LogMissing != 1 || batchAudit.MetricMissing != 2 {
		t.Fatalf("unexpected batch missing counts: %+v", batchAudit)
	}
}
