package api

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"runtime/metrics"
	"strings"

	"github.com/pranav718/sabi/internal/alerts"
)

const promContentType = "text/plain; version=0.0.4; charset=utf-8"

func (s *Server) promMetrics(w http.ResponseWriter, _ *http.Request) {
	es := s.engine.Stats()
	ts := s.tail.Stats()

	s.alertsMu.RLock()
	alertsFn := s.alertsFn
	s.alertsMu.RUnlock()

	var okRules, pendingRules, firingRules int
	var alertFires uint64
	if alertsFn != nil {
		for _, r := range alertsFn() {
			switch r.State {
			case alerts.StateFiring:
				firingRules++
			case alerts.StatePending:
				pendingRules++
			default:
				okRules++
			}
			alertFires += r.Fires
		}
	}

	samples := [2]metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
	}
	metrics.Read(samples[:])
	var allocBytes, heapUnused uint64
	if samples[0].Value.Kind() == metrics.KindUint64 {
		allocBytes = samples[0].Value.Uint64()
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		heapUnused = samples[1].Value.Uint64()
	}
	heapInuseBytes := allocBytes + heapUnused

	up := 1
	if es.Degraded {
		up = 0
	}

	var b strings.Builder
	b.Grow(2048)

	writeMetric := func(name, mtype, help string, fn func()) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, mtype)
		fn()
	}

	writeMetric("sabi_up", "gauge", "1 if the storage engine is healthy, 0 if degraded.", func() {
		fmt.Fprintf(&b, "sabi_up %d\n", up)
	})
	writeMetric("sabi_ingested_spans_total", "counter", "Total spans written through the ingest sink.", func() {
		fmt.Fprintf(&b, "sabi_ingested_spans_total %d\n", s.ingestedSpans.Load())
	})
	writeMetric("sabi_ingested_logs_total", "counter", "Total log records written through the ingest sink.", func() {
		fmt.Fprintf(&b, "sabi_ingested_logs_total %d\n", s.ingestedLogs.Load())
	})
	writeMetric("sabi_ingested_metrics_total", "counter", "Total metric points written through the ingest sink.", func() {
		fmt.Fprintf(&b, "sabi_ingested_metrics_total %d\n", s.ingestedMetrics.Load())
	})
	writeMetric("sabi_ingest_errors_total", "counter", "Total failed ingest write batches.", func() {
		fmt.Fprintf(&b, "sabi_ingest_errors_total %d\n", s.ingestErrors.Load())
	})
	writeMetric("sabi_storage_segments", "gauge", "Current number of segments by storage tier.", func() {
		fmt.Fprintf(&b, "sabi_storage_segments{tier=\"local\"} %d\n", es.LocalSegments)
		fmt.Fprintf(&b, "sabi_storage_segments{tier=\"cold\"} %d\n", es.ColdSegments)
	})
	writeMetric("sabi_storage_bytes", "gauge", "Current stored segment bytes by storage tier.", func() {
		fmt.Fprintf(&b, "sabi_storage_bytes{tier=\"local\"} %d\n", es.LocalBytes)
		fmt.Fprintf(&b, "sabi_storage_bytes{tier=\"cold\"} %d\n", es.ColdBytes)
	})
	writeMetric("sabi_storage_compactions_total", "counter", "Total completed segment compactions.", func() {
		fmt.Fprintf(&b, "sabi_storage_compactions_total %d\n", es.Compactions)
	})
	writeMetric("sabi_storage_tiered_segments_total", "counter", "Total segments tiered to cold object storage.", func() {
		fmt.Fprintf(&b, "sabi_storage_tiered_segments_total %d\n", es.TieredSegments)
	})
	writeMetric("sabi_storage_expired_segments_total", "counter", "Total segments deleted by retention.", func() {
		fmt.Fprintf(&b, "sabi_storage_expired_segments_total %d\n", es.ExpiredSegments)
	})
	writeMetric("sabi_storage_wal_syncs_total", "counter", "Total WAL fsync operations completed.", func() {
		fmt.Fprintf(&b, "sabi_storage_wal_syncs_total %d\n", es.WALSyncs)
	})
	writeMetric("sabi_storage_errors_total", "counter", "Total storage engine errors by component.", func() {
		fmt.Fprintf(&b, "sabi_storage_errors_total{component=\"wal\"} %d\n", es.WALErrors)
		fmt.Fprintf(&b, "sabi_storage_errors_total{component=\"flush\"} %d\n", es.FlushErrors)
		fmt.Fprintf(&b, "sabi_storage_errors_total{component=\"compaction\"} %d\n", es.CompactionErrors)
		fmt.Fprintf(&b, "sabi_storage_errors_total{component=\"tier\"} %d\n", es.TierErrors)
		fmt.Fprintf(&b, "sabi_storage_errors_total{component=\"retention\"} %d\n", es.RetentionErrors)
	})
	writeMetric("sabi_tail_subscribers", "gauge", "Active /ws/tail WebSocket subscribers.", func() {
		fmt.Fprintf(&b, "sabi_tail_subscribers %d\n", ts.Subscribers)
	})
	writeMetric("sabi_tail_dropped_total", "counter", "Total spans dropped by slow /ws/tail subscribers.", func() {
		fmt.Fprintf(&b, "sabi_tail_dropped_total %d\n", ts.Dropped)
	})
	writeMetric("sabi_alerts_rules", "gauge", "Configured alert rules by evaluation state.", func() {
		fmt.Fprintf(&b, "sabi_alerts_rules{state=\"ok\"} %d\n", okRules)
		fmt.Fprintf(&b, "sabi_alerts_rules{state=\"pending\"} %d\n", pendingRules)
		fmt.Fprintf(&b, "sabi_alerts_rules{state=\"firing\"} %d\n", firingRules)
	})
	writeMetric("sabi_alerts_fires_total", "counter", "Total alert firing transitions across all rules.", func() {
		fmt.Fprintf(&b, "sabi_alerts_fires_total %d\n", alertFires)
	})
	writeMetric("sabi_go_goroutines", "gauge", "Current number of live goroutines.", func() {
		fmt.Fprintf(&b, "sabi_go_goroutines %d\n", runtime.NumGoroutine())
	})
	writeMetric("sabi_go_memstats_alloc_bytes", "gauge", "Bytes of allocated heap objects.", func() {
		fmt.Fprintf(&b, "sabi_go_memstats_alloc_bytes %d\n", allocBytes)
	})
	writeMetric("sabi_go_memstats_heap_inuse_bytes", "gauge", "Heap bytes in in-use spans.", func() {
		fmt.Fprintf(&b, "sabi_go_memstats_heap_inuse_bytes %d\n", heapInuseBytes)
	})

	w.Header().Set("Content-Type", promContentType)
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, b.String())
}
