package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/wal"
)

func TestStreamingCompactionMultiGranuleParity(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	const perSeg = SpanGranuleRows + 37
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	var all []model.Span
	ctx := t.Context()

	for seg := range 4 {
		batch := make([]model.Span, 0, perSeg+2)
		for i := range perSeg {
			seq := i*4 + seg + 1
			s := makeTimedSpan(seq, base.Add(time.Duration(seq)*time.Millisecond), fmt.Sprintf("svc-%d", seq%3))
			batch = append(batch, s)
			all = append(all, s)
		}
		// Add an adjacent duplicate across segments and a zero-ID span (must not dedup).
		dup := makeTimedSpan(1, base.Add(time.Millisecond), "svc-1")
		zero := model.Span{ServiceName: "zero", StartTime: base.Add(time.Duration(seg) * time.Nanosecond).UnixNano(), EndTime: base.Add(time.Second).UnixNano()}
		batch = append(batch, dup, zero)
		all = append(all, dup, zero)

		if err := eng.WriteSpans(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	eng.mu.RLock()
	for _, sr := range eng.segments {
		if !sr.Meta().Sorted {
			eng.mu.RUnlock()
			t.Fatalf("flushed segment %d expected Sorted=true", sr.Meta().ID)
		}
	}
	eng.mu.RUnlock()

	did, err := eng.CompactOnce()
	if err != nil || !did {
		t.Fatalf("CompactOnce: did=%v err=%v", did, err)
	}

	want := sortAndDedupSpans(slices.Clone(all))
	got, err := eng.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("compacted span parity mismatch: got %d want %d", len(got), len(want))
	}

	eng.mu.RLock()
	if len(eng.segments) != 1 || !eng.segments[0].Meta().Sorted {
		eng.mu.RUnlock()
		t.Fatalf("expected 1 sorted compacted segment, got %d", len(eng.segments))
	}
	eng.mu.RUnlock()

	expr := index.Eq("service", "svc-1")
	svcSpans, err := eng.QuerySpans(0, 0, &expr)
	if err != nil {
		t.Fatal(err)
	}
	var wantSvc []model.Span
	for _, s := range want {
		if s.ServiceName == "svc-1" {
			wantSvc = append(wantSvc, s)
		}
	}
	if !reflect.DeepEqual(svcSpans, wantSvc) {
		t.Fatalf("indexed query after streaming compaction: got %d want %d", len(svcSpans), len(wantSvc))
	}
}

func TestStreamingCompactionMixedSortedAndLegacy(t *testing.T) {
	dir := t.TempDir()
	base := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)

	// Pre-populate 2 unsorted legacy segments via WriteSegmentData (Sorted=false).
	segDir := filepath.Join(dir, "segments")
	legacy1 := []model.Span{
		makeTimedSpan(20, base.Add(20*time.Second), "b"),
		makeTimedSpan(5, base.Add(5*time.Second), "a"),
	}
	legacy2 := []model.Span{
		makeTimedSpan(10, base.Add(10*time.Second), "a"),
		makeTimedSpan(5, base.Add(99*time.Second), "a"),
	}
	m := Manifest{Version: manifestVersion}
	for idx, spans := range [][]model.Span{legacy1, legacy2} {
		id := uint64(idx + 1)
		d, _, err := WriteSegmentData(segDir, id, spans, nil, nil, id, id)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := OpenSegment(d)
		if err != nil {
			t.Fatal(err)
		}
		m.Segments = append(m.Segments, manifestSegmentFromReader(sr, 0))
		_ = sr.Close()
		m.NextSegID = id + 1
		m.MaxLSN = id
	}
	if err := saveManifest(dir, &m); err != nil {
		t.Fatal(err)
	}

	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Add 2 flushed sorted segments to reach CompactionMinSegments (4).
	for i := range 2 {
		s := makeTimedSpan(30+i, base.Add(time.Duration(30+i)*time.Second), "c")
		if err := eng.WriteSpans(t.Context(), []model.Span{s}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if did, err := eng.CompactOnce(); err != nil || !did {
		t.Fatalf("CompactOnce: did=%v err=%v", did, err)
	}

	var all []model.Span
	all = append(all, legacy1...)
	all = append(all, legacy2...)
	all = append(all, makeTimedSpan(30, base.Add(30*time.Second), "c"), makeTimedSpan(31, base.Add(31*time.Second), "c"))
	want := sortAndDedupSpans(all)
	got, err := eng.QuerySpans(0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed compaction mismatch: got %+v want %+v", got, want)
	}
}

func BenchmarkStreamingCompaction(b *testing.B) {
	spans := interleavedSpans(2048) // 32,768 spans
	root := b.TempDir()
	var inputs []*SegmentReader
	const parts = 4
	chunkSize := len(spans) / parts
	for p := range parts {
		chunk := sortAndDedupSpans(slices.Clone(spans[p*chunkSize : (p+1)*chunkSize]))
		id := uint64(p + 1)
		sw, err := newSegmentStreamWriter(root, id, id, id, true, len(chunk))
		if err != nil {
			b.Fatal(err)
		}
		for s := 0; s < len(chunk); s += SpanGranuleRows {
			if err := sw.writeSpanGranule(chunk[s:min(s+SpanGranuleRows, len(chunk))]); err != nil {
				b.Fatal(err)
			}
		}
		if err := sw.finishSpans(); err != nil {
			b.Fatal(err)
		}
		dir, _, err := sw.finish()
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

	b.ReportAllocs()
	for b.Loop() {
		sw, err := newSegmentStreamWriter(root, parts+1, 1, parts, true, len(spans))
		if err != nil {
			b.Fatal(err)
		}
		if err := streamCompactSpans(inputs, sw); err != nil {
			b.Fatal(err)
		}
		dir, meta, err := sw.finish()
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if int(meta.SpanCount) != len(spans) {
			b.Fatalf("got %d spans, want %d", meta.SpanCount, len(spans))
		}
		if err := os.RemoveAll(dir); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(len(spans))*float64(b.N)/b.Elapsed().Seconds(), "spans/s")
}

func TestStreamingLogMetricCompaction(t *testing.T) {
	dir := t.TempDir()
	// Seed an unsorted pre-granule segment, then add two overlapping sorted runs.
	data, err := os.ReadFile("testdata/logs-metrics-db1b740/data.col")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "segments", segmentDirName(1))
	if err = os.MkdirAll(path, 0755); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(path, segmentDataFile), data, 0644); err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(path)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := sr.ReadLogs()
	if err != nil {
		t.Fatal(err)
	}
	metrics, err := sr.ReadMetrics()
	if err != nil {
		t.Fatal(err)
	}
	m := Manifest{Version: manifestVersion, NextSegID: 2, MaxLSN: 2, Segments: []ManifestSegment{manifestSegmentFromReader(sr, 0)}}
	sr.Close()
	if err = saveManifest(dir, &m); err != nil {
		t.Fatal(err)
	}
	eng, err := Open(dir, Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour, DisableBackgroundCompaction: true, CompactionMinSegments: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	const n = LogGranuleRows + 11
	for seg := range 2 {
		batch := make([]model.LogRecord, n)
		points := make([]model.MetricPoint, n)
		for i := range n {
			// Equal keys must preserve both segment order and within-run order.
			ts := time.Unix(1, int64(i/2))
			seq := seg*n + i
			batch[i] = makeTimedLog(seq, ts, "edge")
			if i%3 == 0 {
				batch[i].Timestamp = 0
			}
			points[i] = makeTimedMetric(seq, ts, "edge")
			if i%5 == 0 {
				points[i].Name = "calls"
			}
			if i%7 == 0 {
				points[i].ServiceName = "db"
			}
		}
		logs = append(logs, batch...)
		metrics = append(metrics, points...)
		if err = eng.WriteLogs(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
		if err = eng.WriteMetrics(t.Context(), points); err != nil {
			t.Fatal(err)
		}
		if err = eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if did, err := eng.CompactOnce(); err != nil || !did {
		t.Fatalf("CompactOnce: %v, %v", did, err)
	}
	if len(eng.segments) != 1 {
		t.Fatalf("segments: %d", len(eng.segments))
	}
	out := eng.segments[0]
	if !out.meta.Sorted || out.meta.LogGranules != 3 || out.meta.MetricGranules != 3 {
		t.Fatal("expected three sorted granules per signal")
	}
	sortLogsForCompaction(logs)
	sortMetricsForCompaction(metrics)
	got, err := out.ReadLogs()
	if err != nil || !reflect.DeepEqual(got, logs) {
		t.Fatalf("compacted logs: %d, %v", len(got), err)
	}
	gotMetrics, err := out.ReadMetrics()
	if err != nil || !reflect.DeepEqual(gotMetrics, metrics) {
		t.Fatalf("compacted metrics: %d, %v", len(gotMetrics), err)
	}
	q := LogQuery{Service: "edge"}
	got, total, err := out.QueryLogsLimit(q, q.indexExpr(), n)
	if err != nil || total != len(logs)-1 || !reflect.DeepEqual(got, logs[1:n+1]) {
		t.Fatalf("compacted log index: %d/%d, %v", len(got), total, err)
	}
}

func TestBoundedCompactionPlan(t *testing.T) {
	const budget = DefaultCompactionMaxInputRows
	// Simulate tiny compressed files with large row counts. The first segment
	// alone exceeds the budget and the next would crowd out every later run.
	e := Engine{opts: Options{CompactionMinSegments: 3, CompactionMaxBatch: 8, CompactionMaxLevel: 1}, compacting: map[uint64]bool{}, nextSegID: 7}
	for i, rows := range []uint32{budget + 1, budget, budget / 2, budget / 4, budget / 4, budget / 4} {
		sr := &SegmentReader{meta: SegmentMeta{ID: uint64(i + 1), LogCount: rows / 2, MetricCount: rows - rows/2}}
		sr.refs.Store(1)
		e.segments = append(e.segments, sr)
	}
	plan, err := e.pickCompactionPlan()
	if err != nil || plan == nil {
		t.Fatalf("plan: %v %v", plan, err)
	}
	if len(plan.inputs) != 3 || !plan.inputIDs[4] || !plan.inputIDs[5] || !plan.inputIDs[6] {
		t.Fatalf("inputs: %v", plan.inputIDs)
	}
	e.abortCompactionPlan(plan)
	for _, sr := range e.segments {
		if sr.refs.Load() != 1 {
			t.Fatalf("ref leak for %d", sr.meta.ID)
		}
	}
	e.segments = e.segments[:4]
	for range 2 {
		if did, err := e.CompactOnce(); did || err != nil {
			t.Fatalf("oversized plan: %v, %v", did, err)
		}
	}
	if len(e.compacting) != 0 || e.nextSegID != 8 {
		t.Fatal("oversized plan reserved inputs or an ID")
	}
}

func TestCompactionByteBudget(t *testing.T) {
	// Share a backing array so the test does not need large files.
	data := make([]byte, DefaultCompactionMaxInputBytes/2+1)
	var inputs []*SegmentReader
	for i, n := range []int{len(data), len(data), len(data) - 2, 1} {
		inputs = append(inputs, &SegmentReader{meta: SegmentMeta{ID: uint64(i + 1)}, data: data[:n]})
	}
	got := boundedBatch(inputs, 2, 4)
	if len(got) != 2 || got[0].meta.ID != 1 || got[1].meta.ID != 3 {
		t.Fatalf("unexpected batch %v", got)
	}
}

func TestCompactionRetriesOnlyOversizeOutput(t *testing.T) {
	rows := LogGranuleRows
	logs := make([]model.LogRecord, 13)
	inputs := []*SegmentReader{{}}
	readAll := func(*SegmentReader) ([]model.LogRecord, error) { return logs, nil }
	write := func([]model.LogRecord) error { return encoding.ErrLimitExceeded }
	retry, err := mergeSignal(inputs, &rows, cmpLogKey, (*SegmentReader).ReadLogGranule, readAll, write)
	if !retry || err != encoding.ErrLimitExceeded || rows != 6 {
		t.Fatalf("retry=%v rows=%d err=%v", retry, rows, err)
	}
	logs = logs[:1]
	retry, err = mergeSignal(inputs, &rows, cmpLogKey, (*SegmentReader).ReadLogGranule, readAll, write)
	if retry || err != encoding.ErrLimitExceeded {
		t.Fatalf("single row retry=%v err=%v", retry, err)
	}
	readAll = func(*SegmentReader) ([]model.LogRecord, error) { return nil, encoding.ErrLimitExceeded }
	retry, err = mergeSignal(inputs, &rows, cmpLogKey, (*SegmentReader).ReadLogGranule, readAll, write)
	if retry || err != encoding.ErrLimitExceeded {
		t.Fatalf("read error retry=%v err=%v", retry, err)
	}
}

// The inputs compress well under the planner budget. Merging them in one
// granule would exceed the real 64 MiB codec limit even with just 66 rows.
func TestCompactionSplitsOversizedMetricAttributes(t *testing.T) {
	if testing.Short() {
		t.Skip("exercises the 64 MiB codec boundary")
	}
	root := t.TempDir()
	eng := Engine{segmentsDir: root}
	plan := compactionPlan{newID: 3}
	var total uint64
	for k := range 2 {
		pts := make([]model.MetricPoint, 33)
		for i := range pts {
			seq := i*2 + k
			payload := fmt.Sprintf("%06d", seq) + strings.Repeat(" ", encoding.MaxStringLen-6)
			pts[i] = model.MetricPoint{
				Timestamp: int64(seq), Name: "payload", Value: float64(seq),
				Attributes: []model.Attribute{model.StringAttr("body", payload)},
			}
		}
		dir, m, err := writeSegment(root, uint64(k+1), memtableSnapshot{sorted: true, metrics: pts})
		if err != nil {
			t.Fatal(err)
		}
		total += m.Blocks[granuleBlockName(colMetricAttrs, 0)].UncompressedLen
		sr, err := OpenSegment(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer sr.Close()
		plan.inputs = append(plan.inputs, sr)
	}
	if total <= encoding.DefaultMaxDecompressSize {
		t.Fatal(total)
	}
	dir, err := eng.writeCompaction(&plan, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	if sr.meta.MetricGranules != 2 || sr.meta.MetricGranuleRows != 33 {
		t.Fatalf("unexpected layout: %d granules of %d rows", sr.meta.MetricGranules, sr.meta.MetricGranuleRows)
	}
	for g := range 2 {
		pts, err := sr.ReadMetricGranule(g, nil)
		if err != nil || len(pts) != 33 {
			t.Fatal(len(pts), err)
		}
		for i, pt := range pts {
			if len(pt.Attributes) != 1 || len(pt.Attributes[0].StrVal) != encoding.MaxStringLen || !strings.HasPrefix(pt.Attributes[0].StrVal, fmt.Sprintf("%06d", g*33+i)) {
				t.Fatalf("order: %d", i)
			}
		}
	}
	t.Logf("%d raw bytes, %d rows, %d output granules of %d rows", total, sr.meta.MetricCount, sr.meta.MetricGranules, sr.meta.MetricGranuleRows)
}
