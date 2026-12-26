package storage

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

// This fixture was written by WriteSegmentData at db1b740, before either
// signal had granule metadata. The older segment-7c53ef9 has only spans.
func TestLegacyLogMetricBlocks(t *testing.T) {
	const dir = "testdata/logs-metrics-db1b740"
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	if sr.meta.LogGranules != 0 || sr.meta.MetricGranules != 0 {
		t.Fatal("expected legacy segment")
	}
	store, err := objstore.NewLocalStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cr := NewColdSegmentReader(store, ManifestSegment{ObjectKey: segmentDataFile, Tier: TierCold, LogCount: 2, MetricCount: 2, MinTime: 10, MaxTime: 30})
	ctx := t.Context()
	logs := []model.LogRecord{{Timestamp: 30, TraceID: model.TraceID{7}, Body: "legacy", ServiceName: "edge", Attributes: []model.Attribute{model.StringAttr("env", "prod")}}, {ObservedTime: 10, Body: "other"}}
	metrics := []model.MetricPoint{{Timestamp: 20, Name: "latency", Value: 5.5, Attributes: []model.Attribute{model.BoolAttr("ok", true)}}, {Timestamp: 12, Name: "calls", Value: 3}}
	got, err := sr.ReadLogs()
	if err != nil || !reflect.DeepEqual(got, logs) {
		t.Fatalf("legacy logs: %+v %v", got, err)
	}
	got, err = cr.ReadLogsByRows(ctx, []uint32{1, 0})
	if err != nil || !reflect.DeepEqual(got, []model.LogRecord{logs[1], logs[0]}) {
		t.Fatalf("legacy rows: %+v %v", got, err)
	}
	got, err = cr.FindLogsByTraceID(ctx, logs[0].TraceID)
	if err != nil || !reflect.DeepEqual(got, logs[:1]) {
		t.Fatalf("legacy trace: %+v %v", got, err)
	}
	points, err := sr.ReadMetricGranule(0, nil)
	if err != nil || !reflect.DeepEqual(points, metrics) {
		t.Fatalf("legacy metrics: %+v %v", points, err)
	}
	points, err = cr.ReadMetrics(ctx)
	if err != nil || !reflect.DeepEqual(points, metrics) {
		t.Fatalf("legacy cold metrics: %+v %v", points, err)
	}
}

func TestValidateLogMetricGranules(t *testing.T) {
	for _, col := range []string{colLogTraceID, colMetricType} {
		width := uint64(1)
		if col == colLogTraceID {
			width = 16
		}
		meta := SegmentMeta{Blocks: make(map[string]BlockRange)}
		for g := range 3 {
			meta.Blocks[granuleBlockName(col, g)] = BlockRange{UncompressedLen: width * min(2, 5-uint64(g)*2)}
		}
		if msg := validateGranules(&meta, 5, 3, 2, col, width); msg != "" {
			t.Fatal(msg)
		}
		for _, bad := range [][3]uint32{{5, 2, 2}, {5, 3, 0}, {0, 3, 2}, {5, 1, encoding.MaxEncodedCount + 1}, {6, 3, 2}, {encoding.MaxEncodedCount + 1, 0, 0}} {
			if validateGranules(&meta, bad[0], bad[1], bad[2], col, width) == "" {
				t.Fatalf("accepted %s layout %v", col, bad)
			}
		}
		delete(meta.Blocks, granuleBlockName(col, 1))
		if validateGranules(&meta, 5, 3, 2, col, width) == "" {
			t.Fatal("missing middle block")
		}
	}
}

func TestLogMetricGranuleReads(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	const n = 2*LogGranuleRows + 7
	logs := make([]model.LogRecord, n)
	metrics := make([]model.MetricPoint, n)
	target := model.TraceID{42}
	for i := range n {
		ts := time.Unix(100, int64(i))
		logs[i] = makeTimedLog(i, ts, "web")
		metrics[i] = makeTimedMetric(i, ts, "web")
	}
	metrics[n-1].Name = "tail"
	logs[0].TraceID = target
	logs[1].TraceID = model.TraceID{43}
	logs[n-1].TraceID = target
	logs[n-1].Timestamp = 0
	logs[n-1].ServiceName = "worker"
	dir, m, err := WriteSegmentData(root, 1, nil, logs, metrics, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if m.LogGranules != 3 || m.MetricGranules != 3 || m.LogGranuleRows != LogGranuleRows || m.MetricGranuleRows != MetricGranuleRows {
		t.Fatal("unexpected granule layout")
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	store, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingStore{inner: store}
	cr := NewColdSegmentReader(counted, ManifestSegment{ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile), Tier: TierCold, LogCount: n, MetricCount: n, MinTime: m.MinTime, MaxTime: m.MaxTime})
	got, err := sr.ReadLogs()
	if err != nil || !reflect.DeepEqual(got, logs) {
		t.Fatalf("local logs: %d %v", len(got), err)
	}
	got, err = cr.ReadLogs(ctx)
	if err != nil || !reflect.DeepEqual(got, logs) {
		t.Fatalf("cold logs: %d %v", len(got), err)
	}
	points, err := sr.ReadMetrics()
	if err != nil || !reflect.DeepEqual(points, metrics) {
		t.Fatalf("local metrics: %d %v", len(points), err)
	}
	points, err = cr.ReadMetrics(ctx)
	if err != nil || !reflect.DeepEqual(points, metrics) {
		t.Fatalf("cold metrics: %d %v", len(points), err)
	}
	got, err = cr.ReadLogGranule(ctx, 2, got[:0])
	if err != nil || !reflect.DeepEqual(got, logs[n-7:]) {
		t.Fatalf("last logs: %d %v", len(got), err)
	}
	points, err = cr.ReadMetricGranule(ctx, 2, points[:0])
	if err != nil || !reflect.DeepEqual(points, metrics[n-7:]) {
		t.Fatalf("last metrics: %d %v", len(points), err)
	}

	rows := []uint32{n - 1, 0, LogGranuleRows, 0}
	want := []model.LogRecord{logs[n-1], logs[0], logs[LogGranuleRows], logs[0]}
	got, err = sr.ReadLogsByRows(rows)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("local selection: %d %v", len(got), err)
	}
	got, err = cr.ReadLogsByRows(ctx, rows)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("cold selection: %d %v", len(got), err)
	}
	got[1].Attributes[0].IntVal = 100
	if got[3].Attributes[0].IntVal != 0 {
		t.Fatal("duplicate rows share attributes")
	}
	want = []model.LogRecord{logs[0], logs[n-1]}
	got, err = sr.FindLogsByTraceID(target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("local trace: %d %v", len(got), err)
	}
	got, err = cr.FindLogsByTraceID(ctx, target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("cold trace: %d %v", len(got), err)
	}

	batch := LogQuery{traceIDs: map[model.TraceID]bool{target: true, logs[1].TraceID: true}}
	got, total, err := cr.QueryLogsLimit(ctx, batch, nil, 3)
	if err != nil || total != 3 || !reflect.DeepEqual(got, []model.LogRecord{logs[0], logs[1], logs[n-1]}) {
		t.Fatalf("cold trace batch: %d/%d %v", len(got), total, err)
	}

	before := counted.rngCalls.Load()
	q := LogQuery{Service: "worker"}
	got, total, err = cr.QueryLogsLimit(ctx, q, q.indexExpr(), 1)
	if err != nil || total != 1 || !reflect.DeepEqual(got, logs[n-1:]) || counted.rngCalls.Load()-before != 1 {
		t.Fatalf("indexed tail: %d/%d %v", len(got), total, err)
	}
	before = counted.rngCalls.Load()
	got, total, err = cr.QueryLogsLimit(ctx, LogQuery{}, nil, 1)
	if err != nil || total != n || !reflect.DeepEqual(got, logs[:1]) || counted.rngCalls.Load()-before != 1 {
		t.Fatalf("log prefix: %d/%d %v", len(got), total, err)
	}
	before = counted.rngCalls.Load()
	points, total, err = cr.QueryMetricsLimit(ctx, MetricQuery{}, 1)
	if err != nil || total != n || !reflect.DeepEqual(points, metrics[:1]) || counted.rngCalls.Load()-before != 1 {
		t.Fatalf("metric prefix: %d/%d %v", len(points), total, err)
	}
	points, total, err = cr.QueryMetricsLimit(ctx, MetricQuery{MinTime: metrics[MetricGranuleRows].Timestamp}, 2)
	if err != nil || total != n-MetricGranuleRows || !reflect.DeepEqual(points, metrics[MetricGranuleRows:MetricGranuleRows+2]) {
		t.Fatalf("metric filter: %d/%d %v", len(points), total, err)
	}
	before = counted.rngCalls.Load()
	points, total, err = cr.QueryMetricsLimit(ctx, MetricQuery{Name: " tail ", Service: "WEB"}, 1)
	if err != nil || total != 1 || !reflect.DeepEqual(points, metrics[n-1:]) || counted.rngCalls.Load()-before != 3 {
		t.Fatalf("metric name filter: %d/%d %v", len(points), total, err)
	}
	points, total, err = sr.QueryMetricsLimit(MetricQuery{Name: "tail"}, 0)
	if err != nil || total != 1 || len(points) != 0 {
		t.Fatalf("metric name count: %d/%d %v", len(points), total, err)
	}
	before = counted.rngCalls.Load()
	got, total, err = cr.QueryLogsLimit(ctx, LogQuery{TraceID: target}, nil, 0)
	if err != nil || total != 2 || len(got) != 0 || counted.rngCalls.Load()-before != 2 {
		t.Fatalf("trace count: %d/%d %v", len(got), total, err)
	}
}
