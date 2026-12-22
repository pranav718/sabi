package storage

import (
	"reflect"
	"testing"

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
