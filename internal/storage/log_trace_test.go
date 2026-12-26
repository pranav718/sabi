package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func TestSegmentFindLogsByTraceID(t *testing.T) {
	root := t.TempDir()
	target := model.TraceID{0: 0x0a, 15: 0x1b}
	other := model.TraceID{0: 0x0c, 15: 0x2d}

	logs := make([]model.LogRecord, 64)
	for i := range logs {
		logs[i] = makeTimedLog(i, time.Unix(1700, int64(i)), "checkout")
		logs[i].TraceID = model.TraceID{0: byte(i + 1), 15: 0xff}
		logs[i].SpanID = model.SpanID{7: byte(i + 1)}
	}
	logs[5].TraceID = target
	logs[5].Attributes = append(logs[5].Attributes,
		model.FloatAttr("latency_ms", 12.5),
		model.BoolAttr("retry", true),
	)
	logs[41].TraceID = target
	logs[41].Timestamp = 0
	logs[41].ObservedTime = 1700_000_000_999

	dir, _, err := WriteSegmentData(root, 1, nil, logs, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	want := []model.LogRecord{logs[5], logs[41]}
	got, err := sr.FindLogsByTraceID(target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("segment trace logs mismatch: err=%v got=%+v want=%+v", err, got, want)
	}

	if got, err := sr.FindLogsByTraceID(model.TraceID{}); err != nil || len(got) != 0 {
		t.Fatalf("zero trace lookup: %v %v", got, err)
	}
	if got, err := sr.FindLogsByTraceID(other); err != nil || len(got) != 0 {
		t.Fatalf("absent trace lookup: %v %v", got, err)
	}

	// Legacy segments without colLogIndex must still scan colLogTraceID.
	delete(sr.meta.Blocks, colLogIndex)
	sr.logIdx = nil
	sr.logIdxLoaded = false
	got, err = sr.FindLogsByTraceID(target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("indexless segment lookup: err=%v got=%+v", err, got)
	}

	if _, err := matchLogTraceRows(2, []byte{1, 2, 3}, LogQuery{TraceID: target}, -1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("expected ErrCorruptSegment, got %v", err)
	}
	badRead := func(col string) ([]byte, error) {
		if col == colLogSeverity {
			return []byte{1}, nil
		}
		return sr.readBlock(granuleBlockName(col, 0))
	}
	if _, err := readMatchedLogRows(badRead, int(sr.meta.LogCount), []uint32{5}, []model.TraceID{target}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("expected ErrCorruptSegment for short severity column, got %v", err)
	}
}

func TestColdFindLogsByTraceID(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	target := model.TraceID{0: 0xde, 15: 0xad}
	absent := model.TraceID{0: 0xbe, 15: 0xef}
	logs := make([]model.LogRecord, 128)
	for i := range logs {
		logs[i] = makeTimedLog(i, time.Unix(1800, int64(i)), "payments")
		logs[i].TraceID = model.TraceID{0: byte(i + 1), 1: byte(i), 15: 0x55}
		logs[i].SpanID = model.SpanID{0: 0x77, 7: byte(i)}
	}
	logs[9].TraceID = target
	logs[99].TraceID = target

	dir, meta, err := WriteSegmentData(root, 1, nil, logs, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	reader := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile),
		LogCount:  meta.LogCount,
		Tier:      TierCold,
	})
	ctx := t.Context()

	if _, err := reader.LogIndex(ctx); err != nil {
		t.Fatal(err)
	}
	callsBeforeMiss := store.rngCalls.Load()
	miss, err := reader.FindLogsByTraceID(ctx, absent)
	if err != nil || len(miss) != 0 {
		t.Fatalf("cold bloom miss lookup: %v %v", miss, err)
	}
	if store.rngCalls.Load() != callsBeforeMiss {
		t.Fatalf("expected 0 range reads on bloom miss, got %d", store.rngCalls.Load()-callsBeforeMiss)
	}

	want := []model.LogRecord{logs[9], logs[99]}
	got, err := reader.FindLogsByTraceID(ctx, target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("cold trace logs mismatch: err=%v got=%+v want=%+v", err, got, want)
	}
	if _, err := reader.FindLogsByTraceID(ctx, target); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("subsequent cold read mutated previous result")
	}

	// Missing colLogIndex falls back to scanning colLogTraceID.
	delete(reader.meta.Blocks, colLogIndex)
	reader.logIdx = nil
	reader.logLoad.loaded = false
	got, err = reader.FindLogsByTraceID(ctx, target)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("indexless cold trace logs mismatch: err=%v got=%+v", err, got)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := reader.FindLogsByTraceID(canceled, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestEngineFindTraceLogsAcrossTiers(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	target := model.TraceID{0: 0xaa, 15: 0xbb}
	other := model.TraceID{0: 0xcc, 15: 0xdd}

	localLog := model.LogRecord{
		Timestamp:    300,
		ObservedTime: 305,
		TraceID:      target,
		SpanID:       model.SpanID{1},
		Severity:     model.SeverityError,
		SeverityText: "ERROR",
		ServiceName:  "db",
		Body:         "deadlock detected",
		Attributes:   []model.Attribute{model.StringAttr("table", "orders")},
	}
	if err := e.WriteLogs(t.Context(), []model.LogRecord{
		localLog,
		{Timestamp: 250, TraceID: other, SpanID: model.SpanID{9}, ServiceName: "other", Body: "ignore"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}

	activeLog := model.LogRecord{
		Timestamp:    0,
		ObservedTime: 100,
		TraceID:      target,
		SpanID:       model.SpanID{2},
		Severity:     model.SeverityInfo,
		SeverityText: "INFO",
		ServiceName:  "gateway",
		Body:         "request accepted",
	}
	if err := e.WriteLogs(t.Context(), []model.LogRecord{activeLog}); err != nil {
		t.Fatal(err)
	}

	coldRoot := t.TempDir()
	coldStore, err := objstore.NewLocalStore(coldRoot)
	if err != nil {
		t.Fatal(err)
	}
	coldLog := model.LogRecord{
		Timestamp:    200,
		ObservedTime: 201,
		TraceID:      target,
		SpanID:       model.SpanID{3},
		Severity:     model.SeverityWarn,
		SeverityText: "WARN",
		ServiceName:  "inventory",
		Body:         "low stock",
	}
	coldDir, meta, err := WriteSegmentData(coldRoot, 99, nil, []model.LogRecord{
		coldLog,
		{Timestamp: 210, TraceID: other, SpanID: model.SpanID{8}, ServiceName: "other", Body: "ignore cold"},
	}, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	coldLog2 := model.LogRecord{
		Timestamp:    200,
		ObservedTime: 202,
		TraceID:      target,
		SpanID:       model.SpanID{4},
		Severity:     model.SeverityInfo,
		SeverityText: "INFO",
		ServiceName:  "payments",
		Body:         "charged",
	}
	coldDir2, meta2, err := WriteSegmentData(coldRoot, 100, nil, []model.LogRecord{coldLog2}, nil, 3, 3)
	if err != nil {
		t.Fatal(err)
	}
	flushingMem := NewMemtable()
	flushingLog := model.LogRecord{
		Timestamp:    150,
		ObservedTime: 151,
		TraceID:      target,
		SpanID:       model.SpanID{5},
		Severity:     model.SeverityDebug,
		SeverityText: "DEBUG",
		ServiceName:  "auth",
		Body:         "token verified",
	}
	flushingMem.InsertLogs(1, []model.LogRecord{flushingLog})

	e.mu.Lock()
	e.flushing = flushingMem
	e.coldSegments = append(e.coldSegments,
		NewColdSegmentReader(coldStore, ManifestSegment{
			ObjectKey: filepath.Join(filepath.Base(coldDir), segmentDataFile),
			LogCount:  meta.LogCount,
			Tier:      TierCold,
		}),
		NewColdSegmentReader(coldStore, ManifestSegment{
			ObjectKey: filepath.Join(filepath.Base(coldDir2), segmentDataFile),
			LogCount:  meta2.LogCount,
			Tier:      TierCold,
		}),
	)
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.flushing = nil
		e.mu.Unlock()
	}()

	got, err := e.FindTraceLogsContext(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.LogRecord{activeLog, flushingLog, coldLog, coldLog2, localLog}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("engine trace logs mismatch:\n got=%+v\nwant=%+v", got, want)
	}

	others, err := e.FindTraceLogs(other)
	if err != nil {
		t.Fatal(err)
	}
	ids := []model.TraceID{target, other, {}, target}
	all := append(got, others...)
	sortTraceLogs(all)
	batch, total, err := e.QueryTraceLogsContext(t.Context(), ids, 1000)
	if err != nil || total != len(all) || !reflect.DeepEqual(batch, all) {
		t.Fatalf("batch lookup: total=%d logs=%v err=%v", total, batch, err)
	}
	batch, total, err = e.QueryTraceLogsContext(t.Context(), ids, 1)
	if err != nil || total != len(all) || len(batch) != 1 || !reflect.DeepEqual(batch[0], activeLog) {
		t.Fatalf("limited lookup: total=%d logs=%v err=%v", total, batch, err)
	}

	if got, err := e.FindTraceLogs(model.TraceID{}); err != nil || len(got) != 0 {
		t.Fatalf("zero trace lookup: %v %v", got, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.FindTraceLogsContext(canceled, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, _, err := e.QueryTraceLogsContext(canceled, ids, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled batch lookup: %v", err)
	}
}
