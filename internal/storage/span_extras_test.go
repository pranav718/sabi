package storage

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

func spanWithExtras(seq int, traceID model.TraceID, withEvents, withLinks bool) model.Span {
	s := model.Span{
		TraceID:     traceID,
		SpanID:      model.SpanID{7: byte(seq + 1)},
		ServiceName: "checkout",
		Name:        "POST /orders",
		StartTime:   int64(1000 + seq*10),
		EndTime:     int64(1005 + seq*10),
		Kind:        model.SpanKindServer,
		Status:      model.StatusOk,
		Attributes:  []model.Attribute{model.IntAttr("seq", int64(seq))},
	}
	if withEvents {
		s.Events = []model.SpanEvent{
			{
				Name:       "cache.miss",
				Timestamp:  s.StartTime + 1,
				Attributes: []model.Attribute{model.StringAttr("cache", "redis"), model.BoolAttr("hot", true)},
			},
			{
				Name:      "db.retry",
				Timestamp: s.StartTime + 3,
			},
		}
	}
	if withLinks {
		s.Links = []model.SpanLink{
			{
				TraceID:    model.TraceID{0: 0xde, 15: byte(seq)},
				SpanID:     model.SpanID{0: 0xbe, 7: byte(seq)},
				TraceState: "rojo=00f067aa0ba902b7",
				Attributes: []model.Attribute{model.FloatAttr("weight", 0.5)},
			},
		}
	}
	return s
}

func TestSegmentAndColdSpanEventsAndLinks(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{inner: rawStore}

	targetTrace := model.TraceID{0: 0x11, 15: 0x22}
	spans := []model.Span{
		spanWithExtras(0, model.TraceID{1}, false, false),
		spanWithExtras(1, targetTrace, true, false),
		spanWithExtras(2, model.TraceID{2}, false, true),
		spanWithExtras(3, targetTrace, true, true),
	}

	dir, meta, err := WriteSegmentData(root, 1, spans, nil, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	allLocal, err := sr.ReadSpans()
	if err != nil || !reflect.DeepEqual(allLocal, spans) {
		t.Fatalf("local full scan mismatch: err=%v\n got=%+v\nwant=%+v", err, allLocal, spans)
	}
	traceLocal, err := sr.FindSpansByTraceID(targetTrace)
	wantTrace := []model.Span{spans[1], spans[3]}
	if err != nil || !reflect.DeepEqual(traceLocal, wantTrace) {
		t.Fatalf("local trace lookup mismatch: err=%v\n got=%+v\nwant=%+v", err, traceLocal, wantTrace)
	}
	rowLocal, err := sr.ReadSpansByRows([]uint32{0, 2})
	wantRows := []model.Span{spans[0], spans[2]}
	if err != nil || !reflect.DeepEqual(rowLocal, wantRows) {
		t.Fatalf("local row lookup mismatch: err=%v\n got=%+v\nwant=%+v", err, rowLocal, wantRows)
	}

	cold := NewColdSegmentReader(store, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile),
		SpanCount: meta.SpanCount,
		Tier:      TierCold,
	})
	ctx := t.Context()
	allCold, err := cold.ReadSpans(ctx)
	if err != nil || !reflect.DeepEqual(allCold, spans) {
		t.Fatalf("cold full scan mismatch: err=%v\n got=%+v\nwant=%+v", err, allCold, spans)
	}
	traceCold, err := cold.FindSpansByTraceID(ctx, targetTrace)
	if err != nil || !reflect.DeepEqual(traceCold, wantTrace) {
		t.Fatalf("cold trace lookup mismatch: err=%v\n got=%+v\nwant=%+v", err, traceCold, wantTrace)
	}
	rowCold, err := cold.ReadSpansByRows(ctx, []uint32{0, 2})
	if err != nil || !reflect.DeepEqual(rowCold, wantRows) {
		t.Fatalf("cold row lookup mismatch: err=%v\n got=%+v\nwant=%+v", err, rowCold, wantRows)
	}

	plainDir, plainMeta, err := WriteSegmentData(root, 2, []model.Span{spanWithExtras(9, targetTrace, false, false)}, nil, nil, 3, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := plainMeta.Blocks[granuleBlockName(colSpanEvents, 0)]; ok {
		t.Fatal("expected no span.events block when spans have no events")
	}
	if _, ok := plainMeta.Blocks[granuleBlockName(colSpanLinks, 0)]; ok {
		t.Fatal("expected no span.links block when spans have no links")
	}
	plainSR, err := OpenSegment(plainDir)
	if err != nil {
		t.Fatal(err)
	}
	defer plainSR.Close()
	if gotPlain, err := plainSR.ReadSpans(); err != nil || len(gotPlain) != 1 || len(gotPlain[0].Events) != 0 || len(gotPlain[0].Links) != 0 {
		t.Fatalf("plain segment read: %v %+v", err, gotPlain)
	}

	if emptyRows, err := sr.ReadSpansByRows(nil); err != nil || len(emptyRows) != 0 {
		t.Fatalf("empty rows: %v %+v", err, emptyRows)
	}
}

func TestEngineWALRecoveryAndCompactionPreserveExtras(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	target := model.TraceID{0: 0xab, 15: 0xcd}
	var want []model.Span
	for i := range DefaultCompactionMinSegments {
		s := spanWithExtras(i, target, i%2 == 0, i%2 == 1)
		want = append(want, s)
		if err := e.WriteSpans(t.Context(), []model.Span{s}); err != nil {
			t.Fatal(err)
		}
		if i < DefaultCompactionMinSegments-1 {
			if err := e.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Reopen without flushing the last span so WAL recovery handles events & links.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(dir, Options{
		SyncMode:                    wal.SyncOff,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	compacted, err := e.CompactOnce()
	if err != nil || !compacted {
		t.Fatalf("CompactOnce = (%v, %v), want (true, nil)", compacted, err)
	}

	got, err := e.FindTraceContext(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("post-recovery compacted trace mismatch:\n got=%+v\nwant=%+v", got, want)
	}
}

func TestSpanExtrasCorruption(t *testing.T) {
	if _, err := decodeSpanEventsColumn([]byte{1, 0, 0}, 1, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("truncated events header: got %v, want ErrCorruptSegment", err)
	}
	enc, err := encodeSpanEventsColumn(nil, []model.Span{spanWithExtras(0, model.TraceID{1}, true, false)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeSpanEventsColumn(enc, 2, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("row count mismatch: got %v, want ErrCorruptSegment", err)
	}
	if _, err := decodeSpanLinksColumn([]byte{1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0}, 1, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("total count mismatch: got %v, want ErrCorruptSegment", err)
	}
	// Huge per-row count matching totalItems must fail without OOM on missing payload slices.
	if _, err := decodeSpanEventsColumn([]byte{
		1, 0, 0, 0,
		0xff, 0xff, 0xff, 0x7f,
		0xff, 0xff, 0xff, 0x7f,
	}, 1, nil); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("huge event count: got %v, want ErrCorruptSegment", err)
	}
	if _, err := decodeSpanEventsColumn(enc, 1, []uint32{5}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("out-of-range row selection: got %v, want ErrCorruptSegment", err)
	}
}

func TestMultiGranuleReuseDoesNotLeakStaleExtras(t *testing.T) {
	root := t.TempDir()
	spans := make([]model.Span, SpanGranuleRows+4)
	for i := range spans {
		hasEv := i < SpanGranuleRows && i%2 == 0
		hasLk := i >= SpanGranuleRows
		spans[i] = spanWithExtras(i, model.TraceID{0: 0x55, 15: byte(i)}, hasEv, hasLk)
	}
	dir, _, err := WriteSegmentData(root, 1, spans, nil, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	// Reuse a single dst slice across granules (same pattern as spanCursor in compaction).
	buf := make([]model.Span, SpanGranuleRows)
	g0, err := sr.ReadSpanGranule(0, buf[:0])
	if err != nil || !reflect.DeepEqual(g0, spans[:SpanGranuleRows]) {
		t.Fatalf("granule 0 mismatch: %v", err)
	}
	g1, err := sr.ReadSpanGranule(1, g0[:0])
	if err != nil || !reflect.DeepEqual(g1, spans[SpanGranuleRows:]) {
		t.Fatalf("granule 1 leaked stale events/links or mismatched: %v", err)
	}
	if len(g1[0].Events) != 0 {
		t.Fatalf("expected granule 1 span Events cleared, got %+v", g1[0].Events)
	}
}

func TestReadSpansByRowsUnsortedAndDuplicates(t *testing.T) {
	root := t.TempDir()
	rawStore, err := objstore.NewLocalStore(root)
	if err != nil {
		t.Fatal(err)
	}
	spans := []model.Span{
		spanWithExtras(0, model.TraceID{1}, true, false),
		spanWithExtras(1, model.TraceID{2}, false, true),
		spanWithExtras(2, model.TraceID{3}, true, true),
		spanWithExtras(3, model.TraceID{4}, false, false),
	}
	dir, meta, err := WriteSegmentData(root, 1, spans, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	cr := NewColdSegmentReader(rawStore, ManifestSegment{
		ObjectKey: filepath.Join(filepath.Base(dir), segmentDataFile),
		SpanCount: meta.SpanCount,
		Tier:      TierCold,
	})

	rows := []uint32{3, 0, 2, 0}
	want := []model.Span{spans[3], spans[0], spans[2], spans[0]}

	localGot, err := sr.ReadSpansByRows(rows)
	if err != nil || !reflect.DeepEqual(localGot, want) {
		t.Fatalf("local unsorted/dup rows mismatch: err=%v\n got=%+v\nwant=%+v", err, localGot, want)
	}
	coldGot, err := cr.ReadSpansByRows(t.Context(), rows)
	if err != nil || !reflect.DeepEqual(coldGot, want) {
		t.Fatalf("cold unsorted/dup rows mismatch: err=%v\n got=%+v\nwant=%+v", err, coldGot, want)
	}
}
