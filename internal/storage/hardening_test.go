package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

type blockingPutStore struct {
	objstore.Store
	started chan struct{}
	release chan struct{}
}

func (b *blockingPutStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	select {
	case <-b.started:
	default:
		close(b.started)
	}
	<-b.release
	return b.Store.Put(ctx, key, r, size)
}

func TestTierColdSegmentsReleasesRemainingRefsOnClose(t *testing.T) {
	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &blockingPutStore{
		Store:   localObj,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 2; i++ {
		if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(i, now.Add(-6*time.Hour), "svc")}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	eng.mu.RLock()
	segs := append([]*SegmentReader(nil), eng.segments...)
	eng.mu.RUnlock()
	if len(segs) != 2 {
		t.Fatalf("expected 2 segments, got %d", len(segs))
	}

	tierDone := make(chan error, 1)
	go func() {
		_, err := eng.TierColdSegments(context.Background(), now)
		tierDone <- err
	}()

	<-store.started
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- eng.Close()
	}()
	// Wait until Close sets e.closed before releasing Put.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		eng.mu.RLock()
		closed := eng.closed
		eng.mu.RUnlock()
		if closed {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(store.release)

	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-tierDone; !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("TierColdSegments err = %v, want ErrEngineClosed", err)
	}
	for i, sr := range segs {
		if got := sr.refs.Load(); got != 0 {
			t.Fatalf("segment %d leaked refcount: refs=%d, want 0", i, got)
		}
	}
}

func TestApplyWALBatchRejectsCorruptCount(t *testing.T) {
	for _, tag := range []byte{batchTagSpans, batchTagLogs, batchTagMetrics} {
		payload := []byte{tag, 0xff, 0xff, 0xff, 0xff}
		m := NewMemtable()
		err := applyWALBatch(m, 1, payload)
		if !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("tag %d: err = %v, want ErrCorruptWAL", tag, err)
		}
	}
}

func TestValidateSegmentBlocksRejectsCorruptFooterGeometry(t *testing.T) {
	footerStart := int64(4096)
	validBlock := func(uncomp uint64) BlockRange {
		return BlockRange{Offset: uint64(len(segmentHeaderMagic)), Length: 16, UncompressedLen: uncomp}
	}

	cases := []struct {
		name string
		meta SegmentMeta
	}{
		{
			name: "huge legacy span count",
			meta: SegmentMeta{
				SpanCount: 0xffffffff,
				Blocks:    map[string]BlockRange{colSpanTraceID: validBlock(16)},
			},
		},
		{
			name: "granule count mismatch",
			meta: SegmentMeta{
				SpanCount:       10,
				SpanGranules:    5,
				SpanGranuleRows: 4,
				Blocks:          map[string]BlockRange{granuleBlockName(colSpanTraceID, 0): validBlock(64)},
			},
		},
		{
			name: "granules without granule rows",
			meta: SegmentMeta{
				SpanCount:    10,
				SpanGranules: 1,
				Blocks:       map[string]BlockRange{granuleBlockName(colSpanTraceID, 0): validBlock(160)},
			},
		},
		{
			name: "granules with zero spans",
			meta: SegmentMeta{
				SpanCount:    0,
				SpanGranules: 1,
				Blocks:       map[string]BlockRange{},
			},
		},
		{
			name: "log trace id mismatch",
			meta: SegmentMeta{
				LogCount: 4,
				Blocks:   map[string]BlockRange{colLogTraceID: validBlock(16)},
			},
		},
		{
			name: "metric type mismatch",
			meta: SegmentMeta{
				MetricCount: 4,
				Blocks:      map[string]BlockRange{colMetricType: validBlock(2)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if msg := validateSegmentBlocks(&tc.meta, footerStart); msg == "" {
				t.Fatalf("expected validateSegmentBlocks error for %s", tc.name)
			}
		})
	}
}

func TestCorruptAttrAndExtrasBlocksRejectedWithoutOOM(t *testing.T) {
	var attrOOM []byte
	attrOOM = binary.LittleEndian.AppendUint32(attrOOM, 1)
	attrOOM = binary.LittleEndian.AppendUint32(attrOOM, 0xffffffff)
	attrOOM = binary.LittleEndian.AppendUint32(attrOOM, 0xffffffff)
	attrOOM = binary.LittleEndian.AppendUint32(attrOOM, 0)
	if _, err := decodeAttrColumn(attrOOM, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("decodeAttrColumn OOM payload err = %v, want ErrCorruptSegment", err)
	}

	var attrTrunc []byte
	attrTrunc = binary.LittleEndian.AppendUint32(attrTrunc, 1)
	attrTrunc = binary.LittleEndian.AppendUint32(attrTrunc, 2)
	attrTrunc = binary.LittleEndian.AppendUint32(attrTrunc, 2)
	attrTrunc = binary.LittleEndian.AppendUint32(attrTrunc, 0)
	if _, err := decodeAttrColumnSelected(attrTrunc, 1, []uint32{0}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("decodeAttrColumnSelected truncated err = %v, want ErrCorruptSegment", err)
	}
	if _, err := decodeAttrColumnSelected(attrTrunc, 1, []uint32{5}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("decodeAttrColumnSelected out-of-range row err = %v, want ErrCorruptSegment", err)
	}

	var eventsOOM []byte
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 1)
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 0xffffffff)
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 0xffffffff)
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 0)
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 0)
	eventsOOM = binary.LittleEndian.AppendUint32(eventsOOM, 0)
	if _, err := decodeSpanEventsColumn(eventsOOM, 1, []uint32{0}); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("decodeSpanEventsColumn OOM payload err = %v, want ErrCorruptSegment", err)
	}
}

func TestDecodedSliceCapacitiesDoNotAliasNeighbors(t *testing.T) {
	dir := t.TempDir()
	s1 := makeSpan(1)
	s1.Attributes = []model.Attribute{model.StringAttr("k", "v1")}
	s1.Events = []model.SpanEvent{{Name: "e1", Timestamp: s1.StartTime}}
	s1.Links = []model.SpanLink{{TraceID: s1.TraceID, SpanID: s1.SpanID}}
	s2 := makeSpan(2)
	s2.Attributes = []model.Attribute{model.StringAttr("k", "v2")}
	s2.Events = []model.SpanEvent{{Name: "e2", Timestamp: s2.StartTime}}
	s2.Links = []model.SpanLink{{TraceID: s2.TraceID, SpanID: s2.SpanID}}

	segDir, _, err := WriteSegmentData(dir, 1, []model.Span{s1, s2}, nil, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(segDir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	got, err := sr.ReadSpans()
	if err != nil || len(got) != 2 {
		t.Fatalf("ReadSpans: len=%d err=%v", len(got), err)
	}
	got[0].Attributes = append(got[0].Attributes, model.StringAttr("extra", "mut"))
	got[0].Events = append(got[0].Events, model.SpanEvent{Name: "mut"})
	got[0].Links = append(got[0].Links, model.SpanLink{TraceState: "mut"})

	if got[1].Attributes[0].StrVal != "v2" {
		t.Fatalf("neighbor attribute mutated: %+v", got[1].Attributes)
	}
	if got[1].Events[0].Name != "e2" {
		t.Fatalf("neighbor event mutated: %+v", got[1].Events)
	}
	if got[1].Links[0].TraceState != "" {
		t.Fatalf("neighbor link mutated: %+v", got[1].Links)
	}
}

func TestCompactionMaxBatchClampedToMinSegments(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		CompactionMinSegments:       5,
		CompactionMaxBatch:          2,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	for i := 1; i <= 5; i++ {
		if err := eng.WriteSpans(t.Context(), []model.Span{makeSpan(i)}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	did, err := eng.CompactOnce()
	if err != nil || !did {
		t.Fatalf("CompactOnce: did=%v err=%v, want did=true err=nil", did, err)
	}
}

func TestFindTraceZeroTraceIDAcrossTiers(t *testing.T) {
	dir := t.TempDir()
	coldObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    coldObj,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	sCold := makeTimedSpan(1, now.Add(-6*time.Hour), "svc")
	sCold.TraceID = model.TraceID{}
	if err := eng.WriteSpans(t.Context(), []model.Span{sCold}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}

	sLocal := makeTimedSpan(2, now, "svc")
	sLocal.TraceID = model.TraceID{}
	if err := eng.WriteSpans(t.Context(), []model.Span{sLocal}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	got, err := eng.FindTraceContext(t.Context(), model.TraceID{})
	if err != nil || len(got) != 2 {
		t.Fatalf("FindTraceContext(zero): len=%d err=%v, want 2", len(got), err)
	}
}

func TestCrossSignalContainsEmptyConsistentAcrossTiers(t *testing.T) {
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
	defer eng.Close()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeSpan(1)}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteSpans(t.Context(), []model.Span{makeSpan(2)}); err != nil {
		t.Fatal(err)
	}

	expr := index.Contains("body", "")
	got, err := eng.QuerySpans(0, 0, &expr)
	if err != nil {
		t.Fatalf("QuerySpans: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("expected 0 spans for log-only contains(body, \"\"), got %d", len(got))
	}
}

func TestWriteBlockRejectsOversizedBlock(t *testing.T) {
	sw, err := newSegmentStreamWriter(t.TempDir(), 1, 1, 1, false, SpanGranuleRows)
	if err != nil {
		t.Fatal(err)
	}
	defer sw.abort()

	oversized := make([]byte, encoding.DefaultMaxDecompressSize+1)
	if err := sw.writeBlock("test.oversized", oversized); !errors.Is(err, encoding.ErrLimitExceeded) {
		t.Fatalf("writeBlock oversized err = %v, want ErrLimitExceeded", err)
	}
}
