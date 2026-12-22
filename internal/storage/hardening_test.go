package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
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
	closeErr := eng.Close()
	close(store.release)

	if closeErr != nil {
		t.Fatalf("Close: %v", closeErr)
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
		{
			name: "overlapping block ranges",
			meta: SegmentMeta{
				SpanCount:       2,
				SpanGranules:    2,
				SpanGranuleRows: 1,
				Blocks: map[string]BlockRange{
					granuleBlockName(colSpanTraceID, 0): validBlock(16),
					granuleBlockName(colSpanTraceID, 1): validBlock(16),
				},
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

type hookColdStore struct {
	objstore.Store
	onRange  func()
	onDelete func(ctx context.Context, key string) error
}

func (h *hookColdStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if h.onRange != nil {
		h.onRange()
	}
	return h.Store.GetRange(ctx, key, offset, length)
}

func (h *hookColdStore) Delete(ctx context.Context, key string) error {
	if h.onDelete != nil {
		return h.onDelete(ctx, key)
	}
	return h.Store.Delete(ctx, key)
}

func TestColdReaderReleaseDoesNotBlockQuery(t *testing.T) {
	dir := t.TempDir()
	localObj, err := objstore.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inRange := make(chan struct{})
	releaseRange := make(chan struct{})
	delStarted := make(chan struct{})
	releaseDel := make(chan struct{})
	var rangeOnce atomic.Bool
	var delOnce atomic.Bool

	store := &hookColdStore{
		Store: localObj,
		onRange: func() {
			if rangeOnce.CompareAndSwap(false, true) {
				close(inRange)
				<-releaseRange
			}
		},
		onDelete: func(ctx context.Context, key string) error {
			if delOnce.CompareAndSwap(false, true) {
				close(delStarted)
				select {
				case <-releaseDel:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return localObj.Delete(ctx, key)
		},
	}

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-releaseDel:
		default:
			close(releaseDel)
		}
		_ = eng.Close()
	}()

	if err := eng.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-12*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	objs, err := localObj.List(t.Context(), "stores/")
	if err != nil || len(objs) != 1 {
		t.Fatalf("List: len=%d err=%v", len(objs), err)
	}
	objKey := objs[0].Key

	queryDone := make(chan error, 1)
	go func() {
		spans, qErr := eng.QuerySpansContext(t.Context(), 0, 0, nil)
		if qErr == nil && len(spans) != 1 {
			qErr = errors.New("unexpected span count")
		}
		queryDone <- qErr
	}()

	<-inRange
	if removed, err := eng.EnforceRetention(now.Add(48 * time.Hour)); err != nil || removed != 1 {
		close(releaseRange)
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}

	// Verify query finishes promptly even while ObjStore.Delete is blocked.
	close(releaseRange)
	select {
	case err := <-queryDone:
		if err != nil {
			t.Fatalf("QuerySpansContext failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("QuerySpansContext blocked waiting for cold object deletion")
	}

	<-delStarted
	close(releaseDel)

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, statErr := localObj.Stat(t.Context(), objKey)
		eng.manifestMu.Lock()
		pending := append([]string(nil), eng.manifest.PendingColdDeletes...)
		eng.manifestMu.Unlock()
		if errors.Is(statErr, objstore.ErrNotFound) && len(pending) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for async cold delete & manifest cleanup: statErr=%v pending=%v", statErr, pending)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m.PendingColdDeletes) != 0 {
		t.Fatalf("expected persisted manifest PendingColdDeletes empty after close, got ok=%v err=%v pending=%v", ok, err, m.PendingColdDeletes)
	}
}

func TestPendingColdDeletesPersistAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	coldRoot := t.TempDir()
	localObj, err := objstore.NewLocalStore(coldRoot)
	if err != nil {
		t.Fatal(err)
	}

	failDel := &hookColdStore{
		Store: localObj,
		onDelete: func(context.Context, string) error {
			return errors.New("transient s3 delete error")
		},
	}

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng1, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    failDel,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := eng1.WriteSpans(t.Context(), []model.Span{makeTimedSpan(1, now.Add(-12*time.Hour), "svc")}); err != nil {
		t.Fatal(err)
	}
	if err := eng1.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng1.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	objs, err := localObj.List(t.Context(), "stores/")
	if err != nil || len(objs) != 1 {
		t.Fatalf("List: len=%d err=%v", len(objs), err)
	}
	objKey := objs[0].Key

	removed, err := eng1.EnforceRetention(now.Add(48 * time.Hour))
	if removed != 1 || err == nil {
		t.Fatalf("expected removed=1 with delete error, got removed=%d err=%v", removed, err)
	}
	if err := eng1.Close(); err != nil {
		t.Fatal(err)
	}

	// Confirm pending delete was persisted in MANIFEST and object still exists before restart.
	m, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m.PendingColdDeletes) != 1 || m.PendingColdDeletes[0] != objKey {
		t.Fatalf("unexpected persisted PendingColdDeletes: ok=%v err=%v pending=%v", ok, err, m.PendingColdDeletes)
	}
	if _, err := localObj.Stat(t.Context(), objKey); err != nil {
		t.Fatalf("expected cold object to still exist after failed delete: %v", err)
	}

	// Reopen with working object store and verify EnforceRetention cleans up the orphan and manifest.
	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ObjStore:                    localObj,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	if _, err := eng2.EnforceRetention(now.Add(48 * time.Hour)); err != nil {
		t.Fatalf("post-restart EnforceRetention: %v", err)
	}
	if _, err := localObj.Stat(t.Context(), objKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected orphaned cold object deleted after restart, got %v", err)
	}
	m2, ok, err := loadManifest(dir)
	if err != nil || !ok || len(m2.PendingColdDeletes) != 0 {
		t.Fatalf("expected PendingColdDeletes cleared from manifest, got ok=%v err=%v pending=%v", ok, err, m2.PendingColdDeletes)
	}
}
