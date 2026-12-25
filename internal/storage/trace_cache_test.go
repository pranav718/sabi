package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestTraceCacheConcurrentReaders(t *testing.T) {
	const traces = 256
	want := make(map[model.TraceID][]model.Span)
	var spans []model.Span
	for i := range SpanGranuleRows + 257 {
		var id model.TraceID
		binary.BigEndian.PutUint64(id[8:], uint64(i%traces))
		s := spanWithExtras(i, id, i < traces, i < traces)
		binary.BigEndian.PutUint64(s.SpanID[:], uint64(i+1))
		s.Attributes = append(s.Attributes, model.StringAttr("seq", "duplicate"), model.FloatAttr("f", 1.5), model.BoolAttr("ok", true))
		spans = append(spans, s)
		want[id] = append(want[id], s)
	}
	e, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := range 32 {
				id := spans[worker*32+i].TraceID
				got, err := e.FindTrace(id)
				if err != nil || !reflect.DeepEqual(got, want[id]) {
					t.Errorf("trace %s: got %d spans, want %d, err=%v", id, len(got), len(want[id]), err)
					return
				}
				got[0].Attributes[0].IntVal = -1
				got[0].Events[0].Attributes[0].StrVal = "changed"
				got[0].Links[0].Attributes[0].FltVal = -1
			}
		})
	}
	wg.Wait()
	for g := range 2 {
		if e.traceCache.lookup(e.segments[0], g) == nil {
			t.Fatalf("granule %d never entered the cache", g)
		}
	}
	for id, expected := range want {
		got, err := e.FindTraceLimitContext(t.Context(), id, len(expected))
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("trace %s: mutable result or wrong order, err=%v", id, err)
		}
	}
	id := spans[0].TraceID
	if got, err := e.FindTraceLimitContext(t.Context(), id, len(want[id])-1); got != nil || !errors.Is(err, ErrTraceLimit) {
		t.Fatalf("over limit: got %d spans, err=%v", len(got), err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := e.FindTraceContext(ctx, id); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read: %d spans, err=%v", len(got), err)
	}
}

func TestTraceCacheChecksMappedColumns(t *testing.T) {
	id := model.TraceID{3}
	dir, _, err := WriteSegmentData(t.TempDir(), 1, []model.Span{spanWithExtras(1, id, true, true)}, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	sr.traceCache = &traceGranuleCache{}
	for range tracePageHits {
		if got, err := sr.FindSpansByTraceID(id); len(got) != 1 || err != nil {
			t.Fatalf("warming: %d spans, %v", len(got), err)
		}
	}
	if sr.traceCache.lookup(sr, 0) == nil {
		t.Fatal("expected a cached granule")
	}
	f, err := os.OpenFile(filepath.Join(dir, segmentDataFile), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, col := range []string{colSpanTraceID, colSpanStartTS, colSpanDuration, colSpanService, colSpanName, colSpanStatusMsg, colSpanAttrs, colSpanSpanID, colSpanParentID, colSpanKindStatus, colSpanEvents, colSpanLinks} {
		off := sr.meta.Blocks[sr.spanColBlockName(col, 0)].Offset
		orig := sr.data[off]
		if _, err := f.WriteAt([]byte{orig ^ 1}, int64(off)); err != nil {
			t.Fatal(err)
		}
		if got, err := sr.FindSpansByTraceID(id); got != nil || !errors.Is(err, ErrCorruptSegment) {
			t.Fatalf("warm read hid corrupt %s: got %v, err=%v", col, got, err)
		}
		if _, err := f.WriteAt([]byte{orig}, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTraceCacheReaderLifetime(t *testing.T) {
	root := t.TempDir()
	id := model.TraceID{7}
	opts := Options{DisableBackgroundCompaction: true, CompactionMinSegments: 2}
	e, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	want := []model.Span{spanWithExtras(1, id, true, false), spanWithExtras(2, id, false, true)}
	for i := range want {
		if err := e.WriteSpans(t.Context(), want[i:i+1]); err != nil {
			t.Fatal(err)
		}
		if err := e.Flush(); err != nil {
			t.Fatal(err)
		}
		for range tracePageHits {
			got, err := e.FindTrace(id)
			if err != nil || !reflect.DeepEqual(got, want[:i+1]) {
				t.Fatalf("after flush %d: got %v, err=%v", i, got, err)
			}
		}
	}
	old := e.segments[0]
	if !old.IncRef() {
		t.Fatal("could not pin old reader")
	}
	if ok, err := e.CompactOnce(); !ok || err != nil {
		t.Fatalf("compact: %v, %v", ok, err)
	}
	if e.traceCache.lookup(old, 0) == nil {
		t.Fatal("released a pinned granule")
	}
	if err := old.DecRef(); err != nil {
		t.Fatal(err)
	}
	if e.traceCache.bytes != 0 {
		t.Fatalf("retired readers still hold %d bytes", e.traceCache.bytes)
	}
	for i := range 2 {
		if i == 1 {
			e, err = Open(root, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
		}
		for range tracePageHits + 1 {
			got, err := e.FindTrace(id)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("compacted trace: %v, %v", got, err)
			}
		}
		if e.traceCache.bytes == 0 {
			t.Fatal("compacted segment never cached")
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		if e.traceCache.bytes != 0 {
			t.Fatalf("closed cache retains %d bytes", e.traceCache.bytes)
		}
	}
}

func TestTraceCacheEvictsLeastRecentPage(t *testing.T) {
	// Model four large entries without allocating 32 MiB for this test.
	c := &traceGranuleCache{bytes: traceCacheBytes}
	old := &SegmentReader{}
	for i := range 4 {
		c.pages = append(c.pages, tracePage{
			tracePageKey: tracePageKey{old, i}, bytes: tracePageBytes, data: &tracePageData{},
		})
	}
	for g := range 32 {
		if got := c.promote(old, g+4, 1, nil); got != nil || c.bytes != traceCacheBytes {
			t.Fatal("one-off reads displaced resident pages")
		}
	}
	c.lookup(old, 0)
	// Reusing a segment number cannot make a new reader see old data.
	id := model.TraceID{9}
	spans := []model.Span{spanWithExtras(1, id, false, false)}
	dir, _, err := WriteSegmentData(t.TempDir(), 1, spans, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	old.meta.ID = sr.meta.ID
	sr.traceCache = c
	for i := range traceReplacementHits {
		got, err := sr.FindSpansByTraceID(id)
		if err != nil || !reflect.DeepEqual(got, spans) {
			t.Fatalf("lookup %d: got %v, err=%v", i, got, err)
		}
		if i < traceReplacementHits-1 && c.lookup(sr, 0) != nil {
			t.Fatal("replaced a resident page too early")
		}
	}
	if c.lookup(old, 0) == nil || c.lookup(old, 1) != nil || c.lookup(sr, 0) == nil {
		t.Fatal("wrong page evicted")
	}
	if c.bytes > traceCacheBytes || c.bytes <= traceCacheBytes-tracePageBytes {
		t.Fatalf("cache charge = %d", c.bytes)
	}
	c.remove(old)
	if err := sr.Close(); err != nil || c.bytes != 0 {
		t.Fatalf("close: %v, cache charge = %d", err, c.bytes)
	}
}

func TestTraceCachePressureClearsWhenReaderRetires(t *testing.T) {
	c := &traceGranuleCache{}
	old := &SegmentReader{}
	for i := range len(c.candidates) {
		c.pages = append(c.pages, tracePage{
			tracePageKey: tracePageKey{old, i}, bytes: 1, data: &tracePageData{},
		})
		c.bytes++
	}
	id := model.TraceID{6}
	want := []model.Span{spanWithExtras(1, id, false, true)}
	dir, _, err := WriteSegmentData(t.TempDir(), 2, want, nil, nil, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	sr.traceCache = c
	read := func() {
		t.Helper()
		if got, err := sr.FindSpansByTraceID(id); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("lookup under pressure: got %d spans, err=%v", len(got), err)
		}
	}
	for range tracePageHits + 1 {
		read()
	}
	if c.lookup(sr, 0) != nil {
		t.Fatal("an incoming page displaced a resident on a short burst")
	}
	c.remove(old)
	read()
	if c.lookup(sr, 0) == nil {
		t.Fatal("candidate did not enter cache when the old reader retired")
	}
}

func TestTraceCacheOversizedPageUsesSelectiveReads(t *testing.T) {
	attrs := make([]model.Attribute, 48)
	for i := range attrs {
		attrs[i] = model.IntAttr("item", int64(i))
	}
	spans := make([]model.Span, SpanGranuleRows)
	for i := range spans {
		binary.BigEndian.PutUint64(spans[i].TraceID[8:], uint64(i+1))
		spans[i].Attributes = attrs
	}
	dir, _, err := WriteSegmentData(t.TempDir(), 1, spans, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	sr.traceCache = &traceGranuleCache{}
	for i := range tracePageHits + 1 {
		got, err := sr.FindSpansByTraceID(spans[i].TraceID)
		if err != nil || !reflect.DeepEqual(got, spans[i:i+1]) {
			t.Fatalf("lookup %d: expected one matching span, got %d, err=%v", i, len(got), err)
		}
	}
	if sr.traceCache.bytes != 0 || sr.traceCache.lookup(sr, 0) != nil {
		t.Fatal("retained oversized granule")
	}
}

func TestAttrColumnRejectsExcessChunkCounts(t *testing.T) {
	raw, err := encodeAttrColumn(nil, [][]model.Attribute{{
		model.BoolAttr("a", true), model.BoolAttr("a", false),
	}})
	if err != nil {
		t.Fatal(err)
	}
	// Declare one attribute but leave the two-entry chunk in place. A
	// selective lookup can still read its first value, so a speculative
	// full decode must fail without changing that lookup's result.
	binary.LittleEndian.PutUint32(raw[4:], 1)
	binary.LittleEndian.PutUint32(raw[8:], 1)
	if _, err := decodeAttrColumn(raw, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("excess chunk accepted: %v", err)
	}
	got, err := decodeAttrColumnSelected(raw, 1, []uint32{0})
	if err != nil || !reflect.DeepEqual(got, [][]model.Attribute{{model.BoolAttr("a", true)}}) {
		t.Fatalf("selective read: %v, %v", got, err)
	}

	raw, err = encodeAttrColumn(nil, [][]model.Attribute{{model.BoolAttr("a", true)}})
	if err != nil {
		t.Fatal(err)
	}
	// The key dictionary follows the row counts, the attribute and chunk
	// counts, and a length prefix. Its row count must fit the type stream.
	binary.LittleEndian.PutUint32(raw[20:], 1<<20)
	if _, err := decodeAttrColumn(raw, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("oversized nested dictionary accepted: %v", err)
	}
}
