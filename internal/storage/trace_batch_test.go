package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestTraceCandidatesAcrossTiers(t *testing.T) {
	spans, large := placedTraceSpans(2*SpanGranuleRows, 2)
	e, cr, store := projectionFixture(t, spans)
	dir, _, err := WriteSegmentData(t.TempDir(), 2, spans[:2], nil, nil, 3, 4)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	e.segments = []*SegmentReader{sr}
	e.flushing = NewMemtable()
	e.flushing.InsertSpans(5, spans[:1])
	e.active.InsertSpans(6, []model.Span{{TraceID: large[0].TraceID, SpanID: model.SpanID{42}, Status: model.StatusError}})
	ctx := t.Context()
	ids := []model.TraceID{large[0].TraceID, spans[1].TraceID, spans[0].TraceID}
	var want [][]model.Span
	for _, id := range ids {
		trace, err := e.FindTraceContext(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, trace)
	}
	// The first trace has 16 cold spans and one failed child in memory.
	// The two smaller traces span two and three tiers respectively.
	for _, tc := range []struct {
		perTrace, total int
		want            [][]model.Span
		limited         bool
		ranges          int64
	}{
		{17, 22, want, false, 4},
		{16, 21, want[1:], true, 3},
		{16, 20, want[1:2], true, 3},
		{17, 19, want[:2], true, 4},
		{17, 18, want[:1], true, 4},
		{16, 16, nil, true, 2},
	} {
		before := store.rngCalls.Load()
		beforeBytes := store.rngBytes.Load()
		got, limited, err := e.FindTraceCandidatesContext(ctx, ids, tc.perTrace, tc.total)
		if err != nil || limited != tc.limited || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("limits %d/%d: got %d traces, limited=%v, err=%v", tc.perTrace, tc.total, len(got), limited, err)
		}
		// One ID range and at most one value range per granule, even when
		// all candidates share a granule. Oversize-only reads fetch no values.
		if tc.ranges == 4 {
			// Both granules contribute values. Their trace IDs must be read exactly once.
			wantBytes := cr.meta.Blocks[colSpanIndex].Offset - uint64(len(segmentHeaderMagic))
			if n := store.rngBytes.Load() - beforeBytes; n != int64(wantBytes) {
				t.Fatalf("read %d bytes, want %d", n, wantBytes)
			}
		}
		if n := store.rngCalls.Load() - before; n != tc.ranges {
			t.Fatalf("limits %d/%d: got %d cold ranges, want %d", tc.perTrace, tc.total, n, tc.ranges)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := e.FindTraceCandidatesContext(canceled, ids, 17, 22); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
