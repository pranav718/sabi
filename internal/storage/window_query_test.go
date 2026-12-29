package storage

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

func TestLocalWindowPageParity(t *testing.T) {
	const k = SpanGranuleRows
	spans := make([]model.Span, 2*k+61)
	for i := range spans {
		s := spanWithExtras(i, model.TraceID{1, byte(i >> 8), byte(i)}, i%13 == 0, i%7 == 0)
		if i%5 != 0 || i/k == 1 {
			s.ServiceName = "gateway"
		}
		if i%31 == 0 {
			s.EndTime += 550
		}
		spans[i] = s
	}
	dir, _, err := WriteSegmentData(t.TempDir(), 1, spans, nil, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSegment(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	all, err := sr.ReadSpans()
	if err != nil {
		t.Fatal(err)
	}
	expr := index.Eq("service", "checkout")
	for _, e := range []*index.Expr{&expr, nil} {
		for _, w := range [][2]int64{
			{0, 0}, {0, spans[1].StartTime}, {spans[k-1].EndTime, 0},
			{spans[k+101].StartTime, spans[k+250].StartTime},
			{spans[k-11].StartTime, spans[2*k+39].StartTime}, {spans[2*k+49].StartTime, 0},
		} {
			var want []model.Span
			for _, s := range all {
				if (e == nil || s.ServiceName == "checkout") && s.EndTime >= w[0] && (w[1] == 0 || s.StartTime <= w[1]) {
					want = append(want, s)
				}
			}
			for _, limit := range []int{0, 1, 23, 200, 10000, -1} {
				got, n, err := sr.QuerySpansLimit(w[0], w[1], e, limit)
				l := len(want)
				if limit >= 0 {
					l = min(l, limit)
				}
				if err != nil || n != len(want) || len(got) != l || l > 0 && !reflect.DeepEqual(got, want[:l]) {
					t.Fatalf("expr=%v window=%v limit=%d got=%d/%d want=%d/%d err=%v", e, w, limit, len(got), n, l, len(want), err)
				}
			}
		}
	}
	// A malformed posting can put an out-of-range ID before a valid one.
	if _, _, err := sr.timeWindow([]uint32{uint32(len(spans)), 1}, 0, spans[7].StartTime, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("invalid non-final row: %v", err)
	}
	got, count, err := sr.timeWindow([]uint32{3, 1, 1}, 0, spans[7].StartTime, 3)
	if err != nil || count != 3 || !reflect.DeepEqual(got, []model.Span{all[3], all[1], all[1]}) {
		t.Fatalf("irregular row order: count=%d err=%v", count, err)
	}
	// Use a writable copy to simulate corruption of a mapped block
	// after the initial read, without changing the footer metadata.
	mapped := sr.data
	sr.data = slices.Clone(mapped)
	defer func() { sr.data = mapped }()
	for _, col := range []string{
		colSpanTraceID, colSpanSpanID, colSpanParentID, colSpanStartTS, colSpanDuration, colSpanService,
		colSpanName, colSpanStatusMsg, colSpanKindStatus, colSpanAttrs, colSpanEvents, colSpanLinks,
	} {
		name := sr.spanColBlockName(col, 2)
		br, ok := sr.meta.Blocks[name]
		if !ok {
			t.Fatal("missing", name)
		}
		sr.data[br.Offset] ^= 1
		_, _, err := sr.QuerySpansLimit(0, spans[7].StartTime, &expr, 1)
		sr.data[br.Offset] ^= 1
		if !errors.Is(err, ErrCorruptSegment) {
			t.Fatal("missed checksum", col, err)
		}
	}

	// Valid checksums alone cannot detect swapped columns or a stale size.
	ids, status := sr.spanColBlockName(colSpanSpanID, 2), sr.spanColBlockName(colSpanKindStatus, 2)
	blocks := sr.meta.Blocks
	blocks[ids], blocks[status] = blocks[status], blocks[ids]
	if _, _, err := sr.QuerySpansLimit(0, spans[7].StartTime, nil, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("swapped span ID and status blocks: %v", err)
	}
	blocks[ids], blocks[status] = blocks[status], blocks[ids]
	name := sr.spanColBlockName(colSpanAttrs, 2)
	bad := blocks[name]
	bad.UncompressedLen++
	blocks[name] = bad
	if _, _, err := sr.QuerySpansLimit(0, spans[7].StartTime, nil, 1); !errors.Is(err, ErrCorruptSegment) {
		t.Fatalf("wrong decoded length: %v", err)
	}
}
