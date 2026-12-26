package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestMemtableTraceLookup(t *testing.T) {
	id := model.TraceID{1}
	e := &Engine{active: NewMemtable(), flushing: NewMemtable()}
	var want []model.Span
	for _, mem := range []*Memtable{e.flushing, e.active} {
		for _, n := range []int{1, 1022, 1, 8192} {
			batch := make([]model.Span, n)
			for i := range batch {
				s := &batch[i]
				binary.BigEndian.PutUint64(s.TraceID[8:], uint64(i+1))
				s.StartTime = int64(i)
				if i%257 == 0 {
					s.TraceID = id
					want = append(want, *s)
				}
			}
			mem.InsertSpans(1, batch)
			got, err := e.FindTraceLimitContext(t.Context(), id, len(want))
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("after appending %d spans: got %v, want %v, err=%v", n, got, want, err)
			}
		}
	}
	if got, err := e.FindTraceLimitContext(t.Context(), id, len(want)-1); got != nil || !errors.Is(err, ErrTraceLimit) {
		t.Fatalf("over limit: got %d spans and %v", len(got), err)
	}
	if got, err := e.FindTrace(model.TraceID{}); got != nil || err != nil {
		t.Fatalf("miss: got %v, %v", got, err)
	}
	e.active.InsertSpans(2, []model.Span{{}, {}})
	if got, err := e.FindTrace(model.TraceID{}); len(got) != 2 || err != nil {
		t.Fatalf("zero trace ID: got %v, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := e.active.appendTrace(ctx, nil, id, 0); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: got %v, %v", got, err)
	}
}

// Cancel on the first check after indexing begins, without a timing race.
type cancelDuringIndex struct {
	context.Context
	cancel context.CancelFunc
	mem    *Memtable
}

func (ctx cancelDuringIndex) Err() error {
	if idx := ctx.mem.traces; idx != nil && len(idx.prev) > 0 {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestMemtableTraceIndexResumesAfterCancellation(t *testing.T) {
	mem := NewMemtable()
	id := model.TraceID{5}
	spans := make([]model.Span, 8192)
	var want []model.Span
	for i := 0; i < len(spans); i += 53 {
		spans[i] = model.Span{TraceID: id, StartTime: int64(i)}
		want = append(want, spans[i])
	}
	mem.InsertSpans(1, spans)
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if got, err := mem.appendTrace(canceled, nil, id, 0); got != nil || !errors.Is(err, context.Canceled) || mem.traces != nil {
		t.Fatalf("canceled before lookup: got %d spans, allocated index=%v, err=%v", len(got), mem.traces != nil, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err := mem.appendTrace(cancelDuringIndex{ctx, cancel, mem}, nil, id, 0)
	if got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled during lookup: got %d spans, err=%v", len(got), err)
	}
	if n := len(mem.traces.prev); n == 0 || n == len(spans) {
		t.Fatalf("expected a partially built index, got %d links", n)
	}
	last := model.Span{TraceID: id, StartTime: int64(len(spans))}
	mem.InsertSpans(2, []model.Span{last})
	want = append(want, last)
	got, err = mem.appendTrace(t.Context(), nil, id, len(want))
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("resumed lookup: got %d spans, want %d in insertion order, err=%v", len(got), len(want), err)
	}
}

func TestMemtableConcurrentTraceSnapshots(t *testing.T) {
	e := &Engine{active: NewMemtable()}
	e.active.InsertSpans(1, make([]model.Span, 2048))
	id := model.TraceID{42}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 64 {
				got, err := e.FindTrace(id)
				if err != nil || len(got)%2 != 0 {
					t.Errorf("incomplete batch: %d spans, %v", len(got), err)
					return
				}
				for j := range got {
					if got[j].StartTime != int64(j) || got[j].TraceID != id {
						t.Errorf("wrong span %d: %+v", j, got[j])
						return
					}
				}
			}
		})
	}
	for i := range 128 {
		e.active.InsertSpans(uint64(i+2), []model.Span{
			{TraceID: id, StartTime: int64(2 * i)}, {TraceID: id, StartTime: int64(2*i + 1)},
		})
	}
	wg.Wait()
	if got, err := e.FindTrace(id); err != nil || len(got) != 256 {
		t.Fatalf("final snapshot: %d spans, %v", len(got), err)
	}
}
