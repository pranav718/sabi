package trace

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

func benchmarkTrace(size, fanout int, tid byte) []model.Span {
	services := [...]string{"checkout", "inventory", "postgres", "postgres"}
	names := [...]string{"createOrder", "reserve", "SELECT stock", "SELECT stock"}
	spans := make([]model.Span, size)
	spans[0] = makeTestSpan(model.TraceID{tid}, 1, 0, "gateway", "POST /orders", 0, 100+int64(tid)*10, model.StatusOk)
	for i := 1; i < size; i++ {
		parent := &spans[(i-1)/fanout]
		op := (i - 1) % len(names)
		start := parent.StartTime + int64(i%17)*int64(time.Microsecond)
		spans[i] = model.Span{
			TraceID: parent.TraceID, ParentSpanID: parent.SpanID,
			ServiceName: services[op], Name: names[op],
			StartTime: start, EndTime: start + parent.DurationNanos()/2,
			Status: model.StatusOk,
		}
		binary.BigEndian.PutUint64(spans[i].SpanID[:], uint64(i+1))
		if tid == 2 && i%37 == 0 {
			spans[i].Status = model.StatusError
		}
	}
	rand.New(rand.NewPCG(42, uint64(tid))).Shuffle(size, func(i, j int) {
		spans[i], spans[j] = spans[j], spans[i]
	})
	return spans
}

func BenchmarkTrace(b *testing.B) {
	for _, tc := range []struct {
		name         string
		size, fanout int
	}{
		{"Small", 9, 4},
		{"Large", 1025, 4},
		{"Repeated", 1025, 1024},
	} {
		b.Run(tc.name, func(b *testing.B) {
			base := benchmarkTrace(tc.size, tc.fanout, 1)
			target := benchmarkTrace(tc.size, tc.fanout, 2)
			baseTree, targetTree := BuildTree(base), BuildTree(target)
			diff := DiffTrees(baseTree, targetTree)
			b.Run("BuildTree", func(b *testing.B) {
				for b.Loop() {
					BuildTree(base)
				}
			})
			b.Run("DiffTrees", func(b *testing.B) {
				for b.Loop() {
					DiffTrees(baseTree, targetTree)
				}
			})
			b.Run("DiffSpans", func(b *testing.B) {
				for b.Loop() {
					DiffSpans(base, target)
				}
			})
			b.Run("FormatDiff", func(b *testing.B) {
				for b.Loop() {
					FormatDiff(diff)
				}
			})
		})
	}
}
