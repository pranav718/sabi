package api

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wal"
)

func BenchmarkExplainAcrossTiers(b *testing.B) {
	benchmarkExplain(b, true)
}

func BenchmarkExplainLocal(b *testing.B) {
	benchmarkExplain(b, false)
}

func benchmarkExplain(b *testing.B, tier bool) {
	store, err := objstore.NewLocalStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	e, err := storage.Open(b.TempDir(), storage.Options{
		ObjStore: store, ColdTierAfter: time.Hour, FlushInterval: time.Hour,
		SyncMode: wal.SyncOff, DisableBackgroundCompaction: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	s := New(e, 4)
	defer s.Close()
	// Each request has one span in every segment. An error in the last
	// local segment disqualifies one otherwise healthy root.
	for g := range 8 {
		spans := make([]model.Span, 1024)
		for i := range spans {
			id := i + 1
			start := int64(id) * int64(time.Second)
			span := model.Span{
				TraceID: model.TraceID{byte(id), byte(id >> 8)}, SpanID: model.SpanID{byte(g + 1)},
				StartTime: start, EndTime: start + int64(100*time.Millisecond),
				ServiceName: "web", Name: "checkout",
				Attributes: []model.Attribute{model.IntAttr("request", int64(id))},
			}
			if g != 0 {
				span.ParentSpanID = model.SpanID{1}
				span.StartTime += int64(g) * int64(time.Millisecond)
				span.EndTime = span.StartTime + 500000
				span.ServiceName = "db"
				span.Name = "SELECT"
				if g == 7 && id == 20 {
					span.Status = model.StatusError
				}
			}
			spans[i] = span
		}
		if err := e.WriteSpans(b.Context(), spans); err != nil {
			b.Fatal(err)
		}
		if err := e.Flush(); err != nil {
			b.Fatal(err)
		}
		if tier && g == 3 {
			if n, err := e.TierColdSegments(b.Context(), time.Now()); err != nil || n != 4 {
				b.Fatalf("tiered %d: %v", n, err)
			}
		}
	}
	path := "/api/traces/" + model.TraceID{21}.String() + "/explain"
	read := func() {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		var report trace.Explanation
		if err := json.Unmarshal(w.Body.Bytes(), &report); err != nil || w.Code != 200 || report.Baseline == nil ||
			report.Baseline.Samples != 19 || report.Baseline.Excluded != 1 ||
			report.ReferenceID != (model.TraceID{19}).String() || len(report.Warnings) != 0 {
			b.Fatalf("unexpected explanation %d: %s (%v)", w.Code, w.Body, err)
		}
	}
	read()
	for b.Loop() {
		read()
	}
}
