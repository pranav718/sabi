package replay

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func TestReadbackDetectsWrongAnswer(t *testing.T) {
	w := Workload{Rows: 4, StartNS: 1700000000000000000}
	for _, test := range []struct {
		name string
		last model.Span
		want string
	}{
		{"duplicate", w.span(2), "duplicate"},
		{"wrong name", model.Span{SpanID: spanID(3)}, "wrong data"},
		{"unknown", w.span(4), "unexpected span"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e, err := storage.Open(t.TempDir(), storage.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if err := e.WriteSpans(t.Context(), []model.Span{w.span(0), w.span(1), w.span(2)}); err != nil {
				t.Fatal(err)
			}
			var r Result
			if err := r.measure(t.Context(), w, query.NewExecutor(e)); err == nil {
				t.Fatal("accepted wrong count")
			}
			if err := e.WriteSpans(t.Context(), []model.Span{test.last}); err != nil {
				t.Fatal(err)
			}
			if _, err := w.audit(t.Context(), e); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestNoRateOnFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := Run(ctx, Workload{Rows: 4}, "grpc", "always")
	if r.Valid || r.Failure == "" || r.SpansPerSecond != 0 || r.Compression != 0 {
		t.Fatalf("invalid report: %+v", r)
	}
}

func TestRunRejectsInvalidRows(t *testing.T) {
	r := Run(t.Context(), Workload{Rows: 3}, "http", "always")
	if r.Valid || r.Failure == "" || r.SpansPerSecond != 0 || r.Compression != 0 {
		t.Fatalf("invalid report: %+v", r)
	}
}

func TestMeasureDetectsCorruptedTraceSpan(t *testing.T) {
	w := Workload{Rows: 4, StartNS: 1700000000000000000}
	e, err := storage.Open(t.TempDir(), storage.Options{DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	spans := make([]model.Span, w.Rows)
	for i := range spans {
		spans[i] = w.span(i)
	}
	spans[1].Name = "altered operation"
	if err := e.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	var r Result
	err = r.measure(t.Context(), w, query.NewExecutor(e))
	if err == nil || !strings.Contains(err.Error(), "wrong data") {
		t.Fatalf("expected corrupted span error, got %v", err)
	}
}

func TestAuditDetectsMissingSpans(t *testing.T) {
	w := Workload{Rows: 4, StartNS: 1700000000000000000}
	e, err := storage.Open(t.TempDir(), storage.Options{DisableBackgroundCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	spans := make([]model.Span, w.Rows-1)
	for i := range spans {
		spans[i] = w.span(i)
	}
	if err := e.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	if _, err := w.audit(t.Context(), e); err == nil || !strings.Contains(err.Error(), "read back 3/4") {
		t.Fatalf("expected missing span error, got %v", err)
	}
}

func TestRejectsRowsOnlyInWAL(t *testing.T) {
	w := Workload{Rows: 8, StartNS: 1700000000000000000}
	dir := t.TempDir()
	e, err := storage.Open(dir, storage.Options{
		SyncMode: wal.SyncBatch, DisableBackgroundCompaction: true, FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	spans := make([]model.Span, w.Rows)
	for i := range spans {
		spans[i] = w.span(i)
	}
	if err := e.WriteSpans(t.Context(), spans[:4]); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := e.WriteSpans(t.Context(), spans[4:]); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	var r Result
	err = r.reopen(t.Context(), dir, w)
	if err == nil || !strings.Contains(err.Error(), "persisted 4/8 spans") {
		t.Fatalf("expected persisted row mismatch, got %v", err)
	}
}

func TestReopenExcludesStaleFilesFromDiskBytes(t *testing.T) {
	w := Workload{Rows: 8, StartNS: 1700000000000000000}
	dir := t.TempDir()
	r := Result{Ingest: Ingest{Protocol: "http", Sync: "always"}}
	if err := r.receive(t.Context(), dir, w); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(dir, "MANIFEST.tmp")
	if err := os.WriteFile(stale, make([]byte, 1<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := r.reopen(t.Context(), dir, w); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale manifest was not cleaned up: %v", err)
	}
	live, err := diskBytes(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r.DiskBytes != live {
		t.Fatalf("disk bytes = %d, want %d (stale files must not count)", r.DiskBytes, live)
	}
	if r.Verified != w.Rows || r.SegmentBytes <= 0 {
		t.Fatalf("unexpected verification: %+v", r)
	}
}
