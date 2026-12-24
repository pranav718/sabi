package replay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
)

type Result struct {
	Ingest
	ElapsedNS      int64         `json:"elapsed_ns"`
	Verified       int           `json:"verified_spans"`
	SpansPerSecond float64       `json:"spans_per_second,omitempty"`
	SegmentBytes   int64         `json:"indexed_segment_bytes"`
	DiskBytes      int64         `json:"total_file_bytes"`
	Compression    float64       `json:"otlp_bytes_per_segment_byte,omitempty"`
	Queries        []QuerySample `json:"queries"`
	Valid          bool          `json:"valid"`
	Failure        string        `json:"failure,omitempty"`
}

type QuerySample struct {
	Query       string `json:"query"`
	NS          int64  `json:"latency_ns"`
	Allocations uint64 `json:"allocations"`
	Bytes       uint64 `json:"allocated_bytes"`
	Matched     int    `json:"matched"`
	Expected    int    `json:"expected"`
}

func Run(ctx context.Context, w Workload, protocol, sync string) Result {
	r := Result{Ingest: Ingest{Protocol: protocol, Sync: sync}}
	start := time.Now()
	err := r.run(ctx, w)
	r.ElapsedNS = time.Since(start).Nanoseconds()
	if err != nil {
		r.Failure = err.Error()
		return r
	}
	if r.DurationNS <= 0 {
		r.Failure = fmt.Sprintf("non-positive ingest duration: %d ns", r.DurationNS)
		return r
	}
	r.Valid = true
	r.SpansPerSecond = float64(r.Accepted) / time.Duration(r.DurationNS).Seconds()
	r.Compression = float64(r.ProtobufBytes) / float64(r.SegmentBytes)
	return r
}

func (r *Result) run(ctx context.Context, w Workload) (err error) {
	if w.Rows <= 0 || w.Rows%spansPerTrace != 0 {
		return fmt.Errorf("expected a positive multiple of %d spans", spansPerTrace)
	}
	dir, err := os.MkdirTemp("", "sabi-replay-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	if err := r.receive(ctx, dir, w); err != nil {
		return err
	}
	if r.Accepted != w.Rows {
		return fmt.Errorf("accepted %d/%d spans", r.Accepted, w.Rows)
	}
	return r.reopen(ctx, dir, w)
}

func (r *Result) reopen(ctx context.Context, dir string, w Workload) (err error) {
	e, err := storage.Open(dir, storage.Options{DisableBackgroundCompaction: true})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, e.Close()) }()
	if r.DiskBytes, err = diskBytes(dir); err != nil {
		return err
	}
	r.SegmentBytes = e.Stats().LocalBytes
	if r.SegmentBytes <= 0 {
		return errors.New("no persisted segments")
	}
	persisted, err := persistedSpanRows(dir)
	if err != nil {
		return err
	}
	if persisted != uint64(w.Rows) {
		return fmt.Errorf("persisted %d/%d spans in segments", persisted, w.Rows)
	}
	if err := r.measure(ctx, w, query.NewExecutor(e)); err != nil {
		return err
	}
	r.Verified, err = w.audit(ctx, e)
	return err
}

func diskBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func persistedSpanRows(dir string) (uint64, error) {
	segmentsDir := filepath.Join(dir, "segments")
	entries, err := os.ReadDir(segmentsDir)
	if err != nil {
		return 0, err
	}
	var rows uint64
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		sr, err := storage.OpenSegment(filepath.Join(segmentsDir, entry.Name()))
		if err != nil {
			return 0, err
		}
		rows += uint64(sr.Meta().SpanCount)
		if err := sr.Close(); err != nil {
			return 0, err
		}
	}
	return rows, nil
}

func (w Workload) audit(ctx context.Context, e *storage.Engine) (int, error) {
	seen := make([]bool, w.Rows)
	n := 0
	var invalid error
	err := e.ScanSpans(func(s model.Span) bool {
		if invalid = ctx.Err(); invalid != nil {
			return false
		}
		if invalid = w.checkSpan(s); invalid != nil {
			return false
		}
		i := binary.BigEndian.Uint64(s.SpanID[:]) - 1
		if seen[i] {
			invalid = fmt.Errorf("duplicate span %s", s.SpanID)
			return false
		}
		seen[i] = true
		n++
		return true
	})
	if err != nil || invalid != nil {
		return n, errors.Join(err, invalid)
	}
	if n != w.Rows {
		return n, fmt.Errorf("read back %d/%d spans", n, w.Rows)
	}
	return n, nil
}

func (r *Result) measure(ctx context.Context, w Workload, exec *query.Executor) error {
	target := traceID(w.Rows / spansPerTrace / 2)
	lookup := "trace_id=" + target.String()
	counts := w.counts()
	counts[lookup] = spansPerTrace
	for _, q := range []string{"| count()", "status=error | count()", lookup} {
		for range 3 {
			if err := ctx.Err(); err != nil {
				return err
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			res, err := exec.Execute(q, query.ExecOptions{})
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err != nil {
				return fmt.Errorf("%s: %w", q, err)
			}
			want := counts[q]
			r.Queries = append(r.Queries, QuerySample{
				Query: q, NS: elapsed.Nanoseconds(), Allocations: after.Mallocs - before.Mallocs,
				Bytes: after.TotalAlloc - before.TotalAlloc, Matched: res.Matched, Expected: want,
			})
			if res.Matched != want || res.Truncated || res.Approximate || res.Summarized {
				return fmt.Errorf("%s: expected %d exact matches, got %d", q, want, res.Matched)
			}
			if q != lookup {
				if len(res.Groups) != 1 || res.Groups[0].Value != float64(want) {
					return fmt.Errorf("%s: expected count %d, got %v", q, want, res.Groups)
				}
				continue
			}
			ids := make(map[model.SpanID]bool)
			for _, s := range res.Spans {
				if s.TraceID != target || ids[s.SpanID] {
					return fmt.Errorf("%s: unexpected span %s", q, s.SpanID)
				}
				if err := w.checkSpan(s); err != nil {
					return err
				}
				ids[s.SpanID] = true
			}
			if len(ids) != want {
				return fmt.Errorf("%s: only %d unique spans", q, len(ids))
			}
		}
	}
	return nil
}
