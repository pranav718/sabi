package run

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/pranav718/sabi/internal/model"
)

const maxOperations = 1024

type Summary struct {
	Version    int         `json:"version"`
	Workload   string      `json:"workload"`
	Revision   string      `json:"revision,omitempty"`
	ExitCode   int         `json:"exit_code"`
	Incomplete bool        `json:"incomplete"`
	Spans      int64       `json:"spans"`
	Roots      int64       `json:"roots"`
	Logs       int64       `json:"logs"`
	Metrics    int64       `json:"metrics"`
	Operations []Operation `json:"operations"`
}

type Operation struct {
	ID      string `json:"id"`
	Calls   int64  `json:"calls"`
	Errors  int64  `json:"errors"`
	TotalNS int64  `json:"total_ns"`
}

type Recorder struct {
	mu    sync.Mutex
	stats Summary
	ops   map[string]*Operation
}

func operationID(service, name string) string {
	sum := sha256.Sum256([]byte(strconv.Itoa(len(service)) + ":" + service + name))
	return hex.EncodeToString(sum[:16])
}

func (r *Recorder) add(total *int64, n int64) {
	if n > math.MaxInt64-*total {
		r.stats.Incomplete = true
		*total = math.MaxInt64
		return
	}
	*total += n
}

func (r *Recorder) WriteSpans(_ context.Context, spans []model.Span) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ops == nil {
		r.ops = make(map[string]*Operation)
	}
	r.add(&r.stats.Spans, int64(len(spans)))
	for i := range spans {
		s := &spans[i]
		if s.ParentSpanID.IsZero() {
			r.add(&r.stats.Roots, 1)
		}
		if s.TraceID.IsZero() || s.SpanID.IsZero() || s.SpanID == s.ParentSpanID ||
			s.StartTime <= 0 || s.EndTime < s.StartTime || s.EndTime == math.MaxInt64 ||
			s.ServiceName == "" || s.Name == "" || len(s.ServiceName) >= model.MaxStringLen || len(s.Name) >= model.MaxStringLen {
			r.stats.Incomplete = true
			continue
		}
		id := operationID(s.ServiceName, s.Name)
		op := r.ops[id]
		if op == nil {
			if len(r.ops) == maxOperations {
				r.stats.Incomplete = true
				continue
			}
			op = &Operation{ID: id}
			r.ops[id] = op
		}
		r.add(&op.Calls, 1)
		if s.Status == model.StatusError {
			r.add(&op.Errors, 1)
		}
		r.add(&op.TotalNS, s.DurationNanos())
	}
	return nil
}

func (r *Recorder) WriteLogs(_ context.Context, logs []model.LogRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(&r.stats.Logs, int64(len(logs)))
	return nil
}

func (r *Recorder) WriteMetrics(_ context.Context, metrics []model.MetricPoint) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(&r.stats.Metrics, int64(len(metrics)))
	return nil
}

func (r *Recorder) Summary() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.stats
	out.Version = 1
	out.Incomplete = out.Incomplete || out.Roots == 0
	out.Operations = make([]Operation, 0, len(r.ops))
	for _, op := range r.ops {
		out.Operations = append(out.Operations, *op)
	}
	slices.SortFunc(out.Operations, func(a, b Operation) int { return strings.Compare(a.ID, b.ID) })
	return out
}
