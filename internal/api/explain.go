package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
)

const maxExplainSpans = 4096

func (s *Server) explainTrace(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTraceID(w, r)
	if !ok {
		return
	}
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		fail(w, 400, "invalid query parameters")
		return
	}
	var against model.TraceID
	if ids, found := params["against"]; found {
		against, err = model.ParseTraceID(ids[0])
		if len(ids) != 1 || err != nil || against.IsZero() || against == id {
			fail(w, 400, "against must identify a different trace")
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	load := func(id model.TraceID) *trace.TraceTree {
		spans, err := s.engine.FindTraceLimitContext(ctx, id, maxExplainSpans)
		switch {
		case errors.Is(err, storage.ErrTraceLimit):
			fail(w, 422, "too many spans to explain")
		case ctx.Err() != nil:
			fail(w, 504, "trace lookup timed out")
		case err != nil:
			s.failStorage(w, err, "trace lookup failed")
		case len(spans) == 0:
			fail(w, 404, "trace not found")
		default:
			return trace.BuildTree(spans)
		}
		return nil
	}
	target := load(id)
	if target == nil {
		return
	}
	var reference *trace.TraceTree
	var baseline *trace.Baseline
	var warnings []string
	if !against.IsZero() {
		reference = load(against)
		if reference == nil {
			return
		}
	} else {
		baseline, reference, warnings = s.automaticBaseline(ctx, target)
	}
	report, err := trace.Explain(target, reference)
	if errors.Is(err, trace.ErrExplanationLimit) && baseline != nil && reference != nil {
		warnings = append(warnings, "automatic reference too large to compare")
		report, err = trace.Explain(target, nil)
	}
	if err != nil {
		fail(w, 422, err.Error())
		return
	}
	report.Baseline = baseline
	report.Warnings = append(report.Warnings, warnings...)
	if wantsTraceLogs(r) {
		s.explainLogs(ctx, id, report)
	}
	respond(w, 200, report)
}

func (s *Server) explainLogs(ctx context.Context, id model.TraceID, report *trace.Explanation) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	logs, matched, err := s.engine.QueryLogsLimitContext(ctx, storage.LogQuery{TraceID: id, Limit: 100})
	if err != nil {
		report.Warnings = append(report.Warnings, "related logs unavailable")
		return
	}
	if matched > len(logs) {
		report.Warnings = append(report.Warnings, "showing only 100 related log references")
	}
	for _, l := range logs {
		ref := trace.LogRef{TimeNS: l.Timestamp}
		if ref.TimeNS == 0 {
			ref.TimeNS = l.ObservedTime
		}
		if !l.SpanID.IsZero() {
			ref.SpanID = l.SpanID.String()
		}
		report.LogRefs = append(report.LogRefs, ref)
	}
}

func (s *Server) automaticBaseline(ctx context.Context, target *trace.TraceTree) (*trace.Baseline, *trace.TraceTree, []string) {
	if len(target.Roots) != 1 || !target.Roots[0].Span.ParentSpanID.IsZero() {
		return nil, nil, []string{"cannot compare without a single root span"}
	}
	root := target.Roots[0].Span
	if root.ServiceName == "" || root.Name == "" || root.StartTime <= 0 {
		return nil, nil, []string{"cannot compare without a root service, operation and start time"}
	}
	if sum, ok, err := s.engine.ArchiveSummaryDataContext(ctx); err != nil {
		return nil, nil, []string{"baseline lookup failed: " + err.Error()}
	} else if ok && sum.DroppedTraces > 0 {
		return nil, nil, []string{"baseline comparison skipped on summarized archive: routine requests omitted"}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	since := max(0, root.StartTime-int64(15*time.Minute))
	candidates, limited, err := s.baselineCandidates(ctx, root, since)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, nil, []string{"baseline lookup timed out"}
	}
	if err != nil {
		return nil, nil, []string{"baseline lookup failed"}
	}
	b, ref := trace.SelectBaseline(target, candidates, since)
	var warnings []string
	if limited {
		warnings = append(warnings, "baseline search reached its read limit")
	}
	if ref == nil {
		warnings = append(warnings, "need at least three earlier healthy requests for comparison")
	}
	return &b, ref, warnings
}

func (s *Server) baselineCandidates(ctx context.Context, root model.Span, since int64) ([][]model.Span, bool, error) {
	ids, limited, err := s.engine.RecentTraceIDsContext(ctx, root, since, 20)
	if err != nil {
		return nil, false, err
	}
	remaining := 2 * maxExplainSpans
	var candidates [][]model.Span
	for _, id := range ids {
		if remaining == 0 {
			limited = true
			break
		}
		limit := min(remaining, maxExplainSpans)
		spans, err := s.engine.FindTraceLimitContext(ctx, id, limit)
		switch {
		case errors.Is(err, storage.ErrTraceLimit):
			limited = true
			remaining -= limit
			continue
		case err != nil:
			return nil, false, err
		default:
			remaining -= len(spans)
		}
		candidates = append(candidates, spans)
	}
	return candidates, limited, nil
}
