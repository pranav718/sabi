package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/topology"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wire"
)

func respond(w http.ResponseWriter, code int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		code = http.StatusInternalServerError
		data = []byte(`{"error":"cannot encode response"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

func fail(w http.ResponseWriter, code int, msg string) {
	respond(w, code, map[string]string{"error": msg})
}

func (s *Server) failStorage(w http.ResponseWriter, err error, fallback string) {
	if errors.Is(err, storage.ErrTraceSummarized) {
		fail(w, http.StatusGone, err.Error())
		return
	}
	if errors.Is(err, storage.ErrTraceUncertainInSummary) {
		fail(w, http.StatusNotFound, err.Error())
		return
	}
	if errors.Is(err, storage.ErrSummaryQueryUnsupported) {
		fail(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	if errors.Is(err, storage.ErrArchiveNotFound) ||
		errors.Is(err, storage.ErrArchiveExpired) ||
		errors.Is(err, storage.ErrArchiveStale) ||
		errors.Is(err, storage.ErrArchiveIncomplete) ||
		errors.Is(err, storage.ErrArchiveCorrupt) ||
		(s.engine != nil && s.engine.ArchiveCatalog() != nil && errors.Is(err, storage.ErrCorruptSegment)) {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	fail(w, http.StatusInternalServerError, fallback)
}

func window(w http.ResponseWriter, r *http.Request) (url.Values, int64, int64) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		fail(w, 400, "invalid query parameters")
		return nil, 0, 0
	}
	for key, values := range params {
		if len(values) > 1 {
			fail(w, 400, "duplicate query parameter: "+key)
			return nil, 0, 0
		}
	}
	var bounds [2]int64
	for i, key := range []string{"start", "end"} {
		if !params.Has(key) {
			continue
		}
		v, err := strconv.ParseInt(params.Get(key), 10, 64)
		if err != nil || v < 0 {
			fail(w, 400, key+" must be Unix nanoseconds")
			return nil, 0, 0
		}
		bounds[i] = v
	}
	if params.Has("end") && bounds[0] > bounds[1] {
		fail(w, 400, "start exceeds end")
		return nil, 0, 0
	}
	return params, bounds[0], bounds[1]
}

func parseLimit(w http.ResponseWriter, params url.Values, defaultLimit int) (int, bool) {
	if !params.Has("limit") {
		return defaultLimit, true
	}
	n, err := strconv.Atoi(params.Get("limit"))
	if err != nil || n < 1 || n > 10000 {
		fail(w, 400, "limit must be between 1 and 10000")
		return 0, false
	}
	return n, true
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	params, start, end := window(w, r)
	if params == nil {
		return
	}
	limit, ok := parseLimit(w, params, 100)
	if !ok {
		return
	}
	raw := params.Get("q")
	if len(raw) > 8192 {
		fail(w, 400, "query exceeds 8192 bytes")
		return
	}
	q, err := query.Parse(raw)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if q.Bucket > 0 && (!params.Has("start") || !params.Has("end") || start >= end) {
		fail(w, 400, "bucket queries require start < end (use --since in the CLI or choose a time window)")
		return
	}
	metric := strings.TrimSpace(params.Get("context_metric"))
	if params.Has("context_metric") && (!q.JoinLogs || metric == "" || !params.Has("start") || start >= end) {
		fail(w, 400, "context_metric requires a metric name, a log join and start < end (use --since in the CLI)")
		return
	}
	if q.Limit > 0 && !params.Has("limit") {
		limit = 10000
	}
	if q.Limit == 0 || q.Limit > limit {
		q.Limit = limit
	}
	result, err := query.NewExecutor(requestStore{r.Context(), s.engine}).ExecutePlan(query.Plan(q), query.ExecOptions{MinTime: start, MaxTime: end})
	if errors.Is(err, query.ErrGroupLimitExceeded) || errors.Is(err, query.ErrBucketLimit) || errors.Is(err, query.ErrSummaryQueryUnsupported) {
		fail(w, 422, err.Error())
		return
	}
	if err != nil {
		s.failStorage(w, err, "search failed")
		return
	}
	if r.Context().Err() != nil {
		return
	}
	if result.Join != nil {
		s.writeLogJoin(w, r, result, metric, start, end)
		return
	}
	if q.Bucket > 0 {
		out := wire.TimeSeries{
			Matched: result.Matched, StartNS: result.BucketStart, BucketNS: int64(q.Bucket), BucketCount: result.BucketCount,
			Aggregate: q.Agg.Func.String(), Field: q.Agg.Field, GroupBy: q.Agg.GroupBy, Truncated: result.Truncated,
			Summarized: result.Summarized, Approximate: result.Approximate, SummaryWindow: result.SummaryWindow,
			MaxRelError: result.ApproxRelError,
			Series:      make([]wire.Series, len(result.Series)),
		}
		for i, series := range result.Series {
			points := make([]wire.Point, len(series.Points))
			for j, p := range series.Points {
				points[j].Count = p.Count
				if p.Valid {
					points[j].Value = wire.Number(p.Value)
					if p.HasBounds {
						points[j].Low = wire.Number(p.ApproxLow)
						points[j].High = wire.Number(p.ApproxHigh)
					}
				}
			}
			out.Series[i] = wire.Series{Group: series.Group, Points: points}
		}
		respond(w, 200, out)
		return
	}
	if q.Agg != nil {
		type group struct {
			Group       string  `json:"group"`
			Count       int     `json:"count"`
			Value       any     `json:"value"`
			Low         any     `json:"low,omitempty"`
			High        any     `json:"high,omitempty"`
			MaxRelError float64 `json:"max_rel_error,omitempty"`
		}
		groups := make([]group, len(result.Groups))
		for i, g := range result.Groups {
			gr := group{Group: g.Group, Count: g.Count, Value: wire.Number(g.Value)}
			if g.HasBounds {
				gr.Low = wire.Number(g.ApproxLow)
				gr.High = wire.Number(g.ApproxHigh)
				gr.MaxRelError = g.ApproxRelError
			}
			groups[i] = gr
		}
		resp := map[string]any{"matched": result.Matched, "groups": groups}
		if result.Summarized {
			resp["summarized"] = true
		}
		if result.Approximate {
			resp["approximate"] = true
		}
		if result.SummaryWindow != nil {
			resp["summary_window"] = result.SummaryWindow
		}
		respond(w, 200, resp)
		return
	}
	spans := make([]wire.SpanData, len(result.Spans))
	for i, v := range result.Spans {
		spans[i] = wire.Span(v)
	}
	resp := map[string]any{"matched": result.Matched, "spans": spans}
	if result.Summarized {
		resp["summarized"] = true
	}
	if result.SummaryWindow != nil {
		resp["summary_window"] = result.SummaryWindow
	}
	respond(w, 200, resp)
}

func (s *Server) lookup(w http.ResponseWriter, r *http.Request, id model.TraceID) []model.Span {
	spans, err := s.engine.FindTraceContext(r.Context(), id)
	if err != nil {
		s.failStorage(w, err, "trace lookup failed")
		return nil
	}
	if len(spans) == 0 {
		fail(w, 404, "trace not found")
		return nil
	}
	return spans
}

func parseTraceID(w http.ResponseWriter, r *http.Request) (model.TraceID, bool) {
	id, err := model.ParseTraceID(r.PathValue("id"))
	if err != nil || id.IsZero() {
		fail(w, 400, "expected a nonzero 32-digit hexadecimal trace ID")
		return model.TraceID{}, false
	}
	return id, true
}

func wantsTraceLogs(r *http.Request) bool {
	q := r.URL.Query()
	for _, key := range []string{"logs", "include_logs"} {
		if v := q.Get(key); v != "" {
			if ok, err := strconv.ParseBool(v); err == nil && ok {
				return true
			}
		}
	}
	return false
}

func (s *Server) getTrace(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTraceID(w, r)
	if !ok {
		return
	}
	spans := s.lookup(w, r, id)
	if spans == nil {
		return
	}
	out := wire.Tree(trace.BuildTree(spans))
	if wantsTraceLogs(r) {
		logs, err := s.engine.FindTraceLogsContext(r.Context(), id)
		if err != nil {
			s.failStorage(w, err, "trace logs lookup failed")
			return
		}
		out["logs"] = wire.Logs(logs)
	}
	respond(w, 200, out)
}

func (s *Server) getTraceLogs(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTraceID(w, r)
	if !ok {
		return
	}
	logs, err := s.engine.FindTraceLogsContext(r.Context(), id)
	if err != nil {
		s.failStorage(w, err, "trace logs lookup failed")
		return
	}
	respond(w, 200, map[string]any{
		"trace_id": id.String(),
		"count":    len(logs),
		"logs":     wire.Logs(logs),
	})
}

func (s *Server) logs(w http.ResponseWriter, r *http.Request) {
	params, start, end := window(w, r)
	if params == nil {
		return
	}
	limit, ok := parseLimit(w, params, 100)
	if !ok {
		return
	}
	body := params.Get("q")
	if body == "" {
		body = params.Get("body")
	}
	if len(body) > 8192 {
		fail(w, 400, "query exceeds 8192 bytes")
		return
	}
	if sum, ok, err := s.engine.ArchiveSummaryDataContext(r.Context()); err != nil {
		s.failStorage(w, err, "log lookup failed")
		return
	} else if ok && sum.HasDroppedLogs && (start == 0 || start <= sum.WindowEnd) && (end == 0 || end >= sum.WindowStart) {
		fail(w, http.StatusUnprocessableEntity, storage.ErrSummaryQueryUnsupported.Error())
		return
	}
	q := storage.LogQuery{
		MinTime:  start,
		MaxTime:  end,
		Service:  params.Get("service"),
		Severity: params.Get("severity"),
		Body:     body,
		Limit:    limit,
	}
	if tidRaw := strings.TrimSpace(params.Get("trace_id")); tidRaw != "" {
		tid, err := model.ParseTraceID(tidRaw)
		if err != nil || tid.IsZero() {
			fail(w, 400, "trace_id must be a nonzero 32-digit hexadecimal trace ID")
			return
		}
		q.TraceID = tid
	}
	logs, matched, err := s.engine.QueryLogsLimitContext(r.Context(), q)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		s.failStorage(w, err, "log lookup failed")
		return
	}
	respond(w, 200, map[string]any{
		"matched": matched,
		"count":   len(logs),
		"logs":    wire.Logs(logs),
	})
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	params, start, end := window(w, r)
	if params == nil {
		return
	}
	limit, ok := parseLimit(w, params, 100)
	if !ok {
		return
	}
	metrics, matched, err := s.engine.QueryMetricsLimitContext(r.Context(), storage.MetricQuery{
		MinTime: start,
		MaxTime: end,
		Name:    params.Get("name"),
		Service: params.Get("service"),
		Limit:   limit,
	})
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		s.failStorage(w, err, "metric lookup failed")
		return
	}
	respond(w, 200, map[string]any{
		"matched": matched,
		"count":   len(metrics),
		"metrics": wire.Metrics(metrics),
	})
}

func (s *Server) diff(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	base, e1 := model.ParseTraceID(p.Get("base"))
	target, e2 := model.ParseTraceID(p.Get("target"))
	if e1 != nil || e2 != nil || base.IsZero() || target.IsZero() {
		fail(w, 400, "base and target must be nonzero 32-digit hexadecimal trace IDs")
		return
	}
	a := s.lookup(w, r, base)
	if a == nil {
		return
	}
	b := a
	if base != target {
		b = s.lookup(w, r, target)
		if b == nil {
			return
		}
	}
	diff := trace.DiffSpans(a, b)
	if diff.Overflow {
		fail(w, http.StatusUnprocessableEntity, "trace diff duration exceeds int64 nanoseconds")
		return
	}
	respond(w, 200, wire.Diff(diff))
}

func (s *Server) topology(w http.ResponseWriter, r *http.Request) {
	params, start, end := window(w, r)
	if params == nil {
		return
	}
	spans, err := s.engine.TopologySpansContext(r.Context(), start, end)
	if err != nil {
		s.failStorage(w, err, "topology lookup failed")
		return
	}
	respond(w, 200, topology.BuildWindow(spans, start, end))
}

func (s *Server) services(w http.ResponseWriter, r *http.Request) {
	params, start, end := window(w, r)
	if params == nil {
		return
	}
	services, err := s.engine.ServiceNamesContext(r.Context(), start, end)
	if err != nil {
		s.failStorage(w, err, "service lookup failed")
		return
	}
	resp := map[string]any{"services": services}
	sum, ok, err := s.engine.ArchiveSummaryDataContext(r.Context())
	if err != nil {
		s.failStorage(w, err, "service lookup failed")
		return
	}
	if ok && sum.DroppedTraces > 0 &&
		(start == 0 || start <= sum.WindowEnd) && (end == 0 || end >= sum.WindowStart) {
		resp["summarized"] = true
		resp["summary_window"] = [2]int64{sum.WindowStart, sum.WindowEnd}
	}
	respond(w, 200, resp)
}

type statsResponse struct {
	LocalSegments    int    `json:"local_segments"`
	ColdSegments     int    `json:"cold_segments"`
	LocalBytes       int64  `json:"local_bytes"`
	ColdBytes        int64  `json:"cold_bytes"`
	Compactions      uint64 `json:"compactions"`
	ExpiredSegments  uint64 `json:"expired_segments"`
	TieredSegments   uint64 `json:"tiered_segments"`
	WALSyncs         uint64 `json:"wal_syncs"`
	WALErrors        uint64 `json:"wal_errors"`
	FlushErrors      uint64 `json:"flush_errors"`
	CompactionErrors uint64 `json:"compaction_errors"`
	TierErrors       uint64 `json:"tier_errors"`
	RetentionErrors  uint64 `json:"retention_errors"`
	LastError        string `json:"last_error,omitempty"`
	Degraded         bool   `json:"degraded"`
	TailSubscribers  int    `json:"tail_subscribers"`
	TailDropped      uint64 `json:"tail_dropped"`
	IngestedSpans    uint64 `json:"ingested_spans"`
	IngestedLogs     uint64 `json:"ingested_logs"`
	IngestedMetrics  uint64 `json:"ingested_metrics"`
	IngestErrors     uint64 `json:"ingest_errors"`
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	st := s.engine.Stats()
	if st.Degraded {
		respond(w, http.StatusServiceUnavailable, map[string]string{"status": "degraded", "error": "storage degraded, see /api/stats"})
		return
	}
	respond(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	es := s.engine.Stats()
	ts := s.tail.Stats()
	respond(w, http.StatusOK, statsResponse{
		LocalSegments:    es.LocalSegments,
		ColdSegments:     es.ColdSegments,
		LocalBytes:       es.LocalBytes,
		ColdBytes:        es.ColdBytes,
		Compactions:      es.Compactions,
		ExpiredSegments:  es.ExpiredSegments,
		TieredSegments:   es.TieredSegments,
		WALSyncs:         es.WALSyncs,
		WALErrors:        es.WALErrors,
		FlushErrors:      es.FlushErrors,
		CompactionErrors: es.CompactionErrors,
		TierErrors:       es.TierErrors,
		RetentionErrors:  es.RetentionErrors,
		LastError:        es.LastError,
		Degraded:         es.Degraded,
		TailSubscribers:  ts.Subscribers,
		TailDropped:      ts.Dropped,
		IngestedSpans:    s.ingestedSpans.Load(),
		IngestedLogs:     s.ingestedLogs.Load(),
		IngestedMetrics:  s.ingestedMetrics.Load(),
		IngestErrors:     s.ingestErrors.Load(),
	})
}

func (s *Server) alerts(w http.ResponseWriter, _ *http.Request) {
	s.alertsMu.RLock()
	fn := s.alertsFn
	s.alertsMu.RUnlock()

	var rules []alerts.RuleStatus
	if fn != nil {
		rules = fn()
	}
	if rules == nil {
		rules = []alerts.RuleStatus{}
	}
	respond(w, http.StatusOK, map[string]any{"rules": rules})
}
