package api

import (
	"encoding/json"
	"net/http"

	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wire"
)

func (s *Server) writeLogJoin(w http.ResponseWriter, r *http.Request, result *query.Result, metric string, start, end int64) {
	join := result.Join
	out := wire.LogJoin{
		SelectedSpans: join.SelectedSpans, SpansTruncated: join.SelectedSpans < result.Matched,
		TracesTruncated: join.TracesTruncated, MatchedLogs: join.MatchedLogs,
		Traces: make([]wire.TraceLogs, len(join.Groups)),
	}
	remaining := 8 << 20
	shown := 0
	for i, group := range join.Groups {
		trace := wire.TraceLogs{TraceID: group.TraceID.String(), Spans: group.Spans, Logs: []wire.LogData{}}
		for _, record := range group.Logs {
			if remaining <= 0 {
				break
			}
			if r.Context().Err() != nil {
				return
			}
			log := wire.Log(record)
			data, err := json.Marshal(log)
			if err != nil {
				fail(w, 500, "cannot encode log")
				return
			}
			remaining -= len(data)
			if remaining < 0 {
				break
			}
			trace.Logs = append(trace.Logs, log)
			shown++
		}
		out.Traces[i] = trace
	}
	out.LogsTruncated = shown < join.MatchedLogs
	if metric != "" {
		metrics := &wire.MetricContext{Points: []wire.MetricData{}}
		out.MetricContext = metrics
		if len(join.Services) > 0 {
			limit := 1000
			if remaining <= 0 {
				limit = 0
			}
			points, matched, err := s.engine.QueryMetricsLimitContext(r.Context(), storage.MetricQuery{
				MinTime: start, MaxTime: end, Name: metric, Services: join.Services, Limit: limit,
			})
			if err != nil {
				s.failStorage(w, err, "metric context lookup failed")
				return
			}
			metrics.Matched = matched
			for _, point := range points {
				if r.Context().Err() != nil {
					return
				}
				m := wire.Metric(point)
				data, err := json.Marshal(m)
				if err != nil {
					fail(w, 500, "cannot encode metric")
					return
				}
				remaining -= len(data)
				if remaining < 0 {
					break
				}
				metrics.Points = append(metrics.Points, m)
			}
			metrics.Truncated = len(metrics.Points) < matched
		}
	}
	respond(w, 200, map[string]any{"matched": result.Matched, "join": out})
}
