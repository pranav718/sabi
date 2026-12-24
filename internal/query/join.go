package query

import (
	"errors"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type traceLogReader interface {
	QueryTraceLogs(ids []model.TraceID, limit int) ([]model.LogRecord, int, error)
}

type LogJoin struct {
	SelectedSpans   int
	TracesTruncated bool
	MatchedLogs     int
	Groups          []TraceLogs
	Services        map[string]bool
}

type TraceLogs struct {
	TraceID model.TraceID
	Spans   int
	Logs    []model.LogRecord
}

func (e *Executor) joinLogs(plan *ExecutionPlan, opts ExecOptions) (*Result, error) {
	reader, ok := e.store.(traceLogReader)
	if !ok {
		return nil, errors.New("query: store does not support log joins")
	}
	if plan.TraceID == nil {
		summary, ok, err := e.activeSummary()
		if err != nil {
			return nil, err
		}
		if ok && summary.DroppedTraces > 0 && summaryOverlapsSpanQuery(&summary, opts.MinTime, opts.MaxTime) {
			return nil, ErrSummaryQueryUnsupported
		}
	}
	input, q := *plan, *plan.Query
	if q.Limit == 0 || q.Limit > 1000 {
		q.Limit = 1000
	}
	input.Query = &q
	result, err := e.executeSpans(&input, opts)
	if err != nil {
		return nil, err
	}

	join := &LogJoin{SelectedSpans: len(result.Spans), Services: make(map[string]bool)}
	var ids []model.TraceID
	byID := make(map[model.TraceID]int)
	for _, span := range result.Spans {
		id := span.TraceID
		if id.IsZero() {
			continue
		}
		i, found := byID[id]
		if !found {
			if len(ids) == 100 {
				join.TracesTruncated = true
				continue
			}
			i = len(ids)
			byID[id] = i
			ids = append(ids, id)
			join.Groups = append(join.Groups, TraceLogs{TraceID: id})
		}
		join.Groups[i].Spans++
		if service := index.NormalizeTerm(span.ServiceName); service != "" {
			join.Services[service] = true
		}
	}
	result.Spans = nil
	result.Join = join
	if len(ids) == 0 {
		return result, nil
	}
	logs, matched, err := reader.QueryTraceLogs(ids, 1000)
	if err != nil {
		return nil, err
	}
	join.MatchedLogs = matched
	for _, log := range logs {
		if i, ok := byID[log.TraceID]; ok {
			join.Groups[i].Logs = append(join.Groups[i].Logs, log)
		}
	}
	return result, nil
}
