package trace

import (
	"errors"
	"math"
	"slices"

	"github.com/pranav718/sabi/internal/model"
)

var ErrExplanationLimit = errors.New("trace exceeds explanation limits")

type Explanation struct {
	TraceID             string            `json:"trace_id"`
	DurationNS          int64             `json:"duration_ns"`
	ReferenceID         string            `json:"reference_id,omitempty"`
	ReferenceDurationNS int64             `json:"reference_duration_ns,omitempty"`
	Baseline            *Baseline         `json:"baseline,omitempty"`
	Warnings            []string          `json:"warnings,omitempty"`
	Operations          []OperationTiming `json:"operations"`
	Events              []EventCount      `json:"events,omitempty"`
	LogRefs             []LogRef          `json:"log_refs,omitempty"`
}

type EventCount struct {
	Name   string `json:"name"`
	Count  int    `json:"count"`
	SpanID string `json:"span_id"`
}

type LogRef struct {
	SpanID string `json:"span_id,omitempty"`
	TimeNS int64  `json:"time_ns,string"`
}

type Operation struct {
	Service string `json:"service"`
	Name    string `json:"name"`
}

type OperationTiming struct {
	Path             []Operation `json:"path"`
	Change           string      `json:"change,omitempty"`
	Calls            int         `json:"calls"`
	ReferenceCalls   int         `json:"reference_calls,omitempty"`
	TotalNS          int64       `json:"total_ns"`
	ReferenceTotalNS int64       `json:"reference_total_ns,omitempty"`
	CoveredNS        int64       `json:"covered_ns"`
	UncoveredNS      int64       `json:"uncovered_ns"`
	SpanIDs          []string    `json:"span_ids,omitempty"`
}

func Explain(target, reference *TraceTree) (*Explanation, error) {
	report := &Explanation{TraceID: target.TraceID.String(), DurationNS: target.DurationNanos}
	if err := report.checkTree(target, "target"); err != nil {
		return nil, err
	}
	if reference != nil {
		report.ReferenceID = reference.TraceID.String()
		report.ReferenceDurationNS = reference.DurationNanos
		if err := report.checkTree(reference, "reference"); err != nil {
			return nil, err
		}
	}

	type key struct {
		parent int
		op     Operation
	}
	positions := make(map[key]int)
	// Paths repeat their ancestors in the response. Bound the expanded size.
	budget := 1 << 20
	var indexDiff func([]*DiffNode, int, []Operation, int) error
	indexDiff = func(nodes []*DiffNode, parent int, path []Operation, size int) error {
		for _, node := range nodes {
			op := Operation{Service: node.ServiceName, Name: node.Name}
			pathSize := size + len(op.Service) + len(op.Name) + 32
			budget -= pathSize
			if budget < 0 {
				return ErrExplanationLimit
			}
			pos := len(report.Operations)
			positions[key{parent, op}] = pos
			next := append(slices.Clip(path), op)
			report.Operations = append(report.Operations, OperationTiming{
				Path: next, Calls: node.TargetCount, ReferenceCalls: node.BaseCount,
				TotalNS: node.TargetTotalNs, ReferenceTotalNS: node.BaseTotalNs,
			})
			if reference != nil {
				report.Operations[pos].Change = operationChange(node)
			}
			if err := indexDiff(node.Children, pos, next, pathSize); err != nil {
				return err
			}
		}
		return nil
	}
	if err := indexDiff(DiffTrees(reference, target).Roots, -1, nil, 0); err != nil {
		return nil, err
	}
	var measure func([]*SpanNode, int)
	measure = func(nodes []*SpanNode, parent int) {
		for _, n := range nodes {
			pos := positions[key{parent, Operation{n.Span.ServiceName, n.Span.Name}}]
			row := &report.Operations[pos]
			covered := childCoverage(n)
			row.CoveredNS += covered
			row.UncoveredNS += n.Span.DurationNanos() - covered
			spanID := n.Span.SpanID.String()
			row.SpanIDs = append(row.SpanIDs, spanID)
			for _, event := range n.Span.Events {
				if isEvidenceEvent(event.Name) {
					report.countEvent(event.Name, spanID)
				}
			}
			measure(n.Children, pos)
		}
	}
	measure(target.Roots, -1)
	return report, nil
}

func operationChange(node *DiffNode) string {
	switch {
	case node.CountDelta > 0:
		return "more_calls"
	case node.CountDelta < 0:
		return "fewer_calls"
	case node.Kind == DiffRegression:
		return "slower"
	case node.Kind == DiffImprovement:
		return "faster"
	case node.Kind == DiffErrorSpike:
		return "more_errors"
	}
	return ""
}

func (r *Explanation) countEvent(name, spanID string) {
	for i := range r.Events {
		if r.Events[i].Name == name {
			r.Events[i].Count++
			return
		}
	}
	r.Events = append(r.Events, EventCount{Name: name, Count: 1, SpanID: spanID})
}

func (r *Explanation) checkTree(tree *TraceTree, label string) error {
	if tree.OrphanCount+tree.CycleCount != 0 || len(tree.Roots) != 1 {
		r.Warnings = append(r.Warnings, label+": missing parents, cycles or multiple roots")
	}
	if tree.SkewCount != 0 {
		r.Warnings = append(r.Warnings, label+": adjusted timestamps for clock skew")
	}
	var unfinished, duplicate bool
	seen := make(map[model.SpanID]bool, tree.TotalSpans)
	remaining := int64(math.MaxInt64)
	pending := slices.Clone(tree.Roots)
	for len(pending) != 0 {
		n := pending[len(pending)-1]
		pending = append(pending[:len(pending)-1], n.Children...)
		s := &n.Span
		if s.DurationNanos() > remaining || tree.DurationNanos < 0 {
			return ErrExplanationLimit
		}
		remaining -= s.DurationNanos()
		unfinished = unfinished || s.EndTime == 0 || s.EndTime < s.StartTime
		duplicate = duplicate || s.SpanID.IsZero() || seen[s.SpanID]
		seen[s.SpanID] = true
	}
	if unfinished {
		r.Warnings = append(r.Warnings, label+": unfinished or invalid span times")
	}
	if duplicate {
		r.Warnings = append(r.Warnings, label+": missing or duplicate span IDs")
	}
	return nil
}
