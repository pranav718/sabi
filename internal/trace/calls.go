package trace

import "github.com/pranav718/sabi/internal/model"

// Parent indexes the preceding calls. The root has parent -1.
type Call struct {
	Operation
	Parent int
	Count  int
	Errors []*model.Span
}

func SummarizeCalls(spans []model.Span) (*model.Span, []Call) {
	if len(spans) == 0 || spans[0].TraceID.IsZero() {
		return nil, nil
	}
	for i := range spans {
		s := &spans[i]
		if s.TraceID != spans[0].TraceID || s.StartTime < 0 || s.ServiceName == "" || s.Name == "" {
			return nil, nil
		}
	}
	tree := BuildTree(spans)
	if !completeTrace(tree) || tree.Roots[0].Span.DurationNanos() == 0 {
		return nil, nil
	}

	type key struct {
		parent int
		op     Operation
	}
	positions := make(map[key]int)
	var calls []Call
	var visit func(*SpanNode, int)
	visit = func(n *SpanNode, parent int) {
		s := &n.Span
		k := key{parent, Operation{Service: s.ServiceName, Name: s.Name}}
		i, ok := positions[k]
		if !ok {
			i = len(calls)
			positions[k] = i
			calls = append(calls, Call{Operation: k.op, Parent: parent})
		}
		calls[i].Count++
		if s.Status == model.StatusError {
			calls[i].Errors = append(calls[i].Errors, s)
		}
		for _, child := range n.Children {
			visit(child, i)
		}
	}
	visit(tree.Roots[0], -1)
	return &tree.Roots[0].Span, calls
}
