package query

import (
	"strconv"
	"strings"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

type ExecutionPlan struct {
	Query           *Query
	TraceID         *model.TraceID
	IndexExpr       *index.Expr
	NeedsPostFilter bool
}

func Plan(q *Query) *ExecutionPlan {
	plan := &ExecutionPlan{Query: q}
	if q == nil || q.Filter == nil {
		return plan
	}

	if tid, ok := extractTraceID(q.Filter); ok {
		plan.TraceID = &tid
		plan.NeedsPostFilter = true
		return plan
	}

	expr, exact := buildIndexExpr(q.Filter)
	plan.IndexExpr = expr
	plan.NeedsPostFilter = !exact
	return plan
}

func extractTraceID(node FilterNode) (model.TraceID, bool) {
	switch n := node.(type) {
	case *CompareExpr:
		f := strings.ToLower(n.Field)
		if (f == "trace_id" || f == "traceid") && n.Op == OpEq {
			tid, err := model.ParseTraceID(strings.TrimSpace(n.Value.Str))
			if err == nil {
				return tid, true
			}
		}
		return model.TraceID{}, false
	case *BinaryExpr:
		if n.Kind != FilterAnd {
			return model.TraceID{}, false
		}
		if tid, ok := extractTraceID(n.Left); ok {
			return tid, true
		}
		return extractTraceID(n.Right)
	default:
		return model.TraceID{}, false
	}
}

func buildIndexExpr(node FilterNode) (*index.Expr, bool) {
	switch n := node.(type) {
	case *CompareExpr:
		f := index.NormalizeTerm(n.Field)
		if f == "duration" || f == "trace_id" || f == "traceid" || f == "span_id" || f == "spanid" || f == "parent_span_id" || f == "parentspanid" {
			return nil, false
		}
		if f == "status_msg" {
			switch n.Op {
			case OpEq:
				e := index.Contains(f, valueAsString(n.Value))
				return &e, false
			case OpNeq:
				return nil, false
			}
		}
		if f == "severity" {
			f = "attr.severity"
		}
		switch n.Op {
		case OpEq:
			e := index.Eq(f, valueAsString(n.Value))
			return &e, true
		case OpNeq:
			e := index.NotExpr(index.Eq(f, valueAsString(n.Value)))
			return &e, true
		case OpContains:
			if f == "name" || f == "status_msg" {
				e := index.Contains(f, valueAsString(n.Value))
				return &e, true
			}
			return nil, false
		default:
			return nil, false
		}

	case *BinaryExpr:
		left, leftExact := buildIndexExpr(n.Left)
		right, rightExact := buildIndexExpr(n.Right)
		if n.Kind == FilterAnd {
			switch {
			case left != nil && right != nil:
				e := index.AndExpr(*left, *right)
				return &e, leftExact && rightExact
			case left != nil:
				return left, false
			case right != nil:
				return right, false
			default:
				return nil, false
			}
		}
		if n.Kind == FilterOr {
			if left != nil && right != nil && leftExact && rightExact {
				e := index.OrExpr(*left, *right)
				return &e, true
			}
			return nil, false
		}
		return nil, false

	case *NotExpr:
		child, exact := buildIndexExpr(n.Child)
		if child != nil && exact {
			e := index.NotExpr(*child)
			return &e, true
		}
		return nil, false

	default:
		return nil, false
	}
}

func MatchSpan(s *model.Span, node FilterNode) bool {
	if node == nil {
		return true
	}
	switch n := node.(type) {
	case *CompareExpr:
		return matchCompare(s, n)
	case *BinaryExpr:
		if n.Kind == FilterAnd {
			return MatchSpan(s, n.Left) && MatchSpan(s, n.Right)
		}
		if n.Kind == FilterOr {
			return MatchSpan(s, n.Left) || MatchSpan(s, n.Right)
		}
		return false
	case *NotExpr:
		return !MatchSpan(s, n.Child)
	default:
		return false
	}
}

func matchCompare(s *model.Span, c *CompareExpr) bool {
	f := index.NormalizeTerm(c.Field)

	if f == "duration" {
		durNs := float64(s.DurationNanos())
		var targetNs float64
		switch c.Value.Kind {
		case ValDuration:
			targetNs = float64(c.Value.Duration.Nanoseconds())
		case ValNumber:
			targetNs = c.Value.Num
		default:
			return false
		}
		return compareFloat(durNs, targetNs, c.Op)
	}

	if c.Op == OpGt || c.Op == OpGte || c.Op == OpLt || c.Op == OpLte {
		if c.Value.Kind != ValNumber {
			return false
		}
		val, ok := spanNumericField(s, f)
		if !ok {
			return false
		}
		return compareFloat(val, c.Value.Num, c.Op)
	}

	if c.Op == OpContains {
		var target string
		switch f {
		case "name":
			target = s.Name
		case "status_msg":
			target = s.StatusMsg
		case "service", "service.name":
			target = s.ServiceName
		default:
			v, ok := spanStringField(s, f)
			if !ok {
				return false
			}
			target = v
		}
		need := index.Tokenize(valueAsString(c.Value))
		if len(need) == 0 {
			return true
		}
		have := index.Tokenize(target)
		for _, tok := range need {
			found := false
			for _, h := range have {
				if h == tok {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}

	want := index.NormalizeTerm(valueAsString(c.Value))
	matched := spanStringEquals(s, f, want)
	if c.Op == OpEq {
		return matched
	}
	if c.Op == OpNeq {
		return !matched
	}
	return false
}

func compareFloat(a, b float64, op CompareOp) bool {
	switch op {
	case OpEq:
		return a == b
	case OpNeq:
		return a != b
	case OpGt:
		return a > b
	case OpGte:
		return a >= b
	case OpLt:
		return a < b
	case OpLte:
		return a <= b
	default:
		return false
	}
}

func spanStringEquals(s *model.Span, field, wantNorm string) bool {
	switch field {
	case "service", "service.name":
		return index.NormalizeTerm(s.ServiceName) == wantNorm
	case "name":
		return index.NormalizeTerm(s.Name) == wantNorm
	case "status":
		return index.NormalizeTerm(s.Status.String()) == wantNorm
	case "status_msg":
		return index.NormalizeTerm(s.StatusMsg) == wantNorm
	case "kind":
		return index.NormalizeTerm(s.Kind.String()) == wantNorm
	case "trace_id", "traceid":
		return s.TraceID.String() == wantNorm
	case "span_id", "spanid":
		return s.SpanID.String() == wantNorm
	case "parent_span_id", "parentspanid":
		return s.ParentSpanID.String() == wantNorm
	default:
		key := strings.TrimPrefix(field, "attr.")
		for i := range s.Attributes {
			if index.NormalizeTerm(s.Attributes[i].Key) == key && index.NormalizeTerm(index.AttrValueString(s.Attributes[i])) == wantNorm {
				return true
			}
		}
		return false
	}
}

func spanStringField(s *model.Span, field string) (string, bool) {
	switch field {
	case "service", "service.name":
		return s.ServiceName, true
	case "name":
		return s.Name, true
	case "status":
		return s.Status.String(), true
	case "status_msg":
		return s.StatusMsg, true
	case "kind":
		return s.Kind.String(), true
	case "trace_id", "traceid":
		return s.TraceID.String(), true
	case "span_id", "spanid":
		return s.SpanID.String(), true
	case "parent_span_id", "parentspanid":
		return s.ParentSpanID.String(), true
	default:
		key := strings.TrimPrefix(field, "attr.")
		for i := range s.Attributes {
			if index.NormalizeTerm(s.Attributes[i].Key) == key {
				return index.AttrValueString(s.Attributes[i]), true
			}
		}
		return "", false
	}
}

func spanNumericField(s *model.Span, field string) (float64, bool) {
	if field == "duration" {
		return float64(s.DurationNanos()), true
	}
	key := strings.TrimPrefix(field, "attr.")
	for i := range s.Attributes {
		if index.NormalizeTerm(s.Attributes[i].Key) != key {
			continue
		}
		switch s.Attributes[i].Type {
		case model.AttrInt:
			return float64(s.Attributes[i].IntVal), true
		case model.AttrFloat:
			return s.Attributes[i].FltVal, true
		case model.AttrString:
			if v, err := strconv.ParseFloat(s.Attributes[i].StrVal, 64); err == nil {
				return v, true
			}
		}
	}
	return 0, false
}

func valueAsString(v Value) string {
	return v.Str
}
