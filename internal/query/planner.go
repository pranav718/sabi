package query

import (
	"cmp"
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
			if err == nil && !tid.IsZero() {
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
				e := index.Contains(f, n.Value.Str)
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
			if n.Value.Kind == ValNumber {
				return nil, false
			}
			e := index.Eq(f, n.Value.Str)
			return &e, true
		case OpNeq:
			if n.Value.Kind == ValNumber {
				return nil, false
			}
			e := index.NotExpr(index.Eq(f, n.Value.Str))
			return &e, true
		case OpContains:
			if f == "name" || f == "status_msg" {
				e := index.Contains(f, n.Value.Str)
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

func PrepareFilter(node FilterNode) func(*model.Span) bool {
	switch n := node.(type) {
	case *CompareExpr:
		f := index.NormalizeTerm(n.Field)
		if n.Op == OpContains && f != "duration" {
			need := index.Tokenize(n.Value.Str)
			return func(s *model.Span) bool {
				v, ok := spanStringField(s, f)
				return ok && index.ContainsTokens(v, need)
			}
		}
		if n.Op == OpEq || n.Op == OpNeq {
			equal := n.Op == OpEq
			switch f {
			case "trace_id", "traceid":
				id, err := model.ParseTraceID(strings.TrimSpace(n.Value.Str))
				return func(s *model.Span) bool { return (err == nil && s.TraceID == id) == equal }
			case "span_id", "spanid", "parent_span_id", "parentspanid":
				parent := f == "parent_span_id" || f == "parentspanid"
				id, err := model.ParseSpanID(strings.TrimSpace(n.Value.Str))
				return func(s *model.Span) bool {
					got := s.SpanID
					if parent {
						got = s.ParentSpanID
					}
					return (err == nil && got == id) == equal
				}
			}
			if f != "duration" && n.Value.Kind != ValNumber {
				want := index.NormalizeTerm(n.Value.Str)
				return func(s *model.Span) bool { return spanStringEquals(s, f, want) == equal }
			}
		}
		return func(s *model.Span) bool { return matchNumber(s, n, f) }
	case *BinaryExpr:
		left, right := PrepareFilter(n.Left), PrepareFilter(n.Right)
		switch n.Kind {
		case FilterAnd:
			return func(s *model.Span) bool { return left(s) && right(s) }
		case FilterOr:
			return func(s *model.Span) bool { return left(s) || right(s) }
		}
	case *NotExpr:
		child := PrepareFilter(n.Child)
		return func(s *model.Span) bool { return !child(s) }
	}
	return func(*model.Span) bool { return node == nil }
}

func matchCompare(s *model.Span, c *CompareExpr) bool {
	f := index.NormalizeTerm(c.Field)
	if f == "duration" {
		return matchNumber(s, c, f)
	}
	switch c.Op {
	case OpContains:
		v, ok := spanStringField(s, f)
		return ok && index.ContainsText(v, c.Value.Str)
	case OpEq, OpNeq:
		if c.Value.Kind == ValNumber {
			return matchNumber(s, c, f)
		}
		return spanStringEquals(s, f, index.NormalizeTerm(c.Value.Str)) == (c.Op == OpEq)
	default:
		return matchNumber(s, c, f)
	}
}

func matchNumber(s *model.Span, c *CompareExpr, f string) bool {
	if f == "duration" && c.Value.Kind == ValDuration {
		return compareNumber(s.DurationNanos(), c.Value.Duration.Nanoseconds(), c.Op)
	}
	if c.Value.Kind != ValNumber {
		return false
	}
	v, ok := spanNumericField(s, f)
	if !ok {
		return f != "duration" && (c.Op == OpEq || c.Op == OpNeq) &&
			spanStringEquals(s, f, c.Value.Str) == (c.Op == OpEq)
	}
	// Up to 15 decimal digits round-trip through float64.
	if v.isInt && v.value == c.Value.Num && len(c.Value.Str) >= 16 {
		return compareNumber(compareIntegerLiteral(v.integer, c.Value.Str), 0, c.Op)
	}
	return compareNumber(v.value, c.Value.Num, c.Op)
}

// Distinct integers can round to the same float64. Break ties against the
// decimal literal. ParseInt clamps out-of-range values to the nearest endpoint.
func compareIntegerLiteral(n int64, literal string) int {
	whole, fraction, _ := strings.Cut(literal, ".")
	value, err := strconv.ParseInt(whole, 10, 64)
	if order := cmp.Compare(n, value); order != 0 {
		return order
	}
	if err == nil && strings.Trim(fraction, "0") == "" {
		return 0
	}
	if strings.HasPrefix(whole, "-") {
		return 1
	}
	return -1
}

func compareNumber[T int | int64 | float64](a, b T, op CompareOp) bool {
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

func attributeKeyMatches(raw, key string) bool {
	if raw == key {
		return true
	}
	if len(raw) > 0 && raw[0] >= 'a' && raw[0] <= 'z' && (len(key) == 0 || raw[0] != key[0]) {
		return false
	}
	return index.NormalizeTerm(raw) == key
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
			if attributeKeyMatches(s.Attributes[i].Key, key) && index.NormalizeTerm(index.AttrValueString(s.Attributes[i])) == wantNorm {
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
			if attributeKeyMatches(s.Attributes[i].Key, key) {
				return index.AttrValueString(s.Attributes[i]), true
			}
		}
		return "", false
	}
}

type fieldNumber struct {
	value   float64
	integer int64
	isInt   bool
}

func integerField(n int64) fieldNumber {
	return fieldNumber{value: float64(n), integer: n, isInt: true}
}

func spanNumericField(s *model.Span, field string) (fieldNumber, bool) {
	switch field {
	case "duration":
		return integerField(s.DurationNanos()), true
	case "service", "service.name", "name", "status", "status_msg", "kind",
		"trace_id", "traceid", "span_id", "spanid", "parent_span_id", "parentspanid":
		return fieldNumber{}, false
	}
	key := strings.TrimPrefix(field, "attr.")
	for i := range s.Attributes {
		if !attributeKeyMatches(s.Attributes[i].Key, key) {
			continue
		}
		switch s.Attributes[i].Type {
		case model.AttrInt:
			return integerField(s.Attributes[i].IntVal), true
		case model.AttrFloat:
			return fieldNumber{value: s.Attributes[i].FltVal}, true
		case model.AttrString:
			if v, err := strconv.ParseFloat(s.Attributes[i].StrVal, 64); err == nil {
				if v >= 1<<53 || v <= -1<<53 {
					if n, err := strconv.ParseInt(s.Attributes[i].StrVal, 10, 64); err == nil {
						return integerField(n), true
					}
				}
				return fieldNumber{value: v}, true
			}
		}
	}
	return fieldNumber{}, false
}
