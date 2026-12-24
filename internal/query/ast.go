package query

import (
	"fmt"
	"time"
)

type SyntaxError struct {
	Pos int
	Msg string
}

func (e *SyntaxError) Error() string {
	return fmt.Sprintf("syntax error at col %d: %s", e.Pos, e.Msg)
}

type Query struct {
	Filter   FilterNode
	Bucket   time.Duration
	Agg      *AggStage
	Limit    int
	JoinLogs bool
}

type FilterKind uint8

const (
	FilterCompare FilterKind = iota + 1
	FilterAnd
	FilterOr
	FilterNot
)

type CompareOp uint8

const (
	OpEq CompareOp = iota + 1
	OpNeq
	OpContains
	OpGt
	OpGte
	OpLt
	OpLte
)

func (op CompareOp) String() string {
	switch op {
	case OpEq:
		return "="
	case OpNeq:
		return "!="
	case OpContains:
		return "~"
	case OpGt:
		return ">"
	case OpGte:
		return ">="
	case OpLt:
		return "<"
	case OpLte:
		return "<="
	default:
		return "?"
	}
}

type ValueKind uint8

const (
	ValString ValueKind = iota + 1
	ValNumber
	ValDuration
)

type Value struct {
	Kind     ValueKind
	Str      string
	Num      float64
	Duration time.Duration
}

type FilterNode interface {
	filterNode()
}

type CompareExpr struct {
	Field string
	Op    CompareOp
	Value Value
	Pos   int
}

func (*CompareExpr) filterNode() {}

type BinaryExpr struct {
	Kind  FilterKind
	Left  FilterNode
	Right FilterNode
	Pos   int
}

func (*BinaryExpr) filterNode() {}

type NotExpr struct {
	Child FilterNode
	Pos   int
}

func (*NotExpr) filterNode() {}

type AggFunc uint8

const (
	AggCount AggFunc = iota + 1
	AggSum
	AggAvg
	AggMin
	AggMax
	AggP50
	AggP90
	AggP95
	AggP99
)

func (a AggFunc) String() string {
	switch a {
	case AggCount:
		return "count"
	case AggSum:
		return "sum"
	case AggAvg:
		return "avg"
	case AggMin:
		return "min"
	case AggMax:
		return "max"
	case AggP50:
		return "p50"
	case AggP90:
		return "p90"
	case AggP95:
		return "p95"
	case AggP99:
		return "p99"
	default:
		return "unknown"
	}
}

type AggStage struct {
	Func    AggFunc
	Field   string
	GroupBy string
	Pos     int
}
