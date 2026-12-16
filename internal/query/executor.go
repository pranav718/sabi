package query

import (
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

const DefaultMaxGroups = 10000

var ErrGroupLimitExceeded = errors.New("query: group by cardinality limit exceeded")

type SpanStore interface {
	FindTrace(traceID model.TraceID) ([]model.Span, error)
	QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error)
}

type ExecOptions struct {
	MinTime   int64
	MaxTime   int64
	MaxGroups int
}

type GroupResult struct {
	Group string
	Value float64
	Count int
}

type Result struct {
	Spans   []model.Span
	Groups  []GroupResult
	Matched int
}

type Executor struct {
	store SpanStore
}

func NewExecutor(store SpanStore) *Executor {
	return &Executor{store: store}
}

func (e *Executor) Execute(rawQuery string, opts ExecOptions) (*Result, error) {
	q, err := Parse(rawQuery)
	if err != nil {
		return nil, err
	}
	return e.ExecutePlan(Plan(q), opts)
}

func (e *Executor) ExecutePlan(plan *ExecutionPlan, opts ExecOptions) (*Result, error) {
	if plan == nil || plan.Query == nil {
		return &Result{}, nil
	}
	maxGroups := opts.MaxGroups
	if maxGroups <= 0 {
		maxGroups = DefaultMaxGroups
	}

	var spans []model.Span
	var err error

	if plan.TraceID != nil {
		spans, err = e.store.FindTrace(*plan.TraceID)
		if err != nil {
			return nil, err
		}
		if opts.MinTime != 0 || opts.MaxTime != 0 {
			spans = filterTime(spans, opts.MinTime, opts.MaxTime)
		}
	} else {
		spans, err = e.store.QuerySpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
		if err != nil {
			return nil, err
		}
	}

	if plan.NeedsPostFilter && plan.Query.Filter != nil {
		filtered := spans[:0]
		for i := range spans {
			if MatchSpan(&spans[i], plan.Query.Filter) {
				filtered = append(filtered, spans[i])
			}
		}
		spans = filtered
	}

	matched := len(spans)
	if plan.Query.Agg == nil {
		if plan.Query.Limit > 0 && len(spans) > plan.Query.Limit {
			spans = spans[:plan.Query.Limit]
		}
		return &Result{
			Spans:   spans,
			Matched: matched,
		}, nil
	}

	groups, err := computeAgg(spans, plan.Query.Agg, maxGroups)
	if err != nil {
		return nil, err
	}
	if plan.Query.Limit > 0 && len(groups) > plan.Query.Limit {
		groups = groups[:plan.Query.Limit]
	}
	return &Result{
		Groups:  groups,
		Matched: matched,
	}, nil
}

type aggBucket struct {
	count int
	vals  []float64
}

func computeAgg(spans []model.Span, agg *AggStage, maxGroups int) ([]GroupResult, error) {
	buckets := make(map[string]*aggBucket)
	normGroupBy := index.NormalizeTerm(agg.GroupBy)
	normField := index.NormalizeTerm(agg.Field)

	for i := range spans {
		s := &spans[i]
		key := ""
		if normGroupBy != "" {
			if v, ok := spanStringField(s, normGroupBy); ok {
				key = v
			}
		}

		b, ok := buckets[key]
		if !ok {
			if len(buckets) >= maxGroups {
				return nil, ErrGroupLimitExceeded
			}
			b = &aggBucket{}
			buckets[key] = b
		}
		b.count++

		if agg.Func != AggCount {
			if v, ok := spanNumericField(s, normField); ok {
				b.vals = append(b.vals, v)
			}
		}
	}

	out := make([]GroupResult, 0, len(buckets))
	for k, b := range buckets {
		out = append(out, GroupResult{
			Group: k,
			Value: evalBucket(agg.Func, b),
			Count: b.count,
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Value != out[j].Value {
			return out[i].Value > out[j].Value
		}
		return out[i].Group < out[j].Group
	})
	return out, nil
}

func evalBucket(fn AggFunc, b *aggBucket) float64 {
	if fn == AggCount {
		return float64(b.count)
	}
	if len(b.vals) == 0 {
		return 0
	}
	switch fn {
	case AggSum:
		var sum float64
		for _, v := range b.vals {
			sum += v
		}
		return sum
	case AggAvg:
		var sum float64
		for _, v := range b.vals {
			sum += v
		}
		return sum / float64(len(b.vals))
	case AggMin:
		m := b.vals[0]
		for _, v := range b.vals[1:] {
			if v < m {
				m = v
			}
		}
		return m
	case AggMax:
		m := b.vals[0]
		for _, v := range b.vals[1:] {
			if v > m {
				m = v
			}
		}
		return m
	case AggP50:
		return Percentile(b.vals, 50)
	case AggP90:
		return Percentile(b.vals, 90)
	case AggP95:
		return Percentile(b.vals, 95)
	case AggP99:
		return Percentile(b.vals, 99)
	default:
		return 0
	}
}

func Percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if p <= 0 {
		p = 0
	}
	if p >= 100 {
		p = 100
	}
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := (p / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	if lo == hi {
		return sorted[lo]
	}
	frac := rank - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

func filterTime(spans []model.Span, minTime, maxTime int64) []model.Span {
	out := spans[:0]
	for i := range spans {
		s := &spans[i]
		if minTime != 0 && s.EndTime < minTime && s.StartTime < minTime {
			continue
		}
		if maxTime != 0 && s.StartTime > maxTime {
			continue
		}
		out = append(out, *s)
	}
	return out
}
