package query

import (
	"bytes"
	"cmp"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

const (
	DefaultMaxGroups = 10000

	maxBuckets      = 2048
	maxBucketSeries = 100
	maxBucketCells  = 65536
)

var (
	ErrGroupLimitExceeded      = errors.New("query: group by cardinality limit exceeded")
	ErrBucketLimit             = errors.New("query: bucket limit exceeded")
	ErrBucketWindow            = errors.New("query: invalid bucket time window")
	ErrSummaryQueryUnsupported = errors.New("query: exact aggregation over uncovered attribute is guarded on summarized windows")
)

type SpanStore interface {
	FindTrace(traceID model.TraceID) ([]model.Span, error)
	QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error)
}

type spanSummaryReader interface {
	ArchiveSummaryData() (model.SummaryData, bool, error)
}

type spanCounter interface {
	CountSpans(minTime, maxTime int64, expr *index.Expr) (int, error)
}

type spanDurationReader interface {
	SpanDurations(minTime, maxTime int64, expr *index.Expr) ([]float64, error)
}

type spanLimitReader interface {
	QuerySpansLimit(minTime, maxTime int64, expr *index.Expr, limit int) ([]model.Span, int, error)
}

type ExecOptions struct {
	MinTime   int64
	MaxTime   int64
	MaxGroups int
}

type GroupResult struct {
	Group          string
	Value          float64
	Count          int
	ApproxLow      float64
	ApproxHigh     float64
	ApproxRelError float64
	HasBounds      bool
}

type Point struct {
	Count      int
	Value      float64
	Valid      bool
	ApproxLow  float64
	ApproxHigh float64
	HasBounds  bool
}

type Series struct {
	Group  string
	Points []Point
}

type Result struct {
	Spans          []model.Span
	Join           *LogJoin
	Groups         []GroupResult
	Matched        int
	BucketStart    int64
	BucketCount    int
	Series         []Series
	Truncated      bool
	Summarized     bool
	Approximate    bool
	SummaryWindow  *[2]int64
	ApproxRelError float64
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
	if plan.Query.Bucket != 0 {
		return e.executeBucketed(plan, opts)
	}
	if plan.Query.JoinLogs {
		return e.joinLogs(plan, opts)
	}
	return e.executeSpans(plan, opts)
}

func (e *Executor) executeSpans(plan *ExecutionPlan, opts ExecOptions) (*Result, error) {
	maxGroups := opts.MaxGroups
	if maxGroups <= 0 {
		maxGroups = DefaultMaxGroups
	}

	agg := plan.Query.Agg
	if plan.TraceID == nil {
		summary, ok, err := e.activeSummary()
		if err != nil {
			return nil, err
		}
		if ok && summaryOverlapsSpanQuery(&summary, opts.MinTime, opts.MaxTime) {
			if agg != nil {
				return e.executeSummarizedAgg(plan, opts, &summary, maxGroups)
			}
			res, err := e.scanSpans(plan, opts)
			if err != nil {
				return nil, err
			}
			res.Summarized = true
			res.SummaryWindow = &[2]int64{summary.WindowStart, summary.WindowEnd}
			return res, nil
		}
	}

	ungrouped := agg != nil && index.NormalizeTerm(agg.GroupBy) == ""
	countOnly := ungrouped && agg.Func == AggCount
	if ungrouped && plan.TraceID == nil {
		if c, ok := e.store.(spanCounter); ok && countOnly && !plan.NeedsPostFilter {
			n, err := c.CountSpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
			if err != nil {
				return nil, err
			}
			return countResult(n), nil
		}
		if d, ok := e.store.(spanDurationReader); ok {
			if filter, use := durationProjection(plan); use {
				vals, err := d.SpanDurations(opts.MinTime, opts.MaxTime, plan.IndexExpr)
				if err != nil {
					return nil, err
				}
				return aggregateDurations(vals, agg.Func, filter), nil
			}
		}
	}

	var spans []model.Span
	var err error
	if plan.TraceID == nil && agg == nil {
		return e.scanSpans(plan, opts)
	}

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

	matched := len(spans)
	if plan.NeedsPostFilter && plan.Query.Filter != nil {
		match := PrepareFilter(plan.Query.Filter)
		keep := len(spans)
		if countOnly {
			keep = 0
		}
		matched = 0
		for i := range spans {
			if !match(&spans[i]) {
				continue
			}
			if matched < keep && matched != i {
				spans[matched] = spans[i]
			}
			matched++
		}
		spans = spans[:min(keep, matched)]
	}
	if countOnly {
		return countResult(matched), nil
	}
	if agg == nil {
		if plan.Query.Limit > 0 && len(spans) > plan.Query.Limit {
			spans = spans[:plan.Query.Limit]
		}
		if len(spans) < cap(spans)/2 {
			spans = slices.Clone(spans)
		}
		return &Result{Spans: spans, Matched: matched}, nil
	}

	groups, err := computeAgg(spans, agg, maxGroups, plan.Query.Limit)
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

func durationProjection(plan *ExecutionPlan) (*CompareExpr, bool) {
	agg := plan.Query.Agg
	if agg.Func != AggCount && (agg.Func < AggSum || agg.Func > AggP99 || index.NormalizeTerm(agg.Field) != "duration") {
		return nil, false
	}
	if !plan.NeedsPostFilter {
		return nil, agg.Func != AggCount
	}
	f, ok := plan.Query.Filter.(*CompareExpr)
	if !ok || index.NormalizeTerm(f.Field) != "duration" || f.Value.Kind != ValDuration {
		return nil, false
	}
	// Adjacent integer nanoseconds can round to the same float64 at 2^53.
	ns := f.Value.Duration.Nanoseconds()
	return f, ns > -(1<<53) && ns < 1<<53
}

func aggregateDurations(vals []float64, fn AggFunc, filter *CompareExpr) *Result {
	if filter != nil {
		threshold := float64(filter.Value.Duration.Nanoseconds())
		n := 0
		for _, v := range vals {
			if compareNumber(v, threshold, filter.Op) {
				if fn != AggCount {
					vals[n] = v
				}
				n++
			}
		}
		vals = vals[:n]
	}
	b := aggBucket{count: len(vals), numeric: len(vals), vals: vals}
	if len(vals) > 0 {
		switch fn {
		case AggSum, AggAvg:
			for _, v := range vals {
				b.value += v
			}
		case AggMin:
			b.value = slices.Min(vals)
		case AggMax:
			b.value = slices.Max(vals)
		}
	}
	return b.ungroupedResult(fn)
}

func (e *Executor) scanSpans(plan *ExecutionPlan, opts ExecOptions) (*Result, error) {
	if !plan.NeedsPostFilter && plan.Query.Limit > 0 {
		if l, ok := e.store.(spanLimitReader); ok {
			limited, matched, err := l.QuerySpansLimit(opts.MinTime, opts.MaxTime, plan.IndexExpr, plan.Query.Limit)
			if err != nil {
				return nil, err
			}
			return &Result{Spans: limited, Matched: matched}, nil
		}
	}
	spans, err := e.store.QuerySpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
	if err != nil {
		return nil, err
	}
	keep := len(spans)
	if plan.Query.Limit > 0 {
		keep = min(keep, plan.Query.Limit)
	}
	matched := len(spans)
	if plan.NeedsPostFilter && plan.Query.Filter != nil {
		match := PrepareFilter(plan.Query.Filter)
		matched = 0
		for i := range spans {
			if !match(&spans[i]) {
				continue
			}
			if matched < keep && matched != i {
				spans[matched] = spans[i]
			}
			matched++
		}
	}
	spans = spans[:min(keep, matched)]
	if len(spans) < cap(spans)/2 {
		spans = slices.Clone(spans)
	}
	return &Result{Spans: spans, Matched: matched}, nil
}

func countResult(n int) *Result {
	b := aggBucket{count: n, value: float64(n)}
	return b.ungroupedResult(AggCount)
}

func (b *aggBucket) ungroupedResult(fn AggFunc) *Result {
	groups := []GroupResult{}
	if b.count > 0 {
		groups = append(groups, b.result(fn, ""))
	}
	return &Result{Matched: b.count, Groups: groups}
}

type aggBucket struct {
	count   int
	numeric int
	value   float64
	vals    []float64
}

func (b *aggBucket) add(s *model.Span, fn AggFunc, field string) {
	b.count++
	if fn == AggCount {
		return
	}
	number, ok := spanNumericField(s, field)
	if !ok {
		return
	}
	v := number.value
	b.numeric++
	switch fn {
	case AggSum, AggAvg:
		b.value += v
	case AggMin:
		if b.numeric == 1 {
			b.value = v
		} else {
			b.value = min(b.value, v)
		}
	case AggMax:
		if b.numeric == 1 {
			b.value = v
		} else {
			b.value = max(b.value, v)
		}
	case AggP50, AggP90, AggP95, AggP99:
		b.vals = append(b.vals, v)
	}
}

func (b *aggBucket) result(fn AggFunc, key string) GroupResult {
	v := b.value
	switch fn {
	case AggCount:
		v = float64(b.count)
	case AggAvg:
		if b.numeric > 0 {
			v /= float64(b.numeric)
		}
	case AggP50:
		v = percentileInPlace(b.vals, 50)
	case AggP90:
		v = percentileInPlace(b.vals, 90)
	case AggP95:
		v = percentileInPlace(b.vals, 95)
	case AggP99:
		v = percentileInPlace(b.vals, 99)
	}
	return GroupResult{Group: key, Value: v, Count: b.count}
}

func (e *Executor) executeBucketed(plan *ExecutionPlan, opts ExecOptions) (*Result, error) {
	q := plan.Query
	step := int64(q.Bucket)
	if step <= 0 || q.Agg == nil || opts.MinTime < 0 || opts.MaxTime <= opts.MinTime {
		return nil, ErrBucketWindow
	}
	first := opts.MinTime / step
	last := (opts.MaxTime - 1) / step
	if last-first >= maxBuckets {
		return nil, ErrBucketLimit
	}
	if plan.TraceID == nil {
		summary, ok, err := e.activeSummary()
		if err != nil {
			return nil, err
		}
		if ok && summaryOverlapsBucketQuery(&summary, opts.MinTime, opts.MaxTime) {
			return e.executeSummarizedBucketed(plan, opts, &summary, first, int(last-first)+1)
		}
	}
	n := int(last-first) + 1
	out := &Result{BucketStart: first * step, BucketCount: n}
	var spans []model.Span
	var err error
	if plan.TraceID != nil {
		spans, err = e.store.FindTrace(*plan.TraceID)
	} else {
		spans, err = e.store.QuerySpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
	}
	if err != nil {
		return nil, err
	}

	var match func(*model.Span) bool
	if plan.NeedsPostFilter && q.Filter != nil {
		match = PrepareFilter(q.Filter)
	}
	groupBy := index.NormalizeTerm(q.Agg.GroupBy)
	field := index.NormalizeTerm(q.Agg.Field)
	type group struct {
		name    string
		count   int
		buckets []aggBucket
	}
	groups := make(map[string]*group)
	labelBytes := 0
	if groupBy == "" {
		groups[""] = &group{buckets: make([]aggBucket, n)}
	}
	for i := range spans {
		sp := &spans[i]
		if sp.StartTime < opts.MinTime || sp.StartTime >= opts.MaxTime || (match != nil && !match(sp)) {
			continue
		}
		var key string
		if groupBy != "" {
			key, _ = spanStringField(sp, groupBy)
		}
		g := groups[key]
		if g == nil {
			if len(groups) >= maxBucketSeries || (opts.MaxGroups > 0 && len(groups) >= opts.MaxGroups) {
				return nil, ErrGroupLimitExceeded
			}
			labelBytes += len(key)
			if (len(groups)+1)*n > maxBucketCells || labelBytes > 1<<20 {
				return nil, ErrBucketLimit
			}
			g = &group{name: key, buckets: make([]aggBucket, n)}
			groups[key] = g
		}
		g.buckets[sp.StartTime/step-first].add(sp, q.Agg.Func, field)
		g.count++
		out.Matched++
	}

	ordered := slices.SortedFunc(maps.Values(groups), func(a, b *group) int {
		return cmp.Or(cmp.Compare(b.count, a.count), strings.Compare(a.name, b.name))
	})
	if q.Limit > 0 && len(ordered) > q.Limit {
		out.Truncated = true
		ordered = ordered[:q.Limit]
	}
	out.Series = make([]Series, len(ordered))
	for i, g := range ordered {
		points := make([]Point, n)
		for j := range g.buckets {
			b := &g.buckets[j]
			points[j].Count = b.count
			if b.numeric > 0 || (q.Agg.Func == AggCount && b.count > 0) {
				points[j].Value = b.result(q.Agg.Func, "").Value
				points[j].Valid = true
			}
		}
		out.Series[i] = Series{Group: g.name, Points: points}
	}
	return out, nil
}

func computeAgg(spans []model.Span, agg *AggStage, maxGroups, limit int) ([]GroupResult, error) {
	if len(spans) == 0 {
		return []GroupResult{}, nil
	}
	if maxGroups < 1 {
		return nil, ErrGroupLimitExceeded
	}
	normGroupBy := index.NormalizeTerm(agg.GroupBy)
	normField := index.NormalizeTerm(agg.Field)
	switch normGroupBy {
	case "":
		var b aggBucket
		if normField == "duration" && agg.Func >= AggP50 && agg.Func <= AggP99 {
			b.vals = make([]float64, 0, len(spans))
		}
		for i := range spans {
			b.add(&spans[i], agg.Func, normField)
		}
		return []GroupResult{b.result(agg.Func, "")}, nil
	case "trace_id", "traceid":
		return groupSpans(spans, agg.Func, normField, maxGroups, limit, func(s *model.Span) model.TraceID {
			return s.TraceID
		}, model.TraceID.String, func(a, b model.TraceID) int { return bytes.Compare(a[:], b[:]) })
	case "span_id", "spanid":
		return groupSpans(spans, agg.Func, normField, maxGroups, limit, func(s *model.Span) model.SpanID {
			return s.SpanID
		}, model.SpanID.String, func(a, b model.SpanID) int { return bytes.Compare(a[:], b[:]) })
	case "parent_span_id", "parentspanid":
		return groupSpans(spans, agg.Func, normField, maxGroups, limit, func(s *model.Span) model.SpanID {
			return s.ParentSpanID
		}, model.SpanID.String, func(a, b model.SpanID) int { return bytes.Compare(a[:], b[:]) })
	default:
		return groupSpans(spans, agg.Func, normField, maxGroups, limit, func(s *model.Span) string {
			key, _ := spanStringField(s, normGroupBy)
			return key
		}, func(k string) string { return k }, cmp.Compare[string])
	}
}

func groupSpans[K comparable](spans []model.Span, fn AggFunc, field string, maxGroups, limit int, keyFor func(*model.Span) K, format func(K) string, compare func(K, K) int) ([]GroupResult, error) {
	if fn == AggCount {
		return groupCounts(spans, maxGroups, limit, keyFor, format, compare)
	}
	buckets := make(map[K]*aggBucket)
	for i := range spans {
		key := keyFor(&spans[i])
		b := buckets[key]
		if b == nil {
			if len(buckets) >= maxGroups {
				return nil, ErrGroupLimitExceeded
			}
			b = &aggBucket{}
			buckets[key] = b
		}
		b.add(&spans[i], fn, field)
	}
	if useTopGroups(limit, len(buckets)) {
		type entry struct {
			key   K
			value float64
			count int
		}
		order := func(a, b entry) int {
			if c := cmp.Compare(b.value, a.value); c != 0 {
				return c
			}
			return compare(a.key, b.key)
		}
		top := make([]entry, 0, limit)
		for k, b := range buckets {
			r := b.result(fn, "")
			e := entry{k, r.Value, r.Count}
			if len(top) == limit && order(e, top[limit-1]) >= 0 {
				continue
			}
			top = insertTop(top, e, order)
		}
		out := make([]GroupResult, len(top))
		for i, e := range top {
			out[i] = GroupResult{Group: format(e.key), Count: e.count, Value: e.value}
		}
		return out, nil
	}
	out := make([]GroupResult, 0, len(buckets))
	for k, b := range buckets {
		out = append(out, b.result(fn, format(k)))
	}

	sortGroups(out)
	return out, nil
}

func groupCounts[K comparable](spans []model.Span, maxGroups, limit int, keyFor func(*model.Span) K, format func(K) string, compare func(K, K) int) ([]GroupResult, error) {
	counts := make(map[K]int)
	for i := range spans {
		counts[keyFor(&spans[i])]++
		if len(counts) > maxGroups {
			return nil, ErrGroupLimitExceeded
		}
	}
	if useTopGroups(limit, len(counts)) {
		type entry struct {
			key K
			n   int
		}
		order := func(a, b entry) int {
			if a.n != b.n {
				return cmp.Compare(b.n, a.n)
			}
			return compare(a.key, b.key)
		}
		top := make([]entry, 0, limit)
		for k, n := range counts {
			e := entry{k, n}
			if len(top) == limit && order(e, top[limit-1]) >= 0 {
				continue
			}
			top = insertTop(top, e, order)
		}
		out := make([]GroupResult, len(top))
		for i, e := range top {
			out[i] = GroupResult{Group: format(e.key), Count: e.n, Value: float64(e.n)}
		}
		return out, nil
	}
	out := make([]GroupResult, 0, len(counts))
	for k, n := range counts {
		out = append(out, GroupResult{Group: format(k), Count: n, Value: float64(n)})
	}
	sortGroups(out)
	return out, nil
}

func useTopGroups(limit, groups int) bool {
	return limit > 0 && limit <= 64 && limit < groups/2
}

// The caller has checked that e belongs in the best cap(top) entries.
func insertTop[T any](top []T, e T, order func(T, T) int) []T {
	pos, _ := slices.BinarySearchFunc(top, e, order)
	if len(top) < cap(top) {
		top = top[:len(top)+1]
	}
	copy(top[pos+1:], top[pos:])
	top[pos] = e
	return top
}

func sortGroups(out []GroupResult) {
	slices.SortFunc(out, func(a, b GroupResult) int {
		if order := cmp.Compare(b.Value, a.Value); order != 0 {
			return order
		}
		return cmp.Compare(a.Group, b.Group)
	})
}

func Percentile(vals []float64, p float64) float64 {
	return percentileInPlace(slices.Clone(vals), p)
}

func percentileInPlace(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if math.IsNaN(p) {
		return math.NaN()
	}
	if len(vals) == 1 {
		return vals[0]
	}
	p = min(max(p, 0), 100)
	rank := (p / 100.0) * float64(len(vals)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	var upper float64
	if len(vals) <= 32 || slices.ContainsFunc(vals, func(v float64) bool {
		return math.IsNaN(v) || v == 0 && math.Signbit(v)
	}) {
		slices.Sort(vals)
		upper = vals[hi]
	} else {
		selectRank(vals, lo)
		if hi != lo {
			upper = slices.Min(vals[hi:])
		}
	}
	if lo == hi {
		return vals[lo]
	}
	frac := rank - float64(lo)
	return vals[lo]*(1-frac) + upper*frac
}

func selectRank(vals []float64, k int) {
	budget := 4 * len(vals)
	for len(vals) > 32 && budget >= len(vals) {
		budget -= len(vals)
		pivot := vals[len(vals)/2]
		left, right := 0, len(vals)
		for i := 0; i < right; {
			switch {
			case vals[i] < pivot:
				vals[left], vals[i] = vals[i], vals[left]
				left++
				i++
			case vals[i] > pivot:
				right--
				vals[right], vals[i] = vals[i], vals[right]
			default:
				i++
			}
		}
		switch {
		case k < left:
			vals = vals[:left]
		case k >= right:
			vals = vals[right:]
			k -= right
		default:
			return
		}
	}
	slices.Sort(vals)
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
