package query

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

func (e *Executor) activeSummary() (model.SummaryData, bool, error) {
	sr, ok := e.store.(spanSummaryReader)
	if !ok {
		return model.SummaryData{}, false, nil
	}
	return sr.ArchiveSummaryData()
}

func summaryOverlapsSpanQuery(summary *model.SummaryData, minTime, maxTime int64) bool {
	if minTime != 0 && minTime > summary.WindowEnd {
		return false
	}
	if maxTime != 0 && maxTime < summary.WindowStart {
		return false
	}
	return true
}

func summaryOverlapsBucketQuery(summary *model.SummaryData, minTime, maxTime int64) bool {
	return minTime <= summary.WindowEnd && maxTime > summary.WindowStart
}

func isPercentileAgg(fn AggFunc) bool {
	return fn >= AggP50 && fn <= AggP99
}

func aggPercentileValue(fn AggFunc) float64 {
	switch fn {
	case AggP50:
		return 50
	case AggP90:
		return 90
	case AggP95:
		return 95
	case AggP99:
		return 99
	default:
		return 0
	}
}

func summaryQuerySupported(plan *ExecutionPlan) bool {
	if plan == nil || plan.Query == nil || plan.Query.Agg == nil || plan.NeedsPostFilter {
		return false
	}
	if !summaryExprSupported(plan.IndexExpr) {
		return false
	}
	agg := plan.Query.Agg
	switch index.NormalizeTerm(agg.GroupBy) {
	case "", "service", "service.name", "name", "route", "attr.route", "status":
	default:
		return false
	}
	field := index.NormalizeTerm(agg.Field)
	if agg.Func == AggCount {
		return field == "" || field == "duration"
	}
	return field == "duration"
}

func summaryExprSupported(expr *index.Expr) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case index.ExprEq:
		switch index.NormalizeTerm(expr.Field) {
		case "service", "service.name", "name", "route", "attr.route", "status":
			return true
		default:
			return false
		}
	case index.ExprAnd, index.ExprOr:
		for i := range expr.Children {
			if !summaryExprSupported(&expr.Children[i]) {
				return false
			}
		}
		return true
	case index.ExprNot:
		return len(expr.Children) == 1 && summaryExprSupported(&expr.Children[0])
	default:
		return false
	}
}

func matchSummaryBucket(b *model.SummaryBucket, expr *index.Expr) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case index.ExprEq:
		want := index.NormalizeTerm(expr.Value)
		switch index.NormalizeTerm(expr.Field) {
		case "service", "service.name":
			return index.NormalizeTerm(b.Service) == want
		case "name":
			return index.NormalizeTerm(b.Name) == want
		case "route", "attr.route":
			return slices.ContainsFunc(b.Routes, func(r string) bool {
				return index.NormalizeTerm(r) == want
			})
		case "status":
			return index.NormalizeTerm(b.Status.String()) == want
		default:
			return false
		}
	case index.ExprAnd:
		for i := range expr.Children {
			if !matchSummaryBucket(b, &expr.Children[i]) {
				return false
			}
		}
		return true
	case index.ExprOr:
		for i := range expr.Children {
			if matchSummaryBucket(b, &expr.Children[i]) {
				return true
			}
		}
		return false
	case index.ExprNot:
		return len(expr.Children) == 1 && !matchSummaryBucket(b, &expr.Children[0])
	default:
		return false
	}
}

func summaryBucketGroup(b *model.SummaryBucket, normGroupBy string) string {
	switch normGroupBy {
	case "":
		return ""
	case "service", "service.name":
		return b.Service
	case "name":
		return b.Name
	case "route", "attr.route":
		if len(b.Routes) > 0 {
			return b.Routes[0]
		}
		return ""
	case "status":
		return b.Status.String()
	default:
		return ""
	}
}

type summaryAggAccum struct {
	count       int
	sumNS       float64
	minNS       int64
	maxNS       int64
	histBins    map[int32]int
	exactVals   []float64
	usedOmitted bool
	relError    float64
}

func (a *summaryAggAccum) addBucket(b *model.SummaryBucket, needHist bool) {
	if b.SpanCount <= 0 {
		return
	}
	if a.count == 0 {
		a.minNS = b.DurationMinNS
		a.maxNS = b.DurationMaxNS
	} else {
		a.minNS = min(a.minNS, b.DurationMinNS)
		a.maxNS = max(a.maxNS, b.DurationMaxNS)
	}
	a.count += b.SpanCount
	a.sumNS += b.DurationSumNS
	if needHist {
		if !a.usedOmitted && len(a.exactVals) > 0 {
			if a.histBins == nil {
				a.histBins = make(map[int32]int, len(a.exactVals)+len(b.HistBins))
			}
			for _, v := range a.exactVals {
				a.histBins[model.HistBinIndex(int64(v), a.relError)]++
			}
			a.exactVals = nil
		}
		if a.histBins == nil {
			a.histBins = make(map[int32]int, len(b.HistBins))
		}
		for _, hb := range b.HistBins {
			if hb.Count > 0 {
				a.histBins[hb.Bucket] += hb.Count
			}
		}
	}
	a.usedOmitted = true
}

func (a *summaryAggAccum) addSpan(sp *model.Span, needHist bool) {
	dur := sp.DurationNanos()
	if a.count == 0 {
		a.minNS = dur
		a.maxNS = dur
	} else {
		a.minNS = min(a.minNS, dur)
		a.maxNS = max(a.maxNS, dur)
	}
	a.count++
	a.sumNS += float64(dur)
	if needHist {
		if a.usedOmitted {
			if a.histBins == nil {
				a.histBins = make(map[int32]int)
			}
			a.histBins[model.HistBinIndex(dur, a.relError)]++
		} else {
			a.exactVals = append(a.exactVals, float64(dur))
		}
	}
}

func (a *summaryAggAccum) groupResult(fn AggFunc, key string) GroupResult {
	res := GroupResult{Group: key, Count: a.count}
	if a.count == 0 {
		return res
	}
	switch fn {
	case AggCount:
		res.Value = float64(a.count)
	case AggSum:
		res.Value = a.sumNS
	case AggAvg:
		res.Value = a.sumNS / float64(a.count)
	case AggMin:
		res.Value = float64(a.minNS)
	case AggMax:
		res.Value = float64(a.maxNS)
	case AggP50, AggP90, AggP95, AggP99:
		if !a.usedOmitted {
			res.Value = percentileInPlace(a.exactVals, aggPercentileValue(fn))
			return res
		}
		val, lo, hi := histPercentileBounds(a.histBins, a.minNS, a.maxNS, a.relError, aggPercentileValue(fn))
		res.Value = val
		res.ApproxLow = lo
		res.ApproxHigh = hi
		res.ApproxRelError = a.relError
		res.HasBounds = true
	}
	return res
}

func histPercentileBounds(bins map[int32]int, minNS, maxNS int64, relError, p float64) (val, lo, hi float64) {
	if len(bins) == 0 {
		return 0, 0, 0
	}
	sorted := make([]model.HistBin, 0, len(bins))
	total := 0
	for b, c := range bins {
		if c > 0 {
			sorted = append(sorted, model.HistBin{Bucket: b, Count: c})
			total += c
		}
	}
	if total == 0 {
		return 0, 0, 0
	}
	slices.SortFunc(sorted, func(a, b model.HistBin) int {
		return cmp.Compare(a.Bucket, b.Bucket)
	})

	p = min(max(p, 0), 100)
	rank := (p / 100.0) * float64(total-1)
	loIdx := int(math.Floor(rank))
	hiIdx := int(math.Ceil(rank))
	frac := rank - float64(loIdx)

	bucketAt := func(target int) int32 {
		cum := 0
		for _, hb := range sorted {
			cum += hb.Count
			if target < cum {
				return hb.Bucket
			}
		}
		return sorted[len(sorted)-1].Bucket
	}

	bLo := bucketAt(loIdx)
	bHi := bucketAt(hiIdx)
	lo1, hi1 := model.HistBinBounds(bLo, relError)
	lo2, hi2 := model.HistBinBounds(bHi, relError)

	lo = lo1*(1-frac) + lo2*frac
	hi = hi1*(1-frac) + hi2*frac
	if lo < float64(minNS) {
		lo = float64(minNS)
	}
	if hi > float64(maxNS) {
		hi = float64(maxNS)
	}
	if lo > hi {
		lo = hi
	}
	val = 0.5 * (lo + hi)
	return val, lo, hi
}

func (e *Executor) executeSummarizedAgg(plan *ExecutionPlan, opts ExecOptions, summary *model.SummaryData, maxGroups int) (*Result, error) {
	if !summaryQuerySupported(plan) {
		return nil, ErrSummaryQueryUnsupported
	}
	if maxGroups < 1 {
		return nil, ErrGroupLimitExceeded
	}
	agg := plan.Query.Agg
	normGroupBy := index.NormalizeTerm(agg.GroupBy)
	needHist := isPercentileAgg(agg.Func)

	const minuteNS = int64(time.Minute)
	accums := make(map[string]*summaryAggAccum)
	matched := 0
	anyApprox := false

	getAccum := func(key string) (*summaryAggAccum, error) {
		a := accums[key]
		if a == nil {
			if len(accums) >= maxGroups {
				return nil, ErrGroupLimitExceeded
			}
			a = &summaryAggAccum{relError: summary.RelError}
			accums[key] = a
		}
		return a, nil
	}

	// SummaryBuckets contain only omitted routine spans, all strictly inside [WindowStart, WindowEnd]
	// and never crossing minute boundaries.
	for i := range summary.Buckets {
		b := &summary.Buckets[i]
		bStart := b.MinuteNS
		bEnd := b.MinuteNS + minuteNS - 1
		if opts.MaxTime != 0 && bStart > opts.MaxTime {
			continue
		}
		if opts.MinTime != 0 && bEnd < opts.MinTime {
			continue
		}
		if (opts.MinTime != 0 && opts.MinTime > bStart && opts.MinTime <= bEnd) ||
			(opts.MaxTime != 0 && opts.MaxTime >= bStart && opts.MaxTime < bEnd) {
			return nil, ErrSummaryQueryUnsupported
		}
		if !matchSummaryBucket(b, plan.IndexExpr) {
			continue
		}
		key := summaryBucketGroup(b, normGroupBy)
		a, err := getAccum(key)
		if err != nil {
			return nil, err
		}
		a.addBucket(b, needHist)
		matched += b.SpanCount
		if needHist && b.SpanCount > 0 {
			anyApprox = true
		}
	}

	retained, err := e.store.QuerySpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
	if err != nil {
		return nil, err
	}
	for i := range retained {
		sp := &retained[i]
		if opts.MinTime != 0 && sp.EndTime < opts.MinTime && sp.StartTime < opts.MinTime {
			continue
		}
		if opts.MaxTime != 0 && sp.StartTime > opts.MaxTime {
			continue
		}
		var key string
		if normGroupBy != "" {
			key, _ = spanStringField(sp, normGroupBy)
		}
		a, err := getAccum(key)
		if err != nil {
			return nil, err
		}
		a.addSpan(sp, needHist)
		matched++
	}

	groups := make([]GroupResult, 0, len(accums))
	for k, a := range accums {
		if a.count == 0 {
			continue
		}
		groups = append(groups, a.groupResult(agg.Func, k))
	}
	sortGroups(groups)
	if plan.Query.Limit > 0 && len(groups) > plan.Query.Limit {
		groups = groups[:plan.Query.Limit]
	}
	res := &Result{
		Groups:        groups,
		Matched:       matched,
		Summarized:    true,
		Approximate:   anyApprox,
		SummaryWindow: &[2]int64{summary.WindowStart, summary.WindowEnd},
	}
	if anyApprox {
		res.ApproxRelError = summary.RelError
	}
	return res, nil
}

func (e *Executor) executeSummarizedBucketed(plan *ExecutionPlan, opts ExecOptions, summary *model.SummaryData, first int64, n int) (*Result, error) {
	q := plan.Query
	step := int64(q.Bucket)
	const minuteNS = int64(time.Minute)
	if !summaryQuerySupported(plan) || step < minuteNS || step%minuteNS != 0 {
		return nil, ErrSummaryQueryUnsupported
	}

	groupBy := index.NormalizeTerm(q.Agg.GroupBy)
	needHist := isPercentileAgg(q.Agg.Func)

	type group struct {
		name    string
		count   int
		buckets []summaryAggAccum
	}
	newBuckets := func() []summaryAggAccum {
		bs := make([]summaryAggAccum, n)
		for i := range bs {
			bs[i].relError = summary.RelError
		}
		return bs
	}
	groups := make(map[string]*group)
	labelBytes := 0
	if groupBy == "" {
		groups[""] = &group{buckets: newBuckets()}
	}
	getGroup := func(key string) (*group, error) {
		g := groups[key]
		if g == nil {
			if len(groups) >= maxBucketSeries || (opts.MaxGroups > 0 && len(groups) >= opts.MaxGroups) {
				return nil, ErrGroupLimitExceeded
			}
			labelBytes += len(key)
			if (len(groups)+1)*n > maxBucketCells || labelBytes > 1<<20 {
				return nil, ErrBucketLimit
			}
			g = &group{name: key, buckets: newBuckets()}
			groups[key] = g
		}
		return g, nil
	}

	out := &Result{
		BucketStart:   first * step,
		BucketCount:   n,
		Summarized:    true,
		SummaryWindow: &[2]int64{summary.WindowStart, summary.WindowEnd},
	}

	for i := range summary.Buckets {
		b := &summary.Buckets[i]
		bStart := b.MinuteNS
		bEnd := b.MinuteNS + minuteNS
		if bEnd <= opts.MinTime || bStart >= opts.MaxTime {
			continue
		}
		if bStart < opts.MinTime || bEnd > opts.MaxTime {
			return nil, ErrSummaryQueryUnsupported
		}
		if !matchSummaryBucket(b, plan.IndexExpr) {
			continue
		}
		key := summaryBucketGroup(b, groupBy)
		g, err := getGroup(key)
		if err != nil {
			return nil, err
		}
		idx := b.MinuteNS/step - first
		g.buckets[idx].addBucket(b, needHist)
		g.count += b.SpanCount
		out.Matched += b.SpanCount
		if needHist && b.SpanCount > 0 {
			out.Approximate = true
			out.ApproxRelError = summary.RelError
		}
	}

	retained, err := e.store.QuerySpans(opts.MinTime, opts.MaxTime, plan.IndexExpr)
	if err != nil {
		return nil, err
	}
	for i := range retained {
		sp := &retained[i]
		if sp.StartTime < opts.MinTime || sp.StartTime >= opts.MaxTime {
			continue
		}
		var key string
		if groupBy != "" {
			key, _ = spanStringField(sp, groupBy)
		}
		g, err := getGroup(key)
		if err != nil {
			return nil, err
		}
		idx := sp.StartTime/step - first
		g.buckets[idx].addSpan(sp, needHist)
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
			a := &g.buckets[j]
			points[j].Count = a.count
			if a.count > 0 {
				gr := a.groupResult(q.Agg.Func, "")
				points[j].Value = gr.Value
				points[j].Valid = true
				if gr.HasBounds {
					points[j].ApproxLow = gr.ApproxLow
					points[j].ApproxHigh = gr.ApproxHigh
					points[j].HasBounds = true
				}
			}
		}
		out.Series[i] = Series{Group: g.name, Points: points}
	}
	return out, nil
}
