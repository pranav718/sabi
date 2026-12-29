package query

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
)

func TestPercentileMatchesSort(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 17))
	for _, size := range []int{1, 2, 31, 32, 33, 100, 101, 4096} {
		vals := make([]float64, size)
		for _, pattern := range []string{"random", "ties", "constant", "increasing", "decreasing", "signed-zero", "special"} {
			for i := range vals {
				switch pattern {
				case "random":
					vals[i] = rng.NormFloat64()
				case "ties":
					vals[i] = float64(rng.IntN(7))
				case "constant":
					vals[i] = 7
				case "increasing":
					vals[i] = float64(i)
				case "decreasing":
					vals[i] = float64(-i)
				case "signed-zero":
					vals[i] = math.Copysign(0, float64(i%3-1))
				case "special":
					vals[i] = []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0, math.Copysign(0, -1)}[i%5]
				}
			}
			original := slices.Clone(vals)
			sorted := slices.Clone(vals)
			slices.Sort(sorted)
			for _, p := range []float64{-1, 0, 1, 25, 50, 73.25, 90, 95, 99, 100, 101} {
				rank := min(max(p, 0), 100) / 100 * float64(size-1)
				lo, hi := int(math.Floor(rank)), int(math.Ceil(rank))
				want := sorted[lo]
				if lo != hi {
					frac := rank - float64(lo)
					want = sorted[lo]*(1-frac) + sorted[hi]*frac
				}
				got := Percentile(vals, p)
				if math.Float64bits(got) != math.Float64bits(want) && !(math.IsNaN(got) && math.IsNaN(want)) {
					t.Fatalf("%s n=%d p=%v got %v, want %v", pattern, size, p, got, want)
				}
			}
			for i := range vals {
				if math.Float64bits(vals[i]) != math.Float64bits(original[i]) {
					t.Fatalf("Percentile changed input at %d", i)
				}
			}
		}
	}
}

func TestAggregateSparseValues(t *testing.T) {
	spans := queryTestStore{
		{ServiceName: "a", Attributes: []model.Attribute{model.IntAttr("size", -9)}},
		{ServiceName: "a", Attributes: []model.Attribute{model.StringAttr("SIZE", "-3")}},
		{ServiceName: "a", Attributes: []model.Attribute{model.StringAttr("size", "invalid")}},
		{ServiceName: "a"},
		{ServiceName: "b", Attributes: []model.Attribute{model.BoolAttr("size", true)}},
	}
	for _, tc := range []struct {
		fn   string
		want float64
	}{
		{"sum", -12}, {"avg", -6}, {"min", -9}, {"max", -3}, {"p50", -6},
	} {
		q := "| " + tc.fn + "(attr.size) by service"
		got, err := NewExecutor(spans).Execute(q, ExecOptions{})
		want := []GroupResult{{Group: "b", Count: 1}, {Group: "a", Count: 4, Value: tc.want}}
		if err != nil || got.Matched != len(spans) || !slices.Equal(got.Groups, want) {
			t.Fatalf("%s got %+v, %v, want %+v", q, got, err, want)
		}
	}
	for _, q := range []string{"| count()", "| avg(size)", "| p99(duration) by service"} {
		got, err := NewExecutor(queryTestStore(nil)).Execute(q, ExecOptions{})
		if err != nil || got.Groups == nil || len(got.Groups) != 0 || got.Matched != 0 {
			t.Fatalf("%s on empty store got %+v, %v", q, got, err)
		}
	}
}

func TestAggregateIDTiesAndLimit(t *testing.T) {
	spans := queryTestStore{
		{TraceID: model.TraceID{2}, SpanID: model.SpanID{4}, ParentSpanID: model.SpanID{6}},
		{TraceID: model.TraceID{1}, SpanID: model.SpanID{3}, ParentSpanID: model.SpanID{5}},
	}
	for field, key := range map[string]string{
		"trace_id": spans[1].TraceID.String(), "traceid": spans[1].TraceID.String(),
		"span_id": spans[1].SpanID.String(), "spanid": spans[1].SpanID.String(),
		"parent_span_id": spans[1].ParentSpanID.String(), "parentspanid": spans[1].ParentSpanID.String(),
	} {
		q := "| count() by " + field + " | limit 1"
		exec := NewExecutor(spans)
		got, err := exec.Execute(q, ExecOptions{MaxGroups: 2})
		want := []GroupResult{{Group: key, Count: 1, Value: 1}}
		if err != nil || got.Matched != 2 || !slices.Equal(got.Groups, want) {
			t.Fatalf("%s got %+v, %v, want %+v", q, got, err, want)
		}
		if got, err := exec.Execute(q, ExecOptions{MaxGroups: 1}); got != nil || !errors.Is(err, ErrGroupLimitExceeded) {
			t.Fatalf("%s got %+v, %v, want group limit error", q, got, err)
		}
	}
}

func TestAggregateNonFiniteOrder(t *testing.T) {
	spans := queryTestStore{}
	for _, v := range []struct {
		name  string
		value float64
	}{{"z", math.NaN()}, {"b", 3}, {"a", 3}, {"n", math.NaN()}, {"c", math.Inf(-1)}} {
		spans = append(spans, model.Span{ServiceName: v.name, Attributes: []model.Attribute{model.FloatAttr("size", v.value)}})
	}
	got, err := NewExecutor(spans).Execute("| sum(size) by service", ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, g := range got.Groups {
		names = append(names, g.Group)
	}
	if !slices.Equal(names, []string{"a", "b", "c", "n", "z"}) {
		t.Fatal(names)
	}
}

func TestAttributeOrder(t *testing.T) {
	s := model.Span{Attributes: []model.Attribute{model.StringAttr(" Route ", "first"), model.StringAttr("route", "second"), model.IntAttr("SIZE", 4), model.IntAttr("size", 9)}}
	if got, ok := spanStringField(&s, "attr.route"); !ok || got != "first" {
		t.Fatal(got)
	}
	if got, ok := spanNumericField(&s, "size"); !ok || got.value != 4 {
		t.Fatal(got)
	}
	if !spanStringEquals(&s, "route", "second") {
		t.Fatal("equality must check all values")
	}
}

func FuzzAttributeKeyMatches(f *testing.F) {
	for _, pair := range [][2]string{{" Route ", "route"}, {"response.size", "route"}, {"ΔELTA", "δelta"}, {"", ""}, {"a", ""}, {"a\xff", "a"}} {
		f.Add(pair[0], pair[1])
	}
	f.Fuzz(func(t *testing.T, raw, requested string) {
		key := index.NormalizeTerm(requested)
		if attributeKeyMatches(raw, key) != (index.NormalizeTerm(raw) == key) {
			t.Fatalf("raw=%q key=%q", raw, key)
		}
	})
}

func TestGroupedCountMatchesFullSort(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 67))
	spans := make(queryTestStore, 8192)
	for i := range spans {
		s := &spans[i]
		s.ServiceName = fmt.Sprintf("svc-%d", rng.IntN(173))
		binary.BigEndian.PutUint64(s.TraceID[:8], uint64(rng.IntN(1200)))
		binary.BigEndian.PutUint64(s.SpanID[:], uint64(rng.IntN(850)))
		binary.BigEndian.PutUint64(s.ParentSpanID[:], uint64(rng.IntN(600)))
	}
	for _, field := range []string{"service", "trace_id", "span_id", "parent_span_id"} {
		counts := map[string]int{}
		for i := range spans {
			key, _ := spanStringField(&spans[i], field)
			counts[key]++
		}
		var want []GroupResult
		for k, v := range counts {
			want = append(want, GroupResult{Group: k, Count: v, Value: float64(v)})
		}
		slices.SortFunc(want, func(a, b GroupResult) int {
			if a.Count != b.Count {
				return b.Count - a.Count
			}
			return cmp.Compare(a.Group, b.Group)
		})
		for _, limit := range []int{0, 1, 3, 10, 63, 64, 65, len(want) / 2, len(want) - 1, len(want), len(want) + 1} {
			q := "| count() by " + field
			n := len(want)
			if limit > 0 {
				q += fmt.Sprintf(" | limit %d", limit)
				n = min(limit, n)
			}
			got, err := NewExecutor(spans).Execute(q, ExecOptions{MaxGroups: len(want)})
			if err != nil || got.Matched != len(spans) || !slices.Equal(got.Groups, want[:n]) {
				t.Fatalf("%s differs from reference, err=%v", q, err)
			}
			if _, err := NewExecutor(spans).Execute(q, ExecOptions{MaxGroups: len(want) - 1}); err != ErrGroupLimitExceeded {
				t.Fatalf("%s lost group cap: %v", q, err)
			}
		}
	}
}

func TestGroupedAggregatesMatchFullSort(t *testing.T) {
	var spans queryTestStore
	for i := range 150 {
		v := math.NaN()
		if i < 50 {
			v = []float64{math.Inf(-1), -1, 0, 1, math.Inf(1)}[i%5]
		}
		for j := range 1 + i%3 {
			spans = append(spans, model.Span{
				ServiceName: fmt.Sprintf("svc-%d", i), TraceID: model.TraceID{byte(i)},
				EndTime: int64(i%17 + j), Attributes: []model.Attribute{model.FloatAttr("special", v)},
			})
		}
	}
	exec := NewExecutor(spans)
	for _, agg := range []string{"avg(duration)", "sum(special)", "max(duration)", "p99(duration)", "min(missing)"} {
		for _, field := range []string{"service", "trace_id"} {
			raw := "| " + agg + " by " + field
			full, err := exec.Execute(raw, ExecOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, n := range []int{1, 10, 64, 65} {
				q := fmt.Sprintf("%s | limit %d", raw, n)
				got, err := exec.Execute(q, ExecOptions{})
				if err != nil || got.Matched != len(spans) || len(got.Groups) != n {
					t.Fatalf("%s got %+v, %v", q, got, err)
				}
				for i, g := range got.Groups {
					w := full.Groups[i]
					if g.Group != w.Group || g.Count != w.Count || cmp.Compare(g.Value, w.Value) != 0 {
						t.Fatalf("%s rank %d got %v want %v", q, i, g, w)
					}
				}
			}
		}
	}
}

func TestPreparedFilterParity(t *testing.T) {
	spans := benchmarkSpans()[:150]
	for _, q := range []string{
		`duration>30ms`, `duration=25`, `response.size<=20000`, `service="Checkout"`, `name~"GET cart"`,
		`route~"cart"`, `route~"!!!"`, `missing~"!!!"`, `status_msg~"timeout"`, `status=error`,
		`span_id!="not-an-id"`, `span_id="000000000000000A"`, `parent_span_id=0000000000000000`,
		`trace_id="00000000000000000000000000000001"`, `traceid!="00000000000000000000000000000002"`,
		`(service=auth OR duration>10ms) NOT route~"cart"`,
	} {
		tree, err := Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		pred := PrepareFilter(tree.Filter)
		for i := range spans {
			if pred(&spans[i]) != MatchSpan(&spans[i], tree.Filter) {
				t.Fatalf("query %s span %d", q, i)
			}
		}
	}
}

func TestPostFilterLimitsAndTotals(t *testing.T) {
	data := benchmarkSpans()
	exec := NewExecutor(batchStore{data})
	var want []model.Span
	for i := range data {
		if data[i].DurationNanos() >= 20000000 {
			want = append(want, data[i])
		}
	}
	for _, q := range []string{"duration>=20ms | limit 3", "duration>=20ms | count()", "duration>=20ms | count() by service | limit 1"} {
		got, err := exec.Execute(q, ExecOptions{})
		if err != nil || got.Matched != len(want) {
			t.Fatalf("%s: matched %v err %v", q, got, err)
		}
		switch q {
		case "duration>=20ms | limit 3":
			if len(got.Spans) != 3 || cap(got.Spans) >= len(data) {
				t.Fatalf("len %d cap %d", len(got.Spans), cap(got.Spans))
			}
			for i := range got.Spans {
				if got.Spans[i].SpanID != want[i].SpanID {
					t.Fatal("lost input order")
				}
			}
		case "duration>=20ms | count()":
			if len(got.Groups) != 1 || got.Groups[0].Count != len(want) {
				t.Fatal(got.Groups)
			}
		default:
			counts := map[string]int{}
			for _, s := range want {
				counts[s.ServiceName]++
			}
			if len(got.Groups) != 1 || got.Groups[0].Count != counts[got.Groups[0].Group] {
				t.Fatal(got.Groups)
			}
		}
	}
}

type projectionStore struct {
	queryTestStore
	err error
}

func (s projectionStore) CountSpans(_, _ int64, _ *index.Expr) (int, error) {
	return len(s.queryTestStore), s.err
}

func (s projectionStore) SpanDurations(_, _ int64, _ *index.Expr) ([]float64, error) {
	vals := make([]float64, len(s.queryTestStore))
	for i := range vals {
		vals[i] = float64(s.queryTestStore[i].DurationNanos())
	}
	return vals, s.err
}

func TestProjectionRouting(t *testing.T) {
	spans := queryTestStore{{EndTime: 20}, {EndTime: 50}, {StartTime: 2, EndTime: 1}}
	fail := errors.New("projection failed")
	for _, rows := range []queryTestStore{nil, spans} {
		for _, q := range []string{
			"| count()", "| p50(duration)", "| p90(duration)", "| p95(duration)", "| p99(Duration) | limit 1",
			"| avg(duration)", "| sum(Duration)", "| min(duration)", "| max(duration)",
			"duration>20ns | count()", "duration>20ns | p99(duration)", "duration>=20ns | avg(duration)",
		} {
			want, err := NewExecutor(batchStore{rows}).Execute(q, ExecOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := NewExecutor(projectionStore{rows, nil}).Execute(q, ExecOptions{})
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s got %+v, %v want %+v", q, got, err, want)
			}
			if _, err := NewExecutor(projectionStore{rows, fail}).Execute(q, ExecOptions{}); !errors.Is(err, fail) {
				t.Fatalf("%s: got %v, want projection error", q, err)
			}
		}
	}
	for _, q := range []string{
		"| count() by service", "| p99(duration) by name", "| p99(attr.duration)", "| avg(attr.duration)",
		"duration>20 | count()", "duration>20ms | p99(duration) by name", "duration>20ms duration<25ms | count()",
		"duration>9007199254740992ns | count()", "duration>-9007199254740992ns | sum(duration)",
	} {
		if _, err := NewExecutor(projectionStore{slices.Clone(spans), fail}).Execute(q, ExecOptions{}); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestDurationProjectionPrecision(t *testing.T) {
	rows := queryTestStore{
		{EndTime: 20}, {EndTime: 50}, {StartTime: 2, EndTime: 1},
		{EndTime: 1<<53 - 1}, {EndTime: 1 << 53}, {EndTime: 1<<53 + 1}, {EndTime: math.MaxInt64},
	}
	full := NewExecutor(batchStore{rows})
	for _, op := range []string{"=", "!=", ">", ">=", "<", "<="} {
		for _, cutoff := range []int64{-1<<53 + 1, 0, 20, 1<<53 - 1, 1 << 53, 1<<53 + 1, math.MaxInt64} {
			for _, agg := range []string{"count()", "sum(duration)", "avg(duration)", "min(duration)", "max(duration)", "p99(duration)"} {
				q := fmt.Sprintf("duration%s%dns | %s", op, cutoff, agg)
				want, err := full.Execute(q, ExecOptions{})
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				got, err := NewExecutor(projectionStore{slices.Clone(rows), nil}).Execute(q, ExecOptions{})
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("%s got %+v err %v want %+v", q, got, err, want)
				}
			}
		}
	}
}

func TestQueryAuditRegressions(t *testing.T) {
	// 1. Numeric equality matches float scientific notation and int vs float formatting.
	spans := queryTestStore{
		{ServiceName: "api", Attributes: []model.Attribute{model.FloatAttr("latency", 1000000), model.IntAttr("retries", 1), model.IntAttr("temp", -10)}},
		{ServiceName: "api", Attributes: []model.Attribute{model.FloatAttr("latency", 500), model.IntAttr("temp", 5)}, StartTime: 0, EndTime: 95_000_000_000},
	}
	for _, tc := range []struct {
		q    string
		want int
	}{
		{"latency = 1000000", 1},
		{"retries = 1.0", 1},
		{"retries != 1.0", 1},
		{"temp < -5", 1},
		{"temp = -10", 1},
		{"duration > 1m30s", 1},
	} {
		res, err := NewExecutor(queryTestStore(slices.Clone(spans))).Execute(tc.q, ExecOptions{})
		if err != nil {
			t.Fatalf("%q: %v", tc.q, err)
		}
		if len(res.Spans) != tc.want {
			t.Fatalf("%q: got %d spans, want %d", tc.q, len(res.Spans), tc.want)
		}
	}

	// 2. Zero trace_id is not routed to bloom-pruned FindTrace.
	qZero, err := Parse("trace_id = 00000000000000000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	if plan := Plan(qZero); plan.TraceID != nil {
		t.Fatalf("expected nil Plan.TraceID for all-zero trace_id, got %s", plan.TraceID)
	}

	// 3. Percentile(NaN) returns NaN instead of panicking (including single-element slices).
	if got := Percentile([]float64{42}, math.NaN()); !math.IsNaN(got) {
		t.Fatalf("Percentile([42], NaN) = %v, want NaN", got)
	}
	if got := Percentile([]float64{1, 2, 3}, math.NaN()); !math.IsNaN(got) {
		t.Fatalf("Percentile(NaN) = %v, want NaN", got)
	}

	// Built-in span fields must not be shadowed by numeric attributes of the same name.
	shadowSpan := model.Span{
		ServiceName: "api",
		Name:        "404",
		Status:      model.StatusOk,
		Attributes:  []model.Attribute{model.IntAttr("status", 200), model.IntAttr("name", 200)},
	}
	qStatus, err := Parse("status = 200")
	if err != nil {
		t.Fatal(err)
	}
	if MatchSpan(&shadowSpan, qStatus.Filter) || PrepareFilter(qStatus.Filter)(&shadowSpan) {
		t.Fatal("status = 200 matched built-in status via attribute shadow")
	}
	qAttrStatus, err := Parse("attr.status = 200")
	if err != nil {
		t.Fatal(err)
	}
	if !MatchSpan(&shadowSpan, qAttrStatus.Filter) || !PrepareFilter(qAttrStatus.Filter)(&shadowSpan) {
		t.Fatal("attr.status = 200 should still match explicit attribute")
	}
	qName, err := Parse("name = 404")
	if err != nil {
		t.Fatal(err)
	}
	if !MatchSpan(&shadowSpan, qName.Filter) || !PrepareFilter(qName.Filter)(&shadowSpan) {
		t.Fatal("name = 404 failed due to numeric name attribute shadow")
	}

	// 4. min()/max() are order-independent with NaN.
	nanFirst := queryTestStore{
		{ServiceName: "a", Attributes: []model.Attribute{model.FloatAttr("x", math.NaN())}},
		{ServiceName: "a", Attributes: []model.Attribute{model.FloatAttr("x", 10)}},
	}
	nanLast := queryTestStore{nanFirst[1], nanFirst[0]}
	for _, fn := range []string{"| min(x) by service", "| max(x) by service"} {
		r1, err := NewExecutor(nanFirst).Execute(fn, ExecOptions{})
		if err != nil || len(r1.Groups) != 1 || !math.IsNaN(r1.Groups[0].Value) {
			t.Fatalf("%s nanFirst: %+v err=%v", fn, r1, err)
		}
		r2, err := NewExecutor(nanLast).Execute(fn, ExecOptions{})
		if err != nil || len(r2.Groups) != 1 || !math.IsNaN(r2.Groups[0].Value) {
			t.Fatalf("%s nanLast: %+v err=%v", fn, r2, err)
		}
	}

	// 5. Reject duplicate/misordered limit stages and oversized unparenthesized chains.
	for _, bad := range []string{
		"service = api | limit 5 | limit 10",
		"service = api | limit 5 | count() by service",
		strings.Repeat("a = 1 ", maxFilterNodes),
	} {
		if _, err := Parse(bad); err == nil {
			t.Fatalf("expected syntax error for %q", bad[:min(len(bad), 40)])
		}
	}
}

func TestExactIntegerFilters(t *testing.T) {
	const n = 1<<53 + 1
	s := model.Span{EndTime: n, Attributes: []model.Attribute{
		model.IntAttr("size", n), model.IntAttr("low", math.MinInt64), model.StringAttr("str", "9007199254740993"),
	}}
	for raw, want := range map[string]bool{
		"duration>9007199254740992ns": true, "duration=9007199254740992": false,
		"size=9007199254740992": false, "size!=9007199254740992": true, "size=9007199254740993.0": true,
		"size>9007199254740992.5": true, "str>9007199254740992": true,
		"low=-9223372036854775807": false, "low>-9223372036854775809": true,
	} {
		q, err := Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if MatchSpan(&s, q.Filter) != want || PrepareFilter(q.Filter)(&s) != want {
			t.Errorf("%s: want %v", raw, want)
		}
	}
}
