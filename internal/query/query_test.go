package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

var _ SpanStore = (*storage.Engine)(nil)

func TestLexer(t *testing.T) {
	input := `service="checkout" status!=ok duration>=200ms trace_id=0102030405060708090a0b0c0d0e0f10 | p99(duration) by route`
	tokens, err := Lex(input)
	if err != nil {
		t.Fatalf("Lex failed: %v", err)
	}

	wantKinds := []TokenKind{
		TokenIdent, TokenEq, TokenString,
		TokenIdent, TokenNeq, TokenIdent,
		TokenIdent, TokenGte, TokenDuration,
		TokenIdent, TokenEq, TokenIdent,
		TokenPipe,
		TokenIdent, TokenLParen, TokenIdent, TokenRParen,
		TokenIdent, TokenIdent,
		TokenEOF,
	}
	if len(tokens) != len(wantKinds) {
		t.Fatalf("len(tokens) = %d, want %d (%+v)", len(tokens), len(wantKinds), tokens)
	}
	for i, wk := range wantKinds {
		if tokens[i].Kind != wk {
			t.Fatalf("token[%d] kind = %d (%q), want %d", i, tokens[i].Kind, tokens[i].Text, wk)
		}
	}
	if tokens[0].Pos != 1 || tokens[1].Pos != 8 || tokens[2].Text != "checkout" {
		t.Fatalf("unexpected token positions: %+v", tokens[:3])
	}
	if tokens[8].Text != "200ms" || tokens[11].Text != "0102030405060708090a0b0c0d0e0f10" {
		t.Fatalf("unexpected duration/hex tokens: %+v %+v", tokens[8], tokens[11])
	}
}

func TestParserValid(t *testing.T) {
	cases := []struct {
		name  string
		query string
		check func(t *testing.T, q *Query)
	}{
		{
			name:  "empty",
			query: "",
			check: func(t *testing.T, q *Query) {
				if q.Filter != nil || q.Agg != nil || q.Limit != 0 {
					t.Fatalf("unexpected non-empty query: %+v", q)
				}
			},
		},
		{
			name:  "implicit-and-with-agg",
			query: `service="checkout" status=error duration>200ms | p99(duration) by route | limit 10`,
			check: func(t *testing.T, q *Query) {
				if q.Filter == nil {
					t.Fatal("expected filter")
				}
				if q.Agg == nil || q.Agg.Func != AggP99 || q.Agg.Field != "duration" || q.Agg.GroupBy != "route" {
					t.Fatalf("unexpected agg: %+v", q.Agg)
				}
				if q.Limit != 10 {
					t.Fatalf("limit = %d, want 10", q.Limit)
				}
			},
		},
		{
			name:  "precedence-or-and-not",
			query: `service=auth OR service=checkout AND NOT status=ok`,
			check: func(t *testing.T, q *Query) {
				top, ok := q.Filter.(*BinaryExpr)
				if !ok || top.Kind != FilterOr {
					t.Fatalf("expected top-level OR, got %T %+v", q.Filter, q.Filter)
				}
				right, ok := top.Right.(*BinaryExpr)
				if !ok || right.Kind != FilterAnd {
					t.Fatalf("expected right-hand AND, got %T", top.Right)
				}
				if _, ok := right.Right.(*NotExpr); !ok {
					t.Fatalf("expected NOT on right of AND, got %T", right.Right)
				}
			},
		},
		{
			name:  "parentheses-override-precedence",
			query: `(service=auth OR service=checkout) status=error`,
			check: func(t *testing.T, q *Query) {
				top, ok := q.Filter.(*BinaryExpr)
				if !ok || top.Kind != FilterAnd {
					t.Fatalf("expected top-level AND, got %T", q.Filter)
				}
				left, ok := top.Left.(*BinaryExpr)
				if !ok || left.Kind != FilterOr {
					t.Fatalf("expected left-hand OR, got %T", top.Left)
				}
			},
		},
		{
			name:  "count-no-args",
			query: `| count() by service`,
			check: func(t *testing.T, q *Query) {
				if q.Filter != nil || q.Agg == nil || q.Agg.Func != AggCount || q.Agg.GroupBy != "service" {
					t.Fatalf("unexpected query: %+v", q)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := Parse(tc.query)
			if err != nil {
				t.Fatalf("Parse(%q) failed: %v", tc.query, err)
			}
			tc.check(t, q)
		})
	}
}

func TestParserErrors(t *testing.T) {
	cases := []struct {
		name    string
		query   string
		wantPos int
	}{
		{name: "unterminated-string", query: `service="checkout`, wantPos: 9},
		{name: "missing-operator", query: `service "checkout"`, wantPos: 9},
		{name: "missing-value", query: `duration>`, wantPos: 10},
		{name: "missing-rparen", query: `(service=auth`, wantPos: 14},
		{name: "unknown-pipe-stage", query: `service=auth | median(duration)`, wantPos: 16},
		{name: "p99-missing-field", query: `| p99()`, wantPos: 7},
		{name: "join-key", query: "| join logs on service", wantPos: 16},
		{name: "join-aggregate", query: "| count() | join logs on trace_id", wantPos: 13},
		{name: "join-terminal", query: "| join logs on trace_id | limit 1", wantPos: 25},
		{name: "invalid-limit", query: `| limit 0`, wantPos: 9},
		{name: "unexpected-bang", query: `!status=ok`, wantPos: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.query)
			if err == nil {
				t.Fatalf("expected syntax error for %q", tc.query)
			}
			var se *SyntaxError
			if !errors.As(err, &se) {
				t.Fatalf("expected *SyntaxError, got %T: %v", err, err)
			}
			if se.Pos != tc.wantPos {
				t.Fatalf("error pos = %d, want %d (err=%v)", se.Pos, tc.wantPos, err)
			}
		})
	}

	deep := ""
	for i := 0; i < 80; i++ {
		deep += "("
	}
	deep += "service=a"
	for i := 0; i < 80; i++ {
		deep += ")"
	}
	if _, err := Parse(deep); err == nil {
		t.Fatal("expected error for excessive nesting depth")
	}
}

func TestPercentileCorrectness(t *testing.T) {
	vals := []float64{100, 10, 50, 20, 90, 30, 80, 40, 70, 60}
	if got := Percentile(vals, 50); math.Abs(got-55.0) > 1e-9 {
		t.Fatalf("p50 = %v, want 55.0", got)
	}
	if got := Percentile(vals, 90); math.Abs(got-91.0) > 1e-9 {
		t.Fatalf("p90 = %v, want 91.0", got)
	}
	if got := Percentile(vals, 99); math.Abs(got-99.1) > 1e-9 {
		t.Fatalf("p99 = %v, want 99.1", got)
	}
	if got := Percentile([]float64{42}, 99); got != 42 {
		t.Fatalf("single-val p99 = %v, want 42", got)
	}
	if got := Percentile(nil, 50); got != 0 {
		t.Fatalf("empty p50 = %v, want 0", got)
	}
}

func TestGroupByCap(t *testing.T) {
	dir := t.TempDir()
	eng, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	rng := rand.New(rand.NewPCG(1, 2))
	spans := make([]model.Span, 50)
	for i := range spans {
		var tid model.TraceID
		v1, v2 := rng.Uint64(), rng.Uint64()
		for j := 0; j < 8; j++ {
			tid[j] = byte(v1 >> (j * 8))
			tid[8+j] = byte(v2 >> (j * 8))
		}
		spans[i] = model.Span{
			TraceID:     tid,
			ServiceName: "checkout",
			Name:        "POST /orders",
			StartTime:   int64(1000 + i),
			EndTime:     int64(2000 + i),
		}
	}
	if err := eng.WriteSpans(context.Background(), spans); err != nil {
		t.Fatalf("WriteSpans failed: %v", err)
	}

	exec := NewExecutor(eng)
	_, err = exec.Execute(`| count() by trace_id`, ExecOptions{MaxGroups: 10})
	if !errors.Is(err, ErrGroupLimitExceeded) {
		t.Fatalf("err = %v, want %v", err, ErrGroupLimitExceeded)
	}
}

func TestExecutorMatchesBruteForce(t *testing.T) {
	dir := t.TempDir()
	eng, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	rng := rand.New(rand.NewPCG(99, 100))
	services := []string{"checkout", "auth", "payments", "gateway"}
	routes := []string{"/v1/orders", "/v1/pay", "/v1/verify"}
	statuses := []model.StatusCode{model.StatusOk, model.StatusError, model.StatusUnset}

	var targetTrace model.TraceID
	all := make([]model.Span, 0, 300)
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		batch := make([]model.Span, 100)
		for i := range batch {
			idx := batchIdx*100 + i
			var tid model.TraceID
			v1, v2 := rng.Uint64(), rng.Uint64()
			for j := 0; j < 8; j++ {
				tid[j] = byte(v1 >> (j * 8))
				tid[8+j] = byte(v2 >> (j * 8))
			}
			if idx == 42 {
				targetTrace = tid
			}
			if idx == 43 || idx == 142 {
				tid = targetTrace
			}
			durMs := int64(5 + (idx%50)*10)
			start := int64(1733400000000000000) + int64(idx)*1_000_000
			status := statuses[idx%len(statuses)]
			msg := ""
			if status == model.StatusError {
				msg = "upstream db timeout"
			}
			batch[i] = model.Span{
				TraceID:     tid,
				ServiceName: services[idx%len(services)],
				Name:        "POST " + routes[idx%len(routes)],
				StatusMsg:   msg,
				StartTime:   start,
				EndTime:     start + durMs*int64(time.Millisecond),
				Kind:        model.SpanKindServer,
				Status:      status,
				Attributes: []model.Attribute{
					model.StringAttr("route", routes[idx%len(routes)]),
					model.IntAttr("http.status_code", int64(200+(idx%4)*100)),
					model.StringAttr("request_id", fmt.Sprintf("req-%04d", idx)),
				},
			}
		}
		all = append(all, batch...)
		if err := eng.WriteSpans(context.Background(), batch); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
		if batchIdx < 2 {
			if err := eng.Flush(); err != nil {
				t.Fatalf("Flush failed: %v", err)
			}
		}
	}

	exec := NewExecutor(eng)
	queries := []string{
		`service="checkout"`,
		`service="checkout" status=error`,
		`service="checkout" status=error duration>200ms`,
		`(service=auth OR service=payments) NOT status=ok`,
		`name~"pay" http.status_code>=400`,
		`status_msg~"db timeout" duration>=100ms`,
		`service!=gateway duration<50ms`,
		fmt.Sprintf(`trace_id=%s`, targetTrace.String()),
		fmt.Sprintf(`trace_id=%s status=error`, targetTrace.String()),
		`request_id="req-0142"`,
	}

	for _, qs := range queries {
		q, err := Parse(qs)
		if err != nil {
			t.Fatalf("Parse(%q) failed: %v", qs, err)
		}
		res, err := exec.Execute(qs, ExecOptions{})
		if err != nil {
			t.Fatalf("Execute(%q) failed: %v", qs, err)
		}

		wantCount := 0
		for i := range all {
			if MatchSpan(&all[i], q.Filter) {
				wantCount++
			}
		}
		if res.Matched != wantCount || len(res.Spans) != wantCount {
			t.Fatalf("query %q: got %d spans, brute-force want %d", qs, res.Matched, wantCount)
		}
	}

	aggRes, err := exec.Execute(`service="checkout" | p99(duration) by route`, ExecOptions{})
	if err != nil {
		t.Fatalf("agg Execute failed: %v", err)
	}
	if len(aggRes.Groups) != 3 {
		t.Fatalf("expected 3 route groups, got %d", len(aggRes.Groups))
	}
	if aggRes.Groups[0].Value <= 0 {
		t.Fatalf("expected positive p99 duration, got %+v", aggRes.Groups[0])
	}
}

func TestQueryAcrossMemtableAndSegments(t *testing.T) {
	dir := t.TempDir()
	eng, err := storage.Open(dir, storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	segSpans := make([]model.Span, 20)
	for i := range segSpans {
		segSpans[i] = model.Span{
			ServiceName: "checkout",
			Name:        "POST /orders",
			StartTime:   int64(1000 + i),
			EndTime:     int64(1000 + i + 300_000_000),
			Status:      model.StatusError,
		}
	}
	if err := eng.WriteSpans(ctx, segSpans); err != nil {
		t.Fatalf("WriteSpans seg failed: %v", err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	memSpans := make([]model.Span, 15)
	for i := range memSpans {
		memSpans[i] = model.Span{
			ServiceName: "checkout",
			Name:        "POST /orders",
			StartTime:   int64(2000 + i),
			EndTime:     int64(2000 + i + 300_000_000),
			Status:      model.StatusError,
		}
	}
	if err := eng.WriteSpans(ctx, memSpans); err != nil {
		t.Fatalf("WriteSpans mem failed: %v", err)
	}

	exec := NewExecutor(eng)
	res, err := exec.Execute(`service="checkout" status=error duration>200ms | count() by service`, ExecOptions{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.Matched != 35 || len(res.Groups) != 1 || res.Groups[0].Value != 35 {
		t.Fatalf("got matched=%d groups=%+v, want 35 across segment + memtable", res.Matched, res.Groups)
	}
}

func TestSpanFieldRouting(t *testing.T) {
	eng, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	spans := []model.Span{
		{Name: "first", ServiceName: "checkout", StatusMsg: "DB Timeout", StartTime: 1, EndTime: 2, Attributes: []model.Attribute{model.StringAttr("severity", "warning")}},
		{Name: "second", ServiceName: "checkout", StatusMsg: "upstream DB timeout", StartTime: 3, EndTime: 7, Attributes: []model.Attribute{model.StringAttr("status_msg", "db timeout")}},
		{Name: "third", ServiceName: "billing", StartTime: 5, EndTime: 6},
	}
	if err := eng.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(eng)
	for _, tier := range []string{"active", "flushed"} {
		if tier == "flushed" {
			if err := eng.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		for _, tc := range []struct{ query, want string }{
			{`status_msg="db timeout"`, "first"},
			{`attr.status_msg="db timeout"`, "second"},
			{`service=checkout status_msg!="db timeout"`, "second"},
			{`status_msg=""`, "third"},
			{`severity=warning`, "first"},
			{`attr.severity=warning`, "first"},
			{`status_msg~"timeout" severity=warning`, "first"},
			{`NOT (status_msg="db timeout" OR service=billing)`, "second"},
		} {
			got, err := exec.Execute(tc.query, ExecOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(got.Spans) != 1 || got.Spans[0].Name != tc.want {
				names := []string{}
				for _, s := range got.Spans {
					names = append(names, s.Name)
				}
				t.Fatalf("%s %s: got %v, want [%s]", tier, tc.query, names, tc.want)
			}
			for suffix, want := range map[string]float64{" | count()": 1, " | p99(duration)": float64(got.Spans[0].DurationNanos())} {
				agg, err := exec.Execute(tc.query+suffix, ExecOptions{})
				if err != nil || agg.Matched != 1 || len(agg.Groups) != 1 || agg.Groups[0].Value != want {
					t.Fatalf("%s %s%s: got %+v, %v want %v", tier, tc.query, suffix, agg, err, want)
				}
			}
		}
	}
}

func FuzzParser(f *testing.F) {
	seeds := []string{
		``,
		`service="checkout" status=error duration>200ms | p99(duration) by route`,
		`(service=a OR service=b) AND NOT status!=ok | count() | limit 5`,
		`name~"db timeout" http.status_code>=500`,
		`trace_id=0102030405060708090a0b0c0d0e0f10`,
		`((((((service=x))))))`,
		`| avg(duration) by service`,
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, input string) {
		q, err := Parse(input)
		if err != nil {
			return
		}
		_ = Plan(q)
	})
}
