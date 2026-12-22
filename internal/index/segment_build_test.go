package index

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestBuildLogIndexFieldAndTokenBoundaries(t *testing.T) {
	longText := "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen"
	logs := []model.LogRecord{
		{Body: longText + " CAFÉ café", Attributes: []model.Attribute{model.StringAttr(" Env ", " Prod "), model.StringAttr("Request_ID", "xx")}},
		{Body: "two two three", Attributes: []model.Attribute{model.StringAttr("Request_ID", "yy"), model.StringAttr(" Env ", "staging")}},
		{Body: "THREE two", Attributes: []model.Attribute{model.StringAttr("env", "prod")}},
	}
	for i := 0; i < 80; i++ {
		logs[0].Attributes = append(logs[0].Attributes, model.IntAttr(fmt.Sprintf("field%d", i), int64(i)))
	}
	logs[1].Attributes = append(logs[1].Attributes, model.IntAttr("Field79", 79))
	idx := BuildLogIndex(logs, 32)
	raw, err := idx.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	idx, err = UnmarshalSegmentIndex(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, expr := range []Expr{Eq("ENV", "prod"), Eq("Field79", "79"), Contains("body", longText), Contains("body", "café"), Contains("body", "two THREE"), Contains("body", "THREE eight two"), AndExpr(Eq("env", "prod"), Contains("body", "two"), Eq("Field79", "79"))} {
		rows, exact := idx.EvalRows(expr)
		var want []uint32
		for i := range logs {
			if MatchLog(&logs[i], expr) {
				want = append(want, uint32(i))
			}
		}
		if !exact || !slices.Equal(rows, want) {
			t.Errorf("%+v: got %v exact=%v want %v", expr, rows, exact, want)
		}
	}
	for _, id := range []string{"xx", "yy"} {
		if _, exact := idx.EvalRows(Eq("request_id", id)); exact {
			t.Fatalf("missing bloom entry for %q", id)
		}
	}
	dropped := BuildLogIndex(logs, 2)
	if !dropped.Postings.IsDropped("tok.body") || dropped.Postings.HasField("tok.body") {
		t.Fatal("token index recreated after crossing cardinality limit")
	}
}

func TestQueryOrderAndOwnership(t *testing.T) {
	spans := benchmarkIndexSpans(1500, false)
	idx := BuildSpanIndex(spans, DefaultMaxFieldCardinality)
	filters := []Expr{Eq("service", "checkout"), Eq("route", "/v1/pay"), Eq("status", "error")}
	for _, order := range []string{"012", "021", "102", "120", "201", "210"} {
		t.Run(order, func(t *testing.T) {
			t.Parallel()
			expr := AndExpr(filters[order[0]-'0'], filters[order[1]-'0'], filters[order[2]-'0'])
			var want []uint32
			for i := range spans {
				if MatchSpan(&spans[i], expr) {
					want = append(want, uint32(i))
				}
			}
			bm, _ := idx.Eval(expr)
			bm.Clear()
			got, exact := idx.EvalRows(expr)
			if !exact || !slices.Equal(got, want) {
				t.Fatalf("got %v exact=%v want %v", got, exact, want)
			}
		})
	}
}

func TestPostingsRawTermAndValue(t *testing.T) {
	p := NewPostingsIndex(3, 4)
	p.AddRawTerm(" Tok.Name ", "MERGE", 0)
	p.AddRawTerm("tok.name", "", 1)
	p.Add(" NAME ", "   ", 2)
	if got, ok := p.LookupRawTerm("TOK.NAME", "MERGE"); !ok || !got.Contains(0) {
		t.Fatal("lost case-sensitive raw term")
	}
	if got, ok := p.LookupRawTerm("tok.name", ""); !ok || !got.IsEmpty() {
		t.Fatal("indexed empty token")
	}
	if got, ok := p.Lookup("Name", ""); !ok || !got.Contains(2) {
		t.Fatal("lost empty normalized value")
	}
}

func TestUniversalTokenIntersections(t *testing.T) {
	idx := BuildSpanIndex([]model.Span{{Name: "GET /v1/pay"}, {Name: "GET /v1/orders"}}, 32)
	for _, tc := range []struct {
		query string
		want  []uint32
	}{
		{"get", []uint32{0, 1}},
		{"GET v1", []uint32{0, 1}},
		{"pay GET", []uint32{0}},
		{"get v1 pay", []uint32{0}},
		{"GET v1 absent", nil},
	} {
		expr := Contains("name", tc.query)
		bm, _ := idx.Eval(expr)
		bm.Clear()
		got, exact := idx.EvalRows(expr)
		if !exact || !slices.Equal(got, tc.want) {
			t.Fatalf("%q: got %v exact=%v want %v", tc.query, got, exact, tc.want)
		}
	}
}

func FuzzContainsTokens(f *testing.F) {
	for _, tc := range [][2]string{
		{"POST /v1/checkout", "checkout PoSt Post"},
		{"GET /Café/MÜNCHEN", "CAfé"},
		{"timeout", " "},
		{"", "missing"},
		{"\xff\x00A", "a"},
		{"a b c d e f g h i j k l m n o p q r s t u", "u t s r q p o n m l k j i h g f e d c b a"},
	} {
		f.Add(tc[0], tc[1])
	}
	f.Fuzz(func(t *testing.T, target, query string) {
		have, need := Tokenize(target), Tokenize(query)
		want := true
		for _, tok := range need {
			if !slices.Contains(have, tok) {
				want = false
				break
			}
		}
		before := slices.Clone(need)
		if ContainsTokens(target, need) != want || ContainsText(target, query) != want {
			t.Fatalf("target=%q query=%q want=%v", target, query, want)
		}
		if !slices.Equal(before, need) {
			t.Fatal("changed reusable query tokens")
		}
	})
}

func TestSpanIndexBuilderParity(t *testing.T) {
	spans := benchmarkIndexSpans(9000, false)
	wantIdx := BuildSpanIndexWithGranules(spans, DefaultMaxFieldCardinality, 4096)
	want, err := wantIdx.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	buildWith := func(expected int) ([]byte, *SegmentIndex) {
		b := NewSpanIndexBuilder(expected, DefaultMaxFieldCardinality, 4096)
		for start := 0; start < len(spans); start += 4096 {
			b.AddGranule(spans[start:min(start+4096, len(spans))])
		}
		idx := b.Finish()
		raw, err := idx.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return raw, idx
	}

	gotExact, _ := buildWith(len(spans))
	if !bytes.Equal(gotExact, want) {
		t.Fatalf("exact incremental index bytes mismatch: got=%d want=%d", len(gotExact), len(want))
	}

	rawOver, overIdx := buildWith(len(spans) + 200)
	decoded, err := UnmarshalSegmentIndex(rawOver)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.RowCount != uint32(len(spans)) || decoded.Postings.RowCount() != uint32(len(spans)) ||
		decoded.MinTime != wantIdx.MinTime || decoded.MaxTime != wantIdx.MaxTime ||
		len(decoded.GranuleTraceBlooms) != len(wantIdx.GranuleTraceBlooms) {
		t.Fatalf("overestimated builder metadata mismatch: got=%+v want=%+v", decoded, wantIdx)
	}
	for _, expr := range []Expr{Eq("service", "checkout"), Eq("status", "error"), Contains("name", "pay")} {
		gotRows, gotExactFlag := overIdx.EvalRows(expr)
		wantRows, wantExactFlag := wantIdx.EvalRows(expr)
		if gotExactFlag != wantExactFlag || !slices.Equal(gotRows, wantRows) {
			t.Fatalf("EvalRows(%v) mismatch", expr)
		}
	}
}

func TestLogIndexBuilderGranules(t *testing.T) {
	logs := []model.LogRecord{
		{Timestamp: 30, ServiceName: "edge", TraceID: model.TraceID{1}},
		{Timestamp: 50, ServiceName: "db"},
		{ObservedTime: 5, ServiceName: "edge", TraceID: model.TraceID{2}},
	}
	b := NewLogIndexBuilder(len(logs), DefaultMaxFieldCardinality, 2)
	b.AddGranule(logs[:2])
	b.AddGranule(nil)
	b.AddGranule(logs[2:])
	raw, err := b.Finish().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	idx, err := UnmarshalSegmentIndex(raw)
	if err != nil {
		t.Fatal(err)
	}
	rows, exact := idx.EvalRows(Eq("service", "edge"))
	if !exact || !slices.Equal(rows, []uint32{0, 2}) || idx.MinTime != 5 || idx.MaxTime != 50 || idx.RowCount != 3 {
		t.Fatalf("rows %v exact %v index %+v", rows, exact, idx)
	}
	if idx.GranuleRows != 2 || len(idx.GranuleTraceBlooms) != 2 || !idx.MayContainTraceIDInGranule(1, logs[2].TraceID) {
		t.Fatal("missing granule trace bloom")
	}
}
