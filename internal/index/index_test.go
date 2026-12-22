package index

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/pranav718/sabi/internal/model"
)

func TestTokenizer(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{in: "", want: nil},
		{in: "   ---///   ", want: nil},
		{in: "POST /api/v1/Checkout-Orders?id=42 Error_Timeout", want: []string{"post", "api", "v1", "checkout", "orders", "id", "42", "error_timeout"}},
		{in: "dup DUP dup", want: []string{"dup"}},
		{in: "GET /Café/MÜNCHEN", want: []string{"get", "café", "münchen"}},
	}

	for _, tc := range cases {
		got := Tokenize(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("Tokenize(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	if got := NormalizeTerm("  CheckOut  "); got != "checkout" {
		t.Fatalf("NormalizeTerm = %q, want %q", got, "checkout")
	}
}

func TestPostingsAndOrNot(t *testing.T) {
	p := NewPostingsIndex(6, DefaultMaxFieldCardinality)
	p.Add("service", "checkout", 0)
	p.Add("service", "checkout", 1)
	p.Add("service", "checkout", 2)
	p.Add("service", "auth", 3)
	p.Add("service", "auth", 4)
	p.Add("service", "payments", 5)

	p.Add("status", "error", 1)
	p.Add("status", "error", 4)
	p.Add("status", "ok", 0)
	p.Add("status", "ok", 2)
	p.Add("status", "ok", 3)
	p.Add("status", "ok", 5)

	raw, err := p.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary failed: %v", err)
	}
	p2, err := UnmarshalPostings(raw)
	if err != nil {
		t.Fatalf("UnmarshalPostings failed: %v", err)
	}

	checkout, ok1 := p2.Lookup("service", "CHECKOUT")
	errStatus, ok2 := p2.Lookup("status", "ERROR")
	auth, ok3 := p2.Lookup("service", "auth")
	if !ok1 || !ok2 || !ok3 {
		t.Fatalf("expected exact lookups")
	}

	if got := And(checkout, errStatus).ToArray(); !reflect.DeepEqual(got, []uint32{1}) {
		t.Fatalf("AND = %v, want [1]", got)
	}
	if got := Or(checkout, auth).ToArray(); !reflect.DeepEqual(got, []uint32{0, 1, 2, 3, 4}) {
		t.Fatalf("OR = %v, want [0 1 2 3 4]", got)
	}
	if got := AndNot(checkout, errStatus).ToArray(); !reflect.DeepEqual(got, []uint32{0, 2}) {
		t.Fatalf("ANDNOT = %v, want [0 2]", got)
	}
	if got := Not(p2.RowCount(), errStatus).ToArray(); !reflect.DeepEqual(got, []uint32{0, 2, 3, 5}) {
		t.Fatalf("NOT = %v, want [0 2 3 5]", got)
	}
}

func TestBloomNoFalseNegatives(t *testing.T) {
	const n = 50000
	rng := rand.New(rand.NewPCG(1, 2))
	b := NewBloom(n, DefaultBloomFPRate)

	ids := make([]model.TraceID, n)
	for i := range ids {
		fillTraceID(rng, &ids[i])
		b.AddTraceID(ids[i])
	}

	raw := b.MarshalBinary()
	b2, err := UnmarshalBloom(raw)
	if err != nil {
		t.Fatalf("UnmarshalBloom failed: %v", err)
	}

	for i := range ids {
		if !b2.MayContainTraceID(ids[i]) {
			t.Fatalf("false negative at index %d", i)
		}
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	const inserted = 50000
	const probes = 100000
	rng := rand.New(rand.NewPCG(7, 13))
	b := NewBloom(inserted, DefaultBloomFPRate)

	for i := 0; i < inserted; i++ {
		var id model.TraceID
		fillTraceID(rng, &id)
		b.AddTraceID(id)
	}

	fp := 0
	for i := 0; i < probes; i++ {
		var id model.TraceID
		fillTraceID(rng, &id)
		if b.MayContainTraceID(id) {
			fp++
		}
	}
	rate := float64(fp) / float64(probes)
	t.Logf("bloom fp rate = %.4f%% (%d/%d)", rate*100, fp, probes)
	if rate >= 0.01 {
		t.Fatalf("false positive rate = %.4f, want < 0.01", rate)
	}
}

func TestTimeRangePruning(t *testing.T) {
	idx := &SegmentIndex{MinTime: 100, MaxTime: 200, RowCount: 10}
	cases := []struct {
		min  int64
		max  int64
		want bool
	}{
		{0, 0, true},
		{50, 99, false},
		{201, 300, false},
		{50, 100, true},
		{200, 300, true},
		{120, 180, true},
		{50, 250, true},
		{150, 0, true},
		{250, 0, false},
		{0, 50, false},
	}

	for _, tc := range cases {
		if got := idx.OverlapsTimeRange(tc.min, tc.max); got != tc.want {
			t.Fatalf("OverlapsTimeRange(%d, %d) = %v, want %v", tc.min, tc.max, got, tc.want)
		}
	}
}

func TestHighCardinalityGuard(t *testing.T) {
	spans := make([]model.Span, 100)
	for i := range spans {
		spans[i] = model.Span{
			ServiceName: "checkout",
			Name:        "POST /orders",
			StartTime:   int64(1000 + i),
			EndTime:     int64(1050 + i),
			Status:      model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("request_id", fmt.Sprintf("req-%06d", i)),
				model.StringAttr("uuid", fmt.Sprintf("uuid-%06d", i)),
				model.StringAttr("order.id", fmt.Sprintf("ord-%06d", i)),
				model.StringAttr("env", "prod"),
			},
		}
	}

	idx := BuildSpanIndex(spans, 16)

	if idx.Postings.HasField("attr.request_id") || !idx.Postings.IsDropped("attr.request_id") {
		t.Fatalf("expected request_id to be blocked from inverted postings")
	}
	if idx.Postings.HasField("attr.uuid") || !idx.Postings.IsDropped("attr.uuid") {
		t.Fatalf("expected uuid to be blocked from inverted postings")
	}
	if idx.Postings.HasField("attr.order.id") || !idx.Postings.IsDropped("attr.order.id") {
		t.Fatalf("expected dynamic high-cardinality field order.id to be dropped")
	}
	if !idx.Postings.HasField("attr.env") || idx.Postings.IsDropped("attr.env") {
		t.Fatalf("expected low-cardinality field env to remain indexed")
	}

	bm, exact := idx.Eval(Eq("order.id", "ord-000042"))
	if exact || bm.GetCardinality() != 100 {
		t.Fatalf("dropped field Eval = (card=%d, exact=%v), want (100, false)", bm.GetCardinality(), exact)
	}

	bmMiss, exactMiss := idx.Eval(Eq("request_id", "req-does-not-exist-999999"))
	if !exactMiss || !bmMiss.IsEmpty() {
		t.Fatalf("expected HighCardBloom to prune absent request_id, got (card=%d, exact=%v)", bmMiss.GetCardinality(), exactMiss)
	}
}

func TestIndexMatchesBruteForce(t *testing.T) {
	services := []string{"checkout", "Auth", "payments", "inventory", "gateway"}
	ops := []string{"GET /orders", "POST /checkout-v2", "SELECT users_table", "POST /Payment/Charge", "GRPC VerifyToken"}
	msgs := []string{"", "db timeout", "Connection Refused", "card_declined", "ok"}
	envs := []string{"prod", "staging", "dev"}
	methods := []string{"GET", "POST", "DELETE"}
	statuses := []model.StatusCode{model.StatusUnset, model.StatusOk, model.StatusError}
	kinds := []model.SpanKind{model.SpanKindInternal, model.SpanKindServer, model.SpanKindClient}

	for seed := uint64(0); seed < 500; seed++ {
		rng := rand.New(rand.NewPCG(seed+1, seed^0x5555555555555555))
		n := 1 + rng.IntN(80)
		spans := make([]model.Span, n)
		for i := range spans {
			var tid model.TraceID
			fillTraceID(rng, &tid)
			spans[i] = model.Span{
				TraceID:     tid,
				ServiceName: services[rng.IntN(len(services))],
				Name:        ops[rng.IntN(len(ops))],
				StatusMsg:   msgs[rng.IntN(len(msgs))],
				StartTime:   int64(1000 + i*10),
				EndTime:     int64(1000 + i*10 + 5),
				Status:      statuses[rng.IntN(len(statuses))],
				Kind:        kinds[rng.IntN(len(kinds))],
				Attributes: []model.Attribute{
					model.StringAttr("env", envs[rng.IntN(len(envs))]),
					model.StringAttr("http.method", methods[rng.IntN(len(methods))]),
					model.IntAttr("http.status_code", int64(200+rng.IntN(3)*100)),
					model.BoolAttr("retry", rng.IntN(2) == 0),
					model.StringAttr("request_id", fmt.Sprintf("req-%d-%d", seed, i)),
					model.StringAttr("dyn.high", fmt.Sprintf("val-%d", i)),
				},
			}
		}

		idx := BuildSpanIndex(spans, 10)
		raw, err := idx.MarshalBinary()
		if err != nil {
			t.Fatalf("seed %d MarshalBinary: %v", seed, err)
		}
		idx2, err := UnmarshalSegmentIndex(raw)
		if err != nil {
			t.Fatalf("seed %d UnmarshalSegmentIndex: %v", seed, err)
		}

		expr := randomExpr(rng, services, ops, msgs, envs, methods, statuses, n, seed)

		bm, exact := idx2.Eval(expr)
		var got []uint32
		if exact {
			got = bm.ToArray()
		} else {
			it := bm.Iterator()
			for it.HasNext() {
				r := it.Next()
				if MatchSpan(&spans[r], expr) {
					got = append(got, r)
				}
			}
		}

		var want []uint32
		for i := range spans {
			if MatchSpan(&spans[i], expr) {
				want = append(want, uint32(i))
			}
		}

		if len(got) == 0 && len(want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("seed %d mismatch:\ngot:  %v\nwant: %v\nexpr: %+v", seed, got, want, expr)
		}
	}
}

func randomLeafExpr(rng *rand.Rand, services, ops, msgs, envs, methods []string, statuses []model.StatusCode, n int, seed uint64) Expr {
	switch rng.IntN(9) {
	case 0:
		return Eq("service", services[rng.IntN(len(services))])
	case 1:
		return Eq("status", statuses[rng.IntN(len(statuses))].String())
	case 2:
		return Eq("env", envs[rng.IntN(len(envs))])
	case 3:
		return Eq("http.method", methods[rng.IntN(len(methods))])
	case 4:
		return Eq("http.status_code", fmt.Sprintf("%d", 200+rng.IntN(3)*100))
	case 5:
		return Contains("name", ops[rng.IntN(len(ops))])
	case 6:
		return Contains("status_msg", msgs[rng.IntN(len(msgs))])
	case 7:
		return Eq("request_id", fmt.Sprintf("req-%d-%d", seed, rng.IntN(n+5)))
	default:
		return Eq("dyn.high", fmt.Sprintf("val-%d", rng.IntN(n+5)))
	}
}

func randomExpr(rng *rand.Rand, services, ops, msgs, envs, methods []string, statuses []model.StatusCode, n int, seed uint64) Expr {
	leaf := func() Expr {
		return randomLeafExpr(rng, services, ops, msgs, envs, methods, statuses, n, seed)
	}
	switch rng.IntN(5) {
	case 0:
		return leaf()
	case 1:
		return AndExpr(leaf(), leaf())
	case 2:
		return OrExpr(leaf(), leaf())
	case 3:
		return NotExpr(leaf())
	default:
		return AndExpr(OrExpr(leaf(), leaf()), NotExpr(leaf()))
	}
}

func fillTraceID(rng *rand.Rand, id *model.TraceID) {
	v1 := rng.Uint64()
	v2 := rng.Uint64()
	for i := 0; i < 8; i++ {
		id[i] = byte(v1 >> (i * 8))
		id[8+i] = byte(v2 >> (i * 8))
	}
}

func TestUnmarshalPostingsRejectsCorruptBounds(t *testing.T) {
	// Huge termCount with tiny payload should fail immediately without OOM.
	var oom []byte
	oom = binary.LittleEndian.AppendUint32(oom, 1) // rowCount
	oom = binary.LittleEndian.AppendUint32(oom, 1) // maxCard
	oom = binary.LittleEndian.AppendUint32(oom, 0) // droppedCount
	oom = binary.LittleEndian.AppendUint32(oom, 1) // fieldCount
	oom = binary.LittleEndian.AppendUint32(oom, 0) // field name len
	oom = binary.LittleEndian.AppendUint32(oom, maxPostingsTerms)
	if _, err := UnmarshalPostings(oom); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("UnmarshalPostings huge termCount err = %v, want ErrCorruptPostings", err)
	}

	// Bitmap containing row ID >= rowCount must be rejected.
	bm := roaring.BitmapOf(50)
	bmBytes, err := bm.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var badRow []byte
	badRow = binary.LittleEndian.AppendUint32(badRow, 10) // rowCount = 10
	badRow = binary.LittleEndian.AppendUint32(badRow, 10)
	badRow = binary.LittleEndian.AppendUint32(badRow, 0)
	badRow = binary.LittleEndian.AppendUint32(badRow, 1)
	badRow = appendIdxString(badRow, "service")
	badRow = binary.LittleEndian.AppendUint32(badRow, 1)
	badRow = appendIdxString(badRow, "api")
	badRow = binary.LittleEndian.AppendUint32(badRow, uint32(len(bmBytes)))
	badRow = append(badRow, bmBytes...)
	if _, err := UnmarshalPostings(badRow); !errors.Is(err, ErrCorruptPostings) {
		t.Fatalf("UnmarshalPostings row >= rowCount err = %v, want ErrCorruptPostings", err)
	}
}

func TestEmptyContainsNotExactForCrossSignalFields(t *testing.T) {
	spans := []model.Span{{ServiceName: "api", Name: "GET /", StartTime: 100, EndTime: 200}}
	idx := BuildSpanIndex(spans, 0)
	_, exact := idx.Eval(Contains("body", ""))
	if exact {
		t.Fatal("expected empty Contains on cross-signal field to be non-exact")
	}
}
