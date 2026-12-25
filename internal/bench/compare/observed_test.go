package compare

import (
	"testing"

	"github.com/pranav718/sabi/internal/bench/replay"
	"github.com/pranav718/sabi/internal/model"
)

func TestExpectedObservedAndDigest(t *testing.T) {
	w := replay.Workload{Rows: 400, StartNS: 1_700_000_000_000_000_000}
	ids := w.SampleTraceIDs()
	if len(ids) != 3 {
		t.Fatalf("got %d sample trace IDs, want 3", len(ids))
	}
	obs, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	if obs.TotalSpans != 400 || obs.ErrorSpans != 1 || len(obs.SampleTraces) != len(ids) {
		t.Fatalf("unexpected expectedObserved: %+v", obs)
	}
	for i, tr := range obs.SampleTraces {
		if tr.TraceID != ids[i].String() || len(tr.Spans) != replay.SpansPerTrace {
			t.Errorf("sample trace %d unexpected: %+v", i, tr)
		}
	}
	digest := obs.Digest()
	if len(digest) != 64 {
		t.Fatalf("bad digest %q", digest)
	}
	again, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	if again.Digest() != digest {
		t.Fatal("digest is not deterministic")
	}

	// Reordering traces and spans must not change the canonical digest.
	reordered := ObservedResult{
		TotalSpans:   obs.TotalSpans,
		ErrorSpans:   obs.ErrorSpans,
		SampleTraces: make([]ObservedTrace, 0, len(obs.SampleTraces)),
	}
	for i := len(obs.SampleTraces) - 1; i >= 0; i-- {
		tr := ObservedTrace{TraceID: obs.SampleTraces[i].TraceID}
		for j := len(obs.SampleTraces[i].Spans) - 1; j >= 0; j-- {
			tr.Spans = append(tr.Spans, obs.SampleTraces[i].Spans[j])
		}
		reordered.SampleTraces = append(reordered.SampleTraces, tr)
	}
	if err := verifyObserved(w, reordered); err != nil {
		t.Fatalf("reordered observed rejected: %v", err)
	}
	if reordered.Digest() != digest {
		t.Fatal("reordered observed changed digest")
	}

	v, err := VerifyReadback(SourceSabi, w, obs, 1234)
	if err != nil {
		t.Fatal(err)
	}
	if !v.ExactTotal || !v.ExactErrors || !v.SampleTracesOK || !v.NoTruncation {
		t.Fatalf("missing verification flags: %+v", v)
	}
	if v.TotalSpans != 400 || v.ErrorSpans != 1 || v.SampleTraces != 3 || v.SampledSpans != 12 || v.ReadbackNS != 1234 || v.ReadbackSource != SourceSabi {
		t.Fatalf("unexpected verification: %+v", v)
	}
	if v.ObservedDigest != digest {
		t.Fatalf("verification digest %q, want %q", v.ObservedDigest, digest)
	}
}

func cloneObserved(in ObservedResult) ObservedResult {
	out := ObservedResult{TotalSpans: in.TotalSpans, ErrorSpans: in.ErrorSpans, SampleTraces: make([]ObservedTrace, len(in.SampleTraces))}
	for i, tr := range in.SampleTraces {
		out.SampleTraces[i] = ObservedTrace{TraceID: tr.TraceID, Spans: append([]CanonicalSpan(nil), tr.Spans...)}
	}
	return out
}

func TestVerifyObservedRejectsDifferences(t *testing.T) {
	w := replay.Workload{Rows: 400, StartNS: 1_700_000_000_000_000_000}
	base, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*ObservedResult){
		"total":         func(o *ObservedResult) { o.TotalSpans++ },
		"errors":        func(o *ObservedResult) { o.ErrorSpans++ },
		"missing trace": func(o *ObservedResult) { o.SampleTraces = o.SampleTraces[:len(o.SampleTraces)-1] },
		"duplicate":     func(o *ObservedResult) { o.SampleTraces = append(o.SampleTraces, o.SampleTraces[0]) },
		"unknown trace": func(o *ObservedResult) { o.SampleTraces[0].TraceID = "00000000000000000000000000000000" },
		"missing span": func(o *ObservedResult) {
			o.SampleTraces[0].Spans = o.SampleTraces[0].Spans[:len(o.SampleTraces[0].Spans)-1]
		},
		"extra span": func(o *ObservedResult) {
			o.SampleTraces[0].Spans = append(o.SampleTraces[0].Spans, o.SampleTraces[0].Spans[0])
		},
		"changed status":  func(o *ObservedResult) { o.SampleTraces[0].Spans[0].Status = "ok" },
		"changed timing":  func(o *ObservedResult) { o.SampleTraces[1].Spans[1].StartNS++ },
		"changed service": func(o *ObservedResult) { o.SampleTraces[1].Spans[1].Service = "other" },
		"changed parent":  func(o *ObservedResult) { o.SampleTraces[2].Spans[3].ParentSpanID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			obs := cloneObserved(base)
			mutate(&obs)
			if err := verifyObserved(w, obs); err == nil {
				t.Fatal("mutated observed result accepted")
			}
			v, err := VerifyReadback(SourceTempo, w, obs, 1)
			if err == nil {
				t.Fatal("VerifyReadback accepted mutated result")
			}
			if v.ExactTotal || v.ExactErrors || v.SampleTracesOK || v.NoTruncation || v.ObservedDigest != "" {
				t.Fatalf("failed verification should not set flags: %+v", v)
			}
		})
	}
}

func TestExpectedTraceAndObservedHelpers(t *testing.T) {
	w := replay.Workload{Rows: 8, StartNS: 1_700_000_000_000_000_000}
	ids := w.SampleTraceIDs()
	if len(ids) != 2 {
		t.Fatalf("got %d sample IDs for 2 traces, want 2", len(ids))
	}
	spans, err := w.ExpectedTrace(ids[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != replay.SpansPerTrace || spans[0].Status != model.StatusError {
		t.Fatalf("unexpected expected trace: %+v", spans)
	}
	var unknown model.TraceID
	if _, err := w.ExpectedTrace(unknown); err == nil {
		t.Fatal("unknown trace ID accepted")
	}
	if _, err := w.ExpectedTrace(ids[1]); err != nil {
		t.Fatalf("expected trace lookup failed: %v", err)
	}
	if (replay.Workload{Rows: 0}).ErrorCount() != 0 || (replay.Workload{Rows: 400}).ErrorCount() != 1 {
		t.Fatal("unexpected ErrorCount")
	}
	if got := (replay.Workload{Rows: 800}).ErrorCount(); got != 2 {
		t.Fatalf("ErrorCount(800)=%d, want 2", got)
	}
}

func TestCanonicalEnumValues(t *testing.T) {
	kinds := []struct {
		in   any
		want string
	}{
		{float64(0), "unspecified"},
		{float64(1), "internal"},
		{float64(2), "server"},
		{float64(3), "client"},
		{float64(4), "producer"},
		{float64(5), "consumer"},
		{"SPAN_KIND_SERVER", "server"},
		{"client", "client"},
		{"span_kind_producer", "producer"},
	}
	for _, tc := range kinds {
		got, err := canonicalKindFromValue(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("kind %v: got %q err %v, want %q", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []any{float64(9), "bogus", nil} {
		if _, err := canonicalKindFromValue(bad); err == nil {
			t.Errorf("kind %v accepted", bad)
		}
	}
	statuses := []struct {
		in   any
		want string
	}{
		{float64(0), "unset"},
		{float64(1), "ok"},
		{float64(2), "error"},
		{"STATUS_CODE_ERROR", "error"},
		{"ok", "ok"},
		{"status_code_unset", "unset"},
	}
	for _, tc := range statuses {
		got, err := canonicalStatusFromValue(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("status %v: got %q err %v, want %q", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []any{float64(7), "bogus", nil} {
		if _, err := canonicalStatusFromValue(bad); err == nil {
			t.Errorf("status %v accepted", bad)
		}
	}
}
