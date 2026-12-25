package compare

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/pranav718/sabi/internal/bench/replay"
	"github.com/pranav718/sabi/internal/model"
)

// CanonicalSpan is the shared representation used to verify and digest
// observed spans across tools.
type CanonicalSpan struct {
	TraceID      string `json:"trace_id"`
	SpanID       string `json:"span_id"`
	ParentSpanID string `json:"parent_span_id"`
	Service      string `json:"service"`
	Name         string `json:"name"`
	Kind         string `json:"kind"`
	Status       string `json:"status"`
	StartNS      int64  `json:"start_ns"`
	EndNS        int64  `json:"end_ns"`
}

// ObservedTrace is one verifier's readback for a sampled trace.
type ObservedTrace struct {
	TraceID string          `json:"trace_id"`
	Spans   []CanonicalSpan `json:"spans"`
}

const (
	// VerificationScopeCountsAndSamples documents that cross-stack readback
	// checks exact total and error span counts plus canonical spans for
	// deterministic sample traces, not full per-span identity across every
	// unsampled trace.
	VerificationScopeCountsAndSamples = "counts_and_sample_traces"
)

// ObservedResult is the canonical subset of verified readback outputs that
// every tool must return identically: exact total and error counts plus
// deterministic sampled traces.
type ObservedResult struct {
	TotalSpans   int             `json:"total_spans"`
	ErrorSpans   int             `json:"error_spans"`
	SampleTraces []ObservedTrace `json:"sample_traces"`
}

// Verification records the outcome of exact count and sampled trace checks.
type Verification struct {
	Scope          string `json:"verification_scope,omitempty"`
	ExactTotal     bool   `json:"exact_total"`
	ExactErrors    bool   `json:"exact_errors"`
	SampleTracesOK bool   `json:"sample_traces_ok"`
	NoTruncation   bool   `json:"no_truncation"`
	ReadbackSource string `json:"readback_source"`
	ReadbackNS     int64  `json:"readback_ns"`
	TotalSpans     int    `json:"total_spans"`
	ErrorSpans     int    `json:"error_spans"`
	SampleTraces   int    `json:"sample_traces"`
	SampledSpans   int    `json:"sampled_spans"`
	ObservedDigest string `json:"observed_digest"`
}

func canonicalFromModel(s model.Span) CanonicalSpan {
	parent := ""
	if !s.ParentSpanID.IsZero() {
		parent = s.ParentSpanID.String()
	}
	return CanonicalSpan{
		TraceID:      s.TraceID.String(),
		SpanID:       s.SpanID.String(),
		ParentSpanID: parent,
		Service:      s.ServiceName,
		Name:         s.Name,
		Kind:         s.Kind.String(),
		Status:       s.Status.String(),
		StartNS:      s.StartTime,
		EndNS:        s.EndTime,
	}
}

func expectedTrace(w replay.Workload, id model.TraceID) (ObservedTrace, error) {
	spans, err := w.ExpectedTrace(id)
	if err != nil {
		return ObservedTrace{}, err
	}
	out := ObservedTrace{TraceID: id.String(), Spans: make([]CanonicalSpan, len(spans))}
	for i, s := range spans {
		out.Spans[i] = canonicalFromModel(s)
	}
	return out, nil
}

func expectedObserved(w replay.Workload) (ObservedResult, error) {
	out := ObservedResult{TotalSpans: w.Rows, ErrorSpans: w.ErrorCount()}
	for _, id := range w.SampleTraceIDs() {
		t, err := expectedTrace(w, id)
		if err != nil {
			return ObservedResult{}, err
		}
		out.SampleTraces = append(out.SampleTraces, t)
	}
	return out, nil
}

// normalizeObserved returns a deterministic copy: traces sorted by trace ID,
// spans sorted by span ID.
func normalizeOptionalID(id string) string {
	id = strings.ToLower(id)
	if strings.Trim(id, "0") == "" {
		return ""
	}
	return id
}

func normalizeObserved(in ObservedResult) ObservedResult {
	out := ObservedResult{
		TotalSpans:   in.TotalSpans,
		ErrorSpans:   in.ErrorSpans,
		SampleTraces: make([]ObservedTrace, len(in.SampleTraces)),
	}
	for i, t := range in.SampleTraces {
		nt := ObservedTrace{TraceID: t.TraceID, Spans: append([]CanonicalSpan(nil), t.Spans...)}
		sort.Slice(nt.Spans, func(a, b int) bool { return nt.Spans[a].SpanID < nt.Spans[b].SpanID })
		out.SampleTraces[i] = nt
	}
	sort.Slice(out.SampleTraces, func(a, b int) bool { return out.SampleTraces[a].TraceID < out.SampleTraces[b].TraceID })
	return out
}

// Digest returns the SHA-256 of the normalized observed result.
func (o ObservedResult) Digest() string {
	data, err := json.Marshal(normalizeObserved(o))
	if err != nil {
		panic(err) // only strings and integers
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// verifyObserved checks that observed contains the exact expected counts and
// sampled traces, with no missing, duplicate or extra spans.
func verifyObserved(w replay.Workload, observed ObservedResult) error {
	expected, err := expectedObserved(w)
	if err != nil {
		return err
	}
	if observed.TotalSpans != expected.TotalSpans {
		return fmt.Errorf("total span count: got %d, want %d", observed.TotalSpans, expected.TotalSpans)
	}
	if observed.ErrorSpans != expected.ErrorSpans {
		return fmt.Errorf("error span count: got %d, want %d", observed.ErrorSpans, expected.ErrorSpans)
	}
	wantTraces := make(map[string]ObservedTrace, len(expected.SampleTraces))
	for _, t := range expected.SampleTraces {
		wantTraces[t.TraceID] = normalizeObserved(ObservedResult{SampleTraces: []ObservedTrace{t}}).SampleTraces[0]
	}
	if len(observed.SampleTraces) != len(wantTraces) {
		return fmt.Errorf("sampled traces: got %d, want %d", len(observed.SampleTraces), len(wantTraces))
	}
	seen := make(map[string]bool, len(observed.SampleTraces))
	for _, got := range observed.SampleTraces {
		nt := normalizeObserved(ObservedResult{SampleTraces: []ObservedTrace{got}}).SampleTraces[0]
		if seen[nt.TraceID] {
			return fmt.Errorf("duplicate sampled trace %s", nt.TraceID)
		}
		seen[nt.TraceID] = true
		want, ok := wantTraces[nt.TraceID]
		if !ok {
			return fmt.Errorf("unexpected sampled trace %s", nt.TraceID)
		}
		if len(nt.Spans) != len(want.Spans) {
			return fmt.Errorf("trace %s: got %d spans, want %d", nt.TraceID, len(nt.Spans), len(want.Spans))
		}
		for i := range want.Spans {
			if nt.Spans[i] != want.Spans[i] {
				return fmt.Errorf("trace %s span %d differs: got %+v, want %+v", nt.TraceID, i, nt.Spans[i], want.Spans[i])
			}
		}
	}
	for id := range wantTraces {
		if !seen[id] {
			return fmt.Errorf("missing sampled trace %s", id)
		}
	}
	return nil
}

func verificationFrom(source string, observed ObservedResult, readbackNS int64) Verification {
	sampledSpans := 0
	for _, t := range observed.SampleTraces {
		sampledSpans += len(t.Spans)
	}
	return Verification{
		Scope:          VerificationScopeCountsAndSamples,
		ExactTotal:     true,
		ExactErrors:    true,
		SampleTracesOK: true,
		NoTruncation:   true,
		ReadbackSource: source,
		ReadbackNS:     readbackNS,
		TotalSpans:     observed.TotalSpans,
		ErrorSpans:     observed.ErrorSpans,
		SampleTraces:   len(observed.SampleTraces),
		SampledSpans:   sampledSpans,
		ObservedDigest: observed.Digest(),
	}
}

func canonicalKindFromValue(v any) (string, error) {
	s, num, err := stringOrNumber(v)
	if err != nil {
		return "", fmt.Errorf("span kind: %w", err)
	}
	if num != nil {
		n := *num
		if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
			return "", fmt.Errorf("invalid span kind number %v", n)
		}
		switch int(n) {
		case 0:
			return "unspecified", nil
		case 1:
			return "internal", nil
		case 2:
			return "server", nil
		case 3:
			return "client", nil
		case 4:
			return "producer", nil
		case 5:
			return "consumer", nil
		default:
			return "", fmt.Errorf("unknown span kind number %v", n)
		}
	}
	name := normalizeEnumName(s, "span_kind_", "span_kind")
	switch name {
	case "unspecified":
		return "unspecified", nil
	case "internal":
		return "internal", nil
	case "server":
		return "server", nil
	case "client":
		return "client", nil
	case "producer":
		return "producer", nil
	case "consumer":
		return "consumer", nil
	default:
		return "", fmt.Errorf("unknown span kind %q", s)
	}
}

func canonicalStatusFromValue(v any) (string, error) {
	s, num, err := stringOrNumber(v)
	if err != nil {
		return "", fmt.Errorf("span status: %w", err)
	}
	if num != nil {
		n := *num
		if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
			return "", fmt.Errorf("invalid span status number %v", n)
		}
		switch int(n) {
		case 0:
			return "unset", nil
		case 1:
			return "ok", nil
		case 2:
			return "error", nil
		default:
			return "", fmt.Errorf("unknown span status number %v", n)
		}
	}
	name := normalizeEnumName(s, "status_code_", "status_code")
	switch name {
	case "unset", "unspecified":
		return "unset", nil
	case "ok":
		return "ok", nil
	case "error":
		return "error", nil
	default:
		return "", fmt.Errorf("unknown span status %q", s)
	}
}

func normalizeEnumName(s string, prefixes ...string) string {
	b := []byte(s)
	out := make([]byte, 0, len(b))
	for _, c := range b {
		if c >= 'A' && c <= 'Z' {
			c = c - 'A' + 'a'
		}
		if c == '-' || c == ' ' {
			c = '_'
		}
		out = append(out, c)
	}
	name := string(out)
	for _, p := range prefixes {
		p = strings.TrimSuffix(p, "_")
		if strings.HasPrefix(name, p+"_") {
			name = name[len(p)+1:]
		}
	}
	return name
}
