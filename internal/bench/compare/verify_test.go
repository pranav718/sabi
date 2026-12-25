package compare

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
	"github.com/pranav718/sabi/internal/model"
)

func verifyWorkload() replay.Workload {
	return replay.Workload{Rows: 400, StartNS: 1_700_000_000_000_000_000}
}

func assertVerified(t *testing.T, w replay.Workload, v Verification, err error, source string) {
	t.Helper()
	if err != nil {
		t.Fatalf("verification failed: %v", err)
	}
	if !v.ExactTotal || !v.ExactErrors || !v.SampleTracesOK || !v.NoTruncation {
		t.Fatalf("missing verification flags: %+v", v)
	}
	if v.ReadbackSource != source {
		t.Errorf("source=%q, want %q", v.ReadbackSource, source)
	}
	if v.TotalSpans != w.Rows || v.ErrorSpans != w.ErrorCount() || v.SampleTraces != len(w.SampleTraceIDs()) || v.SampledSpans != len(w.SampleTraceIDs())*replay.SpansPerTrace {
		t.Errorf("unexpected counts: %+v", v)
	}
	expected, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	if v.ObservedDigest != expected.Digest() {
		t.Errorf("digest=%q, want %q", v.ObservedDigest, expected.Digest())
	}
	if v.ReadbackNS <= 0 {
		t.Errorf("readback_ns=%d, want > 0", v.ReadbackNS)
	}
}

func spanNodeForSabi(s model.Span, children []any) map[string]any {
	node := map[string]any{
		"trace_id": s.TraceID.String(),
		"span_id":  s.SpanID.String(),
		"service":  s.ServiceName,
		"name":     s.Name,
		"kind":     s.Kind.String(),
		"status":   s.Status.String(),
		"start_ns": strconv.FormatInt(s.StartTime, 10),
		"end_ns":   strconv.FormatInt(s.EndTime, 10),
		"children": children,
	}
	if !s.ParentSpanID.IsZero() {
		node["parent_span_id"] = s.ParentSpanID.String()
	}
	return node
}

type sabiMock struct {
	w          replay.Workload
	total      int
	errors     int
	degraded   bool
	summarized bool
	statsCode  int
	statsBody  string
	traceCode  int
}

func (m *sabiMock) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/api/search":
		q := r.URL.Query().Get("q")
		n := m.total
		if strings.Contains(q, "status=error") {
			n = m.errors
		}
		resp := map[string]any{
			"matched": n,
			"groups":  []any{map[string]any{"group": "", "count": n, "value": n}},
		}
		if m.summarized {
			resp["summarized"] = true
		}
		writeJSONForTest(rw, 200, resp)
	case r.URL.Path == "/api/stats":
		if m.statsCode != 0 {
			http.Error(rw, m.statsBody, m.statsCode)
			return
		}
		writeJSONForTest(rw, 200, map[string]any{
			"ingested_spans": m.w.Rows, "degraded": m.degraded,
			"wal_errors": 0, "flush_errors": 0, "compaction_errors": 0,
			"tier_errors": 0, "retention_errors": 0, "ingest_errors": 0,
		})
	case strings.HasPrefix(r.URL.Path, "/api/traces/"):
		if m.traceCode != 0 {
			http.Error(rw, "trace error", m.traceCode)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/traces/")
		spans, err := m.w.ExpectedTrace(mustTraceID(id))
		if err != nil {
			http.Error(rw, "not found", 404)
			return
		}
		var children []any
		for _, s := range spans[1:] {
			children = append(children, spanNodeForSabi(s, []any{}))
		}
		root := spanNodeForSabi(spans[0], children)
		writeJSONForTest(rw, 200, map[string]any{
			"trace_id": id, "total_spans": len(spans), "duration_ns": 12_000_000,
			"orphan_count": 0, "cycle_count": 0, "skew_count": 0,
			"roots": []any{root},
		})
	default:
		http.NotFound(rw, r)
	}
}

func mustTraceID(s string) model.TraceID {
	var id model.TraceID
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != len(id) {
		panic("bad trace id " + s)
	}
	copy(id[:], raw)
	return id
}

func writeJSONForTest(rw http.ResponseWriter, code int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	_ = json.NewEncoder(rw).Encode(v)
}

func TestVerifySabi(t *testing.T) {
	w := verifyWorkload()
	mock := &sabiMock{w: w, total: w.Rows, errors: w.ErrorCount()}
	server := httptest.NewServer(mock)
	defer server.Close()
	client := server.Client()
	v, err := VerifySabi(context.Background(), client, server.URL, w)
	assertVerified(t, w, v, err, SourceSabi)

	for name, tc := range map[string]struct {
		mutate func(*sabiMock)
	}{
		"total":      {func(m *sabiMock) { m.total++ }},
		"errors":     {func(m *sabiMock) { m.errors++ }},
		"degraded":   {func(m *sabiMock) { m.degraded = true }},
		"summarized": {func(m *sabiMock) { m.summarized = true }},
		"stats":      {func(m *sabiMock) { m.statsCode = 500 }},
		"trace":      {func(m *sabiMock) { m.traceCode = 404 }},
	} {
		t.Run(name, func(t *testing.T) {
			m := *mock
			m.degraded, m.summarized, m.statsCode, m.traceCode = false, false, 0, 0
			m.total, m.errors = w.Rows, w.ErrorCount()
			tc.mutate(&m)
			s := httptest.NewServer(&m)
			defer s.Close()
			if _, err := VerifySabi(context.Background(), s.Client(), s.URL, w); err == nil {
				t.Fatal("mutated Sabi response accepted")
			}
		})
	}
}

func TestParseSabiTraceErrors(t *testing.T) {
	w := verifyWorkload()
	id := w.SampleTraceIDs()[0]
	spans, err := w.ExpectedTrace(id)
	if err != nil {
		t.Fatal(err)
	}
	validRoot := spanNodeForSabi(spans[0], []any{spanNodeForSabi(spans[1], []any{})})
	valid := func() map[string]any {
		return map[string]any{"trace_id": id.String(), "total_spans": 2, "roots": []any{validRoot}}
	}
	if _, err := parseSabiTrace(valid(), id.String()); err != nil {
		t.Fatalf("valid trace rejected: %v", err)
	}
	mutate := map[string]func(map[string]any){
		"missing trace_id": func(m map[string]any) { delete(m, "trace_id") },
		"wrong trace_id":   func(m map[string]any) { m["trace_id"] = "ffffffffffffffffffffffffffffffff" },
		"bad total":        func(m map[string]any) { m["total_spans"] = 5 },
		"missing roots":    func(m map[string]any) { delete(m, "roots") },
		"bad kind":         func(m map[string]any) { m["roots"].([]any)[0].(map[string]any)["kind"] = "weird" },
		"bad status":       func(m map[string]any) { m["roots"].([]any)[0].(map[string]any)["status"] = "weird" },
		"bad start":        func(m map[string]any) { m["roots"].([]any)[0].(map[string]any)["start_ns"] = "nan" },
	}
	for name, fn := range mutate {
		m := valid()
		fn(m)
		if _, err := parseSabiTrace(m, id.String()); err == nil {
			t.Errorf("%s: trace accepted", name)
		}
	}
}

func tempoIDBase64(hexID string) string {
	raw, err := hex.DecodeString(hexID)
	if err != nil {
		panic(err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func spanKindEnumName(k model.SpanKind) string {
	switch k {
	case model.SpanKindInternal:
		return "SPAN_KIND_INTERNAL"
	case model.SpanKindServer:
		return "SPAN_KIND_SERVER"
	case model.SpanKindClient:
		return "SPAN_KIND_CLIENT"
	case model.SpanKindProducer:
		return "SPAN_KIND_PRODUCER"
	case model.SpanKindConsumer:
		return "SPAN_KIND_CONSUMER"
	default:
		return "SPAN_KIND_UNSPECIFIED"
	}
}

func statusEnumName(s model.StatusCode) string {
	switch s {
	case model.StatusOk:
		return "STATUS_CODE_OK"
	case model.StatusError:
		return "STATUS_CODE_ERROR"
	default:
		return "STATUS_CODE_UNSET"
	}
}

func tempoTraceJSON(w replay.Workload, id model.TraceID) (map[string]any, error) {
	spans, err := w.ExpectedTrace(id)
	if err != nil {
		return nil, err
	}
	spanList := make([]any, 0, len(spans))
	for _, s := range spans {
		sp := map[string]any{
			"traceId":           tempoIDBase64(s.TraceID.String()),
			"spanId":            tempoIDBase64(s.SpanID.String()),
			"name":              s.Name,
			"kind":              spanKindEnumName(s.Kind),
			"status":            map[string]any{"code": statusEnumName(s.Status)},
			"startTimeUnixNano": strconv.FormatInt(s.StartTime, 10),
			"endTimeUnixNano":   strconv.FormatInt(s.EndTime, 10),
		}
		if !s.ParentSpanID.IsZero() {
			sp["parentSpanId"] = tempoIDBase64(s.ParentSpanID.String())
		}
		spanList = append(spanList, sp)
	}
	return map[string]any{
		"trace": map[string]any{
			"resourceSpans": []any{map[string]any{
				"resource": map[string]any{
					"attributes": []any{map[string]any{
						"key": "service.name", "value": map[string]any{"stringValue": "checkout"},
					}},
				},
				"scopeSpans": []any{map[string]any{"spans": spanList}},
			}},
		},
	}, nil
}

type tempoMock struct {
	w             replay.Workload
	total         int
	errors        int
	metricsStatus string
	traceStatus   string
	traceCode     int
	traceMutate   func(map[string]any)
	sampleStyle   string // "" numeric, "string", "omit-zero", "split"
}

func (m *tempoMock) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/api/metrics/query_range":
		q := r.URL.Query().Get("q")
		n := m.total
		if strings.Contains(q, "status = error") {
			n = m.errors
		}
		resp := map[string]any{}
		if m.metricsStatus != "" {
			resp["status"] = m.metricsStatus
			resp["message"] = "partial metrics"
		}
		if m.sampleStyle == "split" && n > 1 {
			resp["series"] = []any{map[string]any{"samples": []any{
				map[string]any{"timestampMs": "1", "value": float64(n / 2)},
				map[string]any{"timestampMs": "2", "value": float64(n - n/2)},
			}}}
		} else {
			sample := map[string]any{"timestampMs": "1"}
			switch {
			case m.sampleStyle == "string":
				sample["value"] = strconv.Itoa(n)
			case m.sampleStyle == "omit-zero" && n == 0:
			default:
				sample["value"] = float64(n)
			}
			resp["series"] = []any{map[string]any{"samples": []any{sample}}}
		}
		writeJSONForTest(rw, 200, resp)
	case strings.HasPrefix(r.URL.Path, "/api/traces/"):
		if m.traceCode != 0 {
			http.Error(rw, "trace error", m.traceCode)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/traces/")
		trace, err := tempoTraceJSON(m.w, mustTraceID(id))
		if err != nil {
			http.Error(rw, "not found", 404)
			return
		}
		if m.traceStatus != "" {
			trace["status"] = m.traceStatus
		}
		if m.traceMutate != nil {
			m.traceMutate(trace)
		}
		writeJSONForTest(rw, 200, trace)
	default:
		http.NotFound(rw, r)
	}
}

func TestVerifyTempo(t *testing.T) {
	w := verifyWorkload()
	mock := &tempoMock{w: w, total: w.Rows, errors: w.ErrorCount(), sampleStyle: "split"}
	server := httptest.NewServer(mock)
	defer server.Close()
	v, err := VerifyTempo(context.Background(), server.Client(), server.URL, w, time.Now())
	assertVerified(t, w, v, err, SourceTempo)

	for name, tc := range map[string]struct {
		mutate func(*tempoMock)
	}{
		"total":          {func(m *tempoMock) { m.total++ }},
		"errors":         {func(m *tempoMock) { m.errors++ }},
		"metrics status": {func(m *tempoMock) { m.metricsStatus = "PARTIAL" }},
		"trace status":   {func(m *tempoMock) { m.traceStatus = "PARTIAL" }},
		"trace code":     {func(m *tempoMock) { m.traceCode = 404 }},
		"trace kind": {func(m *tempoMock) {
			m.traceMutate = func(root map[string]any) {
				spans := root["trace"].(map[string]any)["resourceSpans"].([]any)[0].(map[string]any)["scopeSpans"].([]any)[0].(map[string]any)["spans"].([]any)
				spans[0].(map[string]any)["kind"] = "SPAN_KIND_BOGUS"
			}
		}},
		"trace timing": {func(m *tempoMock) {
			m.traceMutate = func(root map[string]any) {
				spans := root["trace"].(map[string]any)["resourceSpans"].([]any)[0].(map[string]any)["scopeSpans"].([]any)[0].(map[string]any)["spans"].([]any)
				spans[1].(map[string]any)["endTimeUnixNano"] = "1"
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			m := *mock
			m.metricsStatus, m.traceStatus, m.traceCode, m.traceMutate = "", "", 0, nil
			m.total, m.errors = w.Rows, w.ErrorCount()
			tc.mutate(&m)
			s := httptest.NewServer(&m)
			defer s.Close()
			if _, err := VerifyTempo(context.Background(), s.Client(), s.URL, w, time.Now()); err == nil {
				t.Fatal("mutated Tempo response accepted")
			}
		})
	}
}

func TestTempoCountQueryEdgeCases(t *testing.T) {
	respond := func(body string) (*httptest.Server, *http.Client) {
		s := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(rw, body)
		}))
		return s, s.Client()
	}

	server, client := respond(`{"series":[{"samples":[{"timestampMs":"1"},{"timestampMs":"2","value":"3"}]}]}`)
	n, err := tempoCountQuery(context.Background(), client, server.URL, "{} | count_over_time()", 1, 2, "1s")
	server.Close()
	if err != nil || n != 3 {
		t.Fatalf("zero-omitted sum: n=%d err=%v, want 3", n, err)
	}

	server, client = respond(`{"status":"COMPLETE"}`)
	if n, err := tempoCountQuery(context.Background(), client, server.URL, "q", 1, 2, "1s"); err != nil || n != 0 {
		t.Fatalf("missing series: n=%d err=%v", n, err)
	}
	server.Close()

	for name, body := range map[string]string{
		"partial":     `{"status":"PARTIAL","message":"too busy","series":[{"samples":[{"value":2}]}]}`,
		"partial num": `{"status":1}`,
		"message":     `{"message":"warning"}`,
		"histogram":   `{"series":[{"samples":[{"histogram":{"count":"1"}}]}]}`,
		"negative":    `{"series":[{"samples":[{"value":-1}]}]}`,
		"fraction":    `{"series":[{"samples":[{"value":1.5}]}]}`,
		"bad value":   `{"series":[{"samples":[{"value":"NaN"}]}]}`,
		"bad series":  `{"series":"no"}`,
	} {
		server, client := respond(body)
		if n, err := tempoCountQuery(context.Background(), client, server.URL, "q", 1, 2, "1s"); err == nil {
			t.Errorf("%s: accepted n=%d", name, n)
		}
		server.Close()
	}

	for _, body := range []string{`{"status":"COMPLETE"}`, `{"status":0}`, `{}`} {
		server, client := respond(body)
		if _, err := tempoCountQuery(context.Background(), client, server.URL, "q", 1, 2, "1s"); err != nil {
			t.Errorf("complete body %s rejected: %v", body, err)
		}
		server.Close()
	}
}

func TestParseTempoTraceForms(t *testing.T) {
	w := verifyWorkload()
	id := w.SampleTraceIDs()[0]
	trace, err := tempoTraceJSON(w, id)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := parseTempoTrace(trace, id.String())
	if err != nil {
		t.Fatalf("base64 trace rejected: %v", err)
	}
	if len(parsed.Spans) != replay.SpansPerTrace {
		t.Fatalf("got %d spans", len(parsed.Spans))
	}

	// Direct resourceSpans without the {"trace":...} wrapper, with numeric
	// kind/status codes and hex IDs.
	direct := map[string]any{
		"resourceSpans": []any{map[string]any{
			"resource": map[string]any{"attributes": []any{map[string]any{
				"key": "service.name", "value": map[string]any{"string_value": "checkout"},
			}}},
			"scope_spans": []any{map[string]any{"spans": []any{map[string]any{
				"trace_id":             id.String(),
				"span_id":              "0000000000000001",
				"name":                 "op",
				"kind":                 float64(2),
				"status":               map[string]any{"code": float64(1)},
				"start_time_unix_nano": "100",
				"end_time_unix_nano":   "200",
			}}}},
		}},
	}
	parsed, err = parseTempoTrace(direct, id.String())
	if err != nil {
		t.Fatalf("direct trace rejected: %v", err)
	}
	if parsed.Spans[0].Kind != "server" || parsed.Spans[0].Status != "ok" || parsed.Spans[0].ParentSpanID != "" || parsed.Spans[0].StartNS != 100 || parsed.Spans[0].EndNS != 200 {
		t.Fatalf("unexpected parsed span: %+v", parsed.Spans[0])
	}

	badCases := map[string]func(map[string]any){
		"no spans": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"] = []any{}
		},
		"missing service": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["resource"] = map[string]any{"attributes": []any{}}
		},
		"wrong trace": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)["trace_id"] = "ffffffffffffffffffffffffffffffff"
		},
		"bad id": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)["span_id"] = "not-an-id"
		},
		"bad kind": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)["kind"] = float64(99)
		},
		"bad status": func(m map[string]any) {
			m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any)["status"] = map[string]any{"code": float64(99)}
		},
		"missing end": func(m map[string]any) {
			delete(m["resourceSpans"].([]any)[0].(map[string]any)["scope_spans"].([]any)[0].(map[string]any)["spans"].([]any)[0].(map[string]any), "end_time_unix_nano")
		},
	}
	for name, fn := range badCases {
		clone := decodeJSONForTest(t, direct)
		fn(clone)
		if _, err := parseTempoTrace(clone, id.String()); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	if _, err := parseTempoTrace(map[string]any{}, id.String()); err == nil {
		t.Error("empty trace accepted")
	}
	if _, err := parseTempoTrace(map[string]any{"trace": map[string]any{}}, id.String()); err == nil {
		t.Error("empty trace wrapper accepted")
	}
}

func decodeJSONForTest(t *testing.T, v any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	root, err := decodeJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	m, err := asMap(root)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func clickhouseTraceRows(w replay.Workload, id model.TraceID, mutate func([]map[string]any)) ([]map[string]any, error) {
	spans, err := w.ExpectedTrace(id)
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(spans))
	for _, s := range spans {
		row := map[string]any{
			"trace_id":           s.TraceID.String(),
			"span_id":            s.SpanID.String(),
			"parent_span_id":     s.ParentSpanID.String(),
			"name":               s.Name,
			"kind":               int(s.Kind),
			"kind_string":        s.Kind.String(),
			"status_code":        int(s.Status),
			"status_code_string": statusEnumName(s.Status),
			"start_ns":           strconv.FormatInt(s.StartTime, 10),
			"duration_nano":      strconv.FormatInt(s.EndTime-s.StartTime, 10),
			"service":            s.ServiceName,
		}
		rows = append(rows, row)
	}
	if mutate != nil {
		mutate(rows)
		return rows, nil
	}
	return rows, nil
}

type signozMock struct {
	w            replay.Workload
	total        int
	errors       int
	countNumeric bool
	traceCode    int
	countCode    int
	emptyTrace   bool
	badTraceID   bool
	invalidJSON  bool
	rowMutate    func([]map[string]any)
}

func (m *signozMock) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(rw, "method", 405)
		return
	}
	body, _ := io.ReadAll(r.Body)
	sql := string(body)
	if m.invalidJSON {
		_, _ = io.WriteString(rw, "{not json}\n")
		return
	}
	switch {
	case strings.Contains(sql, "count() AS n"):
		if m.countCode != 0 {
			http.Error(rw, "clickhouse error", m.countCode)
			return
		}
		n := m.total
		if strings.Contains(sql, "status_code = 2") {
			n = m.errors
		}
		row := map[string]any{"n": n}
		if !m.countNumeric {
			row["n"] = strconv.Itoa(n)
		}
		data, _ := json.Marshal(row)
		_, _ = rw.Write(append(data, '\n'))
	default:
		if m.traceCode != 0 {
			http.Error(rw, "clickhouse error", m.traceCode)
			return
		}
		const marker = "trace_id = '"
		i := strings.Index(sql, marker)
		if i < 0 {
			http.Error(rw, "bad query", 400)
			return
		}
		rest := sql[i+len(marker):]
		j := strings.IndexByte(rest, '\'')
		if j < 0 {
			http.Error(rw, "bad query", 400)
			return
		}
		id := rest[:j]
		rows, err := clickhouseTraceRows(m.w, mustTraceID(id), m.rowMutate)
		if err != nil {
			http.Error(rw, "not found", 404)
			return
		}
		if m.emptyTrace {
			rows = nil
		}
		if m.badTraceID {
			rows[1]["trace_id"] = "ffffffffffffffffffffffffffffffff"
		}
		for _, row := range rows {
			data, _ := json.Marshal(row)
			_, _ = rw.Write(append(data, '\n'))
		}
	}
}

func TestVerifySignoz(t *testing.T) {
	w := verifyWorkload()
	mock := &signozMock{w: w, total: w.Rows, errors: w.ErrorCount()}
	server := httptest.NewServer(mock)
	defer server.Close()
	v, err := VerifySignoz(context.Background(), server.Client(), server.URL, w)
	assertVerified(t, w, v, err, SourceSignoz)

	// Numeric count row is also accepted.
	numeric := *mock
	numeric.countNumeric = true
	numericServer := httptest.NewServer(&numeric)
	if _, err := VerifySignoz(context.Background(), numericServer.Client(), numericServer.URL, w); err != nil {
		t.Fatalf("numeric count row rejected: %v", err)
	}
	numericServer.Close()

	for name, tc := range map[string]struct {
		mutate func(*signozMock)
	}{
		"total":        {func(m *signozMock) { m.total++ }},
		"errors":       {func(m *signozMock) { m.errors++ }},
		"count code":   {func(m *signozMock) { m.countCode = 500 }},
		"trace code":   {func(m *signozMock) { m.traceCode = 404 }},
		"empty trace":  {func(m *signozMock) { m.emptyTrace = true }},
		"wrong trace":  {func(m *signozMock) { m.badTraceID = true }},
		"invalid json": {func(m *signozMock) { m.invalidJSON = true }},
		"wrong field": {func(m *signozMock) {
			m.rowMutate = func(rows []map[string]any) { rows[0]["name"] = "wrong" }
		}},
		"wrong kind": {func(m *signozMock) {
			m.rowMutate = func(rows []map[string]any) { rows[0]["kind"] = 99; rows[0]["kind_string"] = "BOGUS" }
		}},
	} {
		t.Run(name, func(t *testing.T) {
			m := *mock
			m.total, m.errors = w.Rows, w.ErrorCount()
			m.countCode, m.traceCode, m.emptyTrace, m.badTraceID, m.invalidJSON, m.rowMutate = 0, 0, false, false, false, nil
			tc.mutate(&m)
			s := httptest.NewServer(&m)
			defer s.Close()
			if _, err := VerifySignoz(context.Background(), s.Client(), s.URL, w); err == nil {
				t.Fatal("mutated Signoz response accepted")
			}
		})
	}
}

func TestDecodeJSONRejectsTrailingDataAndClickHouseOverflow(t *testing.T) {
	for _, bad := range []string{`{"a":1}{"b":2}`, `{"a":1} trailing`, `123 456`} {
		if _, err := decodeJSON([]byte(bad)); err == nil {
			t.Errorf("decodeJSON(%q) succeeded, want trailing-token error", bad)
		}
	}
	if _, err := decodeJSON([]byte("  {\"ok\":true}\n  ")); err != nil {
		t.Errorf("decodeJSON valid with whitespace failed: %v", err)
	}

	overflowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		chunk := []byte(strings.Repeat("a", 1<<20))
		for i := 0; i <= maxBodyBytes/(1<<20); i++ {
			_, _ = w.Write(chunk)
		}
	}))
	defer overflowServer.Close()
	if _, err := clickhouseRows(context.Background(), overflowServer.Client(), overflowServer.URL, "SELECT 1"); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("clickhouseRows overflow err = %v, want exceeds limit error", err)
	}
}

func TestParseSignozSpanFallbacks(t *testing.T) {
	id := "0123456789abcdef0123456789abcdef"
	base := func() map[string]any {
		return map[string]any{
			"trace_id": id, "span_id": "0000000000000001", "parent_span_id": "",
			"service": "checkout", "name": "op", "kind": "2", "kind_string": "Server",
			"status_code": "2", "status_code_string": "STATUS_CODE_ERROR",
			"start_ns": "100", "duration_nano": "50",
		}
	}
	span, err := parseSignozSpan(base(), id)
	if err != nil {
		t.Fatal(err)
	}
	if span.Kind != "server" || span.Status != "error" || span.StartNS != 100 || span.EndNS != 150 {
		t.Fatalf("unexpected span: %+v", span)
	}
	row := base()
	delete(row, "kind")
	delete(row, "status_code")
	row["kind_string"] = "Server"
	row["status_code_string"] = "ERROR"
	span, err = parseSignozSpan(row, id)
	if err != nil {
		t.Fatal(err)
	}
	if span.Kind != "server" || span.Status != "error" {
		t.Fatalf("fallback parse failed: %+v", span)
	}
	row = base()
	row["trace_id"] = strings.Repeat("f", 32)
	if _, err := parseSignozSpan(row, id); err == nil {
		t.Fatal("wrong trace_id accepted")
	}
	row = base()
	delete(row, "service")
	if _, err := parseSignozSpan(row, id); err == nil {
		t.Fatal("missing service accepted")
	}
	row = base()
	row["kind"] = 2.5
	row["kind_string"] = "bogus"
	if _, err := parseSignozSpan(row, id); err == nil {
		t.Fatal("bad kind accepted")
	}
}

func TestHTTPGetErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			_, _ = io.WriteString(rw, "ok")
		default:
			http.Error(rw, "nope", 503)
		}
	}))
	defer server.Close()
	if body, err := httpGet(context.Background(), server.Client(), server.URL+"/ok", nil); err != nil || string(body) != "ok" {
		t.Fatalf("ok request failed: body=%q err=%v", body, err)
	}
	if _, err := httpGet(context.Background(), server.Client(), server.URL+"/fail", nil); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected status error, got %v", err)
	}
	if _, err := clickhouseRows(context.Background(), server.Client(), server.URL, "SELECT 1"); err == nil {
		t.Fatal("expected clickhouse HTTP error")
	}
}
