package compare

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

const (
	SourceSabi    = "sabi-api"
	SourceTempo   = "tempo-http"
	SourceSignoz  = "clickhouse-distributed_signoz_index_v3"
	maxBodyBytes  = 16 << 20
	sabiQueryBase = "/api/search?q="
)

func httpGet(ctx context.Context, client *http.Client, rawURL string, headers map[string]string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBodyBytes {
		return nil, fmt.Errorf("GET %s: response exceeds %d bytes", rawURL, maxBodyBytes)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s: %s", rawURL, res.Status, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func rejectSummaryFlags(m map[string]any) error {
	for _, key := range []string{"summarized", "approximate", "truncated"} {
		if v, ok := m[key]; ok {
			if b, ok := v.(bool); ok && b {
				return fmt.Errorf("response has %s=true", key)
			}
		}
	}
	return nil
}

func flagTrue(m map[string]any, keys ...string) bool {
	for _, k := range keys {
		if b, ok := m[k].(bool); ok && b {
			return true
		}
	}
	return false
}

func verifySabi(ctx context.Context, client *http.Client, base string, w replay.Workload) (ObservedResult, error) {
	var out ObservedResult
	counts := []struct {
		query string
		want  int
		which *int
	}{
		{"| count()", w.Rows, &out.TotalSpans},
		{"status=error | count()", w.ErrorCount(), &out.ErrorSpans},
	}
	for _, c := range counts {
		body, err := httpGet(ctx, client, base+sabiQueryBase+url.QueryEscape(c.query), map[string]string{"Accept": "application/json"})
		if err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		root, err := decodeJSON(body)
		if err != nil {
			return out, fmt.Errorf("sabi count %q: decode: %w", c.query, err)
		}
		m, err := asMap(root)
		if err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		if err := rejectSummaryFlags(m); err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		matched, err := asInt64Field(m, "matched")
		if err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		if matched != int64(c.want) {
			return out, fmt.Errorf("sabi count %q: matched %d, want %d", c.query, matched, c.want)
		}
		groups, err := asSlice(m["groups"])
		if err != nil {
			return out, fmt.Errorf("sabi count %q: groups: %w", c.query, err)
		}
		if len(groups) != 1 {
			return out, fmt.Errorf("sabi count %q: got %d groups, want 1", c.query, len(groups))
		}
		g, err := asMap(groups[0])
		if err != nil {
			return out, fmt.Errorf("sabi count %q: group: %w", c.query, err)
		}
		if err := rejectSummaryFlags(g); err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		val, err := asInt64Field(g, "value")
		if err != nil {
			return out, fmt.Errorf("sabi count %q: %w", c.query, err)
		}
		if val != int64(c.want) {
			return out, fmt.Errorf("sabi count %q: value %d, want %d", c.query, val, c.want)
		}
		*c.which = int(val)
	}

	body, err := httpGet(ctx, client, base+"/api/stats", map[string]string{"Accept": "application/json"})
	if err != nil {
		return out, fmt.Errorf("sabi stats: %w", err)
	}
	root, err := decodeJSON(body)
	if err != nil {
		return out, fmt.Errorf("sabi stats: decode: %w", err)
	}
	stats, err := asMap(root)
	if err != nil {
		return out, fmt.Errorf("sabi stats: %w", err)
	}
	if flagTrue(stats, "degraded") {
		return out, fmt.Errorf("sabi stats: degraded=true")
	}
	if last, ok := stats["last_error"].(string); ok && last != "" {
		return out, fmt.Errorf("sabi stats: last_error=%q", last)
	}
	for _, key := range []string{"wal_errors", "flush_errors", "compaction_errors", "tier_errors", "retention_errors", "ingest_errors"} {
		if v, ok := stats[key]; ok {
			n, err := asInt64(v)
			if err != nil {
				return out, fmt.Errorf("sabi stats %s: %w", key, err)
			}
			if n != 0 {
				return out, fmt.Errorf("sabi stats: %s=%d", key, n)
			}
		}
	}
	ingested, err := asInt64Field(stats, "ingested_spans")
	if err != nil {
		return out, fmt.Errorf("sabi stats: %w", err)
	}
	if ingested != int64(w.Rows) {
		return out, fmt.Errorf("sabi stats: ingested_spans=%d, want %d", ingested, w.Rows)
	}

	for _, id := range w.SampleTraceIDs() {
		body, err := httpGet(ctx, client, base+"/api/traces/"+id.String(), map[string]string{"Accept": "application/json"})
		if err != nil {
			return out, fmt.Errorf("sabi trace %s: %w", id, err)
		}
		root, err := decodeJSON(body)
		if err != nil {
			return out, fmt.Errorf("sabi trace %s: decode: %w", id, err)
		}
		m, err := asMap(root)
		if err != nil {
			return out, fmt.Errorf("sabi trace %s: %w", id, err)
		}
		if err := rejectSummaryFlags(m); err != nil {
			return out, fmt.Errorf("sabi trace %s: %w", id, err)
		}
		t, err := parseSabiTrace(m, id.String())
		if err != nil {
			return out, fmt.Errorf("sabi trace %s: %w", id, err)
		}
		out.SampleTraces = append(out.SampleTraces, t)
	}
	return out, nil
}

func parseSabiTrace(root map[string]any, wantID string) (ObservedTrace, error) {
	traceID, err := asStringField(root, "trace_id")
	if err != nil {
		return ObservedTrace{}, err
	}
	if !strings.EqualFold(traceID, wantID) {
		return ObservedTrace{}, fmt.Errorf("response trace_id %s, want %s", traceID, wantID)
	}
	total, err := asInt64Field(root, "total_spans")
	if err != nil {
		return ObservedTrace{}, err
	}
	roots, err := asSlice(root["roots"])
	if err != nil {
		return ObservedTrace{}, fmt.Errorf("roots: %w", err)
	}
	var spans []CanonicalSpan
	var walk func(nodes []any) error
	walk = func(nodes []any) error {
		for _, node := range nodes {
			m, err := asMap(node)
			if err != nil {
				return err
			}
			span, err := parseSabiNode(m)
			if err != nil {
				return err
			}
			spans = append(spans, span)
			if children, ok := m["children"]; ok && children != nil {
				childList, err := asSlice(children)
				if err != nil {
					return fmt.Errorf("children: %w", err)
				}
				if err := walk(childList); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(roots); err != nil {
		return ObservedTrace{}, err
	}
	if int64(len(spans)) != total {
		return ObservedTrace{}, fmt.Errorf("total_spans=%d but tree has %d spans", total, len(spans))
	}
	return ObservedTrace{TraceID: strings.ToLower(wantID), Spans: spans}, nil
}

func parseSabiNode(m map[string]any) (CanonicalSpan, error) {
	span := CanonicalSpan{}
	var err error
	fields := []struct {
		keys []string
		dst  *string
	}{
		{[]string{"trace_id"}, &span.TraceID},
		{[]string{"span_id"}, &span.SpanID},
		{[]string{"service"}, &span.Service},
		{[]string{"name"}, &span.Name},
	}
	for _, f := range fields {
		*f.dst, err = asStringField(m, f.keys...)
		if err != nil {
			return span, err
		}
	}
	if v := getField(m, "parent_span_id"); v != nil {
		span.ParentSpanID, err = asString(v)
		if err != nil {
			return span, fmt.Errorf("parent_span_id: %w", err)
		}
		span.ParentSpanID = normalizeOptionalID(span.ParentSpanID)
	}
	kindRaw := getField(m, "kind")
	span.Kind, err = canonicalKindFromValue(kindRaw)
	if err != nil {
		return span, err
	}
	statusRaw := getField(m, "status")
	span.Status, err = canonicalStatusFromValue(statusRaw)
	if err != nil {
		return span, err
	}
	span.StartNS, err = asInt64Field(m, "start_ns")
	if err != nil {
		return span, err
	}
	span.EndNS, err = asInt64Field(m, "end_ns")
	if err != nil {
		return span, err
	}
	return span, nil
}

func verifyTempo(ctx context.Context, client *http.Client, base string, w replay.Workload, end time.Time) (ObservedResult, error) {
	var out ObservedResult
	start := w.StartNS - int64(5*time.Second)
	endNS := end.UnixNano()
	if endNS <= start {
		endNS = start + int64(time.Second)
	}
	window := time.Duration(endNS - start)
	stepSec := int(math.Ceil(window.Seconds() / 240))
	if stepSec < 1 {
		stepSec = 1
	}
	step := fmt.Sprintf("%ds", stepSec)
	for _, c := range []struct {
		query string
		want  int
		dst   *int
	}{
		{"{} | count_over_time()", w.Rows, &out.TotalSpans},
		{"{ status = error } | count_over_time()", w.ErrorCount(), &out.ErrorSpans},
	} {
		total, err := tempoCountQuery(ctx, client, base, c.query, start, endNS, step)
		if err != nil {
			return out, fmt.Errorf("tempo query %q: %w", c.query, err)
		}
		if total != int64(c.want) {
			return out, fmt.Errorf("tempo query %q: count %d, want %d", c.query, total, c.want)
		}
		*c.dst = int(total)
	}
	for _, id := range w.SampleTraceIDs() {
		body, err := httpGet(ctx, client, base+"/api/traces/"+id.String(), map[string]string{"Accept": "application/json"})
		if err != nil {
			return out, fmt.Errorf("tempo trace %s: %w", id, err)
		}
		root, err := decodeJSON(body)
		if err != nil {
			return out, fmt.Errorf("tempo trace %s: decode: %w", id, err)
		}
		m, err := asMap(root)
		if err != nil {
			return out, fmt.Errorf("tempo trace %s: %w", id, err)
		}
		if err := checkTempoComplete(m, "trace"); err != nil {
			return out, fmt.Errorf("tempo trace %s: %w", id, err)
		}
		t, err := parseTempoTrace(m, id.String())
		if err != nil {
			return out, fmt.Errorf("tempo trace %s: %w", id, err)
		}
		out.SampleTraces = append(out.SampleTraces, t)
	}
	return out, nil
}

func tempoCountQuery(ctx context.Context, client *http.Client, base, query string, startNS, endNS int64, step string) (int64, error) {
	q := url.Values{}
	q.Set("q", query)
	q.Set("start", fmt.Sprintf("%d", startNS))
	q.Set("end", fmt.Sprintf("%d", endNS))
	q.Set("step", step)
	body, err := httpGet(ctx, client, base+"/api/metrics/query_range?"+q.Encode(), map[string]string{"Accept": "application/json"})
	if err != nil {
		return 0, err
	}
	root, err := decodeJSON(body)
	if err != nil {
		return 0, fmt.Errorf("decode: %w", err)
	}
	m, err := asMap(root)
	if err != nil {
		return 0, err
	}
	if err := checkTempoComplete(m, "metrics"); err != nil {
		return 0, err
	}
	var sum float64
	if seriesVal, ok := m["series"]; ok && seriesVal != nil {
		series, err := asSlice(seriesVal)
		if err != nil {
			return 0, fmt.Errorf("series: %w", err)
		}
		for _, sv := range series {
			sm, err := asMap(sv)
			if err != nil {
				return 0, fmt.Errorf("series entry: %w", err)
			}
			samplesVal, ok := sm["samples"]
			if !ok || samplesVal == nil {
				continue
			}
			samples, err := asSlice(samplesVal)
			if err != nil {
				return 0, fmt.Errorf("samples: %w", err)
			}
			for _, sampleVal := range samples {
				sample, err := asMap(sampleVal)
				if err != nil {
					return 0, fmt.Errorf("sample: %w", err)
				}
				if _, hasHistogram := sample["histogram"]; hasHistogram {
					return 0, fmt.Errorf("unexpected histogram sample in count query")
				}
				// gogo/jsonpb omits zero-valued fields, so a zero sample has no
				// "value" member at all.
				var f float64
				if val, ok := sample["value"]; ok && val != nil {
					f, err = asFloat64(val)
					if err != nil {
						return 0, fmt.Errorf("sample value: %w", err)
					}
				}
				if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
					return 0, fmt.Errorf("invalid sample value %v", f)
				}
				sum += f
			}
		}
	}
	if math.Abs(sum-math.Round(sum)) > 1e-6 {
		return 0, fmt.Errorf("non-integer count sum %v", sum)
	}
	return int64(math.Round(sum)), nil
}

// checkTempoComplete rejects partial Tempo responses. COMPLETE is the zero
// enum value, so jsonpb omits it on complete responses; messages may also be
// numeric or an enum name.
func checkTempoComplete(m map[string]any, what string) error {
	if statusVal, ok := m["status"]; ok && statusVal != nil {
		s, num, err := stringOrNumber(statusVal)
		if err != nil {
			return fmt.Errorf("tempo %s status: %w", what, err)
		}
		complete := false
		if num != nil {
			complete = *num == 0
		} else {
			name := strings.ToUpper(strings.TrimSpace(s))
			name = strings.TrimPrefix(name, "PARTIAL_STATUS_")
			name = strings.TrimPrefix(name, "STATUS_CODE_")
			complete = name == "COMPLETE"
		}
		if !complete {
			msg, _ := m["message"].(string)
			return fmt.Errorf("partial Tempo %s response (status=%v message=%q)", what, statusVal, msg)
		}
	}
	if msg, ok := m["message"].(string); ok && msg != "" {
		return fmt.Errorf("Tempo %s response message: %s", what, msg)
	}
	return nil
}

// tempoResourceSpans returns the Tempo trace's resourceSpans list. The
// /api/traces/{id} HTTP API wraps it in TraceByIDResponse ({"trace":{...}});
// older and internal representations expose batches directly.
func tempoResourceSpans(root map[string]any) ([]any, error) {
	holder := root
	if tv, ok := root["trace"]; ok && tv != nil {
		tm, err := asMap(tv)
		if err != nil {
			return nil, fmt.Errorf("trace: %w", err)
		}
		holder = tm
	}
	val, ok := getFieldOK(holder, "resourceSpans", "resource_spans", "batches")
	if !ok {
		return nil, fmt.Errorf("missing trace resourceSpans")
	}
	if val == nil {
		return nil, fmt.Errorf("trace has no resourceSpans")
	}
	list, err := asSlice(val)
	if err != nil {
		return nil, fmt.Errorf("resourceSpans: %w", err)
	}
	return list, nil
}

func parseTempoTrace(root map[string]any, wantID string) (ObservedTrace, error) {
	batches, err := tempoResourceSpans(root)
	if err != nil {
		return ObservedTrace{}, err
	}
	var spans []CanonicalSpan
	for _, bv := range batches {
		batch, err := asMap(bv)
		if err != nil {
			return ObservedTrace{}, err
		}
		service := ""
		if resVal, ok := batch["resource"]; ok && resVal != nil {
			res, err := asMap(resVal)
			if err != nil {
				return ObservedTrace{}, fmt.Errorf("resource: %w", err)
			}
			if svc, ok := otlpAttributesService(res["attributes"]); ok {
				service = svc
			}
		}
		scopeVal, ok := getFieldOK(batch, "scopeSpans", "scope_spans")
		if !ok {
			continue
		}
		scopes, err := asSlice(scopeVal)
		if err != nil {
			return ObservedTrace{}, fmt.Errorf("scopeSpans: %w", err)
		}
		for _, scv := range scopes {
			sc, err := asMap(scv)
			if err != nil {
				return ObservedTrace{}, err
			}
			spansVal, ok := sc["spans"]
			if !ok || spansVal == nil {
				continue
			}
			spanList, err := asSlice(spansVal)
			if err != nil {
				return ObservedTrace{}, fmt.Errorf("spans: %w", err)
			}
			for _, spv := range spanList {
				spm, err := asMap(spv)
				if err != nil {
					return ObservedTrace{}, err
				}
				span, err := parseTempoSpan(spm, service)
				if err != nil {
					return ObservedTrace{}, err
				}
				spans = append(spans, span)
			}
		}
	}
	if len(spans) == 0 {
		return ObservedTrace{}, fmt.Errorf("trace has no spans")
	}
	want := strings.ToLower(wantID)
	for _, s := range spans {
		if s.TraceID != want {
			return ObservedTrace{}, fmt.Errorf("returned span belongs to trace %s, want %s", s.TraceID, want)
		}
	}
	return ObservedTrace{TraceID: want, Spans: spans}, nil
}

func getFieldOK(m map[string]any, keys ...string) (any, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v, true
		}
	}
	return nil, false
}

func parseTempoSpan(m map[string]any, service string) (CanonicalSpan, error) {
	span := CanonicalSpan{Service: service}
	var err error
	traceRaw, err := asStringField(m, "traceId", "trace_id")
	if err != nil {
		return span, err
	}
	span.TraceID, err = decodeOTLPID(traceRaw, 16)
	if err != nil {
		return span, fmt.Errorf("traceId: %w", err)
	}
	spanRaw, err := asStringField(m, "spanId", "span_id")
	if err != nil {
		return span, err
	}
	span.SpanID, err = decodeOTLPID(spanRaw, 8)
	if err != nil {
		return span, fmt.Errorf("spanId: %w", err)
	}
	if parentVal := getField(m, "parentSpanId", "parent_span_id"); parentVal != nil {
		parentRaw, err := asString(parentVal)
		if err != nil {
			return span, fmt.Errorf("parentSpanId: %w", err)
		}
		if parentRaw != "" {
			span.ParentSpanID, err = decodeOTLPID(parentRaw, 8)
			if err != nil {
				return span, fmt.Errorf("parentSpanId: %w", err)
			}
			span.ParentSpanID = normalizeOptionalID(span.ParentSpanID)
		}
	}
	span.Name, err = asStringField(m, "name")
	if err != nil {
		return span, err
	}
	if kindVal, ok := getFieldOK(m, "kind"); ok && kindVal != nil {
		span.Kind, err = canonicalKindFromValue(kindVal)
		if err != nil {
			return span, err
		}
	} else {
		span.Kind = "unspecified"
	}
	statusRaw := getField(m, "status")
	if statusRaw == nil {
		span.Status = "unset"
	} else {
		sm, err := asMap(statusRaw)
		if err != nil {
			return span, fmt.Errorf("status: %w", err)
		}
		code := getField(sm, "code")
		if code == nil {
			span.Status = "unset"
		} else {
			span.Status, err = canonicalStatusFromValue(code)
			if err != nil {
				return span, err
			}
		}
	}
	span.StartNS, err = asInt64Field(m, "startTimeUnixNano", "start_time_unix_nano")
	if err != nil {
		return span, err
	}
	span.EndNS, err = asInt64Field(m, "endTimeUnixNano", "end_time_unix_nano")
	if err != nil {
		return span, err
	}
	if span.Service == "" {
		return span, fmt.Errorf("missing service.name resource attribute")
	}
	return span, nil
}

func decodeOTLPID(s string, size int) (string, error) {
	wantHex := size * 2
	if len(s) == wantHex {
		if b, err := hex.DecodeString(s); err == nil && len(b) == size {
			return strings.ToLower(s), nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) == size {
			return hex.EncodeToString(b), nil
		}
	}
	return "", fmt.Errorf("invalid %d-byte OTLP ID %q", size, s)
}

func verifySignoz(ctx context.Context, client *http.Client, base string, w replay.Workload) (ObservedResult, error) {
	var out ObservedResult
	countSQL := "SELECT count() AS n FROM signoz_traces.distributed_signoz_index_v3 WHERE resources_string['service.name'] = 'checkout'"
	for _, c := range []struct {
		sql  string
		want int
		dst  *int
	}{
		{countSQL, w.Rows, &out.TotalSpans},
		{countSQL + " AND status_code = 2", w.ErrorCount(), &out.ErrorSpans},
	} {
		rows, err := clickhouseRows(ctx, client, base, c.sql)
		if err != nil {
			return out, fmt.Errorf("signoz count: %w", err)
		}
		if len(rows) != 1 {
			return out, fmt.Errorf("signoz count: got %d rows, want 1", len(rows))
		}
		n, err := asInt64Field(rows[0], "n")
		if err != nil {
			return out, fmt.Errorf("signoz count: %w", err)
		}
		if n != int64(c.want) {
			return out, fmt.Errorf("signoz count: got %d, want %d", n, c.want)
		}
		*c.dst = int(n)
	}
	for _, id := range w.SampleTraceIDs() {
		sql := fmt.Sprintf(`SELECT trace_id, span_id, parent_span_id, name, kind, kind_string, status_code, status_code_string, toUnixTimestamp64Nano(timestamp) AS start_ns, duration_nano, resources_string['service.name'] AS service FROM signoz_traces.distributed_signoz_index_v3 WHERE trace_id = '%s' AND resources_string['service.name'] = 'checkout'`, id.String())
		rows, err := clickhouseRows(ctx, client, base, sql)
		if err != nil {
			return out, fmt.Errorf("signoz trace %s: %w", id, err)
		}
		trace := ObservedTrace{TraceID: id.String()}
		for _, row := range rows {
			span, err := parseSignozSpan(row, id.String())
			if err != nil {
				return out, fmt.Errorf("signoz trace %s: %w", id, err)
			}
			trace.Spans = append(trace.Spans, span)
		}
		if len(trace.Spans) == 0 {
			return out, fmt.Errorf("signoz trace %s: no spans", id)
		}
		out.SampleTraces = append(out.SampleTraces, trace)
	}
	return out, nil
}

func clickhouseRows(ctx context.Context, client *http.Client, base, sql string) ([]map[string]any, error) {
	query := sql + " FORMAT JSONEachRow"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/", strings.NewReader(query))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBodyBytes {
		return nil, fmt.Errorf("clickhouse response exceeds %d bytes", maxBodyBytes)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("clickhouse HTTP %s: %s", res.Status, strings.TrimSpace(string(body)))
	}
	var rows []map[string]any
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		v, err := decodeJSON([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("decode row: %w", err)
		}
		m, err := asMap(v)
		if err != nil {
			return nil, err
		}
		rows = append(rows, m)
	}
	return rows, nil
}

func parseSignozSpan(row map[string]any, wantTrace string) (CanonicalSpan, error) {
	span := CanonicalSpan{}
	var err error
	traceID, err := asStringField(row, "trace_id")
	if err != nil {
		return span, err
	}
	span.TraceID = strings.ToLower(strings.TrimRight(traceID, "\x00"))
	if span.TraceID != strings.ToLower(wantTrace) {
		return span, fmt.Errorf("row has trace_id %s, want %s", span.TraceID, wantTrace)
	}
	span.SpanID, err = asStringField(row, "span_id")
	if err != nil {
		return span, err
	}
	if v := row["parent_span_id"]; v != nil {
		span.ParentSpanID, err = asString(v)
		if err != nil {
			return span, fmt.Errorf("parent_span_id: %w", err)
		}
		span.ParentSpanID = normalizeOptionalID(span.ParentSpanID)
	}
	span.Service, err = asStringField(row, "service")
	if err != nil {
		return span, err
	}
	span.Name, err = asStringField(row, "name")
	if err != nil {
		return span, err
	}
	if kindVal, ok := row["kind"]; ok && kindVal != nil {
		span.Kind, err = canonicalKindFromValue(kindVal)
		if err != nil {
			if ks, ok := row["kind_string"]; ok {
				span.Kind, err = canonicalKindFromValue(ks)
			}
		}
		if err != nil {
			return span, err
		}
	} else {
		ks, err := asStringField(row, "kind_string")
		if err != nil {
			return span, err
		}
		span.Kind, err = canonicalKindFromValue(ks)
		if err != nil {
			return span, err
		}
	}
	if codeVal, ok := row["status_code"]; ok && codeVal != nil {
		span.Status, err = canonicalStatusFromValue(codeVal)
		if err != nil {
			if ss, ok := row["status_code_string"]; ok {
				span.Status, err = canonicalStatusFromValue(ss)
			}
		}
		if err != nil {
			return span, err
		}
	} else {
		ss, err := asStringField(row, "status_code_string")
		if err != nil {
			return span, err
		}
		span.Status, err = canonicalStatusFromValue(ss)
		if err != nil {
			return span, err
		}
	}
	span.StartNS, err = asInt64Field(row, "start_ns")
	if err != nil {
		return span, err
	}
	duration, err := asInt64Field(row, "duration_nano")
	if err != nil {
		return span, err
	}
	span.EndNS = span.StartNS + duration
	return span, nil
}

func verifyWith(source string, w replay.Workload, fn func() (ObservedResult, error)) (Verification, error) {
	start := time.Now()
	observed, err := fn()
	elapsed := time.Since(start).Nanoseconds()
	if err != nil {
		return Verification{ReadbackSource: source, ReadbackNS: elapsed}, err
	}
	return VerifyReadback(source, w, observed, elapsed)
}

// VerifySabi reads back counts and sampled traces from a running Sabi API.
func VerifySabi(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error) {
	return verifyWith(SourceSabi, w, func() (ObservedResult, error) {
		return verifySabi(ctx, client, base, w)
	})
}

// VerifyTempo reads back counts and sampled traces from Tempo's HTTP API.
func VerifyTempo(ctx context.Context, client *http.Client, base string, w replay.Workload, end time.Time) (Verification, error) {
	return verifyWith(SourceTempo, w, func() (ObservedResult, error) {
		return verifyTempo(ctx, client, base, w, end)
	})
}

// VerifySignoz reads back counts and sampled traces from ClickHouse's HTTP API.
func VerifySignoz(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error) {
	return verifyWith(SourceSignoz, w, func() (ObservedResult, error) {
		return verifySignoz(ctx, client, base, w)
	})
}

// VerifyReadback checks the observed result against the workload and returns
// the verified verification metadata.
func VerifyReadback(source string, w replay.Workload, observed ObservedResult, readbackNS int64) (Verification, error) {
	if err := verifyObserved(w, observed); err != nil {
		return Verification{ReadbackSource: source, ReadbackNS: readbackNS}, err
	}
	return verificationFrom(source, observed, readbackNS), nil
}
