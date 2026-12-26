package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const defaultOTLPHTTP = "http://127.0.0.1:4318"

type otlpAnyValue struct {
	StringValue string `json:"stringValue,omitempty"`
	IntValue    string `json:"intValue,omitempty"`
}

type otlpAttr struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpResource struct {
	Attributes []otlpAttr `json:"attributes"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpStatus struct {
	Code int `json:"code"`
}

type otlpEvent struct {
	TimeUnixNano string     `json:"timeUnixNano"`
	Name         string     `json:"name"`
	Attributes   []otlpAttr `json:"attributes,omitempty"`
}

type otlpSpan struct {
	TraceID           string      `json:"traceId"`
	SpanID            string      `json:"spanId"`
	ParentSpanID      string      `json:"parentSpanId,omitempty"`
	Name              string      `json:"name"`
	Kind              int         `json:"kind"`
	StartTimeUnixNano string      `json:"startTimeUnixNano"`
	EndTimeUnixNano   string      `json:"endTimeUnixNano"`
	Attributes        []otlpAttr  `json:"attributes,omitempty"`
	Events            []otlpEvent `json:"events,omitempty"`
	Status            otlpStatus  `json:"status"`
}

type scopeSpans struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type resourceSpans struct {
	Resource   otlpResource `json:"resource"`
	ScopeSpans []scopeSpans `json:"scopeSpans"`
}

type exportTraceRequest struct {
	ResourceSpans []resourceSpans `json:"resourceSpans"`
}

type otlpLogRecord struct {
	TimeUnixNano         string       `json:"timeUnixNano"`
	ObservedTimeUnixNano string       `json:"observedTimeUnixNano"`
	SeverityNumber       int          `json:"severityNumber"`
	SeverityText         string       `json:"severityText"`
	Body                 otlpAnyValue `json:"body"`
	Attributes           []otlpAttr   `json:"attributes,omitempty"`
	TraceID              string       `json:"traceId"`
	SpanID               string       `json:"spanId"`
}

type scopeLogs struct {
	Scope      otlpScope       `json:"scope"`
	LogRecords []otlpLogRecord `json:"logRecords"`
}

type resourceLogs struct {
	Resource  otlpResource `json:"resource"`
	ScopeLogs []scopeLogs  `json:"scopeLogs"`
}

type exportLogsRequest struct {
	ResourceLogs []resourceLogs `json:"resourceLogs"`
}

type config struct {
	mode          string
	otlpHTTP      string
	otlpHTTPSet   bool
	authToken     string
	authTokenSet  bool
	tracesURL     string
	logsURL       string
	tracesHeaders http.Header
	logsHeaders   http.Header
	client        *http.Client
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "checkout-demo: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("checkout-demo", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var cfg config
	fs.StringVar(&cfg.mode, "mode", "demo", "Mode: demo, baseline, or nplus1")
	fs.StringVar(&cfg.otlpHTTP, "otlp-http", defaultOTLPHTTP, "OTLP/HTTP base URL")
	fs.StringVar(&cfg.authToken, "auth-token", "", "Bearer token (defaults to SABI_AUTH_TOKEN or OTLP headers env)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "otlp-http":
			cfg.otlpHTTPSet = true
		case "auth-token":
			cfg.authTokenSet = true
		}
	})

	tracesURL, err := resolveSignalURL(
		cfg.otlpHTTPSet,
		cfg.otlpHTTP,
		os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"),
		os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		"/v1/traces",
	)
	if err != nil {
		return err
	}
	cfg.tracesURL = tracesURL

	var logsURL string
	if cfg.mode == "demo" {
		logsURL, err = resolveSignalURL(
			cfg.otlpHTTPSet,
			cfg.otlpHTTP,
			os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"),
			os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
			"/v1/logs",
		)
		if err != nil {
			return err
		}
		cfg.logsURL = logsURL
	}

	envToken := os.Getenv("SABI_AUTH_TOKEN")
	cfg.tracesHeaders = resolveHeaders(
		cfg.authTokenSet,
		cfg.authToken,
		envToken,
		os.Getenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS"),
		os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"),
	)
	if cfg.mode == "demo" {
		cfg.logsHeaders = resolveHeaders(
			cfg.authTokenSet,
			cfg.authToken,
			envToken,
			os.Getenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS"),
			os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"),
		)
	}
	cfg.client = &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			// A 301, 302 or 303 can turn an export into a bodyless GET.
			if req.Method != http.MethodPost || len(via) >= 10 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	defer cfg.client.CloseIdleConnections()

	ctx := context.Background()
	switch cfg.mode {
	case "demo":
		return runDemo(ctx, &cfg, out)
	case "baseline":
		return runSingle(ctx, &cfg, out, 1, 9*time.Millisecond, "v1.4.2", "baseline")
	case "nplus1":
		return runSingle(ctx, &cfg, out, 12, 9*time.Millisecond, "v1.4.3", "nplus1")
	default:
		return fmt.Errorf("invalid --mode %q: must be demo, baseline, or nplus1", cfg.mode)
	}
}

func resolveSignalURL(flagSet bool, flagBase, signalEnv, baseEnv, suffix string) (string, error) {
	if flagSet {
		return appendSignalSuffix(flagBase, suffix)
	}
	if s := strings.TrimSpace(signalEnv); s != "" {
		return validateHTTPURL(s)
	}
	if b := strings.TrimSpace(baseEnv); b != "" {
		return appendSignalSuffix(b, suffix)
	}
	return appendSignalSuffix(flagBase, suffix)
}

func appendSignalSuffix(base, suffix string) (string, error) {
	trimmed := strings.TrimSpace(base)
	if trimmed == "" {
		return "", errors.New("empty OTLP/HTTP endpoint")
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "", fmt.Errorf("invalid OTLP endpoint URL %q", trimmed)
	}
	p := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(p, suffix) {
		p += suffix
	}
	u.Path = p
	u.RawPath = ""
	return u.String(), nil
}

func validateHTTPURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return "", fmt.Errorf("invalid OTLP endpoint URL %q", raw)
	}
	return raw, nil
}

func resolveHeaders(flagSet bool, flagToken, envToken, signalEnv, baseEnv string) http.Header {
	h := make(http.Header)
	applyHeaderEnv(h, baseEnv)
	applyHeaderEnv(h, signalEnv)
	if flagSet {
		if flagToken == "" {
			h.Del("Authorization")
		} else {
			h.Set("Authorization", "Bearer "+flagToken)
		}
		return h
	}
	if h.Get("Authorization") == "" && envToken != "" {
		h.Set("Authorization", "Bearer "+envToken)
	}
	return h
}

func applyHeaderEnv(dst http.Header, raw string) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	for pair := range strings.SplitSeq(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		val := strings.TrimSpace(v)
		if unescaped, err := url.PathUnescape(val); err == nil {
			val = unescaped
		}
		dst.Set(key, val)
	}
}

func runSingle(ctx context.Context, cfg *config, out io.Writer, dbCalls int, dbDur time.Duration, version, label string) error {
	tid, err := newTraceID()
	if err != nil {
		return err
	}
	start := time.Now().UTC().Add(-2 * time.Second)
	req, _, _, err := buildCheckoutTrace(tid, start, dbCalls, dbDur, false, version)
	if err != nil {
		return err
	}
	if err := postJSON(ctx, cfg.client, cfg.tracesURL, cfg.tracesHeaders, req); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s trace_id=%s db_calls=%d\n", label, tid, dbCalls)
	return err
}

func runDemo(ctx context.Context, cfg *config, out io.Writer) error {
	now := time.Now().UTC()
	baselineOffsets := []time.Duration{
		-70 * time.Second,
		-65 * time.Second,
		-60 * time.Second,
		-55 * time.Second,
		-50 * time.Second,
		-45 * time.Second,
		-40 * time.Second,
	}
	baselineDurs := []time.Duration{
		8 * time.Millisecond,
		9 * time.Millisecond,
		7 * time.Millisecond,
		10 * time.Millisecond,
		9 * time.Millisecond,
		11 * time.Millisecond,
		8 * time.Millisecond,
	}
	baselineIDs := make([]string, 0, len(baselineOffsets))
	for i, off := range baselineOffsets {
		tid, err := newTraceID()
		if err != nil {
			return err
		}
		req, _, _, err := buildCheckoutTrace(tid, now.Add(off), 1, baselineDurs[i], false, "v1.4.2")
		if err != nil {
			return err
		}
		if err := postJSON(ctx, cfg.client, cfg.tracesURL, cfg.tracesHeaders, req); err != nil {
			return fmt.Errorf("send baseline trace %d: %w", i+1, err)
		}
		baselineIDs = append(baselineIDs, tid)
	}

	unchangedID, err := newTraceID()
	if err != nil {
		return err
	}
	unchangedReq, _, _, err := buildCheckoutTrace(unchangedID, now.Add(-30*time.Second), 1, 9*time.Millisecond, false, "v1.4.2")
	if err != nil {
		return err
	}
	if err := postJSON(ctx, cfg.client, cfg.tracesURL, cfg.tracesHeaders, unchangedReq); err != nil {
		return fmt.Errorf("send unchanged trace: %w", err)
	}

	nplus1ID, err := newTraceID()
	if err != nil {
		return err
	}
	nplus1Start := now.Add(-20 * time.Second)
	nplus1Req, nplus1RootSpanID, nplus1End, err := buildCheckoutTrace(nplus1ID, nplus1Start, 12, 9*time.Millisecond, false, "v1.4.3")
	if err != nil {
		return err
	}
	if err := postJSON(ctx, cfg.client, cfg.tracesURL, cfg.tracesHeaders, nplus1Req); err != nil {
		return fmt.Errorf("send nplus1 trace: %w", err)
	}

	logTS := nplus1End.Add(-2 * time.Millisecond)
	logReq := exportLogsRequest{
		ResourceLogs: []resourceLogs{{
			Resource: resourceWithService("web", "v1.4.3"),
			ScopeLogs: []scopeLogs{{
				Scope: otlpScope{Name: "checkout-demo"},
				LogRecords: []otlpLogRecord{{
					TimeUnixNano:         nanoStr(logTS),
					ObservedTimeUnixNano: nanoStr(logTS),
					SeverityNumber:       13,
					SeverityText:         "WARN",
					Body:                 otlpAnyValue{StringValue: "checkout executed 12 SELECT order queries (possible N+1)"},
					Attributes: []otlpAttr{
						strAttr("http.route", "/checkout"),
						intAttr("db.query_count", 12),
					},
					TraceID: nplus1ID,
					SpanID:  nplus1RootSpanID,
				}},
			}},
		}},
	}
	if err := postJSON(ctx, cfg.client, cfg.logsURL, cfg.logsHeaders, logReq); err != nil {
		return fmt.Errorf("send correlated log: %w", err)
	}

	slowID, err := newTraceID()
	if err != nil {
		return err
	}
	slowReq, _, _, err := buildCheckoutTrace(slowID, now.Add(-10*time.Second), 1, 230*time.Millisecond, true, "v1.4.3")
	if err != nil {
		return err
	}
	if err := postJSON(ctx, cfg.client, cfg.tracesURL, cfg.tracesHeaders, slowReq); err != nil {
		return fmt.Errorf("send slow trace: %w", err)
	}

	fmt.Fprintf(out, "Sent checkout demo telemetry to %s:\n", baseDisplayURL(cfg.tracesURL))
	fmt.Fprintf(out, "  baseline (7 traces, 1 db call each): %s .. %s\n", baselineIDs[0], baselineIDs[len(baselineIDs)-1])
	fmt.Fprintf(out, "  unchanged (1 db call):               %s\n", unchangedID)
	fmt.Fprintf(out, "  n+1 regression (12 db calls + log):  %s\n", nplus1ID)
	fmt.Fprintf(out, "  slow db call (230ms + retry event):  %s\n", slowID)
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Run these commands:")
	fmt.Fprintf(out, "  sabi explain %s\n", nplus1ID)
	fmt.Fprintf(out, "  sabi explain %s\n", slowID)
	fmt.Fprintf(out, "  sabi explain %s --against %s\n", nplus1ID, unchangedID)
	fmt.Fprintf(out, "  sabi trace %s --logs\n", nplus1ID)
	fmt.Fprintf(out, "  sabi trace %s\n", slowID)
	fmt.Fprintf(out, "  sabi query 'service=web | bucket(1m) count()' --since 15m\n")
	fmt.Fprintf(out, "  sabi changes --window 15m\n")
	return nil
}

func baseDisplayURL(signalURL string) string {
	u, err := url.Parse(signalURL)
	if err != nil {
		return signalURL
	}
	return u.Scheme + "://" + u.Host
}

func buildCheckoutTrace(
	traceID string,
	start time.Time,
	dbCalls int,
	dbCallDur time.Duration,
	withRetry bool,
	version string,
) (exportTraceRequest, string, time.Time, error) {
	rootSpanID, err := newSpanID()
	if err != nil {
		return exportTraceRequest{}, "", time.Time{}, err
	}
	const preWork = 10 * time.Millisecond
	const postWork = 10 * time.Millisecond
	rootEnd := start.Add(preWork + time.Duration(dbCalls)*dbCallDur + postWork)

	webSpan := otlpSpan{
		TraceID:           traceID,
		SpanID:            rootSpanID,
		Name:              "POST /checkout",
		Kind:              2, // SPAN_KIND_SERVER
		StartTimeUnixNano: nanoStr(start),
		EndTimeUnixNano:   nanoStr(rootEnd),
		Attributes: []otlpAttr{
			strAttr("http.request.method", "POST"),
			strAttr("http.route", "/checkout"),
			intAttr("http.response.status_code", 200),
		},
		Status: otlpStatus{Code: 1}, // STATUS_CODE_OK
	}

	dbSpans := make([]otlpSpan, 0, dbCalls)
	for i := range dbCalls {
		sid, err := newSpanID()
		if err != nil {
			return exportTraceRequest{}, "", time.Time{}, err
		}
		dbStart := start.Add(preWork + time.Duration(i)*dbCallDur)
		dbEnd := dbStart.Add(dbCallDur)
		sp := otlpSpan{
			TraceID:           traceID,
			SpanID:            sid,
			ParentSpanID:      rootSpanID,
			Name:              "SELECT order",
			Kind:              3, // SPAN_KIND_CLIENT
			StartTimeUnixNano: nanoStr(dbStart),
			EndTimeUnixNano:   nanoStr(dbEnd),
			Attributes: []otlpAttr{
				strAttr("db.system", "postgresql"),
				strAttr("db.operation.name", "SELECT"),
				strAttr("db.collection.name", "orders"),
			},
			Status: otlpStatus{Code: 1},
		}
		if withRetry && i == 0 {
			sp.Events = []otlpEvent{{
				TimeUnixNano: nanoStr(dbStart.Add(dbCallDur / 2)),
				Name:         "retry",
				Attributes: []otlpAttr{
					intAttr("retry.attempt", 1),
					strAttr("retry.reason", "connection_pool_wait"),
				},
			}}
		}
		dbSpans = append(dbSpans, sp)
	}

	req := exportTraceRequest{
		ResourceSpans: []resourceSpans{
			{
				Resource:   resourceWithService("web", version),
				ScopeSpans: []scopeSpans{{Scope: otlpScope{Name: "checkout-demo"}, Spans: []otlpSpan{webSpan}}},
			},
			{
				Resource:   resourceWithService("db", version),
				ScopeSpans: []scopeSpans{{Scope: otlpScope{Name: "checkout-demo"}, Spans: dbSpans}},
			},
		},
	}
	return req, rootSpanID, rootEnd, nil
}

func resourceWithService(service, version string) otlpResource {
	attrs := []otlpAttr{strAttr("service.name", service)}
	if version != "" {
		attrs = append(attrs, strAttr("service.version", version))
	}
	return otlpResource{Attributes: attrs}
}

func strAttr(k, v string) otlpAttr {
	return otlpAttr{Key: k, Value: otlpAnyValue{StringValue: v}}
}

func intAttr(k string, v int64) otlpAttr {
	return otlpAttr{Key: k, Value: otlpAnyValue{IntValue: strconv.FormatInt(v, 10)}}
}

func nanoStr(t time.Time) string {
	return strconv.FormatInt(t.UnixNano(), 10)
}

func newTraceID() (string, error) {
	var b [16]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return "", err
		}
		if b != ([16]byte{}) {
			return hex.EncodeToString(b[:]), nil
		}
	}
}

func newSpanID() (string, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return "", err
		}
		if b != ([8]byte{}) {
			return hex.EncodeToString(b[:]), nil
		}
	}
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, headers http.Header, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	for k, vals := range headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	const limit = 1 << 20
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return fmt.Errorf("read response from %s: %w", endpoint, err)
	}
	if len(respBody) > limit {
		return fmt.Errorf("POST %s: HTTP %d response exceeds 1 MiB", endpoint, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	contentType := resp.Header.Get("Content-Type")
	if mediaType, _, err := mime.ParseMediaType(contentType); err != nil || mediaType != "application/json" {
		return fmt.Errorf("POST %s: expected application/json, got Content-Type %q", endpoint, contentType)
	}
	return checkOTLPPartialSuccess(endpoint, respBody)
}

func checkOTLPPartialSuccess(endpoint string, body []byte) error {
	var env *struct {
		PartialSuccess struct {
			RejectedSpans      json.Number `json:"rejectedSpans"`
			RejectedLogRecords json.Number `json:"rejectedLogRecords"`
			ErrorMessage       string      `json:"errorMessage"`
		} `json:"partialSuccess"`
	}
	if err := jsonv2.Unmarshal(body, &env); err != nil {
		return fmt.Errorf("POST %s: invalid OTLP response: %w", endpoint, err)
	}
	if env == nil {
		return fmt.Errorf("POST %s: invalid OTLP response: expected an object", endpoint)
	}
	rejSpans, ok := rejectedCount(env.PartialSuccess.RejectedSpans)
	if !ok {
		return fmt.Errorf("POST %s: invalid OTLP rejectedSpans count", endpoint)
	}
	rejLogs, ok := rejectedCount(env.PartialSuccess.RejectedLogRecords)
	if !ok {
		return fmt.Errorf("POST %s: invalid OTLP rejectedLogRecords count", endpoint)
	}
	if rejSpans > 0 || rejLogs > 0 {
		return fmt.Errorf("POST %s partial rejection (rejectedSpans=%d rejectedLogRecords=%d): %s",
			endpoint, rejSpans, rejLogs, strings.TrimSpace(env.PartialSuccess.ErrorMessage))
	}
	return nil
}

func rejectedCount(n json.Number) (int64, bool) {
	if n == "" {
		return 0, true
	}
	// ProtoJSON permits exponent notation. Check integrality without rounding.
	v, ok := new(big.Rat).SetString(n.String())
	if !ok || v.Sign() < 0 || !v.IsInt() || !v.Num().IsInt64() {
		return 0, false
	}
	return v.Num().Int64(), true
}
