package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/pranav718/sabi/internal/model"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type memSink struct {
	mu           sync.Mutex
	spans        []model.Span
	logs         []model.LogRecord
	metrics      []model.MetricPoint
	metricWrites int
	metricErr    error
}

func (m *memSink) WriteSpans(_ context.Context, spans []model.Span) error {
	m.mu.Lock()
	m.spans = append(m.spans, spans...)
	m.mu.Unlock()
	return nil
}

func (m *memSink) WriteLogs(_ context.Context, logs []model.LogRecord) error {
	m.mu.Lock()
	m.logs = append(m.logs, logs...)
	m.mu.Unlock()
	return nil
}

func (m *memSink) WriteMetrics(_ context.Context, metrics []model.MetricPoint) error {
	m.mu.Lock()
	m.metricWrites++
	m.metrics = append(m.metrics, metrics...)
	m.mu.Unlock()
	return m.metricErr
}

func strKV(k, v string) *commonv1.KeyValue {
	return &commonv1.KeyValue{
		Key:   k,
		Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: v}},
	}
}

func intKV(k string, v int64) *commonv1.KeyValue {
	return &commonv1.KeyValue{
		Key:   k,
		Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: v}},
	}
}

func sampleTraceRequest() *collectortracev1.ExportTraceServiceRequest {
	return &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{
			{
				Resource: &resourcev1.Resource{
					Attributes: []*commonv1.KeyValue{
						strKV("service.name", "checkout"),
						strKV("env", "prod"),
						strKV("override", "from-resource"),
					},
				},
				ScopeSpans: []*tracev1.ScopeSpans{
					{
						Scope: &commonv1.InstrumentationScope{
							Name: "otelhttp",
							Attributes: []*commonv1.KeyValue{
								strKV("scope.tag", "v1"),
								strKV("override", "from-scope"),
							},
						},
						Spans: []*tracev1.Span{
							{
								TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
								SpanId:            []byte{17, 18, 19, 20, 21, 22, 23, 24},
								ParentSpanId:      []byte{25, 26, 27, 28, 29, 30, 31, 32},
								Name:              "POST /orders",
								Kind:              tracev1.Span_SPAN_KIND_SERVER,
								StartTimeUnixNano: 1733400000000000000,
								EndTimeUnixNano:   1733400000050000000,
								Status: &tracev1.Status{
									Code:    tracev1.Status_STATUS_CODE_ERROR,
									Message: "timeout",
								},
								Attributes: []*commonv1.KeyValue{
									intKV("http.status_code", 504),
									strKV("override", "from-span"),
								},
							},
						},
					},
				},
			},
		},
	}
}

func TestNormalizeFlattensResourceAttrs(t *testing.T) {
	spans := NormalizeTraces(sampleTraceRequest())
	if len(spans) != 1 {
		t.Fatalf("len(spans) = %d, want 1", len(spans))
	}
	s := spans[0]
	if s.ServiceName != "checkout" {
		t.Fatalf("ServiceName = %q, want %q", s.ServiceName, "checkout")
	}
	if s.Name != "POST /orders" || s.Kind != model.SpanKindServer || s.Status != model.StatusError {
		t.Fatalf("unexpected span metadata: %+v", s)
	}
	if attr, ok := model.FindAttr(s.Attributes, "env"); !ok || attr.StrVal != "prod" {
		t.Fatalf("missing resource attr env: %+v", s.Attributes)
	}
	if attr, ok := model.FindAttr(s.Attributes, "scope.tag"); !ok || attr.StrVal != "v1" {
		t.Fatalf("missing scope attr scope.tag: %+v", s.Attributes)
	}
	if attr, ok := model.FindAttr(s.Attributes, "override"); !ok || attr.StrVal != "from-span" {
		t.Fatalf("override attr = %+v, want from-span", attr)
	}
	if attr, ok := model.FindAttr(s.Attributes, "http.status_code"); !ok || attr.IntVal != 504 {
		t.Fatalf("http.status_code attr = %+v, want 504", attr)
	}
}

func TestNormalizeMissingServiceName(t *testing.T) {
	req := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{
			{
				ScopeSpans: []*tracev1.ScopeSpans{
					{
						Spans: []*tracev1.Span{{Name: "orphan"}},
					},
				},
			},
		},
	}
	spans := NormalizeTraces(req)
	if len(spans) != 1 {
		t.Fatalf("len(spans) = %d, want 1", len(spans))
	}
	if spans[0].ServiceName != DefaultServiceName {
		t.Fatalf("ServiceName = %q, want %q", spans[0].ServiceName, DefaultServiceName)
	}
}

func TestNormalizeTraceIDHexVsBytes(t *testing.T) {
	pbSink := &memSink{}
	pbSrv := NewHTTPServer(pbSink, 0)
	pbBody, err := proto.Marshal(sampleTraceRequest())
	if err != nil {
		t.Fatalf("proto.Marshal failed: %v", err)
	}
	reqPB := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(pbBody))
	reqPB.Header.Set("Content-Type", contentTypeProtobuf)
	recPB := httptest.NewRecorder()
	pbSrv.Handler().ServeHTTP(recPB, reqPB)
	if recPB.Code != http.StatusOK {
		t.Fatalf("protobuf status = %d, want 200", recPB.Code)
	}

	jsonPayload := `{
		"resourceSpans": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
			"scopeSpans": [{
				"spans": [{
					"traceId": "0102030405060708090a0b0c0d0e0f10",
					"spanId": "1112131415161718",
					"parentSpanId": "191a1b1c1d1e1f20",
					"name": "POST /orders",
					"startTimeUnixNano": "1733400000000000000",
					"endTimeUnixNano": "1733400000050000000"
				}]
			}]
		}]
	}`
	jsonSink := &memSink{}
	jsonSrv := NewHTTPServer(jsonSink, 0)
	reqJSON := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString(jsonPayload))
	reqJSON.Header.Set("Content-Type", contentTypeJSON)
	recJSON := httptest.NewRecorder()
	jsonSrv.Handler().ServeHTTP(recJSON, reqJSON)
	if recJSON.Code != http.StatusOK {
		t.Fatalf("json status = %d, want 200 (body: %s)", recJSON.Code, recJSON.Body.String())
	}

	if len(pbSink.spans) != 1 || len(jsonSink.spans) != 1 {
		t.Fatalf("span counts pb=%d json=%d, want 1 each", len(pbSink.spans), len(jsonSink.spans))
	}
	if pbSink.spans[0].TraceID != jsonSink.spans[0].TraceID {
		t.Fatalf("TraceID mismatch: pb=%s json=%s", pbSink.spans[0].TraceID, jsonSink.spans[0].TraceID)
	}
	if pbSink.spans[0].SpanID != jsonSink.spans[0].SpanID {
		t.Fatalf("SpanID mismatch: pb=%s json=%s", pbSink.spans[0].SpanID, jsonSink.spans[0].SpanID)
	}
	if pbSink.spans[0].ParentSpanID != jsonSink.spans[0].ParentSpanID {
		t.Fatalf("ParentSpanID mismatch: pb=%s json=%s", pbSink.spans[0].ParentSpanID, jsonSink.spans[0].ParentSpanID)
	}
}

func testGRPCConn(t *testing.T, sink Sink) *grpc.ClientConn {
	t.Helper()
	srv := NewGRPCServer(sink)
	lis := bufconn.Listen(1 << 20)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestGRPCExportTraces(t *testing.T) {
	sink := &memSink{}
	conn := testGRPCConn(t, sink)
	ctx := context.Background()

	traceClient := collectortracev1.NewTraceServiceClient(conn)
	if _, err := traceClient.Export(ctx, sampleTraceRequest()); err != nil {
		t.Fatalf("TraceService.Export failed: %v", err)
	}

	logsClient := collectorlogsv1.NewLogsServiceClient(conn)
	_, err := logsClient.Export(ctx, &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{
			{
				Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{strKV("service.name", "payments")}},
				ScopeLogs: []*logsv1.ScopeLogs{
					{
						LogRecords: []*logsv1.LogRecord{
							{
								TimeUnixNano:   1733400001000000000,
								SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR,
								SeverityText:   "ERROR",
								Body:           &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "declined"}},
							},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("LogsService.Export failed: %v", err)
	}

	metricsClient := collectormetricsv1.NewMetricsServiceClient(conn)
	_, err = metricsClient.Export(ctx, &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{
			{
				Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{strKV("service.name", "gateway")}},
				ScopeMetrics: []*metricsv1.ScopeMetrics{
					{
						Metrics: []*metricsv1.Metric{
							{
								Name: "cpu.usage",
								Data: &metricsv1.Metric_Gauge{
									Gauge: &metricsv1.Gauge{
										DataPoints: []*metricsv1.NumberDataPoint{
											{
												TimeUnixNano: 1733400002000000000,
												Value:        &metricsv1.NumberDataPoint_AsDouble{AsDouble: 0.73},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("MetricsService.Export failed: %v", err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.spans) != 1 || sink.spans[0].ServiceName != "checkout" {
		t.Fatalf("unexpected grpc spans: %+v", sink.spans)
	}
	if len(sink.logs) != 1 || sink.logs[0].Body != "declined" || sink.logs[0].ServiceName != "payments" {
		t.Fatalf("unexpected grpc logs: %+v", sink.logs)
	}
	if len(sink.metrics) != 1 || sink.metrics[0].Value != 0.73 || sink.metrics[0].ServiceName != "gateway" {
		t.Fatalf("unexpected grpc metrics: %+v", sink.metrics)
	}
}

func TestMetricExportSummary(t *testing.T) {
	resource := func(metrics ...*metricsv1.Metric) *metricsv1.ResourceMetrics {
		return &metricsv1.ResourceMetrics{ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: metrics}}}
	}
	summary := func(points ...*metricsv1.SummaryDataPoint) *metricsv1.Metric {
		return &metricsv1.Metric{Name: "latency", Data: &metricsv1.Metric_Summary{
			Summary: &metricsv1.Summary{DataPoints: points},
		}}
	}
	gauge := &metricsv1.Metric{Name: "active", Data: &metricsv1.Metric_Gauge{
		Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{
			{TimeUnixNano: 1, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: 42}},
		}},
	}}
	summaries := resource(summary(
		&metricsv1.SummaryDataPoint{TimeUnixNano: 1, Count: 11},
		&metricsv1.SummaryDataPoint{TimeUnixNano: 2, Count: 27},
	))
	mixed := []*metricsv1.ResourceMetrics{
		summaries,
		resource(gauge, summary(&metricsv1.SummaryDataPoint{TimeUnixNano: 3, Count: 9})),
	}

	for _, tc := range []struct {
		name      string
		resources []*metricsv1.ResourceMetrics
		writes    int
		rejected  int64
		sinkErr   error
	}{
		{name: "empty"},
		{name: "empty summary", resources: []*metricsv1.ResourceMetrics{resource(summary())}},
		{name: "supported", resources: []*metricsv1.ResourceMetrics{resource(gauge)}, writes: 1},
		{name: "summary only", resources: []*metricsv1.ResourceMetrics{summaries}, rejected: 2},
		{name: "mixed", resources: mixed, writes: 1, rejected: 3},
		{name: "sink failure", resources: mixed, writes: 1, sinkErr: errors.New("write failed")},
	} {
		req := &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: tc.resources}
		var want *collectormetricsv1.ExportMetricsPartialSuccess
		if tc.rejected > 0 {
			want = &collectormetricsv1.ExportMetricsPartialSuccess{
				RejectedDataPoints: tc.rejected,
				ErrorMessage:       "Summary data points are unsupported",
			}
		}
		for _, transport := range []string{contentTypeJSON, contentTypeProtobuf, "grpc"} {
			t.Run(tc.name+"/"+transport, func(t *testing.T) {
				sink := &memSink{metricErr: tc.sinkErr}
				resp := testMetricExport(t, sink, transport, req)
				if got := resp.GetPartialSuccess(); !proto.Equal(got, want) {
					t.Fatalf("partial success = %v, want %v", got, want)
				}

				sink.mu.Lock()
				defer sink.mu.Unlock()
				if sink.metricWrites != tc.writes || len(sink.metrics) != tc.writes {
					t.Fatalf("got %d writes, points %v, want %d writes of one point", sink.metricWrites, sink.metrics, tc.writes)
				}
				if tc.writes == 1 && (sink.metrics[0].Name != "active" || sink.metrics[0].Value != 42) {
					t.Fatalf("unexpected metric: %+v", sink.metrics[0])
				}
			})
		}
	}
}

func testMetricExport(t *testing.T, sink *memSink, transport string, req *collectormetricsv1.ExportMetricsServiceRequest) *collectormetricsv1.ExportMetricsServiceResponse {
	t.Helper()
	if transport == "grpc" {
		client := collectormetricsv1.NewMetricsServiceClient(testGRPCConn(t, sink))
		resp, err := client.Export(t.Context(), req)
		if sink.metricErr != nil {
			if status.Code(err) != codes.Internal || resp != nil {
				t.Fatalf("expected Internal, got response %v, error %v", resp, err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	marshal, unmarshal := proto.Marshal, proto.Unmarshal
	if transport == contentTypeJSON {
		marshal, unmarshal = protojson.Marshal, protojson.Unmarshal
	}
	body, err := marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewReader(body))
	r.Header.Set("Content-Type", transport)
	rec := httptest.NewRecorder()
	NewHTTPServer(sink, 0).Handler().ServeHTTP(rec, r)
	if sink.metricErr != nil {
		checkOTLPError(t, rec, transport, http.StatusInternalServerError, codes.Internal)
		return nil
	}
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != transport {
		t.Fatalf("status = %d, content type = %q, body = %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body)
	}
	var resp collectormetricsv1.ExportMetricsServiceResponse
	if err := unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if transport == contentTypeJSON && resp.PartialSuccess == nil && rec.Body.String() != "{}" {
		t.Fatalf("success body = %q, want {}", rec.Body)
	}
	return &resp
}

func checkOTLPError(t *testing.T, rec *httptest.ResponseRecorder, mediaType string, code int, want codes.Code) {
	t.Helper()
	if rec.Code != code || rec.Header().Get("Content-Type") != mediaType {
		t.Fatalf("status = %d, type = %q, want %d %q", rec.Code, rec.Header().Get("Content-Type"), code, mediaType)
	}
	unmarshal := proto.Unmarshal
	if mediaType == contentTypeJSON {
		unmarshal = protojson.Unmarshal
	}
	got := status.New(codes.OK, "").Proto()
	if err := unmarshal(rec.Body.Bytes(), got); err != nil || codes.Code(got.Code) != want || got.Message == "" {
		t.Fatalf("OTLP error = %v, err = %v, want %v with a message", got, err, want)
	}
}

func TestHTTPMalformedExports(t *testing.T) {
	srv := NewHTTPServer(&memSink{}, 0)
	for _, mediaType := range []string{contentTypeProtobuf, contentTypeJSON} {
		r := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader([]byte{0xff}))
		r.Header.Set("Content-Type", mediaType)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, r)
		checkOTLPError(t, rec, mediaType, http.StatusBadRequest, codes.InvalidArgument)
	}
}

func TestHTTPProtobufExport(t *testing.T) {
	sink := &memSink{}
	srv := NewHTTPServer(sink, 0)

	body, err := proto.Marshal(sampleTraceRequest())
	if err != nil {
		t.Fatalf("proto.Marshal failed: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeProtobuf)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if len(sink.spans) != 1 || sink.spans[0].Name != "POST /orders" {
		t.Fatalf("unexpected spans: %+v", sink.spans)
	}
}

func TestHTTPJSONExport(t *testing.T) {
	sink := &memSink{}
	srv := NewHTTPServer(sink, 0)

	payload := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"auth"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1733400005000000000","severityNumber":9,"severityText":"INFO","body":{"stringValue":"login ok"}}]}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	if len(sink.logs) != 1 || sink.logs[0].ServiceName != "auth" || sink.logs[0].Body != "login ok" {
		t.Fatalf("unexpected logs: %+v", sink.logs)
	}
}

func TestHTTPGzipBody(t *testing.T) {
	sink := &memSink{}
	srv := NewHTTPServer(sink, 0)

	raw, err := proto.Marshal(sampleTraceRequest())
	if err != nil {
		t.Fatalf("proto.Marshal failed: %v", err)
	}
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write(raw); err != nil {
		t.Fatalf("gzip write failed: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close failed: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/traces", &compressed)
	req.Header.Set("Content-Type", contentTypeProtobuf)
	req.Header.Set("Content-Encoding", "gzip")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if len(sink.spans) != 1 {
		t.Fatalf("len(spans) = %d, want 1", len(sink.spans))
	}
}

func TestHTTPRejectsOversizedBody(t *testing.T) {
	srv := NewHTTPServer(&memSink{}, 64)

	rawReq := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(bytes.Repeat([]byte("a"), 65)))
	rawReq.Header.Set("Content-Type", contentTypeProtobuf)
	rawRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rawRec, rawReq)
	checkOTLPError(t, rawRec, contentTypeProtobuf, http.StatusRequestEntityTooLarge, codes.ResourceExhausted)

	var bomb bytes.Buffer
	gz := gzip.NewWriter(&bomb)
	_, _ = gz.Write(bytes.Repeat([]byte("a"), 256))
	_ = gz.Close()

	gzReq := httptest.NewRequest(http.MethodPost, "/v1/traces", &bomb)
	gzReq.Header.Set("Content-Type", contentTypeProtobuf)
	gzReq.Header.Set("Content-Encoding", "gzip")
	gzRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(gzRec, gzReq)
	checkOTLPError(t, gzRec, contentTypeProtobuf, http.StatusRequestEntityTooLarge, codes.ResourceExhausted)
}

func TestHTTPWrongContentType(t *testing.T) {
	srv := NewHTTPServer(&memSink{}, 0)

	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString("{}"))
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong content-type status = %d, want 415", rec.Code)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/v1/traces", nil)
	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", getRec.Code)
	}
}

func TestNormalizeEventsAndLinksProtobufAndJSON(t *testing.T) {
	req := sampleTraceRequest()
	sp := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
	sp.Events = []*tracev1.Span_Event{
		{
			TimeUnixNano: 1733400000010000000,
			Name:         "cache.miss",
			Attributes:   []*commonv1.KeyValue{strKV("cache.key", "user:42")},
		},
	}
	sp.Links = []*tracev1.Span_Link{
		{
			TraceId:    []byte{0xaa, 0xbb, 0xcc, 0xdd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
			SpanId:     []byte{1, 2, 3, 4, 5, 6, 7, 8},
			TraceState: "congo=t61rcWkgMzE",
			Attributes: []*commonv1.KeyValue{intKV("link.weight", 3)},
		},
	}

	pbSink := &memSink{}
	pbSrv := NewHTTPServer(pbSink, 0)
	pbBytes, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	pbReq := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(pbBytes))
	pbReq.Header.Set("Content-Type", contentTypeProtobuf)
	pbRec := httptest.NewRecorder()
	pbSrv.Handler().ServeHTTP(pbRec, pbReq)
	if pbRec.Code != http.StatusOK || len(pbSink.spans) != 1 {
		t.Fatalf("pb status=%d spans=%d", pbRec.Code, len(pbSink.spans))
	}

	gotPB := pbSink.spans[0]
	if len(gotPB.Events) != 1 || gotPB.Events[0].Name != "cache.miss" || gotPB.Events[0].Timestamp != 1733400000010000000 {
		t.Fatalf("unexpected pb events: %+v", gotPB.Events)
	}
	if attr, ok := model.FindAttr(gotPB.Events[0].Attributes, "cache.key"); !ok || attr.StrVal != "user:42" {
		t.Fatalf("unexpected pb event attr: %+v", gotPB.Events[0].Attributes)
	}
	if len(gotPB.Links) != 1 || gotPB.Links[0].TraceState != "congo=t61rcWkgMzE" {
		t.Fatalf("unexpected pb links: %+v", gotPB.Links)
	}

	jsonBody := `{
		"resourceSpans": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
			"scopeSpans": [{
				"spans": [{
					"traceId": "0102030405060708090a0b0c0d0e0f10",
					"spanId": "1112131415161718",
					"name": "POST /orders",
					"startTimeUnixNano": "100",
					"endTimeUnixNano": "200",
					"events": [{"timeUnixNano": "120", "name": "cache.miss"}],
					"links": [{
						"traceId": "aabbccdd000000000000000000000001",
						"spanId": "0102030405060708",
						"traceState": "congo=t61rcWkgMzE"
					}]
				}]
			}]
		}]
	}`
	jsonSink := &memSink{}
	jsonSrv := NewHTTPServer(jsonSink, 0)
	jsonReq := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString(jsonBody))
	jsonReq.Header.Set("Content-Type", contentTypeJSON)
	jsonRec := httptest.NewRecorder()
	jsonSrv.Handler().ServeHTTP(jsonRec, jsonReq)
	if jsonRec.Code != http.StatusOK || len(jsonSink.spans) != 1 {
		t.Fatalf("json status=%d spans=%d body=%s", jsonRec.Code, len(jsonSink.spans), jsonRec.Body.String())
	}
	gotJSON := jsonSink.spans[0]
	if len(gotJSON.Events) != 1 || gotJSON.Events[0].Name != "cache.miss" || gotJSON.Events[0].Timestamp != 120 {
		t.Fatalf("unexpected json events: %+v", gotJSON.Events)
	}
	if len(gotJSON.Links) != 1 || gotJSON.Links[0].TraceID != gotPB.Links[0].TraceID || gotJSON.Links[0].SpanID != gotPB.Links[0].SpanID {
		t.Fatalf("unexpected json links: %+v", gotJSON.Links)
	}
}

func TestIngestAuditRegressions(t *testing.T) {
	// 1. Snake_case trace_id / span_id / parent_span_id in OTLP JSON are preserved, and trailing JSON is rejected.
	snakeBody := `{
		"resource_spans": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"string_value": "orders"}}]},
			"scope_spans": [{
				"spans": [{
					"trace_id": "0102030405060708090a0b0c0d0e0f10",
					"span_id": "1112131415161718",
					"parent_span_id": "2122232425262728",
					"name": "GET /orders",
					"start_time_unix_nano": "100",
					"end_time_unix_nano": "200"
				}]
			}]
		}]
	}`
	sink := &memSink{}
	srv := NewHTTPServer(sink, 0)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString(snakeBody))
	req.Header.Set("Content-Type", contentTypeJSON)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(sink.spans) != 1 {
		t.Fatalf("snake_case JSON failed: code=%d spans=%d body=%s", rec.Code, len(sink.spans), rec.Body.String())
	}
	wantTID, _ := model.ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	wantSID, _ := model.ParseSpanID("1112131415161718")
	wantPID, _ := model.ParseSpanID("2122232425262728")
	if sink.spans[0].TraceID != wantTID || sink.spans[0].SpanID != wantSID || sink.spans[0].ParentSpanID != wantPID {
		t.Fatalf("snake_case IDs zeroed/mismatched: %+v", sink.spans[0])
	}

	trailReq := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString("{}{trailing"))
	trailReq.Header.Set("Content-Type", contentTypeJSON)
	trailRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(trailRec, trailReq)
	if trailRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on trailing JSON, got %d", trailRec.Code)
	}

	// 2. High-bit timestamps clamp to MaxInt64, invalid enums clamp safely, and span attrs win over 1024 resource attrs.
	resAttrs := make([]*commonv1.KeyValue, model.MaxAttrCount)
	for i := range resAttrs {
		resAttrs[i] = strKV(fmt.Sprintf("res.%d", i), "r")
	}
	spans := NormalizeTraces(&collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{Attributes: resAttrs},
			ScopeSpans: []*tracev1.ScopeSpans{{
				Spans: []*tracev1.Span{{
					Name:              "clamped",
					StartTimeUnixNano: math.MaxUint64,
					EndTimeUnixNano:   math.MaxUint64,
					Kind:              tracev1.Span_SpanKind(258),
					Status:            &tracev1.Status{Code: tracev1.Status_StatusCode(258)},
					Attributes: []*commonv1.KeyValue{
						strKV("span.priority", "kept"),
						{Key: "empty.any", Value: &commonv1.AnyValue{}},
					},
				}},
			}},
		}},
	})
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	s := spans[0]
	if s.StartTime != math.MaxInt64 || s.EndTime != math.MaxInt64 {
		t.Fatalf("timestamps wrapped: start=%d end=%d", s.StartTime, s.EndTime)
	}
	if s.Kind != model.SpanKindUnspecified || s.Status != model.StatusUnset {
		t.Fatalf("enums wrapped: kind=%v status=%v", s.Kind, s.Status)
	}
	if attr, ok := model.FindAttr(s.Attributes, "span.priority"); !ok || attr.StrVal != "kept" {
		t.Fatalf("span attr dropped under 1024 resource attrs")
	}
	if _, ok := model.FindAttr(s.Attributes, "empty.any"); !ok {
		t.Fatalf("empty AnyValue attribute was dropped")
	}

	logs := NormalizeLogs(&collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			ScopeLogs: []*logsv1.ScopeLogs{{
				LogRecords: []*logsv1.LogRecord{{
					SeverityNumber: logsv1.SeverityNumber(-1),
					TimeUnixNano:   math.MaxUint64,
				}},
			}},
		}},
	})
	if len(logs) != 1 || logs[0].Severity != model.SeverityUnspecified || logs[0].Timestamp != math.MaxInt64 {
		t.Fatalf("log clamp failed: %+v", logs)
	}

	// 3. ExponentialHistogram metrics normalize to MetricHistogram.
	sumVal := 42.5
	metrics, partial := NormalizeMetrics(&collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Metrics: []*metricsv1.Metric{{
					Name: "http.exp_duration",
					Data: &metricsv1.Metric_ExponentialHistogram{
						ExponentialHistogram: &metricsv1.ExponentialHistogram{
							DataPoints: []*metricsv1.ExponentialHistogramDataPoint{{
								TimeUnixNano: 1000,
								Sum:          &sumVal,
								Count:        3,
							}},
						},
					},
				}},
			}},
		}},
	})
	if partial != nil || len(metrics) != 1 || metrics[0].Type != model.MetricHistogram || metrics[0].Value != 42.5 {
		t.Fatalf("ExponentialHistogram normalization failed: %+v, partial=%v", metrics, partial)
	}
}
