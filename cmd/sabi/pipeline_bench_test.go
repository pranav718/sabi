package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func benchmarkOTLPProtoRequest(spansPerBatch int) *collector.ExportTraceServiceRequest {
	spans := make([]*tracev1.Span, spansPerBatch)
	for i := range spans {
		tid := model.TraceID{0: byte(i >> 4), 15: byte(i + 1)}
		sid := model.SpanID{7: byte(i + 1)}
		spans[i] = &tracev1.Span{
			TraceId:           tid[:],
			SpanId:            sid[:],
			Name:              "POST /orders",
			Kind:              tracev1.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: 1_700_000_000_000_000_000 + uint64(i)*1_000_000,
			EndTimeUnixNano:   1_700_000_000_005_000_000 + uint64(i)*1_000_000,
			Attributes: []*commonv1.KeyValue{
				{Key: "http.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
				{Key: "http.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 200}}},
			},
		}
	}
	return &collector.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{
					{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
				},
			},
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: spans}},
		}},
	}
}

func BenchmarkOTLPHTTPTraceIngest(b *testing.B) {
	e, err := storage.Open(b.TempDir(), storage.Options{
		SyncMode:                    wal.SyncBatch,
		SyncInterval:                5 * time.Millisecond,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	srv := api.New(e, 256)
	defer srv.Close()
	otlp := httptest.NewServer(ingest.NewHTTPServer(srv, 0).Handler())
	defer otlp.Close()

	const batchSpans = 100
	payload, err := proto.Marshal(benchmarkOTLPProtoRequest(batchSpans))
	if err != nil {
		b.Fatal(err)
	}
	client := otlp.Client()
	defer client.CloseIdleConnections()

	var body bytes.Reader
	b.ReportAllocs()
	for b.Loop() {
		body.Reset(payload)
		resp, err := client.Post(otlp.URL+"/v1/traces", "application/x-protobuf", &body)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("unexpected status: %d", resp.StatusCode)
		}
	}
	b.ReportMetric(float64(b.N*batchSpans)/b.Elapsed().Seconds(), "spans/s")
}

func BenchmarkOTLPGRPCTraceIngest(b *testing.B) {
	e, err := storage.Open(b.TempDir(), storage.Options{
		SyncMode:                    wal.SyncBatch,
		SyncInterval:                5 * time.Millisecond,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	srv := api.New(e, 256)
	defer srv.Close()

	lis := bufconn.Listen(1 << 20)
	grpcSrv := ingest.NewGRPCServer(srv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	client := collector.NewTraceServiceClient(conn)

	const batchSpans = 100
	req := benchmarkOTLPProtoRequest(batchSpans)

	b.ReportAllocs()
	for b.Loop() {
		if _, err := client.Export(b.Context(), req); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*batchSpans)/b.Elapsed().Seconds(), "spans/s")
}

func BenchmarkHTTPSearchAndTrace(b *testing.B) {
	e, err := storage.Open(b.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour, DisableBackgroundCompaction: true})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	target := model.TraceID{0xaa, 0xbb}
	spans := make([]model.Span, 2000)
	for i := range spans {
		tid := model.TraceID{0: byte(i >> 8), 1: byte(i)}
		if i%200 == 0 {
			tid = target
		}
		st := model.StatusOk
		if i%10 == 0 {
			st = model.StatusError
		}
		spans[i] = model.Span{
			TraceID:     tid,
			SpanID:      model.SpanID{7: byte(i + 1)},
			ServiceName: fmt.Sprintf("svc-%d", i%5),
			Name:        "handle",
			StartTime:   int64(1_000_000 + i*1000),
			EndTime:     int64(1_000_500 + i*1000),
			Status:      st,
		}
	}
	if err := e.WriteSpans(b.Context(), spans); err != nil {
		b.Fatal(err)
	}
	if err := e.WriteLogs(b.Context(), []model.LogRecord{{
		Timestamp:   1_000_200,
		TraceID:     target,
		SpanID:      model.SpanID{7: 1},
		Severity:    model.SeverityError,
		ServiceName: "svc-0",
		Body:        "failed",
	}}); err != nil {
		b.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		b.Fatal(err)
	}

	srv := api.New(e, 16)
	defer srv.Close()
	hs := httptest.NewServer(srv)
	defer hs.Close()

	cases := []struct {
		name string
		path string
	}{
		{"search_errors", "/api/search?q=status%3Derror&limit=50"},
		{"agg_p99", "/api/search?q=%7Cp99(duration)%20by%20service"},
		{"trace_with_logs", "/api/traces/" + target.String() + "?logs=1"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			client := hs.Client()
			defer client.CloseIdleConnections()
			b.ReportAllocs()
			for b.Loop() {
				resp, err := client.Get(hs.URL + tc.path)
				if err != nil {
					b.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					b.Fatalf("%s status=%d", tc.path, resp.StatusCode)
				}
			}
		})
	}
}
