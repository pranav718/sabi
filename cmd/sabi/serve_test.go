package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type startupLog chan string

func (l startupLog) Write(p []byte) (int, error) {
	l <- string(p)
	return len(p), nil
}

func TestServe(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const addr = "127.0.0.1:0"
	log := make(startupLog, 1)
	cmd := newRootCmd()
	cmd.SetArgs([]string{"serve", "--data-dir", dir, "--api-addr", addr, "--otlp-grpc-addr", addr, "--otlp-http-addr", addr})
	cmd.SetErr(log)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()
	var apiAddr, grpcAddr, httpAddr string
	select {
	case line := <-log:
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &apiAddr, &grpcAddr, &httpAddr); err != nil {
			t.Fatalf("startup: %q: %v", line, err)
		}
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	opts := serveOptions{dataDir: dir, apiAddr: addr, grpcAddr: addr, httpAddr: addr, tailCapacity: 1}
	if err := serve(ctx, opts, io.Discard); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("second writer: %v", err)
	}

	tid := model.TraceID{1}
	batch := func(id byte, name string) *collector.ExportTraceServiceRequest {
		sid := model.SpanID{id}
		sp := &trace.Span{TraceId: tid[:], SpanId: sid[:], Name: name, StartTimeUnixNano: 1, EndTimeUnixNano: 2}
		return &collector.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{sp}}}}}}
	}
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := collector.NewTraceServiceClient(conn).Export(ctx, batch(1, "grpc-span")); err != nil {
		t.Fatal(err)
	}
	payload, err := proto.Marshal(batch(2, "http-span"))
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+"/v1/traces", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
	req, err = http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/api/traces/"+tid.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || !strings.Contains(string(data), "grpc-span") || !strings.Contains(string(data), "http-span") {
		t.Fatalf("trace %s: %s, %v", res.Status, data, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("shutdown timed out")
	}
	eng, err := storage.Open(dir, storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	spans, err := eng.FindTrace(tid)
	if err != nil || len(spans) != 2 {
		t.Fatalf("recovered %d spans, err=%v", len(spans), err)
	}
}

func TestServeBindFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	opts := serveOptions{dataDir: t.TempDir(), apiAddr: addr, grpcAddr: addr, httpAddr: "127.0.0.1:0", tailCapacity: 1}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := serve(ctx, opts, io.Discard); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("duplicate port: %v", err)
	}
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("leaked listener: %v", err)
	}
	ln.Close()
	opts.tailCapacity = 0
	if err := serve(ctx, opts, io.Discard); err == nil || !strings.Contains(err.Error(), "--tail-capacity") {
		t.Fatalf("invalid capacity: %v", err)
	}
}
