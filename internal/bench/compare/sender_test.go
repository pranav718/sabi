package compare

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/pranav718/sabi/internal/bench/replay"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func testWorkload(rows int) replay.Workload {
	return replay.Workload{Rows: rows, StartNS: 1_700_000_000_000_000_000}
}

func TestBuildReferenceDeterministicAndSensitiveToWorkload(t *testing.T) {
	w := testWorkload(8)
	a, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	b, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	if a.ReferenceSHA != b.ReferenceSHA || a.BatchCount != b.BatchCount || a.BatchBytes != b.BatchBytes {
		t.Fatalf("references differ: %+v vs %+v", a, b)
	}
	if a.BatchCount != 1 || len(a.BatchHashes) != 1 || len(a.BatchSizes) != 1 {
		t.Fatalf("unexpected batch counts: %+v", a)
	}
	if len(a.BatchHashes[0]) != 64 {
		t.Fatalf("bad batch hash %q", a.BatchHashes[0])
	}
	if a.PrecomputeNS < 0 {
		t.Fatalf("precompute time negative: %d", a.PrecomputeNS)
	}
	w2 := w
	w2.StartNS++
	c, err := BuildReference(w2)
	if err != nil {
		t.Fatal(err)
	}
	if c.ReferenceSHA == a.ReferenceSHA {
		t.Fatal("reference SHA should depend on workload start time")
	}
	multi, err := BuildReference(testWorkload(replay.BatchSize + 4))
	if err != nil {
		t.Fatal(err)
	}
	if multi.BatchCount != 2 || len(multi.BatchHashes) != 2 || multi.BatchBytes <= a.BatchBytes {
		t.Fatalf("unexpected multi-batch reference: %+v", multi)
	}
	for _, rows := range []int{0, -4, 5} {
		if _, err := BuildReference(replay.Workload{Rows: rows}); err == nil {
			t.Errorf("BuildReference(rows=%d) succeeded, want error", rows)
		}
	}
}

func TestSenderHTTPIdenticalBatches(t *testing.T) {
	w := testWorkload(replay.BatchSize + 8)
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu       sync.Mutex
		received [][]byte
		spanN    []int
	)
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", func(rw http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			http.Error(rw, "method", http.StatusMethodNotAllowed)
			return
		}
		if got := req.Header.Get("Content-Type"); got != "application/x-protobuf" {
			http.Error(rw, "content type "+got, http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		var batch collector.ExportTraceServiceRequest
		if err := proto.Unmarshal(body, &batch); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		n := 0
		for _, rs := range batch.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				n += len(ss.Spans)
			}
		}
		mu.Lock()
		received = append(received, body)
		spanN = append(spanN, n)
		mu.Unlock()
		rw.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = rw.Write(nil)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	endpoint := strings.TrimPrefix(server.URL, "http://")

	sender, err := NewSender("http", endpoint, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if err := sender.Readiness(context.Background()); err != nil {
		t.Fatalf("readiness: %v", err)
	}
	stats, err := sender.Send(context.Background(), w)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if stats.AttemptedSpans != w.Rows || stats.AcceptedSpans != w.Rows {
		t.Fatalf("unexpected counts: %+v", stats)
	}
	if stats.IngestNS <= 0 || stats.SpansPerSecond <= 0 {
		t.Fatalf("missing timing: %+v", stats)
	}
	g := stats.Generator
	if !g.ReferenceMatched || g.ReferenceSHA != ref.ReferenceSHA || g.Spans != w.Rows || g.Batches != ref.BatchCount || g.Concurrency != 1 {
		t.Fatalf("unexpected generator stats: %+v", g)
	}
	if g.BuildNS < 0 || g.MarshalNS < 0 || g.HashNS < 0 || g.SendNS < 0 || g.MaxBatchBytes <= 0 || g.OTLPProtobufBytes != ref.BatchBytes {
		t.Fatalf("unexpected generator timing: %+v", g)
	}
	if g.OverheadFraction < 0 || g.OverheadFraction > 1.5 {
		t.Fatalf("unexpected overhead fraction: %v", g.OverheadFraction)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != ref.BatchCount+1 {
		t.Fatalf("got %d requests, want %d", len(received), ref.BatchCount+1)
	}
	if spanN[0] != 0 {
		t.Fatalf("readiness request carried %d spans, want 0", spanN[0])
	}
	for i := 0; i < ref.BatchCount; i++ {
		sum := sha256.Sum256(received[i+1])
		if got := hex.EncodeToString(sum[:]); got != ref.BatchHashes[i] {
			t.Errorf("batch %d digest %s, want %s", i, got, ref.BatchHashes[i])
		}
		if spanN[i+1] <= 0 {
			t.Errorf("batch %d has no spans", i)
		}
	}
}

type fakeTraceServer struct {
	collector.UnimplementedTraceServiceServer
	mu       sync.Mutex
	requests [][]byte
	spans    []int
}

func (s *fakeTraceServer) Export(_ context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	data, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	n := 0
	for _, rs := range req.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			n += len(ss.Spans)
		}
	}
	s.mu.Lock()
	s.requests = append(s.requests, data)
	s.spans = append(s.spans, n)
	s.mu.Unlock()
	return &collector.ExportTraceServiceResponse{}, nil
}

func TestSenderGRPCIdenticalBatches(t *testing.T) {
	w := testWorkload(8)
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	fake := &fakeTraceServer{}
	collector.RegisterTraceServiceServer(server, fake)
	go func() { _ = server.Serve(ln) }()
	defer server.Stop()

	sender, err := NewSender("grpc", ln.Addr().String(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if err := sender.Readiness(context.Background()); err != nil {
		t.Fatalf("readiness: %v", err)
	}
	stats, err := sender.Send(context.Background(), w)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if stats.AttemptedSpans != w.Rows || stats.AcceptedSpans != w.Rows || stats.Generator.Batches != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.requests) != 2 || fake.spans[0] != 0 || fake.spans[1] != w.Rows {
		t.Fatalf("unexpected requests: spans=%v", fake.spans)
	}
	sum := sha256.Sum256(fake.requests[1])
	if got := hex.EncodeToString(sum[:]); got != ref.BatchHashes[0] {
		t.Fatalf("gRPC batch digest %s, want %s", got, ref.BatchHashes[0])
	}
}

func TestSenderErrors(t *testing.T) {
	if _, err := NewSender("bogus", "127.0.0.1:1", Reference{}); err == nil {
		t.Fatal("expected error for unknown protocol")
	}
	w := testWorkload(8)
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	sender, err := NewSender("http", "127.0.0.1:1", ref)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	wOther := w
	wOther.StartNS++
	stats, err := sender.Send(context.Background(), wOther)
	if err == nil || !strings.Contains(err.Error(), "does not match precomputed reference") {
		t.Fatalf("expected workload mismatch error, got %v", err)
	}
	if stats.Generator.ReferenceMatched {
		t.Fatal("reference mismatch should clear ReferenceMatched")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sender.Send(ctx, w); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled error, got %v", err)
	}
	if err := sender.Readiness(ctx); err == nil {
		t.Fatal("expected readiness error on canceled context")
	}
}

func TestSenderHTTPRejectsBadResponses(t *testing.T) {
	w := testWorkload(4)
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	for name, handler := range map[string]http.HandlerFunc{
		"status": func(rw http.ResponseWriter, _ *http.Request) {
			http.Error(rw, "boom", http.StatusInternalServerError)
		},
		"content-type": func(rw http.ResponseWriter, _ *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
		},
		"partial": func(rw http.ResponseWriter, _ *http.Request) {
			data, _ := proto.Marshal(&collector.ExportTraceServiceResponse{
				PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 1, ErrorMessage: "nope"},
			})
			rw.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = rw.Write(data)
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(handler)
			defer server.Close()
			s, err := NewSender("http", strings.TrimPrefix(server.URL, "http://"), ref)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.Readiness(context.Background()); err == nil {
				t.Fatal("expected readiness error")
			}
			if _, err := s.Send(context.Background(), w); err == nil {
				t.Fatal("expected send error")
			}
		})
	}
}

func TestAcceptResponse(t *testing.T) {
	if err := acceptResponse(nil, 1); err == nil {
		t.Fatal("nil response accepted")
	}
	if err := acceptResponse(&collector.ExportTraceServiceResponse{}, 1); err != nil {
		t.Fatalf("empty response rejected: %v", err)
	}
	if err := acceptResponse(&collector.ExportTraceServiceResponse{
		PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 0},
	}, 1); err != nil {
		t.Fatalf("zero rejection rejected: %v", err)
	}
	for _, resp := range []*collector.ExportTraceServiceResponse{
		{PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 1}},
		{PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: -1}},
		{PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 2}},
		{PartialSuccess: &collector.ExportTracePartialSuccess{ErrorMessage: "warn"}},
	} {
		if err := acceptResponse(resp, 1); err == nil {
			t.Errorf("response %+v accepted", resp)
		}
	}
}
