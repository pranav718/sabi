package compare

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/protobuf/proto"
)

// Reference holds precomputed digests for the deterministic OTLP batches.
// Every target must receive byte-identical requests.
type Reference struct {
	Workload     replay.Workload `json:"workload"`
	BatchCount   int             `json:"batch_count"`
	BatchHashes  []string        `json:"batch_sha256"`
	BatchSizes   []int           `json:"batch_bytes"`
	BatchBytes   int64           `json:"otlp_protobuf_bytes"`
	ReferenceSHA string          `json:"reference_sha256"`
	PrecomputeNS int64           `json:"precompute_ns"`
}

// BuildReference builds and hashes every OTLP batch exactly once per
// invocation. Per-run sender timing still builds and marshals each batch.
func BuildReference(w replay.Workload) (Reference, error) {
	if w.Rows <= 0 || w.Rows%replay.SpansPerTrace != 0 {
		return Reference{}, fmt.Errorf("expected a positive multiple of %d spans", replay.SpansPerTrace)
	}
	start := time.Now()
	ref := Reference{Workload: w}
	all := sha256.New()
	for first := 0; first < w.Rows; first += replay.BatchSize {
		batch := w.Batch(first)
		data, err := proto.Marshal(batch)
		if err != nil {
			return Reference{}, fmt.Errorf("marshal batch at span %d: %w", first, err)
		}
		sum := sha256.Sum256(data)
		ref.BatchHashes = append(ref.BatchHashes, hex.EncodeToString(sum[:]))
		ref.BatchSizes = append(ref.BatchSizes, len(data))
		ref.BatchBytes += int64(len(data))
		all.Write(sum[:])
	}
	ref.BatchCount = len(ref.BatchHashes)
	ref.ReferenceSHA = hex.EncodeToString(all.Sum(nil))
	ref.PrecomputeNS = time.Since(start).Nanoseconds()
	return ref, nil
}

// Generator describes the single sequential sender used for every run.
type Generator struct {
	Concurrency       int     `json:"concurrency"`
	Batches           int     `json:"batches"`
	Spans             int     `json:"spans"`
	ReferenceMatched  bool    `json:"reference_matched"`
	ReferenceSHA      string  `json:"reference_sha256"`
	BuildNS           int64   `json:"build_ns"`
	MarshalNS         int64   `json:"marshal_ns"`
	HashNS            int64   `json:"hash_ns"`
	SendNS            int64   `json:"send_ns"`
	OverheadFraction  float64 `json:"generator_overhead_fraction"`
	MaxBatchBytes     int     `json:"max_batch_bytes"`
	OTLPProtobufBytes int64   `json:"otlp_protobuf_bytes"`
}

// IngestStats is the timing and count result of sending the reference batches.
type IngestStats struct {
	IngestNS       int64     `json:"ingest_ns"`
	AttemptedSpans int       `json:"attempted_spans"`
	AcceptedSpans  int       `json:"accepted_spans"`
	SpansPerSecond float64   `json:"spans_per_second"`
	Generator      Generator `json:"generator"`
}

type exportFunc func(context.Context, []byte) (*collector.ExportTraceServiceResponse, error)

type rawProtoBytes []byte

type rawProtoCodec struct{}

func (rawProtoCodec) Name() string { return "proto" }

func (rawProtoCodec) Marshal(v any) ([]byte, error) {
	if raw, ok := v.(rawProtoBytes); ok {
		return []byte(raw), nil
	}
	m, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("unexpected gRPC request type %T", v)
	}
	return proto.Marshal(m)
}

func (rawProtoCodec) Unmarshal(data []byte, v any) error {
	m, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("unexpected gRPC response type %T", v)
	}
	return proto.Unmarshal(data, m)
}

var _ encoding.Codec = rawProtoCodec{}

type Sender struct {
	protocol string
	endpoint string
	ref      Reference
	export   exportFunc
	closeFn  func() error
}

// NewSender creates a strict OTLP sender for one target endpoint. endpoint is
// host:port; HTTP and gRPC both use loopback in this benchmark.
func NewSender(protocol, endpoint string, ref Reference) (*Sender, error) {
	s := &Sender{protocol: protocol, endpoint: endpoint, ref: ref}
	switch protocol {
	case "http":
		client := &http.Client{Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
		}}
		url := "http://" + endpoint
		s.export = httpExportFunc(client, url)
		s.closeFn = func() error { client.CloseIdleConnections(); return nil }
	case "grpc":
		conn, err := grpc.NewClient("passthrough:///"+endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		s.export = func(ctx context.Context, body []byte) (*collector.ExportTraceServiceResponse, error) {
			var resp collector.ExportTraceServiceResponse
			err := conn.Invoke(
				ctx,
				"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
				rawProtoBytes(body),
				&resp,
				grpc.ForceCodec(rawProtoCodec{}),
			)
			if err != nil {
				return nil, err
			}
			return &resp, nil
		}
		s.closeFn = conn.Close
	default:
		return nil, fmt.Errorf("unknown protocol %q", protocol)
	}
	return s, nil
}

func (s *Sender) Close() error {
	if s.closeFn == nil {
		return nil
	}
	return s.closeFn()
}

func httpExportFunc(client *http.Client, base string) exportFunc {
	return func(ctx context.Context, body []byte) (*collector.ExportTraceServiceResponse, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/traces", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		mediaType, _, parseErr := mime.ParseMediaType(res.Header.Get("Content-Type"))
		if res.StatusCode != http.StatusOK || parseErr != nil || mediaType != "application/x-protobuf" {
			snippet, _ := io.ReadAll(io.LimitReader(res.Body, 512))
			return nil, fmt.Errorf("OTLP HTTP %s (%s): %s", res.Status, res.Header.Get("Content-Type"), bytes.TrimSpace(snippet))
		}
		data, err := io.ReadAll(res.Body)
		if err != nil {
			return nil, err
		}
		var response collector.ExportTraceServiceResponse
		if err := proto.Unmarshal(data, &response); err != nil {
			return nil, fmt.Errorf("unmarshal OTLP response: %w", err)
		}
		return &response, nil
	}
}

func acceptResponse(resp *collector.ExportTraceServiceResponse, n int) error {
	if resp == nil {
		return errors.New("empty OTLP response")
	}
	if p := resp.GetPartialSuccess(); p != nil {
		if p.RejectedSpans < 0 || p.RejectedSpans > int64(n) {
			return fmt.Errorf("invalid rejected span count %d for %d spans", p.RejectedSpans, n)
		}
		if p.RejectedSpans != 0 || p.ErrorMessage != "" {
			return fmt.Errorf("OTLP partial success: %d rejected: %s", p.RejectedSpans, p.ErrorMessage)
		}
	}
	return nil
}

func (s *Sender) call(ctx context.Context, body []byte, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := s.export(callCtx, body)
	if err != nil {
		return err
	}
	return acceptResponse(resp, n)
}

// Readiness sends an empty OTLP export and requires a strict acknowledgement.
func (s *Sender) Readiness(ctx context.Context) error {
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	empty, err := proto.Marshal(&collector.ExportTraceServiceRequest{})
	if err != nil {
		return fmt.Errorf("OTLP readiness marshal: %w", err)
	}
	if err := s.call(readyCtx, empty, 0); err != nil {
		return fmt.Errorf("OTLP readiness: %w", err)
	}
	return nil
}

// Send replays all reference batches sequentially and times each phase.
func (s *Sender) Send(ctx context.Context, w replay.Workload) (stats IngestStats, err error) {
	stats = IngestStats{Generator: Generator{
		Concurrency: 1, Spans: w.Rows, ReferenceSHA: s.ref.ReferenceSHA,
		ReferenceMatched: true, OTLPProtobufBytes: s.ref.BatchBytes,
	}}
	if w != s.ref.Workload {
		stats.Generator.ReferenceMatched = false
		return stats, fmt.Errorf("workload does not match precomputed reference")
	}
	start := time.Now()
	defer func() {
		stats.IngestNS = time.Since(start).Nanoseconds()
		if stats.IngestNS > 0 {
			stats.SpansPerSecond = float64(stats.AcceptedSpans) / time.Duration(stats.IngestNS).Seconds()
		}
		stats.Generator.OverheadFraction = float64(stats.Generator.BuildNS+stats.Generator.MarshalNS+stats.Generator.HashNS) / float64(stats.IngestNS)
	}()
	for first := 0; first < w.Rows; first += replay.BatchSize {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		n := min(replay.BatchSize, w.Rows-first)
		stats.AttemptedSpans += n

		buildStart := time.Now()
		batch := w.Batch(first)
		stats.Generator.BuildNS += time.Since(buildStart).Nanoseconds()

		marshalStart := time.Now()
		data, err := proto.Marshal(batch)
		stats.Generator.MarshalNS += time.Since(marshalStart).Nanoseconds()
		if err != nil {
			stats.Generator.ReferenceMatched = false
			return stats, fmt.Errorf("marshal batch at span %d: %w", first, err)
		}

		hashStart := time.Now()
		sum := sha256.Sum256(data)
		gotHash := hex.EncodeToString(sum[:])
		stats.Generator.HashNS += time.Since(hashStart).Nanoseconds()
		idx := stats.Generator.Batches
		if idx >= len(s.ref.BatchHashes) || gotHash != s.ref.BatchHashes[idx] || len(data) != s.ref.BatchSizes[idx] {
			stats.Generator.ReferenceMatched = false
			return stats, fmt.Errorf("batch %d differs from reference OTLP digest (got %s)", idx, gotHash)
		}
		if len(data) > stats.Generator.MaxBatchBytes {
			stats.Generator.MaxBatchBytes = len(data)
		}

		sendStart := time.Now()
		err = s.call(ctx, data, n)
		stats.Generator.SendNS += time.Since(sendStart).Nanoseconds()
		if err != nil {
			return stats, fmt.Errorf("batch at span %d: %w", first, err)
		}
		stats.AcceptedSpans += n
		stats.Generator.Batches++
	}
	if stats.AcceptedSpans != w.Rows {
		return stats, fmt.Errorf("accepted %d/%d spans", stats.AcceptedSpans, w.Rows)
	}
	return stats, nil
}
