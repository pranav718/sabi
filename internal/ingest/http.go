package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"

	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultHTTPAddr               = ":4318"
	DefaultMaxHTTPBodyBytes int64 = 16 << 20

	contentTypeProtobuf = "application/x-protobuf"
	contentTypeJSON     = "application/json"
)

var errBodyTooLarge = errors.New("ingest: request body too large")

type HTTPServer struct {
	sink         Sink
	maxBodyBytes int64
	mux          *http.ServeMux

	mu     sync.Mutex
	server *http.Server
}

func NewHTTPServer(sink Sink, maxBodyBytes int64) *HTTPServer {
	if maxBodyBytes <= 0 {
		maxBodyBytes = DefaultMaxHTTPBodyBytes
	}
	s := &HTTPServer{
		sink:         sink,
		maxBodyBytes: maxBodyBytes,
		mux:          http.NewServeMux(),
	}
	s.mux.HandleFunc("/v1/traces", s.handleTraces)
	s.mux.HandleFunc("/v1/logs", s.handleLogs)
	s.mux.HandleFunc("/v1/metrics", s.handleMetrics)
	return s
}

func (s *HTTPServer) Handler() http.Handler {
	return s.mux
}

func (s *HTTPServer) ListenAndServe(addr string) error {
	if addr == "" {
		addr = DefaultHTTPAddr
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	s.mu.Lock()
	s.server = srv
	s.mu.Unlock()
	return srv.ListenAndServe()
}

func (s *HTTPServer) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	srv := s.server
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *HTTPServer) handleTraces(w http.ResponseWriter, r *http.Request) {
	var req collectortracev1.ExportTraceServiceRequest
	mediaType, ok := s.decodeRequest(w, r, &req)
	if !ok {
		return
	}
	spans := NormalizeTraces(&req)
	if len(spans) > 0 && s.sink != nil {
		if err := s.sink.WriteSpans(r.Context(), spans); err != nil {
			writeOTLPError(w, mediaType, http.StatusInternalServerError, "ingest write failed")
			return
		}
	}
	writeOTLPResponse(w, mediaType, http.StatusOK, &collectortracev1.ExportTraceServiceResponse{})
}

func (s *HTTPServer) handleLogs(w http.ResponseWriter, r *http.Request) {
	var req collectorlogsv1.ExportLogsServiceRequest
	mediaType, ok := s.decodeRequest(w, r, &req)
	if !ok {
		return
	}
	logs := NormalizeLogs(&req)
	if len(logs) > 0 && s.sink != nil {
		if err := s.sink.WriteLogs(r.Context(), logs); err != nil {
			writeOTLPError(w, mediaType, http.StatusInternalServerError, "ingest write failed")
			return
		}
	}
	writeOTLPResponse(w, mediaType, http.StatusOK, &collectorlogsv1.ExportLogsServiceResponse{})
}

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	var req collectormetricsv1.ExportMetricsServiceRequest
	mediaType, ok := s.decodeRequest(w, r, &req)
	if !ok {
		return
	}
	metrics, partial := NormalizeMetrics(&req)
	if len(metrics) > 0 && s.sink != nil {
		if err := s.sink.WriteMetrics(r.Context(), metrics); err != nil {
			writeOTLPError(w, mediaType, http.StatusInternalServerError, "ingest write failed")
			return
		}
	}
	writeOTLPResponse(w, mediaType, http.StatusOK, &collectormetricsv1.ExportMetricsServiceResponse{PartialSuccess: partial})
}

func (s *HTTPServer) decodeRequest(w http.ResponseWriter, r *http.Request, msg proto.Message) (string, bool) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return "", false
	}

	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || (mediaType != contentTypeProtobuf && mediaType != contentTypeJSON) {
		http.Error(w, "unsupported content type", http.StatusUnsupportedMediaType)
		return "", false
	}

	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if encoding != "" && encoding != "gzip" {
		writeOTLPError(w, mediaType, http.StatusUnsupportedMediaType, "unsupported content encoding")
		return "", false
	}

	body, err := readLimitedBody(r.Body, encoding == "gzip", s.maxBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeOTLPError(w, mediaType, http.StatusRequestEntityTooLarge, "request body too large")
			return "", false
		}
		writeOTLPError(w, mediaType, http.StatusBadRequest, "invalid request body")
		return "", false
	}

	switch mediaType {
	case contentTypeProtobuf:
		if err := proto.Unmarshal(body, msg); err != nil {
			writeOTLPError(w, mediaType, http.StatusBadRequest, "invalid protobuf payload")
			return "", false
		}
	case contentTypeJSON:
		normalized, err := normalizeOTLPJSONIDs(body)
		if err != nil {
			writeOTLPError(w, mediaType, http.StatusBadRequest, "invalid json payload")
			return "", false
		}
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		if err := opts.Unmarshal(normalized, msg); err != nil {
			writeOTLPError(w, mediaType, http.StatusBadRequest, "invalid otlp json payload")
			return "", false
		}
	}

	return mediaType, true
}

func readLimitedBody(r io.Reader, isGzip bool, maxBytes int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, errBodyTooLarge
	}
	if !isGzip {
		return raw, nil
	}

	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	decompressed, err := io.ReadAll(io.LimitReader(gz, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(decompressed)) > maxBytes {
		return nil, errBodyTooLarge
	}
	return decompressed, nil
}

func normalizeOTLPJSONIDs(data []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("trailing json")
	}
	convertJSONIDFields(root)
	return json.Marshal(root)
}

func convertJSONIDFields(v any) {
	switch node := v.(type) {
	case map[string]any:
		for k, val := range node {
			switch k {
			case "traceId", "trace_id":
				if s, ok := val.(string); ok && len(s) == 32 {
					if raw, err := hex.DecodeString(s); err == nil {
						node[k] = base64.StdEncoding.EncodeToString(raw)
					}
				}
			case "spanId", "parentSpanId", "span_id", "parent_span_id":
				if s, ok := val.(string); ok && len(s) == 16 {
					if raw, err := hex.DecodeString(s); err == nil {
						node[k] = base64.StdEncoding.EncodeToString(raw)
					}
				}
			default:
				convertJSONIDFields(val)
			}
		}
	case []any:
		for _, item := range node {
			convertJSONIDFields(item)
		}
	}
}

func writeOTLPError(w http.ResponseWriter, mediaType string, code int, message string) {
	rpcCode := codes.InvalidArgument
	switch code {
	case http.StatusInternalServerError:
		rpcCode = codes.Internal
	case http.StatusRequestEntityTooLarge:
		rpcCode = codes.ResourceExhausted
	}
	writeOTLPResponse(w, mediaType, code, status.New(rpcCode, message).Proto())
}

func writeOTLPResponse(w http.ResponseWriter, mediaType string, code int, resp proto.Message) {
	marshal := proto.Marshal
	if mediaType == contentTypeJSON {
		marshal = protojson.Marshal
	}
	out, err := marshal(resp)
	if err != nil {
		http.Error(w, "encode response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", mediaType)
	w.WriteHeader(code)
	_, _ = w.Write(out)
}
