package ingest

import (
	"context"
	"net"

	"github.com/pranav718/sabi/internal/auth"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	DefaultGRPCAddr       = ":4317"
	DefaultMaxGRPCMsgSize = 16 << 20
)

type GRPCServer struct {
	sink   Sink
	server *grpc.Server
}

// WithBearerAuth guards all three unary OTLP Export methods.
func WithBearerAuth(bearer auth.Bearer) grpc.ServerOption {
	return grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if !bearer.Valid(metadata.ValueFromIncomingContext(ctx, "authorization")) {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		return next(ctx, req)
	})
}

func NewGRPCServer(sink Sink, opts ...grpc.ServerOption) *GRPCServer {
	serverOpts := make([]grpc.ServerOption, 0, len(opts)+1)
	serverOpts = append(serverOpts, grpc.MaxRecvMsgSize(DefaultMaxGRPCMsgSize))
	serverOpts = append(serverOpts, opts...)

	srv := grpc.NewServer(serverOpts...)
	collectortracev1.RegisterTraceServiceServer(srv, &traceService{sink: sink})
	collectorlogsv1.RegisterLogsServiceServer(srv, &logsService{sink: sink})
	collectormetricsv1.RegisterMetricsServiceServer(srv, &metricsService{sink: sink})

	return &GRPCServer{
		sink:   sink,
		server: srv,
	}
}

func (s *GRPCServer) Serve(lis net.Listener) error {
	return s.server.Serve(lis)
}

func (s *GRPCServer) ListenAndServe(addr string) error {
	if addr == "" {
		addr = DefaultGRPCAddr
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(lis)
}

func (s *GRPCServer) GracefulStop() {
	s.server.GracefulStop()
}

func (s *GRPCServer) Stop() {
	s.server.Stop()
}

type traceService struct {
	collectortracev1.UnimplementedTraceServiceServer
	sink Sink
}

func (s *traceService) Export(ctx context.Context, req *collectortracev1.ExportTraceServiceRequest) (*collectortracev1.ExportTraceServiceResponse, error) {
	spans := NormalizeTraces(req)
	if len(spans) > 0 && s.sink != nil {
		if err := s.sink.WriteSpans(ctx, spans); err != nil {
			return nil, status.Errorf(codes.Internal, "write spans: %v", err)
		}
	}
	return &collectortracev1.ExportTraceServiceResponse{}, nil
}

type logsService struct {
	collectorlogsv1.UnimplementedLogsServiceServer
	sink Sink
}

func (s *logsService) Export(ctx context.Context, req *collectorlogsv1.ExportLogsServiceRequest) (*collectorlogsv1.ExportLogsServiceResponse, error) {
	logs := NormalizeLogs(req)
	if len(logs) > 0 && s.sink != nil {
		if err := s.sink.WriteLogs(ctx, logs); err != nil {
			return nil, status.Errorf(codes.Internal, "write logs: %v", err)
		}
	}
	return &collectorlogsv1.ExportLogsServiceResponse{}, nil
}

type metricsService struct {
	collectormetricsv1.UnimplementedMetricsServiceServer
	sink Sink
}

func (s *metricsService) Export(ctx context.Context, req *collectormetricsv1.ExportMetricsServiceRequest) (*collectormetricsv1.ExportMetricsServiceResponse, error) {
	metrics, partial := NormalizeMetrics(req)
	if len(metrics) > 0 && s.sink != nil {
		if err := s.sink.WriteMetrics(ctx, metrics); err != nil {
			return nil, status.Errorf(codes.Internal, "write metrics: %v", err)
		}
	}
	return &collectormetricsv1.ExportMetricsServiceResponse{PartialSuccess: partial}, nil
}
