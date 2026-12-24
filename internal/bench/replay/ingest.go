package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"runtime"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

const MaintenanceInterval = 100 * time.Millisecond

type Ingest struct {
	Protocol      string `json:"protocol"`
	Sync          string `json:"wal_sync"`
	StartupNS     int64  `json:"startup_ns"`
	IdleHeap      uint64 `json:"idle_heap_bytes"`
	DurationNS    int64  `json:"ingest_ns"`
	FlushNS       int64  `json:"flush_ns"`
	Attempted     int    `json:"attempted"`
	Accepted      int    `json:"accepted"`
	Rejected      int64  `json:"rejected"`
	ProtobufBytes int64  `json:"otlp_protobuf_bytes"`
	Compactions   uint64 `json:"compactions_during_ingest"`
	WALSyncs      uint64 `json:"wal_syncs"`
}

type exportFunc func(context.Context, *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error)

func httpExporter(client *http.Client, url string) exportFunc {
	return func(ctx context.Context, batch *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
		body, err := proto.Marshal(batch)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/traces", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		mediaType, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
		if res.StatusCode != http.StatusOK || err != nil || mediaType != "application/x-protobuf" {
			return nil, fmt.Errorf("OTLP HTTP %s (%s)", res.Status, res.Header.Get("Content-Type"))
		}
		b, err := io.ReadAll(res.Body)
		if err != nil {
			return nil, err
		}
		var response collector.ExportTraceServiceResponse
		if err := proto.Unmarshal(b, &response); err != nil {
			return nil, err
		}
		return &response, nil
	}
}

func (r *Ingest) send(ctx context.Context, export exportFunc, batch *collector.ExportTraceServiceRequest, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r.Attempted += n
	r.ProtobufBytes += int64(proto.Size(batch))
	resp, err := export(ctx, batch)
	if err != nil {
		return err
	}
	if resp == nil {
		return fmt.Errorf("empty OTLP response")
	}
	if p := resp.GetPartialSuccess(); p != nil {
		if p.RejectedSpans < 0 || p.RejectedSpans > int64(n) {
			return fmt.Errorf("invalid rejected span count %d", p.RejectedSpans)
		}
		r.Rejected += p.RejectedSpans
		r.Accepted += n - int(p.RejectedSpans)
		if p.RejectedSpans != 0 || p.ErrorMessage != "" {
			return fmt.Errorf("OTLP partial success: %d rejected: %s", p.RejectedSpans, p.ErrorMessage)
		}
		return nil
	}
	r.Accepted += n
	return nil
}

func (r *Ingest) receive(ctx context.Context, dir string, w Workload) (err error) {
	mode, ok := map[string]wal.SyncMode{"always": wal.SyncAlways, "batch": wal.SyncBatch, "off": wal.SyncOff}[r.Sync]
	if !ok {
		return fmt.Errorf("unknown WAL mode %q", r.Sync)
	}
	start := time.Now()
	e, err := storage.Open(dir, storage.Options{SyncMode: mode, MaintenanceInterval: MaintenanceInterval})
	if err != nil {
		return err
	}
	defer func() {
		closeErr := e.Close()
		stats := e.Stats()
		r.WALSyncs = stats.WALSyncs
		err = errors.Join(err, closeErr)
		if stats.Degraded || stats.LastError != "" || stats.WALErrors+stats.FlushErrors+stats.CompactionErrors != 0 {
			err = errors.Join(err, fmt.Errorf("engine error: %+v", stats))
		}
	}()
	srv := api.New(e, 256)
	defer srv.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer l.Close()
	addr := l.Addr().String()
	var export exportFunc
	switch r.Protocol {
	case "http":
		server := &http.Server{Handler: ingest.NewHTTPServer(srv, 0).Handler()}
		go server.Serve(l)
		defer server.Close()
		client := &http.Client{Transport: &http.Transport{}}
		defer client.CloseIdleConnections()
		export = httpExporter(client, "http://"+addr)
	case "grpc":
		server := ingest.NewGRPCServer(srv)
		go server.Serve(l)
		defer server.Stop()
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		client := collector.NewTraceServiceClient(conn)
		export = func(ctx context.Context, batch *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
			return client.Export(ctx, batch)
		}
	default:
		return fmt.Errorf("unknown protocol %q", r.Protocol)
	}
	if err := r.send(ctx, export, &collector.ExportTraceServiceRequest{}, 0); err != nil {
		return fmt.Errorf("listener readiness: %w", err)
	}
	r.StartupNS = time.Since(start).Nanoseconds()
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	r.IdleHeap = mem.HeapAlloc
	start = time.Now()
	for first := 0; first < w.Rows; first += BatchSize {
		if err := r.send(ctx, export, w.Batch(first), min(BatchSize, w.Rows-first)); err != nil {
			r.DurationNS = time.Since(start).Nanoseconds()
			return fmt.Errorf("batch at span %d: %w", first, err)
		}
	}
	r.DurationNS = time.Since(start).Nanoseconds()
	r.Compactions = e.Stats().Compactions
	start = time.Now()
	err = e.Flush()
	r.FlushNS = time.Since(start).Nanoseconds()
	return err
}
