package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
)

type serveOptions struct {
	dataDir, apiAddr, grpcAddr, httpAddr string
	tailCapacity                         int
}

func newServeCmd() *cobra.Command {
	var opts serveOptions
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Receive OTLP telemetry and serve the query API",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return serve(ctx, opts, cmd.ErrOrStderr())
		},
	}
	f := cmd.Flags()
	f.StringVar(&opts.dataDir, "data-dir", ".sabi", "Storage directory for the WAL and segments")
	f.StringVar(&opts.apiAddr, "api-addr", "127.0.0.1:8080", "HTTP API and WebSocket listen address")
	f.StringVar(&opts.grpcAddr, "otlp-grpc-addr", "127.0.0.1"+ingest.DefaultGRPCAddr, "OTLP/gRPC listen address")
	f.StringVar(&opts.httpAddr, "otlp-http-addr", "127.0.0.1"+ingest.DefaultHTTPAddr, "OTLP/HTTP listen address")
	f.IntVar(&opts.tailCapacity, "tail-capacity", 256, "Number of pending spans per live tail subscriber")
	return cmd
}

func serve(ctx context.Context, opts serveOptions, out io.Writer) (err error) {
	if opts.tailCapacity < 1 {
		return errors.New("--tail-capacity must be positive")
	}
	if opts.dataDir == "" {
		return errors.New("--data-dir must not be empty")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var listeners [3]net.Listener
	for i, addr := range []string{opts.apiAddr, opts.grpcAddr, opts.httpAddr} {
		if addr == "" {
			return errors.New("listen address must not be empty")
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		defer ln.Close()
		listeners[i] = ln
	}
	if err := os.MkdirAll(opts.dataDir, 0o700); err != nil {
		return err
	}
	dir, err := os.Open(opts.dataDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lock data directory %q: %w", opts.dataDir, err)
	}
	engine, err := storage.Open(opts.dataDir, storage.Options{})
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer func() { err = errors.Join(err, engine.Close()) }()

	handler := api.New(engine, opts.tailCapacity)
	apiHTTP := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	otlpHTTP := &http.Server{Handler: ingest.NewHTTPServer(handler, 0).Handler(), ReadHeaderTimeout: 10 * time.Second}
	grpcServer := ingest.NewGRPCServer(handler)
	failures := make(chan error, len(listeners))
	go func() { failures <- apiHTTP.Serve(listeners[0]) }()
	go func() { failures <- grpcServer.Serve(listeners[1]) }()
	go func() { failures <- otlpHTTP.Serve(listeners[2]) }()
	fmt.Fprintf(out, "sabi api=%s otlp-grpc=%s otlp-http=%s\n", listeners[0].Addr(), listeners[1].Addr(), listeners[2].Addr())
	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	handler.Close()
	return errors.Join(err, shutdown(grpcServer, apiHTTP, otlpHTTP))
}

func shutdown(grpcServer *ingest.GRPCServer, servers ...*http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	grpcDone := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(grpcDone) }()
	drained := make(chan error, len(servers))
	for _, s := range servers {
		go func() {
			err := s.Shutdown(ctx)
			if err != nil {
				err = errors.Join(err, s.Close())
			}
			drained <- err
		}()
	}
	var err error
	select {
	case <-grpcDone:
	case <-ctx.Done():
		grpcServer.Stop()
		err = ctx.Err()
	}
	for range servers {
		err = errors.Join(err, <-drained)
	}
	return err
}
