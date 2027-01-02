package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/auth"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
)

type devOptions struct {
	dataDir  string
	apiAddr  string
	httpAddr string
	grpcAddr string
	protocol string
}

func newDevCmd() *cobra.Command {
	var opts devOptions
	cmd := &cobra.Command{
		Use:   "dev -- <command> [args...]",
		Short: "Run a local app with Sabi and OTLP environment variables wired automatically",
		Args: func(cmd *cobra.Command, args []string) error {
			if cmd.ArgsLenAtDash() != 0 || len(args) == 0 {
				return errors.New("expected -- followed by a command")
			}
			if opts.dataDir == "" {
				return errors.New("--data-dir must not be empty")
			}
			if opts.apiAddr == "" || opts.httpAddr == "" || opts.grpcAddr == "" {
				return errors.New("listen addresses must not be empty")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDev(cmd, opts, args)
		},
	}
	addAuthTokenFlag(cmd)
	f := cmd.Flags()
	f.StringVar(&opts.dataDir, "data-dir", ".sabi", "Storage directory for the WAL and segments")
	f.StringVar(&opts.apiAddr, "api-addr", "127.0.0.1:8080", "HTTP API and WebSocket listen address")
	f.StringVar(&opts.httpAddr, "otlp-http-addr", "127.0.0.1:0", "OTLP/HTTP listen address (defaults to an ephemeral local port)")
	f.StringVar(&opts.grpcAddr, "otlp-grpc-addr", "127.0.0.1:0", "OTLP/gRPC listen address (defaults to an ephemeral local port)")
	f.StringVar(&opts.protocol, "protocol", "", "OTLP protocol (grpc, http/protobuf, or http/json; defaults to http/protobuf)")
	return cmd
}

type countingSink struct {
	next    ingest.Sink
	spans   atomic.Int64
	logs    atomic.Int64
	metrics atomic.Int64
}

func (c *countingSink) WriteSpans(ctx context.Context, spans []model.Span) error {
	if err := c.next.WriteSpans(ctx, spans); err != nil {
		return err
	}
	c.spans.Add(int64(len(spans)))
	return nil
}

func (c *countingSink) WriteLogs(ctx context.Context, logs []model.LogRecord) error {
	if err := c.next.WriteLogs(ctx, logs); err != nil {
		return err
	}
	c.logs.Add(int64(len(logs)))
	return nil
}

func (c *countingSink) WriteMetrics(ctx context.Context, metrics []model.MetricPoint) error {
	if err := c.next.WriteMetrics(ctx, metrics); err != nil {
		return err
	}
	c.metrics.Add(int64(len(metrics)))
	return nil
}

func runDev(cmd *cobra.Command, opts devOptions, args []string) (err error) {
	ctx := cmd.Context()
	if err := ctx.Err(); err != nil {
		return err
	}
	errOut := cmd.ErrOrStderr()
	token := authToken(cmd)
	bearer := auth.NewBearer(token)

	var listeners [3]net.Listener
	for i, addr := range []string{opts.apiAddr, opts.grpcAddr, opts.httpAddr} {
		ln, lerr := net.Listen("tcp", addr)
		if lerr != nil {
			for j := range i {
				listeners[j].Close()
			}
			return lerr
		}
		listeners[i] = ln
	}
	defer listeners[0].Close()
	defer listeners[1].Close()
	defer listeners[2].Close()

	env, err := devEnvironment(opts.protocol, listeners[2].Addr().String(), listeners[1].Addr().String(), token)
	if err != nil {
		return err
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

	engine, err := storage.Open(opts.dataDir, storage.Options{
		SyncMode: wal.SyncBatch,
		OnError: func(op string, opErr error) {
			fmt.Fprintf(errOut, "sabi dev %s error: %v\n", op, opErr)
		},
	})
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer func() { err = errors.Join(err, engine.Close()) }()

	handler := api.NewWithAuth(engine, 256, bearer)
	sink := &countingSink{next: handler}

	srvCtx, srvCancel := context.WithCancel(context.Background())
	baseCtx := func(net.Listener) context.Context { return srvCtx }
	apiHTTP := &http.Server{
		Handler:           handler,
		BaseContext:       baseCtx,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	otlpHTTP := &http.Server{
		Handler:           bearer.Protect(ingest.NewHTTPServer(sink, 0).Handler()),
		BaseContext:       baseCtx,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	grpcServer := ingest.NewGRPCServer(sink, ingest.WithBearerAuth(bearer), grpc.ConnectionTimeout(2*time.Second))

	apiDone := make(chan error, 1)
	grpcDone := make(chan error, 1)
	otlpDone := make(chan error, 1)
	go func() { apiDone <- apiHTTP.Serve(listeners[0]) }()
	go func() { grpcDone <- grpcServer.Serve(listeners[1]) }()
	go func() { otlpDone <- otlpHTTP.Serve(listeners[2]) }()

	apiURL := "http://" + listeners[0].Addr().String()
	fmt.Fprintf(errOut, "sabi dev: api=%s otlp-http=http://%s otlp-grpc=http://%s data=%s\n",
		apiURL, listeners[2].Addr(), listeners[1].Addr(), opts.dataDir)
	fmt.Fprintf(errOut, "sabi dev: inspect live with `sabi explain --addr %s` or `sabi tail -i --addr %s`\n", apiURL, apiURL)

	child := exec.Command(args[0], args[1:]...)
	child.Env = env
	child.Stdin, child.Stdout, child.Stderr = cmd.InOrStdin(), cmd.OutOrStdout(), cmd.ErrOrStderr()
	code, _, childErr := runChild(ctx, child)

	handler.Close()
	drainErr := shutdown(srvCancel, grpcServer, apiHTTP, otlpHTTP)
	if e := <-apiDone; e != nil && !errors.Is(e, http.ErrServerClosed) {
		drainErr = errors.Join(drainErr, e)
	}
	if e := <-otlpDone; e != nil && !errors.Is(e, http.ErrServerClosed) {
		drainErr = errors.Join(drainErr, e)
	}
	if e := <-grpcDone; e != nil && !errors.Is(e, grpc.ErrServerStopped) {
		drainErr = errors.Join(drainErr, e)
	}

	fmt.Fprintf(errOut, "sabi dev: captured %d spans, %d logs, %d metrics\n",
		sink.spans.Load(), sink.logs.Load(), sink.metrics.Load())

	if childErr != nil {
		return errors.Join(childErr, drainErr)
	}
	if code != 0 {
		if drainErr != nil {
			fmt.Fprintln(errOut, "sabi dev:", drainErr)
		}
		cmd.SilenceErrors = true
		return exitStatus(code)
	}
	return drainErr
}

func devEnvironment(protocol, httpAddr, grpcAddr, token string) ([]string, error) {
	if token != "" {
		return runEnvironment(protocol, httpAddr, grpcAddr, token)
	}
	const prefix = "OTEL_EXPORTER_OTLP_"
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(key, prefix) &&
			(strings.HasSuffix(key, "_CERTIFICATE") || strings.HasSuffix(key, "_CLIENT_KEY") || strings.HasSuffix(key, "_HEADERS"))
	})
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		existing := cmp.Or(os.Getenv(key), os.Getenv("no_proxy"), os.Getenv("NO_PROXY"))
		if existing == "" {
			existing = "127.0.0.1"
		} else if existing != "*" && !slices.Contains(strings.Split(existing, ","), "127.0.0.1") {
			existing += ",127.0.0.1"
		}
		env = append(env, key+"="+existing)
	}
	base := cmp.Or(os.Getenv(prefix+"PROTOCOL"), "http/protobuf")
	for _, signal := range []string{"", "TRACES", "LOGS", "METRICS"} {
		key := prefix
		if signal != "" {
			key += signal + "_"
		}
		p := cmp.Or(protocol, os.Getenv(key+"PROTOCOL"), base)
		var endpoint string
		switch p {
		case "grpc":
			endpoint = "http://" + grpcAddr
		case "http/protobuf", "http/json":
			endpoint = "http://" + httpAddr
			if signal != "" {
				endpoint += "/v1/" + strings.ToLower(signal)
			}
		default:
			return nil, fmt.Errorf("unsupported OTLP protocol for %sPROTOCOL", key)
		}
		env = append(env, key+"PROTOCOL="+p, key+"ENDPOINT="+endpoint, key+"INSECURE=true")
	}
	// Provide a clean non-secret hint for tools that look for SABI_ADDR.
	if _, err := url.Parse("http://" + httpAddr); err == nil {
		env = append(env, "SABI_DEV=1")
	}
	return env, nil
}
