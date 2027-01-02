package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/auth"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/relay"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type serveOptions struct {
	tlsCert, tlsKey                      string
	bearer                               auth.Bearer
	dataDir, apiAddr, grpcAddr, httpAddr string
	tailCapacity                         int
	walSync                              string
	walSyncInterval                      time.Duration
	walSegmentSize                       int64
	flushBytes                           int64
	flushInterval                        time.Duration
	compactionMinSegments                int
	compactionMaxBatch                   int
	compactionMaxLevel                   int
	maintenanceInterval                  time.Duration
	disableCompaction                    bool
	retention                            time.Duration
	maxDiskBytes                         int64
	coldTierAfter                        time.Duration
	coldStoreDir                         string
	s3Bucket                             string
	s3Region                             string
	s3Endpoint                           string
	s3Prefix                             string
	s3PathStyle                          bool
	alertsConfig                         string
	tunnel                               bool
	tunnelURL                            string
	tunnelToken                          string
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
			opts.bearer = auth.NewBearer(authToken(cmd))
			return serve(ctx, opts, cmd.ErrOrStderr())
		},
	}
	addAuthTokenFlag(cmd)
	f := cmd.Flags()
	f.StringVar(&opts.tlsCert, "tls-cert", "", "PEM certificate chain for the API and OTLP listeners (requires --tls-key)")
	f.StringVar(&opts.tlsKey, "tls-key", "", "PEM private key for the API and OTLP listeners (requires --tls-cert)")
	f.StringVar(&opts.dataDir, "data-dir", ".sabi", "Storage directory for the WAL and segments")
	f.StringVar(&opts.apiAddr, "api-addr", "127.0.0.1:8080", "HTTP API and WebSocket listen address")
	f.StringVar(&opts.grpcAddr, "otlp-grpc-addr", "127.0.0.1"+ingest.DefaultGRPCAddr, "OTLP/gRPC listen address")
	f.StringVar(&opts.httpAddr, "otlp-http-addr", "127.0.0.1"+ingest.DefaultHTTPAddr, "OTLP/HTTP listen address")
	f.IntVar(&opts.tailCapacity, "tail-capacity", 256, "Number of pending spans per live tail subscriber")
	f.StringVar(&opts.walSync, "wal-sync", "batch", "WAL durability mode: batch, always, or off")
	f.DurationVar(&opts.walSyncInterval, "wal-sync-interval", wal.DefaultSyncInterval, "WAL batch fsync interval")
	f.Int64Var(&opts.walSegmentSize, "wal-segment-size", wal.DefaultSegmentSize, "Maximum WAL segment size in bytes")
	f.Int64Var(&opts.flushBytes, "flush-bytes", storage.DefaultFlushBytes, "Memtable size threshold in bytes before flushing")
	f.DurationVar(&opts.flushInterval, "flush-interval", storage.DefaultFlushInterval, "Periodic memtable flush interval")
	f.IntVar(&opts.compactionMinSegments, "compaction-min-segments", storage.DefaultCompactionMinSegments, "Minimum segments at a level before triggering compaction")
	f.IntVar(&opts.compactionMaxBatch, "compaction-max-batch", storage.DefaultCompactionMaxBatch, "Maximum segments merged in a single compaction batch")
	f.IntVar(&opts.compactionMaxLevel, "compaction-max-level", storage.DefaultCompactionMaxLevel, "Maximum compaction level for local segments")
	f.DurationVar(&opts.maintenanceInterval, "maintenance-interval", storage.DefaultMaintenanceInterval, "Background compaction, tiering, and retention interval")
	f.BoolVar(&opts.disableCompaction, "disable-compaction", false, "Disable background compaction, tiering, and retention")
	f.DurationVar(&opts.retention, "retention", 0, "Segment retention duration (0 disables time-based retention)")
	f.Int64Var(&opts.maxDiskBytes, "max-disk-bytes", 0, "Maximum local segment disk usage in bytes (0 disables size limit)")
	f.DurationVar(&opts.coldTierAfter, "cold-tier-after", 0, "Age after which local segments tier to object storage (0 disables tiering)")
	f.StringVar(&opts.coldStoreDir, "cold-store-dir", "", "Local directory for cold-tier object storage")
	f.StringVar(&opts.s3Bucket, "s3-bucket", "", "S3 bucket name for cold-tier object storage")
	f.StringVar(&opts.s3Region, "s3-region", "", "S3 region for cold-tier object storage")
	f.StringVar(&opts.s3Endpoint, "s3-endpoint", "", "Custom S3-compatible endpoint URL")
	f.StringVar(&opts.s3Prefix, "s3-prefix", "", "Key prefix within the S3 bucket")
	f.BoolVar(&opts.s3PathStyle, "s3-path-style", false, "Use path-style S3 URLs")
	f.StringVar(&opts.alertsConfig, "alerts-config", "", "Path to JSON alert rules configuration file")
	f.BoolVar(&opts.tunnel, "tunnel", false, "Open an outbound HTTPS OTLP ingest tunnel via a Sabi relay")
	f.StringVar(&opts.tunnelURL, "tunnel-url", "", "WebSocket URL of the Sabi tunnel relay (defaults to SABI_TUNNEL_URL or "+relay.DefaultTunnelURL+")")
	return cmd
}

func buildStorageOptions(opts serveOptions, logErr func(string, error)) (storage.Options, error) {
	var syncMode wal.SyncMode
	switch opts.walSync {
	case "", "batch":
		syncMode = wal.SyncBatch
	case "always":
		syncMode = wal.SyncAlways
	case "off":
		syncMode = wal.SyncOff
	default:
		return storage.Options{}, fmt.Errorf("invalid --wal-sync %q: must be batch, always, or off", opts.walSync)
	}
	if opts.walSyncInterval < 0 {
		return storage.Options{}, errors.New("--wal-sync-interval must not be negative")
	}
	if opts.walSegmentSize < 0 {
		return storage.Options{}, errors.New("--wal-segment-size must not be negative")
	}
	if opts.flushBytes < 0 {
		return storage.Options{}, errors.New("--flush-bytes must not be negative")
	}
	if opts.flushInterval < 0 {
		return storage.Options{}, errors.New("--flush-interval must not be negative")
	}
	if opts.compactionMinSegments < 0 {
		return storage.Options{}, errors.New("--compaction-min-segments must not be negative")
	}
	if opts.compactionMaxBatch < 0 {
		return storage.Options{}, errors.New("--compaction-max-batch must not be negative")
	}
	if opts.compactionMaxLevel < 0 {
		return storage.Options{}, errors.New("--compaction-max-level must not be negative")
	}
	if opts.compactionMinSegments > 0 && opts.compactionMaxBatch > 0 && opts.compactionMaxBatch < opts.compactionMinSegments {
		return storage.Options{}, fmt.Errorf("--compaction-max-batch (%d) must not be less than --compaction-min-segments (%d)", opts.compactionMaxBatch, opts.compactionMinSegments)
	}
	if opts.maintenanceInterval < 0 {
		return storage.Options{}, errors.New("--maintenance-interval must not be negative")
	}
	if opts.retention < 0 {
		return storage.Options{}, errors.New("--retention must not be negative")
	}
	if opts.maxDiskBytes < 0 {
		return storage.Options{}, errors.New("--max-disk-bytes must not be negative")
	}
	if opts.coldTierAfter < 0 {
		return storage.Options{}, errors.New("--cold-tier-after must not be negative")
	}
	if opts.coldStoreDir != "" && opts.s3Bucket != "" {
		return storage.Options{}, errors.New("--cold-store-dir and --s3-bucket cannot both be set")
	}
	if opts.s3Bucket == "" && (opts.s3Region != "" || opts.s3Endpoint != "" || opts.s3Prefix != "" || opts.s3PathStyle) {
		return storage.Options{}, errors.New("--s3-region, --s3-endpoint, --s3-prefix, and --s3-path-style require --s3-bucket")
	}
	if opts.coldTierAfter > 0 && opts.coldStoreDir == "" && opts.s3Bucket == "" {
		return storage.Options{}, errors.New("--cold-tier-after requires --cold-store-dir or --s3-bucket")
	}

	var store objstore.Store
	switch {
	case opts.coldStoreDir != "":
		if opts.dataDir != "" {
			overlap, err := coldStoreOverlaps(opts.dataDir, opts.coldStoreDir)
			if err != nil {
				return storage.Options{}, fmt.Errorf("validate --cold-store-dir and --data-dir: %w", err)
			}
			if overlap {
				return storage.Options{}, fmt.Errorf("--cold-store-dir %q must not overlap with --data-dir %q", opts.coldStoreDir, opts.dataDir)
			}
		}
		_, statErr := os.Stat(opts.coldStoreDir)
		coldExisted := statErr == nil
		s, err := objstore.NewLocalStore(opts.coldStoreDir)
		if err != nil {
			return storage.Options{}, fmt.Errorf("cold store: %w", err)
		}
		if opts.dataDir != "" {
			overlap, err := coldStoreOverlaps(opts.dataDir, opts.coldStoreDir)
			if err != nil || overlap {
				if !coldExisted {
					_ = os.Remove(opts.coldStoreDir)
				}
				if err != nil {
					return storage.Options{}, fmt.Errorf("validate --cold-store-dir and --data-dir: %w", err)
				}
				return storage.Options{}, fmt.Errorf("--cold-store-dir %q must not overlap with --data-dir %q", opts.coldStoreDir, opts.dataDir)
			}
		}
		store = s
	case opts.s3Bucket != "":
		s, err := openS3Store(objstore.S3Config{
			Endpoint:  opts.s3Endpoint,
			Region:    opts.s3Region,
			Bucket:    opts.s3Bucket,
			Prefix:    opts.s3Prefix,
			PathStyle: opts.s3PathStyle,
		})
		if err != nil {
			return storage.Options{}, fmt.Errorf("s3 cold store: %w", err)
		}
		store = s
	}

	return storage.Options{
		SyncMode:                    syncMode,
		SyncInterval:                opts.walSyncInterval,
		WALSegmentSize:              opts.walSegmentSize,
		FlushBytes:                  opts.flushBytes,
		FlushInterval:               opts.flushInterval,
		CompactionMinSegments:       opts.compactionMinSegments,
		CompactionMaxBatch:          opts.compactionMaxBatch,
		CompactionMaxLevel:          opts.compactionMaxLevel,
		MaintenanceInterval:         opts.maintenanceInterval,
		DisableBackgroundCompaction: opts.disableCompaction,
		RetentionDuration:           opts.retention,
		MaxDiskBytes:                opts.maxDiskBytes,
		ColdTierAfter:               opts.coldTierAfter,
		ObjStore:                    store,
		PublishCatalog:              store != nil && opts.coldTierAfter > 0,
		CatalogRetainVersions:       16,
		OnError:                     logErr,
	}, nil
}

func openS3Store(cfg objstore.S3Config) (*objstore.S3Store, error) {
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || u.ForceQuery || u.RawQuery != "" || strings.Contains(cfg.Endpoint, "#") {
			return nil, errors.New("invalid --s3-endpoint: expected an HTTP or HTTPS URL without credentials, query or fragment")
		}
	} else if cfg.Region == "" {
		return nil, errors.New("--s3-region is required when --s3-endpoint is not set")
	}
	var err error
	cfg.AccessKey, cfg.SecretKey, err = resolveS3Credentials()
	if err != nil {
		return nil, err
	}
	return objstore.NewS3Store(cfg)
}

func resolveS3Credentials() (string, string, error) {
	sabiAccess := os.Getenv("SABI_S3_ACCESS_KEY")
	sabiSecret := os.Getenv("SABI_S3_SECRET_KEY")
	if sabiAccess != "" || sabiSecret != "" {
		if sabiAccess == "" || sabiSecret == "" {
			return "", "", errors.New("both SABI_S3_ACCESS_KEY and SABI_S3_SECRET_KEY must be set together")
		}
		return sabiAccess, sabiSecret, nil
	}
	awsAccess := os.Getenv("AWS_ACCESS_KEY_ID")
	awsSecret := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if awsAccess != "" || awsSecret != "" {
		if awsAccess == "" || awsSecret == "" {
			return "", "", errors.New("both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together")
		}
		return awsAccess, awsSecret, nil
	}
	return "", "", errors.New("s3 cold store requires credentials: set SABI_S3_ACCESS_KEY/SABI_S3_SECRET_KEY or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY")
}

func canonicalPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	cur := abs
	var tail []string
	for hops := 0; ; {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if fi, lerr := os.Lstat(cur); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			hops++
			if hops > 40 {
				return "", syscall.ELOOP
			}
			target, rerr := os.Readlink(cur)
			if rerr != nil {
				return "", rerr
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(cur), target)
			}
			cur = filepath.Clean(target)
			continue
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			for i := len(tail) - 1; i >= 0; i-- {
				cur = filepath.Join(cur, tail[i])
			}
			return filepath.Clean(cur), nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func isSubpath(base, target string) (bool, error) {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false, err
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))), nil
}

func coldStoreOverlaps(dataDir, coldStoreDir string) (bool, error) {
	dataSegs := filepath.Join(dataDir, "segments")
	coldSegs := filepath.Join(coldStoreDir, "segments")
	pairs := [][2]string{
		{dataDir, coldStoreDir},
		{dataSegs, coldSegs},
		{dataDir, coldSegs},
		{dataSegs, coldStoreDir},
	}
	for _, pair := range pairs {
		overlap, err := pathsOverlap(pair[0], pair[1])
		if err != nil {
			return false, err
		}
		if overlap {
			return true, nil
		}
	}
	return false, nil
}

func sameFileAncestor(base, target string) (bool, error) {
	baseInfo, err := os.Stat(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	cur := target
	for {
		info, err := os.Stat(cur)
		if err == nil {
			if os.SameFile(baseInfo, info) {
				return true, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false, nil
		}
		cur = parent
	}
}

func pathsOverlap(a, b string) (bool, error) {
	ca, err := canonicalPath(a)
	if err != nil {
		return false, err
	}
	cb, err := canonicalPath(b)
	if err != nil {
		return false, err
	}
	if ca == cb {
		return true, nil
	}
	ab, err := isSubpath(ca, cb)
	if err != nil {
		return false, err
	}
	if ab {
		return true, nil
	}
	ba, err := isSubpath(cb, ca)
	if err != nil {
		return false, err
	}
	if ba {
		return true, nil
	}
	sameAB, err := sameFileAncestor(ca, cb)
	if err != nil || sameAB {
		return sameAB, err
	}
	return sameFileAncestor(cb, ca)
}

func loadServerTLS(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("--tls-cert and --tls-key must be provided together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS certificate and key: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, nil
}

func serveHTTP(srv *http.Server, ln net.Listener) error {
	if srv.TLSConfig != nil {
		// ServeTLS uses the certificate already validated at startup.
		return srv.ServeTLS(ln, "", "")
	}
	return srv.Serve(ln)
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
	tlsConfig, err := loadServerTLS(opts.tlsCert, opts.tlsKey)
	if err != nil {
		return err
	}
	var outMu sync.Mutex
	writeOut := func(format string, args ...any) {
		outMu.Lock()
		defer outMu.Unlock()
		fmt.Fprintf(out, format, args...)
	}
	storeOpts, err := buildStorageOptions(opts, func(op string, err error) {
		writeOut("sabi %s error: %v\n", op, err)
	})
	if err != nil {
		return err
	}
	var alertRules []alerts.Rule
	if opts.alertsConfig != "" {
		alertRules, err = alerts.LoadConfig(opts.alertsConfig)
		if err != nil {
			return err
		}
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
	engine, err := storage.Open(opts.dataDir, storeOpts)
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer func() { err = errors.Join(err, engine.Close()) }()

	handler := api.NewWithAuth(engine, opts.tailCapacity, opts.bearer)
	stopAlerts := func() {}
	if len(alertRules) > 0 {
		mgr := alerts.NewManager(engine, alertRules)
		handler.SetAlertStatuses(mgr.Statuses)
		stopAlerts = mgr.Start(ctx)
	}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	baseCtx := func(net.Listener) context.Context { return srvCtx }
	apiHTTP := &http.Server{
		Handler:           handler,
		BaseContext:       baseCtx,
		TLSConfig:         tlsConfig.Clone(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	otlpHandler := ingest.NewHTTPServer(handler, 0).Handler()
	otlpHTTP := &http.Server{
		Handler:           opts.bearer.Protect(otlpHandler),
		BaseContext:       baseCtx,
		TLSConfig:         tlsConfig.Clone(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	grpcOpts := []grpc.ServerOption{ingest.WithBearerAuth(opts.bearer)}
	if tlsConfig != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	grpcServer := ingest.NewGRPCServer(handler, grpcOpts...)
	failures := make(chan error, len(listeners))
	go func() { failures <- serveHTTP(apiHTTP, listeners[0]) }()
	go func() { failures <- grpcServer.Serve(listeners[1]) }()
	go func() { failures <- serveHTTP(otlpHTTP, listeners[2]) }()
	writeOut("sabi api=%s otlp-grpc=%s otlp-http=%s\n", listeners[0].Addr(), listeners[1].Addr(), listeners[2].Addr())

	var tunnelWg sync.WaitGroup
	tunnelCtx, tunnelCancel := context.WithCancel(ctx)
	defer tunnelCancel()
	if opts.tunnel {
		tURL := strings.TrimSpace(opts.tunnelURL)
		if tURL == "" {
			tURL = strings.TrimSpace(os.Getenv("SABI_TUNNEL_URL"))
		}
		tToken := strings.TrimSpace(opts.tunnelToken)
		if tToken == "" {
			tToken = strings.TrimSpace(os.Getenv("SABI_TUNNEL_TOKEN"))
		}
		tunnelWg.Add(1)
		go func() {
			defer tunnelWg.Done()
			tErr := relay.RunTunnelClient(tunnelCtx, relay.TunnelClientConfig{
				URL:       tURL,
				AuthToken: tToken,
				OnReady: func(h relay.TunnelMessage) {
					writeOut("sabi tunnel ready:\n  export OTEL_EXPORTER_OTLP_ENDPOINT=%s\n  export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf\n  export OTEL_EXPORTER_OTLP_HEADERS=\"Authorization=Bearer %s\"\n", h.Endpoint, h.Token)
				},
				OnError: func(err error) {
					writeOut("sabi tunnel error: %v\n", err)
				},
			}, otlpHandler)
			if tErr != nil {
				writeOut("sabi tunnel stopped: %v\n", tErr)
			}
		}()
	}

	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	tunnelCancel()
	tunnelWg.Wait()
	handler.Close()
	shutdownErr := shutdown(srvCancel, grpcServer, apiHTTP, otlpHTTP)
	stopAlerts()
	return errors.Join(err, shutdownErr)
}

func shutdown(cancelRequests context.CancelFunc, grpcServer *ingest.GRPCServer, servers ...*http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer cancelRequests()
	grpcDone := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(grpcDone) }()
	drained := make(chan error, len(servers))
	for _, s := range servers {
		go func() {
			err := s.Shutdown(ctx)
			if err != nil {
				cancelRequests()
				err = errors.Join(err, s.Close())
			}
			drained <- err
		}()
	}
	var err error
	select {
	case <-grpcDone:
	case <-ctx.Done():
		cancelRequests()
		grpcServer.Stop()
		<-grpcDone
		err = ctx.Err()
	}
	for range servers {
		err = errors.Join(err, <-drained)
	}
	return err
}
