package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/pranav718/sabi/internal/relay"
)

func main() {
	var (
		httpAddr     string
		tlsCheckAddr string
		baseDomain   string
		relayHost    string
		ingestDomain string
		dataDir      string
		siteDir      string
		shareTTL     time.Duration
		maxTunnels   int
	)
	flag.StringVar(&httpAddr, "http-addr", "127.0.0.1:7070", "HTTP listen address behind Caddy/reverse proxy")
	flag.StringVar(&tlsCheckAddr, "tls-check-addr", "127.0.0.1:7072", "Loopback-only Caddy on_demand_tls ask address")
	flag.StringVar(&baseDomain, "base-domain", relay.DefaultBaseDomain, "Base domain for share links and website")
	flag.StringVar(&relayHost, "relay-host", relay.DefaultRelayHost, "Hostname for outbound WebSocket tunnel registration")
	flag.StringVar(&ingestDomain, "ingest-domain", relay.DefaultIngestDomain, "Wildcard parent domain for OTLP ingest subdomains")
	flag.StringVar(&dataDir, "data-dir", "/var/lib/sabi-relay", "Directory for shared trace snapshots")
	flag.StringVar(&siteDir, "site-dir", "", "Optional static website directory served at / on base-domain")
	flag.DurationVar(&shareTTL, "share-ttl", relay.DefaultShareTTL, "Retention duration for shared trace snapshots")
	flag.IntVar(&maxTunnels, "max-tunnels", 256, "Maximum concurrent OTLP tunnels")
	flag.Parse()

	authToken := strings.TrimSpace(os.Getenv("SABI_RELAY_AUTH_TOKEN"))

	shareStore, err := relay.NewShareStore(relay.ShareStoreConfig{
		Dir:       dataDir,
		PublicURL: "https://" + baseDomain,
		TTL:       shareTTL,
	})
	if err != nil {
		log.Fatalf("init share store: %v", err)
	}

	hub := relay.NewTunnelHub(relay.TunnelHubConfig{
		BaseDomain:   baseDomain,
		RelayHost:    relayHost,
		IngestDomain: ingestDomain,
		Scheme:       "https",
		AuthToken:    authToken,
		MaxTunnels:   maxTunnels,
	})

	var staticHandler http.Handler
	if siteDir != "" {
		staticHandler = http.FileServer(http.Dir(siteDir))
	}

	mainHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(stripHostPort(r.Host))
		switch {
		case r.URL.Path == "/healthz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case host == strings.ToLower(relayHost) && r.URL.Path == "/v1/tunnel":
			hub.HandleControl(w, r)
		case strings.HasSuffix(host, "."+strings.ToLower(ingestDomain)):
			hub.HandleIngest(w, r)
		case r.URL.Path == "/api/share":
			shareStore.HandleCreate(w, r)
		case strings.HasPrefix(r.URL.Path, "/api/share/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/share/")
			shareStore.HandleGetJSON(w, r, id)
		case strings.HasPrefix(r.URL.Path, "/t/"):
			id := strings.TrimPrefix(r.URL.Path, "/t/")
			shareStore.HandleViewHTML(w, r, id)
		case staticHandler != nil:
			staticHandler.ServeHTTP(w, r)
		default:
			http.NotFound(w, r)
		}
	})

	tlsMux := http.NewServeMux()
	tlsMux.HandleFunc("/internal/tls-check", hub.HandleTLSCheck)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if n := shareStore.SweepExpired(); n > 0 {
					log.Printf("swept %d expired shared traces", n)
				}
			}
		}
	}()

	mainSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           mainHandler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	tlsSrv := &http.Server{
		Addr:              tlsCheckAddr,
		Handler:           tlsMux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() { errCh <- mainSrv.ListenAndServe() }()
	go func() { errCh <- tlsSrv.ListenAndServe() }()

	log.Printf("sabi-relay listening http=%s tls-check=%s base=%s relay=%s ingest=*.%s",
		httpAddr, tlsCheckAddr, baseDomain, relayHost, ingestDomain)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("server error: %v", err)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = mainSrv.Shutdown(shutCtx)
	_ = tlsSrv.Shutdown(shutCtx)
	fmt.Println("sabi-relay stopped")
}

func stripHostPort(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}
