package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	logs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traces "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestServeRejectsInvalidTLSBeforeOpeningStorage(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(bad, []byte("invalid PEM"), 0600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data")
	for _, tc := range []struct{ cert, key, want string }{
		{bad, "", "--tls-cert and --tls-key"},
		{"", bad, "--tls-cert and --tls-key"},
		{bad, bad, "load TLS certificate and key"},
	} {
		opts := serveOptions{dataDir: data, tailCapacity: 1, tlsCert: tc.cert, tlsKey: tc.key}
		if err := serve(t.Context(), opts, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("invalid TLS configuration: got %v, want %q", err, tc.want)
		}
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Fatalf("expected no data directory, stat error: %v", err)
	}
}

const testToken = "sabi-test-credential"

type testListeners struct {
	api, grpc, http string
}

func startTestServer(t *testing.T, extra ...string) testListeners {
	t.Helper()
	t.Cleanup(func() { goleak.VerifyNone(t) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	const addr = "127.0.0.1:0"
	cmd := newRootCmd()
	args := []string{"serve", "--data-dir", t.TempDir(), "--api-addr", addr, "--otlp-grpc-addr", addr, "--otlp-http-addr", addr}
	cmd.SetArgs(append(args, extra...))
	log := make(startupLog, 16)
	cmd.SetErr(log)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(12 * time.Second):
			t.Error("shutdown timed out")
		}
	})
	var addrs testListeners
	select {
	case line := <-log:
		if strings.Contains(line, testToken) {
			t.Fatal("startup log disclosed token")
		}
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &addrs.api, &addrs.grpc, &addrs.http); err != nil {
			t.Fatalf("startup: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return addrs
}

func TestServeAuthEnvironment(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", testToken)
	for _, tc := range []struct {
		name  string
		flags []string
		want  int
	}{
		{"environment", nil, 401},
		{"empty override", []string{"--auth-token="}, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := startTestServer(t, tc.flags...)
			defer http.DefaultClient.CloseIdleConnections()
			res, err := http.Get("http://" + addr.api + "/api/stats")
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != tc.want {
				t.Fatalf("stats: %s, want %d", res.Status, tc.want)
			}
		})
	}
}

func testKeyPair(t *testing.T) (string, string, *x509.CertPool) {
	t.Helper()
	// Reuse httptest's loopback certificate and trust only that certificate.
	srv := httptest.NewTLSServer(nil)
	defer srv.Close()
	cert := srv.Certificate()
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	key, err := x509.MarshalPKCS8PrivateKey(srv.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, typ string, der []byte) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return write("tls.crt", "CERTIFICATE", cert.Raw), write("tls.key", "PRIVATE KEY", key), roots
}

func TestServeAuthAndTLS(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "overridden")
	cert, key, roots := testKeyPair(t)
	addr := startTestServer(t, "--auth-token", testToken, "--tls-cert", cert, "--tls-key", key)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, host := range []string{addr.api, addr.http, addr.grpc} {
		dialer := tls.Dialer{Config: &tls.Config{
			RootCAs: roots, MinVersion: tls.VersionTLS11, MaxVersion: tls.VersionTLS11,
		}}
		if c, err := dialer.DialContext(ctx, "tcp", host); err == nil {
			c.Close()
			t.Fatalf("%s accepted TLS 1.1", host)
		}
	}
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg.Clone()}}
	defer client.CloseIdleConnections()
	conn, err := grpc.NewClient(addr.grpc, grpc.WithTransportCredentials(credentials.NewTLS(cfg.Clone())))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	checkHTTP := func(t *testing.T, method, host, path, authorization string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+host+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/x-protobuf")
		}
		if authorization != "" {
			req.Header.Set("Authorization", authorization)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || strings.Contains(string(body), testToken) || strings.Contains(string(body), "bad-credential") {
			t.Fatalf("%s: response read failed or disclosed credentials", path)
		}
		if res.StatusCode != want || (want == 401 && res.Header.Get("WWW-Authenticate") != "Bearer") {
			t.Errorf("%s: got %s, challenge %q, want %d", path, res.Status, res.Header.Get("WWW-Authenticate"), want)
		}
	}
	for _, path := range []string{"/healthz", "/", "/app.js", "/styles.css", "/assets/app.js"} {
		checkHTTP(t, "GET", addr.api, path, "", 200)
	}
	for _, tc := range []struct {
		name, header string
		httpStatus   int
		code         codes.Code
	}{
		{"missing", "", 401, codes.Unauthenticated},
		{"invalid", "Bearer bad-credential", 401, codes.Unauthenticated},
		{"valid", "Bearer " + testToken, 200, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"/api/stats", "/api/search", "/api/logs", "/api/metrics", "/api/services", "/api/topology", "/api/alerts", "/metrics"} {
				checkHTTP(t, "GET", addr.api, path, tc.header, tc.httpStatus)
			}
			if tc.httpStatus == 401 {
				for _, path := range []string{"/api/traces/id", "/api/traces/id/logs", "/api/diff", "/api/unknown"} {
					checkHTTP(t, "GET", addr.api, path, tc.header, 401)
				}
			}
			for _, path := range []string{"/v1/traces", "/v1/logs", "/v1/metrics"} {
				checkHTTP(t, "POST", addr.http, path, tc.header, tc.httpStatus)
			}
			header := make(http.Header)
			rpcCtx := ctx
			if tc.header != "" {
				header.Set("Authorization", tc.header)
				rpcCtx = metadata.AppendToOutgoingContext(ctx, "authorization", tc.header)
			}
			ws, res, err := websocket.Dial(ctx, "wss://"+addr.api+"/ws/tail", &websocket.DialOptions{HTTPClient: client, HTTPHeader: header})
			if ws != nil {
				defer ws.CloseNow()
			}
			if tc.httpStatus == 401 {
				if err == nil || res == nil || res.StatusCode != 401 || res.Header.Get("WWW-Authenticate") != "Bearer" {
					t.Errorf("expected WebSocket bearer challenge, got %v", err)
				}
			} else if err != nil {
				t.Errorf("tail: %v", err)
			}
			_, traceErr := traces.NewTraceServiceClient(conn).Export(rpcCtx, &traces.ExportTraceServiceRequest{})
			_, logErr := logs.NewLogsServiceClient(conn).Export(rpcCtx, &logs.ExportLogsServiceRequest{})
			_, metricErr := metrics.NewMetricsServiceClient(conn).Export(rpcCtx, &metrics.ExportMetricsServiceRequest{})
			for signal, err := range map[string]error{"traces": traceErr, "logs": logErr, "metrics": metricErr} {
				if status.Code(err) != tc.code || (err != nil && strings.Contains(err.Error(), "bad-credential")) {
					t.Errorf("%s: expected %s without credentials, got %v", signal, tc.code, err)
				}
			}
		})
	}
}
