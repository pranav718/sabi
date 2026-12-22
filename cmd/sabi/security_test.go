package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
