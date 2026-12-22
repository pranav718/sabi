package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type startupLog chan string

func (l startupLog) Write(p []byte) (int, error) {
	l <- string(p)
	return len(p), nil
}

func TestServe(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "")
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const addr = "127.0.0.1:0"
	log := make(startupLog, 1)
	cmd := newRootCmd()
	cmd.SetArgs([]string{"serve", "--data-dir", dir, "--api-addr", addr, "--otlp-grpc-addr", addr, "--otlp-http-addr", addr})
	cmd.SetErr(log)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()
	var apiAddr, grpcAddr, httpAddr string
	select {
	case line := <-log:
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &apiAddr, &grpcAddr, &httpAddr); err != nil {
			t.Fatalf("startup: %q: %v", line, err)
		}
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	opts := serveOptions{dataDir: dir, apiAddr: addr, grpcAddr: addr, httpAddr: addr, tailCapacity: 1}
	if err := serve(ctx, opts, io.Discard); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("second writer: %v", err)
	}

	tid := model.TraceID{1}
	batch := func(id byte, name string) *collector.ExportTraceServiceRequest {
		sid := model.SpanID{id}
		sp := &trace.Span{TraceId: tid[:], SpanId: sid[:], Name: name, StartTimeUnixNano: 1, EndTimeUnixNano: 2}
		return &collector.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{sp}}}}}}
	}
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := collector.NewTraceServiceClient(conn).Export(ctx, batch(1, "grpc-span")); err != nil {
		t.Fatal(err)
	}
	payload, err := proto.Marshal(batch(2, "http-span"))
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+"/v1/traces", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
	req, err = http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/api/traces/"+tid.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || !strings.Contains(string(data), "grpc-span") || !strings.Contains(string(data), "http-span") {
		t.Fatalf("trace %s: %s, %v", res.Status, data, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("shutdown timed out")
	}
	eng, err := storage.Open(dir, storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	spans, err := eng.FindTrace(tid)
	if err != nil || len(spans) != 2 {
		t.Fatalf("recovered %d spans, err=%v", len(spans), err)
	}
}

func TestServeBindFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	opts := serveOptions{dataDir: t.TempDir(), apiAddr: addr, grpcAddr: addr, httpAddr: "127.0.0.1:0", tailCapacity: 1}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := serve(ctx, opts, io.Discard); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("duplicate port: %v", err)
	}
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("leaked listener: %v", err)
	}
	ln.Close()
	opts.tailCapacity = 0
	if err := serve(ctx, opts, io.Discard); err == nil || !strings.Contains(err.Error(), "--tail-capacity") {
		t.Fatalf("invalid capacity: %v", err)
	}
}

func TestBuildStorageOptionsValidation(t *testing.T) {
	dataDir := t.TempDir()
	coldDir := t.TempDir()

	validCases := []struct {
		name     string
		opts     serveOptions
		wantMode wal.SyncMode
		check    func(*testing.T, storage.Options)
	}{
		{
			name:     "empty defaults",
			opts:     serveOptions{},
			wantMode: wal.SyncBatch,
			check: func(t *testing.T, got storage.Options) {
				if got.ObjStore != nil {
					t.Fatalf("expected nil ObjStore, got %T", got.ObjStore)
				}
				if got.CompactionMinSegments != 0 || got.CompactionMaxBatch != 0 || got.CompactionMaxLevel != 0 {
					t.Fatalf("expected zero compaction defaults, got %+v", got)
				}
			},
		},
		{
			name:     "wal sync batch",
			opts:     serveOptions{walSync: "batch"},
			wantMode: wal.SyncBatch,
		},
		{
			name:     "wal sync always",
			opts:     serveOptions{walSync: "always"},
			wantMode: wal.SyncAlways,
		},
		{
			name:     "wal sync off",
			opts:     serveOptions{walSync: "off"},
			wantMode: wal.SyncOff,
		},
		{
			name: "all options with local cold store",
			opts: serveOptions{
				dataDir:               dataDir,
				walSync:               "always",
				walSyncInterval:       5 * time.Millisecond,
				walSegmentSize:        1 << 20,
				flushBytes:            2 << 20,
				flushInterval:         time.Second,
				compactionMinSegments: 3,
				compactionMaxBatch:    6,
				compactionMaxLevel:    4,
				maintenanceInterval:   2 * time.Second,
				disableCompaction:     true,
				retention:             24 * time.Hour,
				maxDiskBytes:          10 << 20,
				coldTierAfter:         time.Hour,
				coldStoreDir:          coldDir,
			},
			wantMode: wal.SyncAlways,
			check: func(t *testing.T, got storage.Options) {
				if _, ok := got.ObjStore.(*objstore.LocalStore); !ok {
					t.Fatalf("expected *objstore.LocalStore, got %T", got.ObjStore)
				}
				if got.SyncInterval != 5*time.Millisecond || got.WALSegmentSize != 1<<20 ||
					got.FlushBytes != 2<<20 || got.FlushInterval != time.Second ||
					got.CompactionMinSegments != 3 || got.CompactionMaxBatch != 6 ||
					got.CompactionMaxLevel != 4 ||
					got.MaintenanceInterval != 2*time.Second || !got.DisableBackgroundCompaction ||
					got.RetentionDuration != 24*time.Hour || got.MaxDiskBytes != 10<<20 ||
					got.ColdTierAfter != time.Hour {
					t.Fatalf("unexpected mapped options: %+v", got)
				}
			},
		},
		{
			name: "compaction min equals max batch",
			opts: serveOptions{
				compactionMinSegments: 4,
				compactionMaxBatch:    4,
				compactionMaxLevel:    2,
			},
			wantMode: wal.SyncBatch,
			check: func(t *testing.T, got storage.Options) {
				if got.CompactionMinSegments != 4 || got.CompactionMaxBatch != 4 || got.CompactionMaxLevel != 2 {
					t.Fatalf("unexpected compaction options: %+v", got)
				}
			},
		},
		{
			name: "non-overlapping sibling prefix dirs",
			opts: serveOptions{
				dataDir:      filepath.Join(dataDir, "data"),
				coldStoreDir: filepath.Join(dataDir, "data2"),
			},
			wantMode: wal.SyncBatch,
		},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			got, err := buildStorageOptions(tc.opts, func(string, error) { called = true })
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.SyncMode != tc.wantMode {
				t.Fatalf("SyncMode = %v, want %v", got.SyncMode, tc.wantMode)
			}
			if got.OnError == nil {
				t.Fatal("expected OnError to be set")
			}
			got.OnError("test", errors.New("boom"))
			if !called {
				t.Fatal("OnError callback was not invoked")
			}
			if tc.check != nil {
				tc.check(t, got)
			}
		})
	}

	invalidCases := []struct {
		name    string
		opts    serveOptions
		wantErr string
	}{
		{name: "unknown wal sync", opts: serveOptions{walSync: "sometimes"}, wantErr: "--wal-sync"},
		{name: "negative wal sync interval", opts: serveOptions{walSyncInterval: -time.Millisecond}, wantErr: "--wal-sync-interval"},
		{name: "negative wal segment size", opts: serveOptions{walSegmentSize: -1}, wantErr: "--wal-segment-size"},
		{name: "negative flush bytes", opts: serveOptions{flushBytes: -1}, wantErr: "--flush-bytes"},
		{name: "negative flush interval", opts: serveOptions{flushInterval: -time.Second}, wantErr: "--flush-interval"},
		{name: "negative compaction min segments", opts: serveOptions{compactionMinSegments: -1}, wantErr: "--compaction-min-segments"},
		{name: "negative compaction max batch", opts: serveOptions{compactionMaxBatch: -1}, wantErr: "--compaction-max-batch"},
		{name: "negative compaction max level", opts: serveOptions{compactionMaxLevel: -1}, wantErr: "--compaction-max-level"},
		{name: "compaction max batch less than min segments", opts: serveOptions{compactionMinSegments: 6, compactionMaxBatch: 4}, wantErr: "--compaction-max-batch"},
		{name: "negative maintenance interval", opts: serveOptions{maintenanceInterval: -time.Second}, wantErr: "--maintenance-interval"},
		{name: "negative retention", opts: serveOptions{retention: -time.Second}, wantErr: "--retention"},
		{name: "negative max disk bytes", opts: serveOptions{maxDiskBytes: -1}, wantErr: "--max-disk-bytes"},
		{name: "negative cold tier after", opts: serveOptions{coldTierAfter: -time.Second}, wantErr: "--cold-tier-after"},
		{name: "both cold store dir and s3 bucket", opts: serveOptions{coldStoreDir: coldDir, s3Bucket: "b"}, wantErr: "--cold-store-dir"},
		{name: "s3 region without bucket", opts: serveOptions{s3Region: "us-east-1"}, wantErr: "--s3-bucket"},
		{name: "s3 endpoint without bucket", opts: serveOptions{s3Endpoint: "http://127.0.0.1:9000"}, wantErr: "--s3-bucket"},
		{name: "s3 prefix without bucket", opts: serveOptions{s3Prefix: "traces"}, wantErr: "--s3-bucket"},
		{name: "s3 path style without bucket", opts: serveOptions{s3PathStyle: true}, wantErr: "--s3-bucket"},
		{name: "cold tier after without store", opts: serveOptions{coldTierAfter: time.Minute}, wantErr: "--cold-tier-after"},
		{name: "invalid s3 endpoint", opts: serveOptions{s3Bucket: "b", s3Endpoint: "://bad"}, wantErr: "--s3-endpoint"},
		{name: "invalid s3 endpoint scheme", opts: serveOptions{s3Bucket: "b", s3Endpoint: "ftp://s3.example.com"}, wantErr: "--s3-endpoint"},
		{name: "invalid s3 endpoint empty host", opts: serveOptions{s3Bucket: "b", s3Endpoint: "https://"}, wantErr: "--s3-endpoint"},
		{name: "default aws endpoint without region", opts: serveOptions{s3Bucket: "b"}, wantErr: "--s3-region"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildStorageOptions(tc.opts, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}

	t.Run("overlapping data dir and cold store dir", func(t *testing.T) {
		base := t.TempDir()
		realData := filepath.Join(base, "data")
		if err := os.MkdirAll(realData, 0o755); err != nil {
			t.Fatal(err)
		}
		linkToData := filepath.Join(base, "data-link")
		if err := os.Symlink(realData, linkToData); err != nil {
			t.Fatal(err)
		}
		linkToBase := filepath.Join(base, "base-link")
		if err := os.Symlink(base, linkToBase); err != nil {
			t.Fatal(err)
		}
		danglingInsideData := filepath.Join(base, "dangling-link")
		if err := os.Symlink(filepath.Join(realData, "future-cold"), danglingInsideData); err != nil {
			t.Fatal(err)
		}
		coldWithSegSymlink := filepath.Join(base, "cold-seg-link")
		if err := os.MkdirAll(coldWithSegSymlink, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(realData, "segments"), filepath.Join(coldWithSegSymlink, "segments")); err != nil {
			t.Fatal(err)
		}
		coldReal := filepath.Join(base, "cold-real")
		if err := os.MkdirAll(filepath.Join(coldReal, "segments"), 0o755); err != nil {
			t.Fatal(err)
		}
		dataWithSegSymlink := filepath.Join(base, "data-seg-link")
		if err := os.MkdirAll(dataWithSegSymlink, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(coldReal, "segments"), filepath.Join(dataWithSegSymlink, "segments")); err != nil {
			t.Fatal(err)
		}

		cases := []struct {
			name string
			data string
			cold string
		}{
			{name: "equal existing", data: realData, cold: realData},
			{name: "equal non-existent", data: filepath.Join(base, "newdir"), cold: filepath.Join(base, "newdir")},
			{name: "cold inside data existing", data: base, cold: realData},
			{name: "cold inside data non-existent leaf", data: realData, cold: filepath.Join(realData, "cold", "nested")},
			{name: "data inside cold existing", data: realData, cold: base},
			{name: "data inside cold non-existent leaf", data: filepath.Join(realData, "sub", "data"), cold: realData},
			{name: "symlink equal", data: realData, cold: linkToData},
			{name: "symlink nested child", data: realData, cold: filepath.Join(linkToData, "cold", "leaf")},
			{name: "symlink parent", data: filepath.Join(base, "data", "nested"), cold: linkToBase},
			{name: "dangling symlink into data", data: realData, cold: danglingInsideData},
			{name: "cold segments symlink to data segments", data: realData, cold: coldWithSegSymlink},
			{name: "data segments symlink to cold segments", data: dataWithSegSymlink, cold: coldReal},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := buildStorageOptions(serveOptions{dataDir: tc.data, coldStoreDir: tc.cold}, nil)
				if err == nil {
					t.Fatalf("expected overlap error for data=%q cold=%q", tc.data, tc.cold)
				}
				if !strings.Contains(err.Error(), "--cold-store-dir") || !strings.Contains(err.Error(), "--data-dir") {
					t.Fatalf("err = %v, want both --cold-store-dir and --data-dir", err)
				}
			})
		}

		t.Run("case-insensitive filesystem aliases", func(t *testing.T) {
			probeLower := filepath.Join(base, "caseprobe")
			if err := os.MkdirAll(probeLower, 0o755); err != nil {
				t.Fatal(err)
			}
			fiLower, err := os.Stat(probeLower)
			if err != nil {
				t.Fatal(err)
			}
			fiUpper, err := os.Stat(filepath.Join(base, "CASEPROBE"))
			if err != nil || !os.SameFile(fiLower, fiUpper) {
				t.Skip("filesystem is case-sensitive")
			}

			aliasCases := []struct {
				name string
				data string
				cold string
			}{
				{name: "existing data vs uppercase cold", data: realData, cold: filepath.Join(base, "DATA")},
				{name: "existing data vs uppercase nested cold", data: realData, cold: filepath.Join(base, "DATA", "cold")},
				{name: "non-existent lower data vs uppercase cold", data: filepath.Join(base, "freshstore"), cold: filepath.Join(base, "FRESHSTORE")},
				{name: "non-existent nested data vs uppercase cold", data: filepath.Join(base, "freshnest", "sub"), cold: filepath.Join(base, "FRESHNEST")},
			}
			for _, tc := range aliasCases {
				t.Run(tc.name, func(t *testing.T) {
					_, err := buildStorageOptions(serveOptions{dataDir: tc.data, coldStoreDir: tc.cold}, nil)
					if err == nil {
						t.Fatalf("expected case-alias overlap error for data=%q cold=%q", tc.data, tc.cold)
					}
					if !strings.Contains(err.Error(), "--cold-store-dir") || !strings.Contains(err.Error(), "--data-dir") {
						t.Fatalf("err = %v, want both --cold-store-dir and --data-dir", err)
					}
				})
			}
		})
	})

	t.Run("s3 credentials validation", func(t *testing.T) {
		var gotAuth string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		opts := serveOptions{
			s3Bucket:    "sabi-bucket",
			s3Region:    "us-west-2",
			s3Endpoint:  srv.URL,
			s3Prefix:    "prod",
			s3PathStyle: true,
		}

		badEnvCases := []struct {
			name       string
			sabiAccess string
			sabiSecret string
			awsAccess  string
			awsSecret  string
			wantErr    string
		}{
			{
				name:    "missing all credentials",
				wantErr: "SABI_S3_ACCESS_KEY",
			},
			{
				name:       "sabi access only",
				sabiAccess: "sabi-ak",
				wantErr:    "SABI_S3_ACCESS_KEY",
			},
			{
				name:       "sabi secret only",
				sabiSecret: "sabi-sk",
				wantErr:    "SABI_S3_SECRET_KEY",
			},
			{
				name:      "aws access only",
				awsAccess: "aws-ak",
				wantErr:   "AWS_ACCESS_KEY_ID",
			},
			{
				name:      "aws secret only",
				awsSecret: "aws-sk",
				wantErr:   "AWS_SECRET_ACCESS_KEY",
			},
			{
				name:       "mixed sabi access with aws secret",
				sabiAccess: "sabi-ak",
				awsSecret:  "aws-sk",
				wantErr:    "SABI_S3_SECRET_KEY",
			},
			{
				name:       "mixed sabi secret with aws access",
				sabiSecret: "sabi-sk",
				awsAccess:  "aws-ak",
				wantErr:    "SABI_S3_ACCESS_KEY",
			},
			{
				name:       "partial sabi with full aws rejected",
				sabiAccess: "sabi-ak",
				awsAccess:  "aws-ak",
				awsSecret:  "aws-sk",
				wantErr:    "SABI_S3_SECRET_KEY",
			},
		}

		for _, tc := range badEnvCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Setenv("SABI_S3_ACCESS_KEY", tc.sabiAccess)
				t.Setenv("SABI_S3_SECRET_KEY", tc.sabiSecret)
				t.Setenv("AWS_ACCESS_KEY_ID", tc.awsAccess)
				t.Setenv("AWS_SECRET_ACCESS_KEY", tc.awsSecret)
				_, err := buildStorageOptions(opts, nil)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
			})
		}

		t.Setenv("SABI_S3_ACCESS_KEY", "")
		t.Setenv("SABI_S3_SECRET_KEY", "")
		t.Setenv("AWS_ACCESS_KEY_ID", "aws-ak")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-sk")
		so, err := buildStorageOptions(opts, nil)
		if err != nil {
			t.Fatalf("build aws fallback: %v", err)
		}
		if _, ok := so.ObjStore.(*objstore.S3Store); !ok {
			t.Fatalf("expected *objstore.S3Store, got %T", so.ObjStore)
		}
		if _, err := so.ObjStore.Stat(t.Context(), "probe"); err != nil {
			t.Fatalf("stat aws fallback: %v", err)
		}
		if !strings.Contains(gotAuth, "Credential=aws-ak/") || !strings.Contains(gotAuth, "/us-west-2/s3/aws4_request") {
			t.Fatalf("unexpected aws auth header: %q", gotAuth)
		}

		if _, err := buildStorageOptions(serveOptions{s3Bucket: "sabi-bucket", s3Region: "us-east-1"}, nil); err != nil {
			t.Fatalf("default aws endpoint with region: %v", err)
		}
		if _, err := buildStorageOptions(serveOptions{s3Bucket: "sabi-bucket", s3Endpoint: srv.URL}, nil); err != nil {
			t.Fatalf("custom endpoint without region: %v", err)
		}

		t.Setenv("SABI_S3_ACCESS_KEY", "sabi-ak")
		t.Setenv("SABI_S3_SECRET_KEY", "sabi-sk")
		so, err = buildStorageOptions(opts, nil)
		if err != nil {
			t.Fatalf("build sabi override: %v", err)
		}
		gotAuth = ""
		if _, err := so.ObjStore.Stat(t.Context(), "probe"); err != nil {
			t.Fatalf("stat sabi override: %v", err)
		}
		if !strings.Contains(gotAuth, "Credential=sabi-ak/") {
			t.Fatalf("unexpected sabi auth header: %q", gotAuth)
		}
	})

	t.Run("compaction flag defaults", func(t *testing.T) {
		cmd := newServeCmd()
		want := map[string]int{
			"compaction-min-segments": storage.DefaultCompactionMinSegments,
			"compaction-max-batch":    storage.DefaultCompactionMaxBatch,
			"compaction-max-level":    storage.DefaultCompactionMaxLevel,
		}
		for name, def := range want {
			fl := cmd.Flags().Lookup(name)
			if fl == nil {
				t.Fatalf("missing flag --%s", name)
			}
			if fl.DefValue != strconv.Itoa(def) {
				t.Fatalf("--%s default = %q, want %d", name, fl.DefValue, def)
			}
		}
	})
}

func TestServeColdTierAndFlags(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "")
	dir := t.TempDir()
	coldDir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const addr = "127.0.0.1:0"
	log := make(startupLog, 16)
	cmd := newRootCmd()
	cmd.SetArgs([]string{
		"serve",
		"--data-dir", dir,
		"--api-addr", addr,
		"--otlp-grpc-addr", addr,
		"--otlp-http-addr", addr,
		"--wal-sync", "always",
		"--flush-interval", "50ms",
		"--compaction-min-segments", "2",
		"--compaction-max-batch", "4",
		"--compaction-max-level", "2",
		"--maintenance-interval", "50ms",
		"--cold-store-dir", coldDir,
		"--cold-tier-after", "1ns",
	})
	cmd.SetErr(log)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()

	var apiAddr, grpcAddr, httpAddr string
	select {
	case line := <-log:
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &apiAddr, &grpcAddr, &httpAddr); err != nil {
			t.Fatalf("startup: %q: %v", line, err)
		}
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	tid := model.TraceID{9, 8, 7, 6}
	sid := model.SpanID{1, 2, 3, 4}
	oldStart := uint64(time.Now().Add(-time.Hour).UnixNano())
	sp := &trace.Span{
		TraceId:           tid[:],
		SpanId:            sid[:],
		Name:              "cold-tier-span",
		StartTimeUnixNano: oldStart,
		EndTimeUnixNano:   oldStart + uint64(time.Millisecond),
	}
	payload, err := proto.Marshal(&collector.ExportTraceServiceRequest{
		ResourceSpans: []*trace.ResourceSpans{{ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{sp}}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+"/v1/traces", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("ingest status: %s", res.Status)
	}

	var stats struct {
		LocalSegments  int    `json:"local_segments"`
		ColdSegments   int    `json:"cold_segments"`
		TieredSegments uint64 `json:"tiered_segments"`
		WALSyncs       uint64 `json:"wal_syncs"`
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/api/stats", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(res.Body)
		res.Body.Close()
		if readErr != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("stats %s: %s, %v", res.Status, body, readErr)
		}
		if err := json.Unmarshal(body, &stats); err != nil {
			t.Fatalf("decode stats %s: %v", body, err)
		}
		if stats.TieredSegments >= 1 && stats.ColdSegments >= 1 && stats.LocalSegments == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for cold tiering: %+v", stats)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if stats.WALSyncs < 1 {
		t.Fatalf("expected wal_syncs >= 1 with --wal-sync always, got %d", stats.WALSyncs)
	}

	coldFiles := 0
	if err := filepath.WalkDir(coldDir, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() {
			coldFiles++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if coldFiles == 0 {
		t.Fatal("expected tiered segment object in cold store directory")
	}

	req, err = http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	healthBody, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || !strings.Contains(string(healthBody), `"ok"`) {
		t.Fatalf("healthz %s: %s, %v", res.Status, healthBody, err)
	}

	req, err = http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddr+"/api/traces/"+tid.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || !strings.Contains(string(data), "cold-tier-span") {
		t.Fatalf("cold trace %s: %s, %v", res.Status, data, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("shutdown timed out")
	}
}

func TestServeWithAlertsConfig(t *testing.T) {
	t.Setenv("SABI_AUTH_TOKEN", "")
	dir := t.TempDir()
	badPath := filepath.Join(dir, "bad-alerts.json")
	if err := os.WriteFile(badPath, []byte(`{"rules":[{"name":"x","query":"status=error","condition":"invalid","threshold":1}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := serve(t.Context(), serveOptions{
		dataDir: dir, apiAddr: "127.0.0.1:0", grpcAddr: "127.0.0.1:0", httpAddr: "127.0.0.1:0",
		tailCapacity: 4, alertsConfig: badPath,
	}, io.Discard); err == nil {
		t.Fatal("expected invalid alerts-config error")
	}

	cfgPath := filepath.Join(dir, "alerts.json")
	if err := os.WriteFile(cfgPath, []byte(`{"rules":[{"name":"errors","query":"status=error","interval":"20ms","condition":"gt","threshold":0}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	log := make(startupLog, 1)
	cmd := newRootCmd()
	cmd.SetArgs([]string{
		"serve", "--data-dir", dir,
		"--api-addr", "127.0.0.1:0", "--otlp-grpc-addr", "127.0.0.1:0", "--otlp-http-addr", "127.0.0.1:0",
		"--alerts-config", cfgPath,
	})
	cmd.SetErr(log)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()

	var apiAddr, grpcAddr, httpAddr string
	select {
	case line := <-log:
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &apiAddr, &grpcAddr, &httpAddr); err != nil {
			t.Fatalf("startup: %q: %v", line, err)
		}
	case err := <-done:
		t.Fatalf("serve failed: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	resp, err := http.Get("http://" + apiAddr + "/api/alerts")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"errors"`) {
		t.Fatalf("unexpected /api/alerts response: %d %s", resp.StatusCode, body)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
