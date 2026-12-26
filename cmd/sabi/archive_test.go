package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"go.uber.org/goleak"
)

func TestCLIArchiveMatchesLiveServerAndReadOnlyS3(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Now().UTC().Truncate(time.Minute)
	coldDir := t.TempDir()
	localObj, err := objstore.NewLocalStore(coldDir)
	if err != nil {
		t.Fatal(err)
	}

	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    localObj,
		PublishCatalog:              true,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := api.New(eng, 16)
	hs := httptest.NewServer(srv)
	t.Cleanup(func() {
		hs.Close()
		srv.Close()
		http.DefaultClient.CloseIdleConnections()
		_ = eng.Close()
	})

	// Spread one trace across three separate segments before tiering them to cold storage.
	splitTID := model.TraceID{0x11, 0x22, 0x33}
	rootSID := model.SpanID{0x01}
	midSID := model.SpanID{0x02}
	leafSID := model.SpanID{0x03}
	otherTID := model.TraceID{0x44, 0x55}

	batches := []struct {
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}{
		{
			spans: []model.Span{{
				TraceID:     splitTID,
				SpanID:      rootSID,
				ServiceName: "gateway",
				Name:        "POST /checkout",
				StartTime:   now.Add(-4 * time.Hour).UnixNano(),
				EndTime:     now.Add(-4*time.Hour + 50*time.Millisecond).UnixNano(),
				Kind:        model.SpanKindServer,
				Status:      model.StatusOk,
			}},
			logs: []model.LogRecord{{
				Timestamp:   now.Add(-4*time.Hour + 5*time.Millisecond).UnixNano(),
				TraceID:     splitTID,
				SpanID:      rootSID,
				Severity:    model.SeverityInfo,
				ServiceName: "gateway",
				Body:        "checkout started",
			}},
			metrics: []model.MetricPoint{{
				Timestamp:   now.Add(-4*time.Hour + 10*time.Millisecond).UnixNano(),
				Name:        "db.pool",
				ServiceName: "gateway",
				Type:        model.MetricGauge,
				Value:       4,
			}},
		},
		{
			spans: []model.Span{{
				TraceID:      splitTID,
				SpanID:       midSID,
				ParentSpanID: rootSID,
				ServiceName:  "payments",
				Name:         "charge",
				StartTime:    now.Add(-3*time.Hour - 59*time.Minute).UnixNano(),
				EndTime:      now.Add(-3*time.Hour - 59*time.Minute + 30*time.Millisecond).UnixNano(),
				Kind:         model.SpanKindClient,
				Status:       model.StatusError,
				StatusMsg:    "declined",
			}},
			logs: []model.LogRecord{{
				Timestamp:   now.Add(-3*time.Hour - 59*time.Minute + 15*time.Millisecond).UnixNano(),
				TraceID:     splitTID,
				SpanID:      midSID,
				Severity:    model.SeverityError,
				ServiceName: "payments",
				Body:        "card declined",
			}},
			metrics: []model.MetricPoint{{
				Timestamp:   now.Add(-3*time.Hour - 59*time.Minute + 20*time.Millisecond).UnixNano(),
				Name:        "db.pool",
				ServiceName: "payments",
				Type:        model.MetricGauge,
				Value:       9,
			}},
		},
		{
			spans: []model.Span{
				{
					TraceID:      splitTID,
					SpanID:       leafSID,
					ParentSpanID: midSID,
					ServiceName:  "db",
					Name:         "SELECT ledger",
					StartTime:    now.Add(-3*time.Hour - 58*time.Minute).UnixNano(),
					EndTime:      now.Add(-3*time.Hour - 58*time.Minute + 12*time.Millisecond).UnixNano(),
					Kind:         model.SpanKindClient,
					Status:       model.StatusOk,
				},
				{
					TraceID:     otherTID,
					SpanID:      model.SpanID{0x09},
					ServiceName: "auth",
					Name:        "verify",
					StartTime:   now.Add(-2 * time.Hour).UnixNano(),
					EndTime:     now.Add(-2*time.Hour + 5*time.Millisecond).UnixNano(),
					Kind:        model.SpanKindServer,
					Status:      model.StatusOk,
				},
			},
		},
	}

	for _, b := range batches {
		if len(b.spans) > 0 {
			if err := eng.WriteSpans(t.Context(), b.spans); err != nil {
				t.Fatal(err)
			}
		}
		if len(b.logs) > 0 {
			if err := eng.WriteLogs(t.Context(), b.logs); err != nil {
				t.Fatal(err)
			}
		}
		if len(b.metrics) > 0 {
			if err := eng.WriteMetrics(t.Context(), b.metrics); err != nil {
				t.Fatal(err)
			}
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 3 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}
	cat, err := eng.PublishArchiveCatalog(t.Context())
	if err != nil || len(cat.Segments) != 3 {
		t.Fatalf("PublishArchiveCatalog: cat=%+v err=%v", cat, err)
	}

	// Lock down the cold directory read-only to confirm archive queries need no write access.
	if err := os.Chmod(coldDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(coldDir, 0o755) })

	for _, args := range [][]string{
		{"query", "status = error"},
		{"query", "--json", "| count() by service"},
		{"query", "--json", "| bucket(1m) count() by service", "--since", "6h"},
		{"query", "--json", "status = error | join logs on trace_id", "--since", "6h", "--context-metric", "db.pool"},
		{"trace", "--logs", splitTID.String()},
		{"trace", "--json", "--logs", splitTID.String()},
		{"logs", "--service", "payments", "--json"},
		{"metrics", "--name", "db.pool", "--json"},
	} {
		liveOut, err := runCLICmd(t.Context(), append([]string{args[0], "--addr", hs.URL}, args[1:]...)...)
		if err != nil {
			t.Fatalf("live %v: %v\n%s", args, err, liveOut)
		}
		archOut, err := runCLICmd(t.Context(), append([]string{args[0], "--archive", coldDir}, args[1:]...)...)
		if err != nil {
			t.Fatalf("archive %v: %v\n%s", args, err, archOut)
		}
		if liveOut != archOut {
			t.Fatalf("live vs archive mismatch for %v:\nlive:\n%s\narchive:\n%s", args, liveOut, archOut)
		}
	}

	// Verify read-only S3 endpoint (rejects PUT/DELETE with 403, honors GET/Range) works identically.
	roS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "AccessDenied", http.StatusForbidden)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/test-bucket/env-prefix/")
		if path == "" || r.URL.RawQuery != "" && strings.Contains(r.URL.RawQuery, "list-type=2") {
			objs, err := localObj.List(r.Context(), r.URL.Query().Get("prefix"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			var buf bytes.Buffer
			buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>`)
			for _, obj := range objs {
				fmt.Fprintf(&buf, `<Contents><Key>env-prefix/%s</Key><Size>%d</Size></Contents>`, obj.Key, obj.Size)
			}
			buf.WriteString(`</ListBucketResult>`)
			_, _ = w.Write(buf.Bytes())
			return
		}
		rc, err := localObj.Get(r.Context(), path)
		if err != nil {
			http.Error(w, "NoSuchKey", http.StatusNotFound)
			return
		}
		defer rc.Close()
		data, err := io.ReadAll(rc)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		http.ServeContent(w, r, path, time.Time{}, bytes.NewReader(data))
	}))
	defer roS3.Close()

	t.Setenv("SABI_S3_ACCESS_KEY", "ro-key")
	t.Setenv("SABI_S3_SECRET_KEY", "ro-secret")
	s3Trace, err := runCLICmd(t.Context(), "trace", "--archive", "s3://test-bucket/env-prefix",
		"--store-id", eng.StoreID(), "--s3-endpoint", roS3.URL, "--s3-path-style", "--logs", splitTID.String())
	if err != nil {
		t.Fatalf("s3 archive trace: %v\n%s", err, s3Trace)
	}
	liveTrace, err := runCLICmd(t.Context(), "trace", "--addr", hs.URL, "--logs", splitTID.String())
	if err != nil || s3Trace != liveTrace {
		t.Fatalf("s3 trace mismatch: err=%v\ns3:\n%s\nlive:\n%s", err, s3Trace, liveTrace)
	}

	// Corrupt second archived segment -> limited and unlimited queries must fail explicitly (not count manifest).
	_ = os.Chmod(coldDir, 0o755)
	if err := localObj.Put(t.Context(), cat.Segments[1].ObjectKey, bytes.NewReader([]byte("corrupt-segment-bytes")), 21); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLICmd(t.Context(), "query", "--archive", coldDir, "--limit", "1"); err == nil || !strings.Contains(err.Error(), "corrupt") {
		t.Fatalf("expected explicit corrupt segment error on query --limit 1, got %v", err)
	}
	if _, err := runCLICmd(t.Context(), "metrics", "--archive", coldDir, "--limit", "1"); err == nil || !strings.Contains(err.Error(), "corrupt") {
		t.Fatalf("expected explicit corrupt segment error on metrics --limit 1, got %v", err)
	}

	// Missing archived segment file gives an explicit error instead of silent empty/partial results.
	if err := localObj.Delete(t.Context(), cat.Segments[1].ObjectKey); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLICmd(t.Context(), "query", "--archive", coldDir, "--limit", "1"); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("expected explicit incomplete archive error on query --limit 1, got %v", err)
	}
	if _, err := runCLICmd(t.Context(), "metrics", "--archive", coldDir, "--limit", "1"); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("expected explicit incomplete archive error on metrics --limit 1, got %v", err)
	}
	if _, err := runCLICmd(t.Context(), "trace", "--archive", coldDir, splitTID.String()); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("expected explicit incomplete archive error on missing segment, got %v", err)
	}
}

func TestCLIArchiveValidation(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	if _, err := runCLICmd(t.Context(), "query", "--archive", missing); err == nil {
		t.Fatal("expected error for missing archive directory")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("archive lookup must not create %q, stat err=%v", missing, err)
	}
	if _, err := runCLICmd(t.Context(), "query", "--archive", t.TempDir(), "--addr", "http://127.0.0.1:1"); err == nil {
		t.Fatal("expected error combining --archive and --addr")
	}
	if _, err := runCLICmd(t.Context(), "query", "--archive", "   ", "--addr", "http://127.0.0.1:1"); err == nil || !strings.Contains(err.Error(), "--archive must not be empty") {
		t.Fatalf("expected explicit blank --archive error, got %v", err)
	}
	if _, err := runCLICmd(t.Context(), "logs", "--store-id", "abc"); err == nil {
		t.Fatal("expected error for --store-id without --archive")
	}
	if _, err := runCLICmd(t.Context(), "query", "--archive", t.TempDir(), "--store-id", "   "); err == nil || !strings.Contains(err.Error(), "--store-id") {
		t.Fatalf("expected explicit error for blank --store-id, got %v", err)
	}
	if _, err := runCLICmd(t.Context(), "metrics", "--archive", t.TempDir(), "--s3-region", "us-east-1"); err == nil {
		t.Fatal("expected error for --s3-region with local --archive")
	}
	t.Setenv("SABI_S3_ACCESS_KEY", "k")
	t.Setenv("SABI_S3_SECRET_KEY", "s")
	for _, bad := range []string{"s3://:9000/env", "s3://bucket:9000/env", "s3://bucket:/env", "s3://bucket/p?", "s3://bucket/p?x=1", "s3://bucket/p#frag", "s3://user@bucket/p"} {
		if _, err := runCLICmd(t.Context(), "query", "--archive", bad, "--s3-region", "us-east-1"); err == nil || !strings.Contains(err.Error(), "invalid s3:// archive URI") {
			t.Fatalf("expected invalid s3:// archive URI error for %q, got %v", bad, err)
		}
	}
}

func TestCLISummarizedArchiveOutputAndGuard(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Now().UTC().Truncate(time.Minute)
	base := now.Add(-2 * time.Hour)
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	dstStore, err := objstore.NewLocalStore(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := storage.Open(t.TempDir(), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    srcStore,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	droppedTID := model.TraceID{0xca, 0x01}
	var spans []model.Span
	for i := range 12 {
		ts := base.Add(time.Duration(i) * time.Second).UnixNano()
		spans = append(spans, model.Span{
			TraceID: model.TraceID{0xca, byte(i + 1)}, SpanID: model.SpanID{1},
			ServiceName: "web", Name: "GET /", StartTime: ts, EndTime: ts + int64((10+i)*int(time.Millisecond)),
			Status: model.StatusOk,
		})
	}
	if err := eng.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.TierColdSegments(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.PublishArchiveCatalog(t.Context()); err != nil {
		t.Fatal(err)
	}
	storeID := eng.StoreID()
	_ = eng.Close()

	if _, err := storage.BuildSummarizedArchive(t.Context(), storage.SummaryArchiveConfig{
		SourceStore: srcStore, SourceStoreID: storeID, TargetStore: dstStore,
	}); err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}

	out, err := runCLICmd(t.Context(), "query", "--archive", dstDir, "| p95(duration)")
	if err != nil {
		t.Fatalf("cli p95 on summarized archive: %v\n%s", err, out)
	}
	if !strings.Contains(out, "summarized=true") || !strings.Contains(out, "approximate=true") || !strings.Contains(out, "MAX_REL_ERR") {
		t.Fatalf("expected summarized/approximate/bounds in CLI output, got:\n%s", out)
	}
	if _, err := runCLICmd(t.Context(), "trace", "--archive", dstDir, droppedTID.String()); err == nil || !strings.Contains(err.Error(), "HTTP 410") {
		t.Fatalf("expected HTTP 410 on dropped trace lookup, got %v", err)
	}
}

func TestInvalidStoreURLsOmitCredentials(t *testing.T) {
	const endpoint = "ftp://user:private-key@host"
	_, serveErr := buildStorageOptions(serveOptions{s3Bucket: "bucket", s3Endpoint: endpoint}, nil)
	_, endpointErr := openArchiveStore("s3://bucket", archiveFlags{s3Endpoint: endpoint})
	_, uriErr := openArchiveStore("s3://user:private-key@bucket", archiveFlags{})
	_, fileErr := openArchiveStore("file://user:private-key@host", archiveFlags{})
	for _, err := range []error{serveErr, endpointErr, uriErr, fileErr} {
		if err == nil || strings.Contains(err.Error(), "private-key") {
			t.Errorf("unexpected store error %v", err)
		}
	}
}

func TestArchiveRejectsAmbiguousLocations(t *testing.T) {
	t.Setenv("SABI_S3_ACCESS_KEY", "key")
	t.Setenv("SABI_S3_SECRET_KEY", "secret")
	dir := t.TempDir()
	for _, target := range []string{"file://remote" + dir, "file://" + dir + "?other", "file://" + dir + "#other", "file://user:pass@localhost" + dir} {
		if _, err := openArchiveStore(target, archiveFlags{}); err == nil {
			t.Errorf("accepted %s", target)
		}
	}
	for _, endpoint := range []string{"https://user:pass@host", "https://host?key=private-key", "https://host#part"} {
		if _, err := openArchiveStore("s3://bucket", archiveFlags{s3Endpoint: endpoint}); err == nil || strings.Contains(err.Error(), "private-key") {
			t.Errorf("endpoint error %v", err)
		}
	}
}
