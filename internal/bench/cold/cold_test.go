package cold

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

func clearS3BenchEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		EnvS3Bucket,
		EnvS3Region,
		EnvS3Endpoint,
		EnvS3Prefix,
		EnvS3AccessKey,
		EnvS3SecretKey,
		EnvS3PathStyle,
	} {
		t.Setenv(k, "")
	}
}

func TestRunDefaultSkipsS3(t *testing.T) {
	clearS3BenchEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "ambient-aws-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "ambient-aws-secret")
	t.Setenv("SABI_S3_ACCESS_KEY", "ambient-sabi-key")
	t.Setenv("SABI_S3_SECRET_KEY", "ambient-sabi-secret")

	r1, err := Run(t.Context())
	if err != nil {
		t.Fatalf("Run #1: %v", err)
	}
	r2, err := Run(t.Context())
	if err != nil {
		t.Fatalf("Run #2: %v", err)
	}

	if len(r1) != 3 {
		t.Fatalf("len(results) = %d, want 3", len(r1))
	}

	local, lat, s3 := r1[0], r1[1], r1[2]
	if local.Backend != BackendLocal || lat.Backend != BackendLocalLatency || s3.Backend != BackendS3 {
		t.Fatalf("unexpected backends: %s, %s, %s", local.Backend, lat.Backend, s3.Backend)
	}
	if local.Skipped || lat.Skipped {
		t.Fatalf("local backends should not be skipped: local=%v lat=%v", local.Skipped, lat.Skipped)
	}
	if !s3.Skipped || s3.SkipReason == "" {
		t.Fatalf("expected explicit skipped s3 result, got %+v", s3)
	}

	for _, r := range []Result{local, lat} {
		if r.SegmentBytes <= 0 || r.TraceID == "" {
			t.Fatalf("%s missing fixture metadata: %+v", r.Backend, r)
		}
		if !r.Fresh.Correct || !r.Warm.Correct {
			t.Fatalf("%s incorrect trace read: fresh=%+v warm=%+v", r.Backend, r.Fresh, r.Warm)
		}
		if r.Fresh.Spans != fixtureTargetSpans || r.Warm.Spans != fixtureTargetSpans {
			t.Fatalf("%s spans: fresh=%d warm=%d want=%d", r.Backend, r.Fresh.Spans, r.Warm.Spans, fixtureTargetSpans)
		}
		if r.Fresh.Requests != 5 || r.Warm.Requests != 2 {
			t.Fatalf("%s requests: fresh=%d warm=%d want 5/2", r.Backend, r.Fresh.Requests, r.Warm.Requests)
		}
		if r.Warm.Bytes <= 0 || r.Fresh.Bytes <= r.Warm.Bytes || r.Warm.Bytes >= r.SegmentBytes {
			t.Fatalf("%s bytes: fresh=%d warm=%d segment=%d", r.Backend, r.Fresh.Bytes, r.Warm.Bytes, r.SegmentBytes)
		}
	}

	if local.Fresh.Bytes != lat.Fresh.Bytes || local.Warm.Bytes != lat.Warm.Bytes || local.SegmentBytes != lat.SegmentBytes {
		t.Fatalf("local vs local-latency byte mismatch: local=%+v lat=%+v", local, lat)
	}
	if lat.SimulatedLatency != DefaultSimulatedLatency {
		t.Fatalf("SimulatedLatency = %v, want %v", lat.SimulatedLatency, DefaultSimulatedLatency)
	}
	if lat.Fresh.Duration < 5*DefaultSimulatedLatency {
		t.Fatalf("local-latency fresh duration %v < %v", lat.Fresh.Duration, 5*DefaultSimulatedLatency)
	}
	if lat.Warm.Duration < 2*DefaultSimulatedLatency {
		t.Fatalf("local-latency warm duration %v < %v", lat.Warm.Duration, 2*DefaultSimulatedLatency)
	}
	if r1[0].TraceID != r2[0].TraceID || r1[0].SegmentBytes != r2[0].SegmentBytes ||
		r1[0].Fresh.Bytes != r2[0].Fresh.Bytes || r1[0].Warm.Bytes != r2[0].Warm.Bytes {
		t.Fatalf("non-deterministic results: run1=%+v run2=%+v", r1[0], r2[0])
	}

	raw, err := json.Marshal(r1)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	text := string(raw)
	for _, secret := range []string{"ambient-aws-key", "ambient-aws-secret", "ambient-sabi-key", "ambient-sabi-secret"} {
		if strings.Contains(text, secret) {
			t.Fatalf("results leaked ambient credential %q", secret)
		}
	}
	s3Raw, err := json.Marshal(s3)
	if err != nil {
		t.Fatalf("json.Marshal(s3): %v", err)
	}
	if strings.Contains(string(s3Raw), `"fresh"`) || strings.Contains(string(s3Raw), `"warm"`) {
		t.Fatalf("skipped s3 JSON should omit empty fresh/warm metrics: %s", s3Raw)
	}
}

type mockS3 struct {
	mu          sync.Mutex
	objects     map[string][]byte
	headExists  bool
	putCalls    int
	deleteCalls int
	rangeCalls  int
	sawAuth     bool
}

func (m *mockS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		m.sawAuth = true
	}

	key := strings.TrimPrefix(r.URL.Path, "/")
	switch r.Method {
	case http.MethodHead:
		if m.headExists {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			return
		}
		data, ok := m.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
	case http.MethodPut:
		m.putCalls++
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		m.objects[key] = body
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		data, ok := m.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Range") != "" {
			m.rangeCalls++
		}
		http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(data))
	case http.MethodDelete:
		m.deleteCalls++
		delete(m.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestRunWithLoopbackS3(t *testing.T) {
	clearS3BenchEnv(t)

	bystanderKey := "test-bucket/bench-prefix/existing/keep.txt"
	mock := &mockS3{
		objects: map[string][]byte{
			bystanderKey: []byte("do-not-touch"),
		},
	}
	srv := httptest.NewServer(mock)
	defer srv.Close()

	const (
		accessKey = "bench-access-secret-123"
		secretKey = "bench-secret-value-456"
	)
	t.Setenv(EnvS3Bucket, "test-bucket")
	t.Setenv(EnvS3Endpoint, srv.URL)
	t.Setenv(EnvS3Region, "us-east-1")
	t.Setenv(EnvS3Prefix, "bench-prefix")
	t.Setenv(EnvS3PathStyle, "true")
	t.Setenv(EnvS3AccessKey, accessKey)
	t.Setenv(EnvS3SecretKey, secretKey)

	results, err := Run(t.Context())
	if err != nil {
		t.Fatalf("Run with loopback S3: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("len(results) = %d, want 3", len(results))
	}

	local, s3 := results[0], results[2]
	if s3.Backend != BackendS3 || s3.Skipped {
		t.Fatalf("expected active s3 result, got %+v", s3)
	}
	if !s3.Fresh.Correct || !s3.Warm.Correct {
		t.Fatalf("s3 trace incorrect: fresh=%+v warm=%+v", s3.Fresh, s3.Warm)
	}
	if s3.Fresh.Requests != local.Fresh.Requests || s3.Warm.Requests != local.Warm.Requests {
		t.Fatalf("s3 requests (%d/%d) != local (%d/%d)", s3.Fresh.Requests, s3.Warm.Requests, local.Fresh.Requests, local.Warm.Requests)
	}
	if s3.Fresh.Bytes != local.Fresh.Bytes || s3.Warm.Bytes != local.Warm.Bytes {
		t.Fatalf("s3 bytes (%d/%d) != local (%d/%d)", s3.Fresh.Bytes, s3.Warm.Bytes, local.Fresh.Bytes, local.Warm.Bytes)
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if !mock.sawAuth {
		t.Fatal("expected SigV4 signed requests")
	}
	if mock.putCalls != 1 || mock.deleteCalls != 1 || mock.rangeCalls != 7 {
		t.Fatalf("unexpected s3 calls: put=%d delete=%d range=%d", mock.putCalls, mock.deleteCalls, mock.rangeCalls)
	}
	if len(mock.objects) != 1 || string(mock.objects[bystanderKey]) != "do-not-touch" {
		t.Fatalf("unexpected remaining objects after cleanup: %v", mock.objects)
	}

	raw, err := json.Marshal(results)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(raw), accessKey) || strings.Contains(string(raw), secretKey) {
		t.Fatal("results leaked S3 credentials")
	}
}

func TestS3ReadMetricsIncludeRetryAndIgnoredRange(t *testing.T) {
	fx, err := buildFixture(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(fx.dataPath)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	var prefix atomic.Int64
	const retryBody = "retry"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Authorization"), "SignedHeaders=host;range;") {
			t.Error("Range header not signed")
		}
		switch calls.Add(1) {
		case 1:
			offset, _, ok := strings.Cut(strings.TrimPrefix(r.Header.Get("Range"), "bytes="), "-")
			n, err := strconv.ParseInt(offset, 10, 64)
			if !ok || err != nil || n <= 0 {
				t.Error("expected a nonzero range offset")
			}
			prefix.Store(n)
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, retryBody)
			return
		case 2:
			want := "bytes=" + strconv.FormatInt(prefix.Load(), 10) + "-" + strconv.FormatInt(fx.sizeBytes-1, 10)
			if got := r.Header.Get("Range"); got != want {
				t.Errorf("retry Range %q, want %q", got, want)
			}
			r.Header.Del("Range")
		}
		http.ServeContent(w, r, fx.localKey, time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	store, err := objstore.NewS3Store(objstore.S3Config{Endpoint: srv.URL, Bucket: "bench", PathStyle: true, AccessKey: "key", SecretKey: "secret", RetryDelay: time.Microsecond})
	if err != nil {
		t.Fatal(err)
	}
	res, err := measureBackend(t.Context(), store, fx.manifestSegment(fx.localKey), fx, BackendS3, 0)
	if err != nil {
		t.Fatal(err)
	}
	fresh, warm := res.Fresh, res.Warm
	if !fresh.Correct || fresh.HTTPAttempts != fresh.Requests+1 || fresh.FullResponses != 1 || fresh.ResponseBodyBytes != fresh.Bytes+prefix.Load()+int64(len(retryBody)) {
		t.Fatalf("fresh metrics %+v, prefix %d", fresh, prefix.Load())
	}
	if !warm.Correct || warm.HTTPAttempts != warm.Requests || warm.FullResponses != 0 || warm.ResponseBodyBytes != warm.Bytes {
		t.Fatalf("warm metrics %+v", warm)
	}
}

func TestRunS3RefusesOverwriteExistingObject(t *testing.T) {
	mock := &mockS3{objects: map[string][]byte{}, headExists: true}
	srv := httptest.NewServer(mock)
	defer srv.Close()

	fx, err := buildFixture(t.TempDir())
	if err != nil {
		t.Fatalf("buildFixture: %v", err)
	}
	_, err = runS3(t.Context(), objstore.S3Config{
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Bucket:    "test-bucket",
		AccessKey: "k",
		SecretKey: "s",
		PathStyle: true,
	}, fx)
	if err == nil || !strings.Contains(err.Error(), "refusing to overwrite") {
		t.Fatalf("expected overwrite guard error, got %v", err)
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if mock.putCalls != 0 || mock.deleteCalls != 0 {
		t.Fatalf("expected no put/delete on existing object, got put=%d delete=%d", mock.putCalls, mock.deleteCalls)
	}
}

func TestRunRedactsS3ErrorThatEchoesCredentials(t *testing.T) {
	clearS3BenchEnv(t)
	const accessKey = "echo-access-key"
	const secretKey = "echo-secret-key"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "denied for "+accessKey+" / "+secretKey)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	t.Setenv(EnvS3Bucket, "test-bucket")
	t.Setenv(EnvS3Endpoint, srv.URL)
	t.Setenv(EnvS3Region, "us-east-1")
	t.Setenv(EnvS3Prefix, "prefix")
	t.Setenv(EnvS3PathStyle, "true")
	t.Setenv(EnvS3AccessKey, accessKey)
	t.Setenv(EnvS3SecretKey, secretKey)

	_, err := Run(t.Context())
	if err == nil {
		t.Fatal("expected S3 upload error")
	}
	if strings.Contains(err.Error(), accessKey) || strings.Contains(err.Error(), secretKey) {
		t.Fatalf("error leaked S3 credentials: %v", err)
	}
	if !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("error did not record redaction: %v", err)
	}
}

func TestRunS3CleansUpWhenReadFails(t *testing.T) {
	var mu sync.Mutex
	deletes := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.WriteHeader(http.StatusForbidden)
		case http.MethodDelete:
			mu.Lock()
			deletes++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()
	fx, err := buildFixture(t.TempDir())
	if err != nil {
		t.Fatalf("buildFixture: %v", err)
	}
	_, err = runS3(t.Context(), objstore.S3Config{
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Bucket:    "test-bucket",
		AccessKey: "k",
		SecretKey: "s",
		PathStyle: true,
	}, fx)
	if err == nil {
		t.Fatal("expected read failure")
	}
	mu.Lock()
	got := deletes
	mu.Unlock()
	if got != 1 {
		t.Fatalf("delete calls = %d, want 1", got)
	}
}

func TestS3ConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		env       map[string]string
		wantOn    bool
		wantErr   string
		noContain string
	}{
		{
			name:   "unset disables s3",
			env:    map[string]string{},
			wantOn: false,
		},
		{
			name:    "partial without bucket errors",
			env:     map[string]string{EnvS3Region: "us-east-1"},
			wantErr: EnvS3Bucket,
		},
		{
			name:    "invalid bucket",
			env:     map[string]string{EnvS3Bucket: "bad/bucket", EnvS3Region: "us-east-1", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Bucket,
		},
		{
			name:    "missing region without endpoint",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Region,
		},
		{
			name:    "missing credentials",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1"},
			wantErr: EnvS3AccessKey,
		},
		{
			name:    "missing secret key",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1", EnvS3AccessKey: "a"},
			wantErr: EnvS3SecretKey,
		},
		{
			name:    "invalid endpoint scheme",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Endpoint: "ftp://example.com", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Endpoint,
		},
		{
			name:      "endpoint userinfo rejected without leaking secret",
			env:       map[string]string{EnvS3Bucket: "b", EnvS3Endpoint: "https://user:supersecret@example.com", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr:   "user credentials",
			noContain: "supersecret",
		},
		{
			name:    "invalid prefix traversal",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1", EnvS3Prefix: "a/../b", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Prefix,
		},
		{
			name:    "invalid prefix dot segment",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1", EnvS3Prefix: "a/./b", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Prefix,
		},
		{
			name:    "invalid prefix empty segment",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1", EnvS3Prefix: "a//b", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Prefix,
		},
		{
			name:    "invalid bucket query character",
			env:     map[string]string{EnvS3Bucket: "bad?bucket", EnvS3Region: "us-east-1", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Bucket,
		},
		{
			name:    "invalid bucket colon",
			env:     map[string]string{EnvS3Bucket: "bad:bucket", EnvS3Region: "us-east-1", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Bucket,
		},
		{
			name:    "invalid endpoint empty query",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Endpoint: "http://127.0.0.1:9000?", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3Endpoint,
		},
		{
			name:    "invalid path style bool",
			env:     map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-east-1", EnvS3PathStyle: "nope", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantErr: EnvS3PathStyle,
		},
		{
			name:   "valid aws region",
			env:    map[string]string{EnvS3Bucket: "b", EnvS3Region: "us-west-2", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantOn: true,
		},
		{
			name:   "valid custom endpoint",
			env:    map[string]string{EnvS3Bucket: "b", EnvS3Endpoint: "http://127.0.0.1:9000", EnvS3PathStyle: "true", EnvS3Prefix: "/bench/", EnvS3AccessKey: "a", EnvS3SecretKey: "s"},
			wantOn: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			}
			cfg, on, err := loadS3Config(lookup)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
				}
				if tc.noContain != "" && strings.Contains(err.Error(), tc.noContain) {
					t.Fatalf("error %q leaked sensitive value %q", err.Error(), tc.noContain)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if on != tc.wantOn {
				t.Fatalf("enabled = %v, want %v", on, tc.wantOn)
			}
			if on && cfg.Bucket != tc.env[EnvS3Bucket] {
				t.Fatalf("bucket = %q, want %q", cfg.Bucket, tc.env[EnvS3Bucket])
			}
		})
	}
}

func TestRunCanceledContext(t *testing.T) {
	clearS3BenchEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(canceled) = %v, want context.Canceled", err)
	}
}

func TestRunReportsTempCleanupFailure(t *testing.T) {
	clearS3BenchEnv(t)
	old := removeTempDir
	t.Cleanup(func() { removeTempDir = old })
	var cleaned string
	removeTempDir = func(dir string) error {
		cleaned = dir
		return errors.New("injected cleanup failure")
	}
	t.Cleanup(func() {
		if cleaned != "" {
			_ = os.RemoveAll(cleaned)
		}
	})
	results, err := Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "injected cleanup failure") {
		t.Fatalf("Run cleanup error = %v, want injected failure", err)
	}
	if len(results) != 3 || cleaned == "" {
		t.Fatalf("results=%d cleaned=%q", len(results), cleaned)
	}
}

func TestMeasureReadDetectsMismatch(t *testing.T) {
	dir := t.TempDir()
	fx, err := buildFixture(dir)
	if err != nil {
		t.Fatalf("buildFixture: %v", err)
	}
	local, err := objstore.NewReadOnlyLocalStore(dir)
	if err != nil {
		t.Fatalf("NewReadOnlyLocalStore: %v", err)
	}
	tampered := *fx
	tampered.targetSpans = append([]model.Span(nil), fx.targetSpans...)
	tampered.targetSpans[0].ServiceName = "wrong-service"

	res, err := measureBackend(t.Context(), local, fx.manifestSegment(fx.localKey), &tampered, BackendLocal, 0)
	if err != nil {
		t.Fatalf("measureBackend: %v", err)
	}
	if res.Fresh.Correct || res.Warm.Correct {
		t.Fatalf("expected mismatch to report Correct=false, got fresh=%+v warm=%+v", res.Fresh, res.Warm)
	}
}
