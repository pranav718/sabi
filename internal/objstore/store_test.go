package objstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLocalStoreCRUDAndRange(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}

	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	if err := store.Put(ctx, "segments/seg-001/data.col", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := store.Put(ctx, "segments/seg-002/data.col", bytes.NewReader([]byte("second")), 6); err != nil {
		t.Fatalf("Put second: %v", err)
	}

	st, err := store.Stat(ctx, "segments/seg-001/data.col")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if st.Size != int64(len(payload)) || st.Key != "segments/seg-001/data.col" {
		t.Fatalf("unexpected stat: %+v", st)
	}

	rc, err := store.Get(ctx, "segments/seg-001/data.col")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get mismatch: got=%q err=%v", got, err)
	}

	sub, err := store.GetRange(ctx, "segments/seg-001/data.col", 10, 6)
	if err != nil {
		t.Fatalf("GetRange: %v", err)
	}
	if string(sub) != "abcdef" {
		t.Fatalf("GetRange got %q, want %q", string(sub), "abcdef")
	}

	listed, err := store.List(ctx, "segments/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 2 || listed[0].Key != "segments/seg-001/data.col" || listed[1].Key != "segments/seg-002/data.col" {
		t.Fatalf("unexpected List: %+v", listed)
	}

	if err := store.Delete(ctx, "segments/seg-001/data.col"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := store.Stat(ctx, "segments/seg-001/data.col"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	if _, err := store.GetRange(ctx, "segments/seg-001/data.col", 0, 4); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on GetRange, got %v", err)
	}
	if err := store.Delete(ctx, "segments/missing"); err != nil {
		t.Fatalf("Delete missing should succeed, got %v", err)
	}

	for _, bad := range []string{"", "../escape", "a/../../escape", "bad\\key"} {
		if err := store.Put(ctx, bad, bytes.NewReader([]byte("x")), 1); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("expected ErrInvalidKey for %q, got %v", bad, err)
		}
	}
}

func TestLocalStoreRejectsSymlinks(t *testing.T) {
	ctx := context.Background()
	outside := t.TempDir()
	outsideSegs := filepath.Join(outside, "segments")
	if err := os.MkdirAll(outsideSegs, 0o755); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "secret.col")
	if err := os.WriteFile(outsideFile, []byte("keep-me"), 0o644); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	if err := os.Symlink(outsideSegs, filepath.Join(root, "segments")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(root, "leaf.col")); err != nil {
		t.Fatal(err)
	}

	store, err := NewLocalStore(root)
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}

	for _, key := range []string{"segments/seg-001/data.col", "leaf.col"} {
		if err := store.Put(ctx, key, bytes.NewReader([]byte("overwrite")), 9); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("Put(%q) = %v, want ErrInvalidKey", key, err)
		}
		if _, err := store.Get(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("Get(%q) = %v, want ErrInvalidKey", key, err)
		}
		if _, err := store.GetRange(ctx, key, 0, 4); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("GetRange(%q) = %v, want ErrInvalidKey", key, err)
		}
		if _, err := store.Stat(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("Stat(%q) = %v, want ErrInvalidKey", key, err)
		}
		if err := store.Delete(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("Delete(%q) = %v, want ErrInvalidKey", key, err)
		}
	}

	data, err := os.ReadFile(outsideFile)
	if err != nil || string(data) != "keep-me" {
		t.Fatalf("outside file modified: data=%q err=%v", data, err)
	}

	listed, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 0 {
		t.Fatalf("List returned symlink entries: %+v", listed)
	}
}

type mockS3Server struct {
	mu          sync.Mutex
	objects     map[string][]byte
	lastAuth    string
	lastDate    string
	lastSHA     string
	rangeHeader string
	pageSize    int
}

func newMockS3Server(pageSize int) *mockS3Server {
	return &mockS3Server{
		objects:  make(map[string][]byte),
		pageSize: pageSize,
	}
}

func (m *mockS3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lastAuth = r.Header.Get("Authorization")
	m.lastDate = r.Header.Get("X-Amz-Date")
	m.lastSHA = r.Header.Get("X-Amz-Content-Sha256")
	m.rangeHeader = r.Header.Get("Range")

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) == 0 || parts[0] == "" {
		http.Error(w, "missing bucket", http.StatusBadRequest)
		return
	}
	key := ""
	if len(parts) == 2 {
		key = parts[1]
	}

	if r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2" {
		m.handleList(w, r)
		return
	}

	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.objects[key] = body
		w.WriteHeader(http.StatusOK)
	case http.MethodHead:
		data, ok := m.objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Last-Modified", time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC).Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		data, ok := m.objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			spec := strings.TrimPrefix(rng, "bytes=")
			bounds := strings.SplitN(spec, "-", 2)
			start, _ := strconv.Atoi(bounds[0])
			end, _ := strconv.Atoi(bounds[1])
			if start >= len(data) {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end >= len(data) {
				end = len(data) - 1
			}
			slice := data[start : end+1]
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case http.MethodDelete:
		delete(m.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unsupported", http.StatusMethodNotAllowed)
	}
}

func (m *mockS3Server) handleList(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	token := r.URL.Query().Get("continuation-token")

	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	startIdx := 0
	if token != "" {
		startIdx, _ = strconv.Atoi(token)
	}
	endIdx := len(keys)
	truncated := false
	nextToken := ""
	if m.pageSize > 0 && startIdx+m.pageSize < len(keys) {
		endIdx = startIdx + m.pageSize
		truncated = true
		nextToken = strconv.Itoa(endIdx)
	}

	type xmlContent struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	}
	type xmlResp struct {
		XMLName               xml.Name     `xml:"ListBucketResult"`
		IsTruncated           bool         `xml:"IsTruncated"`
		NextContinuationToken string       `xml:"NextContinuationToken,omitempty"`
		Contents              []xmlContent `xml:"Contents"`
	}
	resp := xmlResp{
		IsTruncated:           truncated,
		NextContinuationToken: nextToken,
	}
	for _, k := range keys[startIdx:endIdx] {
		resp.Contents = append(resp.Contents, xmlContent{
			Key:          k,
			Size:         int64(len(m.objects[k])),
			LastModified: "2026-12-18T12:00:00Z",
		})
	}
	out, err := xml.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write(out)
}

func TestS3StoreSigV4RangeAndPagination(t *testing.T) {
	mock := newMockS3Server(2)
	srv := httptest.NewServer(mock)
	defer srv.Close()

	fixedNow := func() time.Time {
		return time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	}

	store, err := NewS3Store(S3Config{
		Endpoint:   srv.URL,
		Region:     "us-east-1",
		Bucket:     "sabi-cold",
		Prefix:     "prod",
		AccessKey:  "AKIAEXAMPLE",
		SecretKey:  "SECRETEXAMPLE",
		PathStyle:  true,
		HTTPClient: srv.Client(),
		Now:        fixedNow,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}

	ctx := context.Background()
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("segments/seg-%03d/data.col", i)
		body := []byte(fmt.Sprintf("segment-payload-%03d-abcdefghij", i))
		if err := store.Put(ctx, key, bytes.NewReader(body), int64(len(body))); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	if !strings.HasPrefix(mock.lastAuth, "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261218/us-east-1/s3/aws4_request,") {
		t.Fatalf("unexpected Authorization header: %q", mock.lastAuth)
	}
	if mock.lastDate != "20261218T120000Z" {
		t.Fatalf("unexpected X-Amz-Date: %q", mock.lastDate)
	}

	gotRange, err := store.GetRange(ctx, "segments/seg-003/data.col", 16, 7)
	if err != nil {
		t.Fatalf("GetRange: %v", err)
	}
	if string(gotRange) != "003-abc" {
		t.Fatalf("GetRange got %q, want %q", string(gotRange), "003-abc")
	}
	if mock.rangeHeader != "bytes=16-22" {
		t.Fatalf("expected Range header bytes=16-22, got %q", mock.rangeHeader)
	}

	st, err := store.Stat(ctx, "segments/seg-003/data.col")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if st.Size != int64(len("segment-payload-003-abcdefghij")) {
		t.Fatalf("unexpected stat size: %d", st.Size)
	}

	listed, err := store.List(ctx, "segments/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 5 {
		t.Fatalf("List returned %d items, want 5", len(listed))
	}
	if listed[0].Key != "segments/seg-001/data.col" || listed[4].Key != "segments/seg-005/data.col" {
		t.Fatalf("unexpected List keys: %+v", listed)
	}

	if err := store.Delete(ctx, "segments/seg-003/data.col"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := store.Stat(ctx, "segments/seg-003/data.col"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type unseekableReader struct {
	r io.Reader
}

func (u unseekableReader) Read(p []byte) (int, error) {
	return u.r.Read(p)
}

func TestS3StoreRetriesAndSigning(t *testing.T) {
	var attempts atomic.Int32
	var dates []string
	var auths []string
	var mu sync.Mutex

	tick := atomic.Int64{}
	store, err := NewS3Store(S3Config{
		Endpoint:   "https://s3.example.test",
		Region:     "us-west-2",
		Bucket:     "my-bucket",
		Prefix:     "v1",
		AccessKey:  "AKIA",
		SecretKey:  "SECRET",
		PathStyle:  false,
		MaxRetries: 3,
		RetryDelay: time.Millisecond,
		Now: func() time.Time {
			n := tick.Add(1)
			return time.Date(2026, 12, 22, 10, 0, int(n), 0, time.UTC)
		},
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				dates = append(dates, r.Header.Get("X-Amz-Date"))
				auths = append(auths, r.Header.Get("Authorization"))
				mu.Unlock()
				if r.URL.Host != "my-bucket.s3.example.test" {
					return nil, fmt.Errorf("unexpected virtual host: %s", r.URL.Host)
				}
				switch attempts.Add(1) {
				case 1:
					return nil, &net.OpError{Op: "read", Err: io.EOF}
				case 2:
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`<Error><Code>SlowDown</Code><Message>slow down</Message></Error>`)),
					}, nil
				default:
					body, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					if string(body) != "payload" {
						return nil, fmt.Errorf("unexpected retried body %q", string(body))
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				}
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	rs := bytes.NewReader([]byte("prefix-payload"))
	if _, err := rs.Seek(int64(len("prefix-")), io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "seg/a.bin", rs, int64(len("payload"))); err != nil {
		t.Fatalf("Put retry from offset failed: %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("got %d attempts, want 3", attempts.Load())
	}
	if len(dates) != 3 || dates[0] == dates[1] || dates[1] == dates[2] || auths[0] == auths[2] {
		t.Fatalf("expected fresh signing per attempt, got dates=%v auths=%v", dates, auths)
	}

	err = store.Put(t.Context(), "seg/bad-size.bin", bytes.NewReader([]byte("abc")), 5)
	if err == nil || !strings.Contains(err.Error(), "expected 5") {
		t.Fatalf("expected size mismatch error, got %v", err)
	}

	// *os.File implements io.Closer + io.ReadSeeker and must survive retries without closing early.
	f, err := os.CreateTemp(t.TempDir(), "s3-retry-*.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("payload"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	attempts.Store(0)
	if err := store.Put(t.Context(), "seg/file.bin", f, int64(len("payload"))); err != nil {
		t.Fatalf("Put retry with *os.File failed: %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("file Put attempts=%d, want 3", attempts.Load())
	}

	// Retry 400 RequestTimeout XML error, but do not retry permanent non-network errors.
	var xmlAttempts atomic.Int32
	xmlStore, err := NewS3Store(S3Config{
		Endpoint:   "https://s3.example.test",
		Region:     "us-east-1",
		Bucket:     "b",
		PathStyle:  true,
		MaxRetries: 2,
		RetryDelay: time.Millisecond,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/b/perm" {
					xmlAttempts.Add(1)
					return nil, errors.New("x509: certificate signed by unknown authority")
				}
				if xmlAttempts.Add(1) == 1 {
					return &http.Response{
						StatusCode: http.StatusBadRequest,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`<Error><Code>RequestTimeout</Code><Message>retry me</Message></Error>`)),
					}, nil
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := xmlStore.Get(t.Context(), "timeout-xml")
	if err != nil {
		t.Fatalf("400 RequestTimeout retry failed: %v", err)
	}
	rc.Close()
	if xmlAttempts.Load() != 2 {
		t.Fatalf("expected 2 attempts for 400 RequestTimeout, got %d", xmlAttempts.Load())
	}
	xmlAttempts.Store(0)
	if _, err := xmlStore.Stat(t.Context(), "perm"); err == nil || xmlAttempts.Load() != 1 {
		t.Fatalf("expected 1 attempt without retry on permanent error, got attempts=%d err=%v", xmlAttempts.Load(), err)
	}
}

func TestS3StoreRangeListAndErrorHandling(t *testing.T) {
	store, err := NewS3Store(S3Config{
		Endpoint:   "https://s3.example.test",
		Region:     "us-east-1",
		Bucket:     "b",
		AccessKey:  "AKIA",
		SecretKey:  "SECRET",
		PathStyle:  true,
		MaxRetries: -1,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/b/oversize":
					return &http.Response{
						StatusCode: http.StatusPartialContent,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("0123456789")),
					}, nil
				case "/b/full200":
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("0123456789abcdef")),
					}, nil
				case "/b/r416":
					return &http.Response{
						StatusCode: http.StatusRequestedRangeNotSatisfiable,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				case "/b/nosuchkey":
					return &http.Response{
						StatusCode: http.StatusBadRequest,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`<Error><Code>NoSuchKey</Code><Message>missing</Message><RequestId>req-1</RequestId></Error>`)),
					}, nil
				case "/b/unseekable":
					if r.Header.Get("X-Amz-Content-Sha256") != unsignedSHA256 {
						return nil, fmt.Errorf("expected UNSIGNED-PAYLOAD, got %q", r.Header.Get("X-Amz-Content-Sha256"))
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				case "/b":
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>`)),
					}, nil
				default:
					return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
				}
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	if _, err := store.GetRange(ctx, "oversize", math.MaxInt64, 2); err == nil {
		t.Fatal("expected overflow error")
	}
	if _, err := store.GetRange(ctx, "oversize", 0, 4); err == nil || !strings.Contains(err.Error(), "exceeded") {
		t.Fatalf("expected oversized 206 error, got %v", err)
	}
	got200, err := store.GetRange(ctx, "full200", 4, 5)
	if err != nil || string(got200) != "45678" {
		t.Fatalf("200 fallback: got %q, %v", got200, err)
	}
	got416, err := store.GetRange(ctx, "r416", 100, 4)
	if err != nil || len(got416) != 0 {
		t.Fatalf("416: got %q, %v", got416, err)
	}
	if _, err := store.Stat(ctx, "nosuchkey"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for XML NoSuchKey, got %v", err)
	}
	if err := store.Put(ctx, "unseekable", unseekableReader{strings.NewReader("stream")}, 6); err != nil {
		t.Fatalf("unseekable Put: %v", err)
	}
	if _, err := store.List(ctx, "../bad"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for traversal prefix, got %v", err)
	}
	if _, err := store.List(ctx, "segments/"); err == nil || !strings.Contains(err.Error(), "missing continuation token") {
		t.Fatalf("expected truncated list error, got %v", err)
	}

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.GetRange(cancelCtx, "full200", 0, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func BenchmarkS3StoreConcurrentGetRange(b *testing.B) {
	payload := bytes.Repeat([]byte("sabi-s3-block-"), 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Millisecond)
		w.Header().Set("Content-Length", "4096")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[:4096])
	}))
	defer srv.Close()

	store, err := NewS3Store(S3Config{
		Endpoint:   srv.URL,
		Region:     "us-east-1",
		Bucket:     "bench",
		AccessKey:  "AKIA",
		SecretKey:  "SECRET",
		PathStyle:  true,
		MaxRetries: -1,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	b.ReportAllocs()
	b.SetParallelism(8)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			got, err := store.GetRange(ctx, "segments/000001/data.col", 0, 4096)
			if err != nil || len(got) != 4096 {
				b.Fatal(len(got), err)
			}
		}
	})
}

func TestS3StoreListResponseTooLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		chunk := bytes.Repeat([]byte("a"), 64<<10)
		for written := 0; written <= (16<<20)+len(chunk); written += len(chunk) {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	store, err := NewS3Store(S3Config{
		Endpoint:   srv.URL,
		Region:     "us-east-1",
		Bucket:     "test",
		AccessKey:  "AKIA",
		SecretKey:  "SECRET",
		PathStyle:  true,
		MaxRetries: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.List(t.Context(), "segments/"); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected size-limit error on oversized List response, got %v", err)
	}
}

func TestObjStoreAuditRegressions(t *testing.T) {
	ctx := t.Context()

	// 1. LocalStore: GetRange clamps allocation to file size, validates key on length=0, Get rejects dirs, List normalizes prefix.
	local, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := local.Put(ctx, "dir/file.bin", bytes.NewReader([]byte("hello")), 5); err != nil {
		t.Fatal(err)
	}
	got, err := local.GetRange(ctx, "dir/file.bin", 0, 1<<40)
	if err != nil || string(got) != "hello" {
		t.Fatalf("LocalStore.GetRange huge length: got=%q err=%v", got, err)
	}
	if _, err := local.GetRange(ctx, "../escape", 0, 0); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("LocalStore.GetRange length=0 invalid key: got %v, want ErrInvalidKey", err)
	}
	if _, err := local.Get(ctx, "dir"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("LocalStore.Get on directory: got %v, want ErrNotFound", err)
	}
	listed, err := local.List(ctx, "/dir/")
	if err != nil || len(listed) != 1 || listed[0].Key != "dir/file.bin" {
		t.Fatalf("LocalStore.List normalized prefix: got %+v err=%v", listed, err)
	}
	if _, err := local.List(ctx, "../dir"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("LocalStore.List traversal prefix: got %v, want ErrInvalidKey", err)
	}

	// 2. S3Store: 0-byte Put sends Content-Length: 0 (no chunked transfer), List query encodes spaces as %20, repeated token errors.
	var sawPutLen int64 = -1
	var sawPutTE []string
	var sawListRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			sawPutLen = r.ContentLength
			sawPutTE = r.TransferEncoding
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			sawListRawQuery = r.URL.RawQuery
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>same-tok</NextContinuationToken></ListBucketResult>`))
		}
	}))
	defer srv.Close()

	s3s, err := NewS3Store(S3Config{
		Endpoint:   srv.URL + "?ignored=1#frag",
		Region:     "us-east-1",
		Bucket:     "test",
		AccessKey:  "AKIA",
		SecretKey:  "SECRET",
		PathStyle:  true,
		MaxRetries: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s3s.Put(ctx, "empty.bin", bytes.NewReader(nil), 0); err != nil {
		t.Fatalf("S3Store 0-byte Put: %v", err)
	}
	if sawPutLen != 0 || len(sawPutTE) != 0 {
		t.Fatalf("S3Store 0-byte Put sent ContentLength=%d TransferEncoding=%v, want 0 and none", sawPutLen, sawPutTE)
	}
	if _, err := s3s.GetRange(ctx, "../escape", 0, 0); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("S3Store.GetRange length=0 invalid key: got %v, want ErrInvalidKey", err)
	}
	if _, err := s3s.List(ctx, "my prefix"); err == nil || !strings.Contains(err.Error(), "repeated continuation token") {
		t.Fatalf("expected repeated continuation token error, got %v", err)
	}
	if !strings.Contains(sawListRawQuery, "prefix=my%20prefix") || strings.Contains(sawListRawQuery, "ignored=1") {
		t.Fatalf("unexpected List RawQuery: %q", sawListRawQuery)
	}
}

func TestLocalListSkipsUnrelatedSubtrees(t *testing.T) {
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const key = "stores/a/catalog/versions/v-1"
	if err := store.Put(t.Context(), key, strings.NewReader("x"), 1); err != nil {
		t.Fatal(err)
	}
	segments := filepath.Join(store.Root(), "stores/a/segments")
	if err := os.Mkdir(segments, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(segments, 0o700)
	for _, prefix := range []string{"stores/a/catalog/versions/", "stores/a/cat", "stores/a/catalog/versions/v"} {
		got, err := store.List(t.Context(), prefix)
		if err != nil || len(got) != 1 || got[0].Key != key {
			t.Errorf("List(%q) = %v, %v", prefix, got, err)
		}
	}
}

func TestResolveLocalRootWithMissingSuffix(t *testing.T) {
	root := t.TempDir()
	link := filepath.Join(t.TempDir(), "store")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "missing/child"} {
		got, err := ResolveLocalRoot(filepath.Join(link, suffix))
		if want := filepath.Join(resolved, suffix); err != nil || got != want {
			t.Errorf("ResolveLocalRoot(%q) = %q, %v, want %q", suffix, got, err, want)
		}
	}
}

func TestS3IgnoredRangeBoundsDiscard(t *testing.T) {
	payload := strings.Repeat("x", maxRangeFallbackPrefix+10000)
	store, err := NewS3Store(S3Config{Bucket: "b", HTTPClient: &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, ContentLength: -1, Body: io.NopCloser(strings.NewReader(payload))}, nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetRange(t.Context(), "obj", maxRangeFallbackPrefix+1, 1); err == nil || !strings.Contains(err.Error(), "ignored Range") {
		t.Fatalf("unbounded fallback: %v", err)
	}
	if got := store.RangeStats(); got != (RangeStats{Attempts: 1, FullResponses: 1}) {
		t.Fatalf("oversized prefix should fail without a body read or retry: %+v", got)
	}
	if got, err := store.GetRange(t.Context(), "obj", maxRangeFallbackPrefix, 1); err != nil || string(got) != "x" {
		t.Fatalf("prefix at limit: %q, %v", got, err)
	}
	if got := store.RangeStats(); got != (RangeStats{Attempts: 2, FullResponses: 2, BodyBytes: maxRangeFallbackPrefix + 1}) {
		t.Fatalf("unexpected fallback reads: %+v", got)
	}
}
