package objstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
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
