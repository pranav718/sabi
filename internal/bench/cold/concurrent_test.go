package cold

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
)

type countingResponse struct {
	http.ResponseWriter
	sent *atomic.Int64
}

func (w countingResponse) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.sent.Add(int64(n))
	return n, err
}

// Each batch starts with a new reader sharing the same object across eight queries.
func BenchmarkConcurrentS3SpanIndex(b *testing.B) {
	fx, err := buildFixture(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	data, err := os.ReadFile(fx.dataPath)
	if err != nil {
		b.Fatal(err)
	}
	var requests, sent atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		time.Sleep(5 * time.Millisecond)
		http.ServeContent(countingResponse{w, &sent}, r, fx.localKey, time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()
	store, err := objstore.NewS3Store(objstore.S3Config{Endpoint: srv.URL, Bucket: "bench", PathStyle: true, AccessKey: "key", SecretKey: "secret"})
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		reader := storage.NewColdSegmentReader(store, fx.manifestSegment(fx.localKey))
		results := make(chan error, 8)
		for range cap(results) {
			go func() {
				_, err := reader.SpanIndex(b.Context())
				results <- err
			}()
		}
		for range cap(results) {
			if err := <-results; err != nil {
				b.Fatal(err)
			}
		}
		reader.DecRef()
	}
	b.ReportMetric(float64(requests.Load())/float64(b.N), "requests/op")
	b.ReportMetric(float64(sent.Load())/float64(b.N), "body-B/op")
}
