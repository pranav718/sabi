package replay

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestPartialSuccess(t *testing.T) {
	b, err := proto.Marshal(&collector.ExportTraceServiceResponse{PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 3}})
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{200, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/x-protobuf")
				w.WriteHeader(status)
				w.Write(b)
			}))
			defer s.Close()
			var r Ingest
			if err := r.send(t.Context(), httpExporter(s.Client(), s.URL), Workload{Rows: 4}.Batch(0), 4); err == nil {
				t.Fatal("accepted failed batch")
			}
			if status == 200 && (r.Accepted != 1 || r.Rejected != 3) || status == 429 && r.Accepted != 0 {
				t.Fatalf("wrong counts: %+v", r)
			}
		})
	}
}

func TestInvalidRejectionCount(t *testing.T) {
	var r Ingest
	err := r.send(t.Context(), func(context.Context, *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
		return &collector.ExportTraceServiceResponse{PartialSuccess: &collector.ExportTracePartialSuccess{RejectedSpans: 5}}, nil
	}, Workload{Rows: 4}.Batch(0), 4)
	if err == nil || r.Accepted != 0 {
		t.Fatalf("invalid rejection: %+v, %v", r, err)
	}
}

func TestListeners(t *testing.T) {
	for _, protocol := range []string{"http", "grpc"} {
		for _, mode := range []string{"always", "batch", "off"} {
			t.Run(protocol+"/"+mode, func(t *testing.T) {
				r := Run(t.Context(), Workload{Rows: 1004, StartNS: 1700000000000000000}, protocol, mode)
				if !r.Valid || r.Accepted != 1004 || r.Verified != 1004 || r.Rejected != 0 ||
					r.Compression <= 0 || r.DiskBytes < r.SegmentBytes || r.SpansPerSecond <= 0 || len(r.Queries) != 9 {
					t.Fatalf("%+v", r)
				}
			})
		}
	}
}
