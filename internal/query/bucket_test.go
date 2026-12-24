package query

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func TestBucketStageOrder(t *testing.T) {
	for _, raw := range []string{
		"| bucket(0s) count()", "| bucket(1m)", "| bucket(1m) | count()",
		"| count() | bucket(1m) count()", "| limit 1 | bucket(1m) count()",
	} {
		if _, err := Parse(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

func TestBucketBySpanStart(t *testing.T) {
	eng, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	const minute = int64(time.Minute)
	tid := model.TraceID{1}
	var spans []model.Span
	for i, start := range []int64{minute - 1, minute, 3*minute - 1, 4 * minute} {
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: model.SpanID{byte(i + 1)}, ServiceName: "db",
			Status: model.StatusError, StartTime: start, EndTime: start + minute,
		})
	}
	spans[1].Attributes = []model.Attribute{model.IntAttr("size", 0)}
	if err := eng.WriteSpans(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(eng)
	opts := ExecOptions{MinTime: minute, MaxTime: 4 * minute}
	res, err := exec.Execute("status=error | bucket(1m) count() by service", opts)
	one := Point{Count: 1, Value: 1, Valid: true}
	if err != nil || res.Matched != 2 || len(res.Series) != 1 || !slices.Equal(res.Series[0].Points, []Point{one, one, {}}) {
		t.Fatal(res, err)
	}
	res, err = exec.Execute("trace_id="+tid.String()+" | bucket(1m) avg(attr.size)", opts)
	if err != nil || len(res.Series) != 1 || !slices.Equal(res.Series[0].Points, []Point{{Count: 1, Valid: true}, {Count: 1}, {}}) {
		t.Fatal(res, err)
	}
	res, err = exec.Execute("status=error | count()", opts)
	if err != nil || res.Matched != 4 {
		t.Fatalf("ordinary search must include overlaps: %v %v", res, err)
	}

	q := "| bucket(1m) count() by span_id | limit 1"
	for _, tc := range []struct {
		opts ExecOptions
		want error
	}{
		{ExecOptions{}, ErrBucketWindow},
		{ExecOptions{MaxTime: math.MaxInt64}, ErrBucketLimit},
		{ExecOptions{MaxTime: 4 * minute, MaxGroups: 1}, ErrGroupLimitExceeded},
	} {
		if _, err := exec.Execute(q, tc.opts); !errors.Is(err, tc.want) {
			t.Fatalf("%+v: got %v, want %v", tc.opts, err, tc.want)
		}
	}
}
