package changes

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
)

func request(id int, start int64, route, version string, calls int) []model.Span {
	root := model.Span{
		TraceID: model.TraceID{byte(id >> 8), byte(id)}, SpanID: model.SpanID{1},
		ServiceName: "shop", Name: route, StartTime: start, EndTime: start + int64(20*time.Millisecond),
	}
	if version != "" {
		root.Attributes = []model.Attribute{model.StringAttr("service.version", version)}
	}
	spans := []model.Span{root}
	for i := range calls {
		spans = append(spans, model.Span{
			TraceID: root.TraceID, SpanID: model.SpanID{byte(i + 2)}, ParentSpanID: root.SpanID,
			ServiceName: "db", Name: "select", StartTime: start + 1, EndTime: start + 2,
		})
	}
	return spans
}

func TestReplay(t *testing.T) {
	now := time.Date(2026, 1, 2, 13, 1, 30, 0, time.UTC)
	w, err := CompletedWindows(now, 15*time.Minute)
	if err != nil || w.EndNS != now.Add(-90*time.Second).UnixNano() {
		t.Fatalf("windows: %+v %v", w, err)
	}
	var traces [][]model.Span
	for i := range 10 {
		before := request(i+1, w.StartNS, "checkout", "v1", 1)
		after := request(i+11, w.SplitNS, "checkout", "v2", 12)
		after[0].EndTime += int64(80 * time.Millisecond)
		if i < 3 {
			for j := 1; j < len(after); j++ {
				after[j].Status = model.StatusError
				after[j].StatusMsg = fmt.Sprintf("order %d timed out", 100+i)
			}
		}
		traces = append(traces, before, after)
	}
	traces = append(traces, traces[0], request(30, w.EndNS, "checkout", "v3", 1), traces[1][1:])
	got, err := w.Detect(traces)
	if err != nil || got.Included != 20 || got.Excluded != 3 || len(got.Changes) != 3 {
		t.Fatalf("replay: %+v %v", got, err)
	}
	for _, c := range got.Changes {
		if c.FromVersion != "v1" || c.ToVersion != "v2" || c.Example.IsZero() || c.PreviousRequests != 10 || c.RecentRequests != 10 {
			t.Fatal(c)
		}
	}
	slow, calls, failed := got.Changes[0], got.Changes[1], got.Changes[2]
	if slow.Kind != "slower" || slow.Before != 20_000_000 || slow.After != 100_000_000 ||
		calls.Kind != "more_calls" || calls.Path[1].Name != "select" || calls.Before != 1 || calls.After != 12 ||
		failed.Kind != "new_error" || failed.After != 3 || failed.Example[1] < 11 || failed.Example[1] > 13 {
		t.Fatal(got.Changes)
	}
	slices.Reverse(traces)
	if again, err := w.Detect(traces); err != nil || !reflect.DeepEqual(again, got) {
		t.Fatalf("reordered replay: %+v %v", again, err)
	}
}

func TestQuietRoutesAndNewPath(t *testing.T) {
	w, _ := CompletedWindows(time.Unix(3600, 0), time.Minute)
	var traces [][]model.Span
	for i := range 10 {
		before := request(i+1, w.StartNS, "quiet", "v1", 1)
		after := request(i+11, w.SplitNS, "quiet", "v1", 1)
		if i >= 5 {
			before[0].EndTime += int64(80 * time.Millisecond)
		}
		after[0].EndTime += int64(40 * time.Millisecond)
		traces = append(traces, before, after)
		if i < 9 {
			traces = append(traces, request(i+21, w.StartNS, "sparse", "", 1), request(i+31, w.SplitNS, "sparse", "", 12))
		}
	}
	traces[1][0].EndTime += int64(time.Second)
	traces[1][1].Status = model.StatusError
	got, err := w.Detect(traces)
	if err != nil || len(got.Changes) != 0 {
		t.Fatalf("quiet and sparse routes: %+v %v", got, err)
	}
	for i := range 10 {
		after := request(i+51, w.SplitNS, "cart", "v2", 2)
		after[2].ParentSpanID = after[1].SpanID
		if i == 0 {
			after[0].Attributes = nil
		}
		traces = append(traces, request(i+41, w.StartNS, "cart", "v1", 1), after)
	}
	got, err = w.Detect(traces)
	if err != nil || len(got.Changes) != 1 {
		t.Fatalf("new path: %+v %v", got, err)
	}
	c := got.Changes[0]
	if c.Kind != "new_call" || len(c.Path) != 3 || c.Before != 0 || c.After != 1 || c.FromVersion != "" || c.ToVersion != "" {
		t.Fatal(c)
	}
}

func TestPathBudget(t *testing.T) {
	w, _ := CompletedWindows(time.Unix(3600, 0), time.Minute)
	var traces [][]model.Span
	for i := range maxPaths + 1 {
		traces = append(traces, request(i+1, w.StartNS, fmt.Sprintf("route-%d", i), "", 0))
	}
	if _, err := w.Detect(traces); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
}

func TestZeroDurationRootCrossingWindow(t *testing.T) {
	w, _ := CompletedWindows(time.Unix(3600, 0), time.Minute)
	spans := request(1, w.SplitNS-1, "checkout", "", 1)
	spans[0].EndTime = spans[0].StartTime
	report, err := w.Detect([][]model.Span{spans})
	if err != nil || report.Included != 0 || report.Excluded != 1 {
		t.Fatal(report, err)
	}
}
