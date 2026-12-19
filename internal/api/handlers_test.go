package api

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/topology"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/pranav718/sabi/internal/wire"
)

func fixture(t *testing.T) *Server {
	t.Helper()
	e, err := storage.Open(t.TempDir(), storage.Options{SyncMode: wal.SyncOff, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	s := New(e, 4)
	t.Cleanup(func() {
		s.Close()
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	parent := model.Span{TraceID: model.TraceID{1}, SpanID: model.SpanID{1}, ServiceName: "web", Name: "GET", StartTime: 100, EndTime: 150}
	if err := s.WriteSpans(t.Context(), []model.Span{parent}); err != nil {
		t.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	child := model.Span{TraceID: parent.TraceID, SpanID: model.SpanID{2}, ParentSpanID: parent.SpanID, ServiceName: "db", Name: "SELECT", Status: model.StatusError, StartTime: 105, EndTime: 120, Attributes: []model.Attribute{model.FloatAttr("v", math.Inf(1)), model.IntAttr("size", 42)}}
	target := parent
	target.TraceID = model.TraceID{2}
	target.StartTime, target.EndTime = 200, 300
	if err := s.WriteSpans(t.Context(), []model.Span{child, target}); err != nil {
		t.Fatal(err)
	}
	return s
}

func get(t *testing.T, s *Server, path string, code int, dst any) {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != code || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("GET %s: %d %s", path, w.Code, w.Body.String())
	}
	if dst == nil {
		dst = new(any)
	}
	if err := json.Unmarshal(w.Body.Bytes(), dst); err != nil {
		t.Fatal(err)
	}
}

func TestSearchHandler(t *testing.T) {
	s := fixture(t)
	var rows struct {
		Matched int
		Spans   []wire.SpanData
	}
	get(t, s, "/api/search?q=service%3Dweb&limit=1", 200, &rows)
	if rows.Matched != 2 || len(rows.Spans) != 1 {
		t.Fatal(rows)
	}
	get(t, s, "/api/search?start=110&end=115&q=status%3Derror", 200, &rows)
	if rows.Matched != 1 || len(rows.Spans) != 1 || rows.Spans[0].Attributes["v"] != "+Inf" || rows.Spans[0].Attributes["size"] != float64(42) {
		t.Fatal(rows)
	}
	var agg struct {
		Matched int
		Groups  []struct {
			Group string
			Count int
			Value float64
		}
	}
	get(t, s, "/api/search?q="+url.QueryEscape("| count() by service | limit 1"), 200, &agg)
	if agg.Matched != 3 || len(agg.Groups) != 1 || agg.Groups[0].Group != "web" || agg.Groups[0].Value != 2 {
		t.Fatal(agg)
	}
	for _, p := range []string{"q=service%3D", "limit=0", "limit=10001", "start=2&end=1", "end=-1", "start=now"} {
		get(t, s, "/api/search?"+p, 400, nil)
	}
}

func TestTraceHandlerNotFound(t *testing.T) {
	s := fixture(t)
	get(t, s, "/api/traces/"+model.TraceID{9}.String(), 404, nil)
	get(t, s, "/api/traces/bad", 400, nil)
	get(t, s, "/api/traces/"+model.TraceID{}.String(), 400, nil)
	get(t, s, "/api/diff?base=bad", 400, nil)
	get(t, s, "/api/diff?base="+model.TraceID{1}.String()+"&target="+model.TraceID{9}.String(), 404, nil)
}

func TestTraceAndDiff(t *testing.T) {
	s := fixture(t)
	a, b := model.TraceID{1}.String(), model.TraceID{2}.String()
	var tree struct {
		Roots []struct {
			wire.SpanData
			Children []wire.SpanData
		}
	}
	get(t, s, "/api/traces/"+a, 200, &tree)
	if len(tree.Roots) != 1 || tree.Roots[0].TraceID != a || len(tree.Roots[0].Children) != 1 || tree.Roots[0].Children[0].ParentSpanID != tree.Roots[0].SpanID {
		t.Fatal(tree)
	}
	var diff struct {
		Delta   int64 `json:"duration_delta_ns"`
		Removed int   `json:"removed_count"`
	}
	get(t, s, "/api/diff?base="+a+"&target="+b, 200, &diff)
	if diff.Delta != 50 || diff.Removed != 1 {
		t.Fatal(diff)
	}
}

func TestServiceGraph(t *testing.T) {
	s := fixture(t)
	var list struct{ Services []string }
	get(t, s, "/api/services", 200, &list)
	if !slices.Equal(list.Services, []string{"db", "web"}) {
		t.Fatal(list)
	}
	get(t, s, "/api/services?start=200", 200, &list)
	if !slices.Equal(list.Services, []string{"web"}) {
		t.Fatal(list)
	}
	var g topology.Graph
	get(t, s, "/api/topology", 200, &g)
	if len(g.Edges) != 1 || g.Edges[0].Source != "web" || g.Edges[0].Target != "db" || g.Edges[0].Errors != 1 {
		t.Fatal(g)
	}
	get(t, s, "/api/topology?start=301", 200, &g)
	if g.Edges == nil || g.Nodes == nil || len(g.Nodes)+len(g.Edges) > 0 {
		t.Fatal(g)
	}
}

func TestTailOnlyPublishesAcceptedWrites(t *testing.T) {
	s := fixture(t)
	srv := httptest.NewServer(s)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/tail?q=service%3Dweb", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := s.WriteSpans(stopped, []model.Span{{Name: "rejected", ServiceName: "web"}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := s.WriteSpans(ctx, []model.Span{{Name: "other", ServiceName: "db"}, {Name: "accepted", ServiceName: "web"}}); err != nil {
		t.Fatal(err)
	}
	var event wire.SpanData
	if err := wsjson.Read(ctx, c, &event); err != nil || event.Name != "accepted" {
		t.Fatalf("%+v %v", event, err)
	}
	if _, err := s.engine.QuerySpansContext(stopped, 0, 0, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.engine.FindTraceContext(stopped, model.TraceID{1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
