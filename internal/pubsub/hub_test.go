package pubsub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/wire"
	"go.uber.org/goleak"
)

func TestPubSubSlowSubscriber(t *testing.T) {
	h := New(2)
	slow := h.subscribe(nil, func() {})
	fast := h.subscribe(nil, func() {})
	defer h.unsubscribe(slow)
	defer h.unsubscribe(fast)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 10000 {
			h.Publish([]model.Span{{StartTime: int64(i)}})
			if got, ok := h.pop(fast); !ok || got.StartTime != int64(i) {
				t.Errorf("fast subscriber at %d got %d, ok %v", i, got.StartTime, ok)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("slow subscriber blocked publishing")
	}
	if got, ok := h.pop(slow); !ok || got.StartTime != 9998 {
		t.Fatalf("slow subscriber got %v, ok %v", got, ok)
	}
}

func TestPubSubDropOldest(t *testing.T) {
	h := New(3)
	s := h.subscribe(nil, func() {})
	defer h.unsubscribe(s)
	attrs := []model.Attribute{model.IntAttr("size", 42)}
	h.Publish([]model.Span{{Name: "a"}, {Name: "b"}, {Name: "c"}, {Name: "d"}, {Name: "e", Attributes: attrs}})
	attrs[0].IntVal = 0
	for _, want := range []string{"c", "d", "e"} {
		got, ok := h.pop(s)
		if !ok || got.Name != want {
			t.Fatalf("got %q want %q", got.Name, want)
		}
		if want == "e" && got.Attributes[0].IntVal != 42 {
			t.Fatal("reused input changed queued attributes")
		}
	}
	if _, ok := h.pop(s); ok {
		t.Fatal("unexpected extra event")
	}
}

func dial(t *testing.T, server *httptest.Server, q string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws/tail?q="+url.QueryEscape(q), nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestWSTailFilter(t *testing.T) {
	h := New(4)
	server := httptest.NewServer(h)
	defer server.Close()
	defer h.Close()
	c := dial(t, server, "service=checkout duration>=10ms")
	defer c.CloseNow()
	want := model.Span{ServiceName: "checkout", Name: "paid", StartTime: 1, EndTime: 20000001}
	h.Publish([]model.Span{{ServiceName: "other", EndTime: 20000000}, {ServiceName: "checkout", EndTime: 1}, want})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var got wire.SpanData
	if err := wsjson.Read(ctx, c, &got); err != nil {
		t.Fatal(err)
	}
	expected := wire.Span(want)
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("got %v, expected %v", got, expected)
	}
}

func TestWSNoGoroutineLeak(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	h := New(4)
	done := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
		done <- struct{}{}
	}))
	defer server.Close()
	defer h.Close()
	for i := range 10 {
		c := dial(t, server, "")
		if i == 9 {
			h.Close()
		} else {
			c.CloseNow()
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("idle socket stayed registered")
		}
		c.CloseNow()
	}
	h.Publish([]model.Span{{Name: "closed"}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ws/tail", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("subscription after shutdown: %d", w.Code)
	}
}

func TestWSRejectsInvalidRequests(t *testing.T) {
	h := New(2)
	server := httptest.NewServer(h)
	defer server.Close()
	defer h.Close()
	for _, tc := range []struct {
		filter, origin string
		code           int
	}{
		{"service=", "", 400}, {"| count()", "", 400}, {"| limit 1", "", 400}, {"", "https://other.example", 403},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		headers := http.Header{}
		if tc.origin != "" {
			headers.Set("Origin", tc.origin)
		}
		c, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws/tail?q="+url.QueryEscape(tc.filter), &websocket.DialOptions{HTTPHeader: headers})
		cancel()
		if err == nil {
			c.CloseNow()
			t.Fatal("unexpected upgrade")
		}
		if resp == nil || resp.StatusCode != tc.code {
			t.Fatalf("got %v, want %d", err, tc.code)
		}
	}
}
