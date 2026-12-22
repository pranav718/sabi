package pubsub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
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

func TestPubSubStats(t *testing.T) {
	h := New(2)
	if got := h.Stats(); got != (Stats{}) {
		t.Fatalf("initial stats %+v", got)
	}
	s1 := h.subscribe(nil, func() {})
	if got := h.Stats(); got.Subscribers != 1 || got.Dropped != 0 {
		t.Fatalf("after 1 subscribe: %+v", got)
	}
	s2 := h.subscribe(nil, func() {})
	if got := h.Stats(); got.Subscribers != 2 || got.Dropped != 0 {
		t.Fatalf("after 2 subscribes: %+v", got)
	}
	h.Publish([]model.Span{{Name: "a"}, {Name: "b"}, {Name: "c"}, {Name: "d"}, {Name: "e"}})
	if got := h.Stats(); got.Subscribers != 2 || got.Dropped != 6 {
		t.Fatalf("after overflow: %+v", got)
	}
	h.unsubscribe(s1)
	if got := h.Stats(); got.Subscribers != 1 || got.Dropped != 6 {
		t.Fatalf("after 1 unsubscribe: %+v", got)
	}
	h.Publish([]model.Span{{Name: "f"}})
	if got := h.Stats(); got.Subscribers != 1 || got.Dropped != 7 {
		t.Fatalf("after second overflow: %+v", got)
	}
	h.unsubscribe(s2)
	if got := h.Stats(); got.Subscribers != 0 || got.Dropped != 7 {
		t.Fatalf("after all unsubscribed: %+v", got)
	}
	done := make(chan struct{})
	var s3 *subscriber
	s3 = h.subscribe(nil, func() {
		go func() {
			h.unsubscribe(s3)
			close(done)
		}()
	})
	if got := h.Stats(); got.Subscribers != 1 {
		t.Fatalf("before close: %+v", got)
	}
	h.Close()
	<-done
	if got := h.Stats(); got.Subscribers != 0 || got.Dropped != 7 {
		t.Fatalf("after close: %+v", got)
	}
}

func TestPubSubConcurrentPublish(t *testing.T) {
	h := New(64)
	defer h.Close()

	sample := []model.Span{{ServiceName: "checkout", StartTime: 1, EndTime: 20000001, Attributes: []model.Attribute{model.StringAttr("env", "prod")}}}
	if allocs := testing.AllocsPerRun(100, func() {
		h.Publish(sample)
		h.Publish(nil)
	}); allocs != 0 {
		t.Fatalf("zero-subscriber Publish allocated %v times", allocs)
	}

	qCheckout, err := query.Parse("service=checkout duration>=10ms")
	if err != nil {
		t.Fatal(err)
	}
	qAuth, err := query.Parse("service=auth")
	if err != nil {
		t.Fatal(err)
	}

	const numSubs = 20
	subs := make([]*subscriber, numSubs)
	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	var checkoutMatched atomic.Int64
	var authMatched atomic.Int64

	for i := range numSubs {
		var f query.FilterNode
		var wantSvc string
		switch i % 3 {
		case 0:
			f = qCheckout.Filter
			wantSvc = "checkout"
		case 1:
			f = qAuth.Filter
			wantSvc = "auth"
		}
		s := h.subscribe(f, func() {})
		subs[i] = s
		readerWG.Add(1)
		go func(sub *subscriber, svc string) {
			defer readerWG.Done()
			drain := func() {
				for {
					sp, ok := h.pop(sub)
					if !ok {
						return
					}
					if svc != "" && sp.ServiceName != svc {
						t.Errorf("subscriber for %q received %q", svc, sp.ServiceName)
					}
					if svc == "checkout" {
						if sp.DurationNanos() < 10_000_000 {
							t.Errorf("duration filter violated: %d", sp.DurationNanos())
						}
						checkoutMatched.Add(1)
					} else if svc == "auth" {
						authMatched.Add(1)
					}
				}
			}
			for {
				select {
				case <-stop:
					drain()
					return
				case <-sub.ready:
					drain()
				}
			}
		}(s, wantSvc)
	}

	var pubWG sync.WaitGroup
	for g := range 8 {
		pubWG.Add(1)
		go func(id int) {
			defer pubWG.Done()
			batch := []model.Span{
				{ServiceName: "checkout", StartTime: 1, EndTime: 25_000_001, Attributes: []model.Attribute{model.IntAttr("g", int64(id))}},
				{ServiceName: "checkout", StartTime: 1, EndTime: 1_000_001},
				{ServiceName: "auth", StartTime: 1, EndTime: 2_000_001},
				{ServiceName: "other", StartTime: 1, EndTime: 30_000_001},
			}
			for range 200 {
				h.Publish(batch)
			}
		}(g)
	}

	pubWG.Wait()
	close(stop)
	readerWG.Wait()
	for _, s := range subs {
		h.unsubscribe(s)
	}
	if checkoutMatched.Load() == 0 || authMatched.Load() == 0 {
		t.Fatalf("expected matches, got checkout=%d auth=%d", checkoutMatched.Load(), authMatched.Load())
	}
	if got := h.Stats(); got.Subscribers != 0 {
		t.Fatalf("subscribers remaining: %+v", got)
	}
}

func TestPubSubDisconnectedNoDrop(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	t.Run("unsubscribe", func(t *testing.T) {
		h := New(1)
		defer h.Close()
		s := h.subscribe(nil, func() {})
		snapshotted := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		s.match = func(*model.Span) bool {
			once.Do(func() {
				close(snapshotted)
				<-release
			})
			return true
		}
		batch := make([]model.Span, 10)
		pubDone := make(chan struct{})
		go func() {
			defer close(pubDone)
			h.Publish(batch)
		}()
		<-snapshotted
		h.unsubscribe(s)
		close(release)
		<-pubDone
		if got := h.Stats(); got.Dropped != 0 || got.Subscribers != 0 {
			t.Fatalf("unexpected stats after unsubscribe: %+v", got)
		}
		s.mu.Lock()
		rows, size, closed := s.rows, s.size, s.closed
		s.mu.Unlock()
		if !closed || rows != nil || size != 0 {
			t.Fatalf("subscriber not cleared: closed=%v rows=%v size=%d", closed, rows, size)
		}
		if len(s.ready) != 0 {
			t.Fatalf("ready signaled for closed subscriber")
		}
	})

	t.Run("close", func(t *testing.T) {
		h := New(1)
		canceled := make(chan struct{})
		s := h.subscribe(nil, func() { close(canceled) })
		snapshotted := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		s.match = func(*model.Span) bool {
			once.Do(func() {
				close(snapshotted)
				<-release
			})
			return true
		}
		batch := make([]model.Span, 10)
		pubDone := make(chan struct{})
		go func() {
			defer close(pubDone)
			h.Publish(batch)
		}()
		<-snapshotted
		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			h.Close()
		}()
		<-canceled
		close(release)
		<-pubDone
		if got := h.Stats(); got.Dropped != 0 || got.Subscribers != 0 {
			t.Fatalf("unexpected stats after close: %+v", got)
		}
		if len(s.ready) != 0 {
			t.Fatalf("ready signaled for closed subscriber")
		}
		h.unsubscribe(s)
		<-closeDone
	})

	t.Run("concurrent", func(t *testing.T) {
		h := New(1)
		batch := make([]model.Span, 16)
		for i := range batch {
			batch[i] = model.Span{ServiceName: "svc", Attributes: []model.Attribute{model.IntAttr("i", int64(i))}}
		}
		var closed atomic.Bool
		var pubWG sync.WaitGroup
		for range 8 {
			pubWG.Add(1)
			go func() {
				defer pubWG.Done()
				for !closed.Load() {
					h.Publish(batch)
				}
				for range 200 {
					h.Publish(batch)
				}
			}()
		}
		var activeWG sync.WaitGroup
		for range 4 {
			ctx, cancel := context.WithCancel(t.Context())
			s := h.subscribe(nil, cancel)
			activeWG.Add(1)
			go func(ctx context.Context, s *subscriber, cancel context.CancelFunc) {
				defer activeWG.Done()
				defer cancel()
				defer h.unsubscribe(s)
				<-ctx.Done()
			}(ctx, s, cancel)
		}
		var subWG sync.WaitGroup
		for range 8 {
			subWG.Add(1)
			go func() {
				defer subWG.Done()
				for range 50 {
					s := h.subscribe(nil, func() {})
					if s == nil {
						return
					}
					h.unsubscribe(s)
				}
			}()
		}
		subWG.Wait()
		h.Close()
		droppedAtClose := h.Stats().Dropped
		closed.Store(true)
		pubWG.Wait()
		activeWG.Wait()
		if got := h.Stats(); got.Subscribers != 0 || got.Dropped != droppedAtClose {
			t.Fatalf("stats changed after close: got=%+v wantDropped=%d", got, droppedAtClose)
		}
	})
}

func TestPubSubClonesEventsAndLinksAndBoundsTail(t *testing.T) {
	h := New(4)
	defer h.Close()

	// 1. Mutating caller Events/Links after Publish must not mutate queued spans.
	s := h.subscribe(nil, func() {})
	defer h.unsubscribe(s)
	events := []model.SpanEvent{{Name: "ev1", Attributes: []model.Attribute{model.StringAttr("k", "v1")}}}
	links := []model.SpanLink{{TraceState: "st1", Attributes: []model.Attribute{model.StringAttr("lk", "lv1")}}}
	h.Publish([]model.Span{{Name: "op", Events: events, Links: links}})
	events[0].Name = "mutated"
	events[0].Attributes[0].StrVal = "mutated"
	links[0].TraceState = "mutated"
	links[0].Attributes[0].StrVal = "mutated"

	got, ok := h.pop(s)
	if !ok {
		t.Fatal("expected queued span")
	}
	if got.Events[0].Name != "ev1" || got.Events[0].Attributes[0].StrVal != "v1" {
		t.Fatalf("event slice/attrs aliased caller: %+v", got.Events)
	}
	if got.Links[0].TraceState != "st1" || got.Links[0].Attributes[0].StrVal != "lv1" {
		t.Fatalf("link slice/attrs aliased caller: %+v", got.Links)
	}

	// 2. Oversized tail query rejected with 400.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ws/tail?q="+strings.Repeat("a", maxTailQueryBytes+1), nil)
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("oversized tail query code = %d, want 400", w.Code)
	}

	// 3. Subscriber cap enforced.
	capHub := New(1)
	defer capHub.Close()
	subs := make([]*subscriber, 0, maxSubscribers)
	for range maxSubscribers {
		sub := capHub.subscribe(nil, func() {})
		if sub == nil {
			t.Fatal("expected subscribe to succeed below cap")
		}
		subs = append(subs, sub)
	}
	if extra := capHub.subscribe(nil, func() {}); extra != nil {
		capHub.unsubscribe(extra)
		t.Fatal("expected subscribe above maxSubscribers to fail")
	}
	for _, sub := range subs {
		capHub.unsubscribe(sub)
	}
}
