package pubsub

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/wire"
)

type Stats struct {
	Subscribers int
	Dropped     uint64
}

type Hub struct {
	mu          sync.RWMutex
	clients     map[*subscriber]context.CancelFunc
	closed      bool
	capacity    int
	active      sync.WaitGroup
	clientCount atomic.Int64
	dropped     atomic.Uint64
}

type subscriber struct {
	match      func(*model.Span) bool
	ready      chan struct{}
	mu         sync.Mutex
	rows       []model.Span
	head, size int
	closed     bool
}

func (s *subscriber) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		clear(s.rows)
		s.rows = nil
		s.head = 0
		s.size = 0
	}
	s.mu.Unlock()
}

func New(capacity int) *Hub {
	return &Hub{clients: make(map[*subscriber]context.CancelFunc), capacity: max(1, capacity)}
}

func (h *Hub) Stats() Stats {
	return Stats{
		Subscribers: int(h.clientCount.Load()),
		Dropped:     h.dropped.Load(),
	}
}

const (
	maxTailQueryBytes = 8192
	maxSubscribers    = 256
	wsPingInterval    = 30 * time.Second
)

func (h *Hub) subscribe(filter query.FilterNode, cancel context.CancelFunc) *subscriber {
	var match func(*model.Span) bool
	if filter != nil {
		match = query.PrepareFilter(filter)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.clients) >= maxSubscribers {
		return nil
	}
	s := &subscriber{match: match, ready: make(chan struct{}, 1), rows: make([]model.Span, h.capacity)}
	h.clients[s] = cancel
	h.clientCount.Store(int64(len(h.clients)))
	h.active.Add(1)
	return s
}

func (h *Hub) unsubscribe(s *subscriber) {
	s.close()
	h.mu.Lock()
	if _, ok := h.clients[s]; ok {
		delete(h.clients, s)
		h.clientCount.Store(int64(len(h.clients)))
	}
	h.mu.Unlock()
	h.active.Done()
}

func (h *Hub) Publish(spans []model.Span) {
	if len(spans) == 0 || h.clientCount.Load() == 0 {
		return
	}
	var buf [16]*subscriber
	subs := buf[:0]
	h.mu.RLock()
	if len(h.clients) > len(buf) {
		subs = make([]*subscriber, 0, len(h.clients))
	}
	for s := range h.clients {
		subs = append(subs, s)
	}
	h.mu.RUnlock()
	if len(subs) == 0 {
		return
	}
	// Filters borrow this pointer only during the call. Reuse the escaping
	// value across the batch, since each queue stores a copy.
	var span model.Span
	for i := range spans {
		span = spans[i]
		copied := false
		for _, s := range subs {
			if s.match != nil && !s.match(&span) {
				continue
			}
			if !copied {
				span.Attributes = slices.Clone(span.Attributes)
				if len(span.Events) > 0 {
					events := make([]model.SpanEvent, len(span.Events))
					for ei, ev := range span.Events {
						ev.Attributes = slices.Clone(ev.Attributes)
						events[ei] = ev
					}
					span.Events = events
				}
				if len(span.Links) > 0 {
					links := make([]model.SpanLink, len(span.Links))
					for li, lk := range span.Links {
						lk.Attributes = slices.Clone(lk.Attributes)
						links[li] = lk
					}
					span.Links = links
				}
				copied = true
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				continue
			}
			s.rows[(s.head+s.size)%len(s.rows)] = span
			if s.size == len(s.rows) {
				s.head = (s.head + 1) % len(s.rows)
				h.dropped.Add(1)
			} else {
				s.size++
			}
			s.mu.Unlock()
			select {
			case s.ready <- struct{}{}:
			default:
			}
		}
	}
}

func (h *Hub) pop(s *subscriber) (model.Span, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.size == 0 {
		return model.Span{}, false
	}
	span := s.rows[s.head]
	s.rows[s.head] = model.Span{}
	s.head = (s.head + 1) % len(s.rows)
	s.size--
	return span, true
}

func (h *Hub) Close() {
	h.mu.Lock()
	var clients map[*subscriber]context.CancelFunc
	if !h.closed {
		h.closed = true
		clients = h.clients
		h.clients = nil
		h.clientCount.Store(0)
	}
	h.mu.Unlock()
	for s := range clients {
		s.close()
	}
	for _, cancel := range clients {
		cancel()
	}
	h.active.Wait()
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rawQ := r.URL.Query().Get("q")
	if len(rawQ) > maxTailQueryBytes {
		http.Error(w, "tail filter query exceeds maximum length", http.StatusBadRequest)
		return
	}
	q, err := query.Parse(rawQ)
	if err != nil || q.JoinLogs || q.Agg != nil || q.Limit != 0 {
		http.Error(w, "tail requires a valid span filter without aggregation or limit", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	s := h.subscribe(q.Filter, cancel)
	if s == nil {
		http.Error(w, "tail unavailable", http.StatusServiceUnavailable)
		return
	}
	defer h.unsubscribe(s)
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx = conn.CloseRead(ctx)
	pingTicker := time.NewTicker(wsPingInterval)
	defer pingTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			pingCtx, stop := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pingCtx)
			stop()
			if err != nil {
				return
			}
			continue
		case <-s.ready:
		}
		for ctx.Err() == nil {
			span, ok := h.pop(s)
			if !ok {
				break
			}
			writeCtx, stop := context.WithTimeout(ctx, 5*time.Second)
			err := wsjson.Write(writeCtx, conn, wire.Span(span))
			stop()
			if err != nil {
				return
			}
		}
	}
}
