package pubsub

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/wire"
)

type Hub struct {
	mu       sync.Mutex
	clients  map[*subscriber]context.CancelFunc
	capacity int
	active   sync.WaitGroup
}

type subscriber struct {
	filter     query.FilterNode
	ready      chan struct{}
	rows       []model.Span
	head, size int
}

func New(capacity int) *Hub {
	return &Hub{clients: make(map[*subscriber]context.CancelFunc), capacity: max(1, capacity)}
}

func (h *Hub) subscribe(filter query.FilterNode, cancel context.CancelFunc) *subscriber {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.clients == nil {
		return nil
	}
	s := &subscriber{filter: filter, ready: make(chan struct{}, 1), rows: make([]model.Span, h.capacity)}
	h.clients[s] = cancel
	h.active.Add(1)
	return s
}

func (h *Hub) unsubscribe(s *subscriber) {
	h.mu.Lock()
	delete(h.clients, s)
	h.mu.Unlock()
	h.active.Done()
}

func (h *Hub) Publish(spans []model.Span) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.clients) == 0 {
		return
	}
	for _, span := range spans {
		copied := false
		for s := range h.clients {
			if s.filter != nil && !query.MatchSpan(&span, s.filter) {
				continue
			}
			if !copied {
				span.Attributes = slices.Clone(span.Attributes)
				copied = true
			}
			s.rows[(s.head+s.size)%len(s.rows)] = span
			if s.size == len(s.rows) {
				s.head = (s.head + 1) % len(s.rows)
			} else {
				s.size++
			}
		}
	}
	for s := range h.clients {
		if s.size > 0 {
			select {
			case s.ready <- struct{}{}:
			default:
			}
		}
	}
}

func (h *Hub) pop(s *subscriber) (model.Span, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s.size == 0 {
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
	for _, cancel := range h.clients {
		cancel()
	}
	h.clients = nil
	h.mu.Unlock()
	h.active.Wait()
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q, err := query.Parse(r.URL.Query().Get("q"))
	if err != nil || q.Agg != nil || q.Limit != 0 {
		http.Error(w, "tail requires a valid span filter without aggregation or limit", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	s := h.subscribe(q.Filter, cancel)
	if s == nil {
		http.Error(w, "tail closed", http.StatusServiceUnavailable)
		return
	}
	defer h.unsubscribe(s)
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx = conn.CloseRead(ctx)
	for {
		select {
		case <-ctx.Done():
			return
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
