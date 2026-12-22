package api

import (
	"context"
	"net/http"
	"strings"
	"sync"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/pubsub"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/ui"
)

type Server struct {
	ingest.Sink
	engine    *storage.Engine
	tail      *pubsub.Hub
	mux       *http.ServeMux
	alertsMu  sync.RWMutex
	alertsFn  func() []alerts.RuleStatus
}

func New(engine *storage.Engine, capacity int) *Server {
	s := &Server{Sink: engine, engine: engine, tail: pubsub.New(capacity), mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.mux.HandleFunc("GET /api/stats", s.stats)
	s.mux.HandleFunc("GET /api/search", s.search)
	s.mux.HandleFunc("GET /api/traces/{id}", s.getTrace)
	s.mux.HandleFunc("GET /api/traces/{id}/logs", s.getTraceLogs)
	s.mux.HandleFunc("GET /api/logs", s.logs)
	s.mux.HandleFunc("GET /api/metrics", s.metrics)
	s.mux.HandleFunc("GET /api/diff", s.diff)
	s.mux.HandleFunc("GET /api/topology", s.topology)
	s.mux.HandleFunc("GET /api/services", s.services)
	s.mux.HandleFunc("GET /api/alerts", s.alerts)
	s.mux.Handle("GET /ws/tail", s.tail)
	uiHandler := ui.Handler()
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/") {
			fail(w, http.StatusNotFound, "unknown api endpoint")
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		uiHandler.ServeHTTP(w, r)
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	s.mux.ServeHTTP(w, r)
}

func (s *Server) SetAlertStatuses(fn func() []alerts.RuleStatus) {
	s.alertsMu.Lock()
	s.alertsFn = fn
	s.alertsMu.Unlock()
}

func (s *Server) Close() { s.tail.Close() }

func (s *Server) WriteSpans(ctx context.Context, spans []model.Span) error {
	if err := s.engine.WriteSpans(ctx, spans); err != nil {
		return err
	}
	s.tail.Publish(spans)
	return nil
}

type requestStore struct {
	ctx    context.Context
	engine *storage.Engine
}

func (s requestStore) FindTrace(id model.TraceID) ([]model.Span, error) {
	return s.engine.FindTraceContext(s.ctx, id)
}

func (s requestStore) QuerySpans(start, end int64, expr *index.Expr) ([]model.Span, error) {
	return s.engine.QuerySpansContext(s.ctx, start, end, expr)
}

func (s requestStore) CountSpans(start, end int64, expr *index.Expr) (int, error) {
	return s.engine.CountSpansContext(s.ctx, start, end, expr)
}

func (s requestStore) SpanDurations(start, end int64, expr *index.Expr) ([]float64, error) {
	return s.engine.SpanDurationsContext(s.ctx, start, end, expr)
}

func (s requestStore) QuerySpansLimit(start, end int64, expr *index.Expr, limit int) ([]model.Span, int, error) {
	return s.engine.QuerySpansLimitContext(s.ctx, start, end, expr, limit)
}
