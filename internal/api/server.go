package api

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/auth"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/ingest"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/pubsub"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/ui"
)

type Server struct {
	engine          *storage.Engine
	tail            *pubsub.Hub
	mux             *http.ServeMux
	alertsMu        sync.RWMutex
	alertsFn        func() []alerts.RuleStatus
	ingestedSpans   atomic.Uint64
	ingestedLogs    atomic.Uint64
	ingestedMetrics atomic.Uint64
	ingestErrors    atomic.Uint64
}

var _ ingest.Sink = (*Server)(nil)

func New(engine *storage.Engine, capacity int) *Server {
	return NewWithAuth(engine, capacity, auth.Bearer{})
}

func NewWithAuth(engine *storage.Engine, capacity int, bearer auth.Bearer) *Server {
	s := &Server{engine: engine, tail: pubsub.New(capacity), mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.healthz)

	private := http.NewServeMux()
	private.HandleFunc("GET /api/stats", s.stats)
	private.HandleFunc("GET /api/search", s.search)
	private.HandleFunc("GET /api/traces/{id}", s.getTrace)
	private.HandleFunc("GET /api/traces/{id}/explain", s.explainTrace)
	private.HandleFunc("GET /api/traces/{id}/logs", s.getTraceLogs)
	private.HandleFunc("GET /api/logs", s.logs)
	private.HandleFunc("GET /api/metrics", s.metrics)
	private.HandleFunc("GET /api/diff", s.diff)
	private.HandleFunc("GET /api/topology", s.topology)
	private.HandleFunc("GET /api/services", s.services)
	private.HandleFunc("GET /api/alerts", s.alerts)
	private.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fail(w, http.StatusNotFound, "unknown api endpoint")
	})
	protected := bearer.Protect(private)
	s.mux.Handle("/api", protected)
	s.mux.Handle("/api/", protected)
	s.mux.Handle("GET /metrics", bearer.Protect(http.HandlerFunc(s.promMetrics)))
	s.mux.Handle("GET /ws/tail", bearer.Protect(s.tail))

	uiHandler := ui.Handler()
	s.mux.Handle("GET /assets/", http.StripPrefix("/assets", uiHandler))
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) recordIngest(n int, err error, counter *atomic.Uint64) error {
	if err != nil {
		s.ingestErrors.Add(1)
		return err
	}
	counter.Add(uint64(n))
	return nil
}

func (s *Server) WriteSpans(ctx context.Context, spans []model.Span) error {
	if err := s.recordIngest(len(spans), s.engine.WriteSpans(ctx, spans), &s.ingestedSpans); err != nil {
		return err
	}
	s.tail.Publish(spans)
	return nil
}

func (s *Server) WriteLogs(ctx context.Context, logs []model.LogRecord) error {
	return s.recordIngest(len(logs), s.engine.WriteLogs(ctx, logs), &s.ingestedLogs)
}

func (s *Server) WriteMetrics(ctx context.Context, metrics []model.MetricPoint) error {
	return s.recordIngest(len(metrics), s.engine.WriteMetrics(ctx, metrics), &s.ingestedMetrics)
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
