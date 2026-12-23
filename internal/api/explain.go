package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/trace"
)

const maxExplainSpans = 4096

func (s *Server) explainTrace(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTraceID(w, r)
	if !ok {
		return
	}
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		fail(w, 400, "invalid query parameters")
		return
	}
	var against model.TraceID
	if ids, found := params["against"]; found {
		against, err = model.ParseTraceID(ids[0])
		if len(ids) != 1 || err != nil || against.IsZero() || against == id {
			fail(w, 400, "against must identify a different trace")
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	load := func(id model.TraceID) *trace.TraceTree {
		spans, err := s.engine.FindTraceLimitContext(ctx, id, maxExplainSpans)
		switch {
		case errors.Is(err, storage.ErrTraceLimit):
			fail(w, 422, "too many spans to explain")
		case ctx.Err() != nil:
			fail(w, 504, "trace lookup timed out")
		case err != nil:
			fail(w, 500, "trace lookup failed")
		case len(spans) == 0:
			fail(w, 404, "trace not found")
		default:
			return trace.BuildTree(spans)
		}
		return nil
	}
	target := load(id)
	if target == nil {
		return
	}
	var reference *trace.TraceTree
	if !against.IsZero() {
		reference = load(against)
		if reference == nil {
			return
		}
	}
	report, err := trace.Explain(target, reference)
	if err != nil {
		fail(w, 422, err.Error())
		return
	}
	respond(w, 200, report)
}
