package wire

import (
	"math"
	"strconv"

	"github.com/pranav718/sabi/internal/model"
)

type SpanData struct {
	TraceID      string         `json:"trace_id"`
	SpanID       string         `json:"span_id"`
	ParentSpanID string         `json:"parent_span_id,omitempty"`
	Service      string         `json:"service"`
	Name         string         `json:"name"`
	Kind         string         `json:"kind"`
	Status       string         `json:"status"`
	StatusMsg    string         `json:"status_msg,omitempty"`
	Start        int64          `json:"start_ns,string"`
	End          int64          `json:"end_ns,string"`
	Duration     int64          `json:"duration_ns"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

func Number(v float64) any {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	return v
}

func Span(s model.Span) SpanData {
	out := SpanData{
		TraceID:    s.TraceID.String(),
		SpanID:     s.SpanID.String(),
		Service:    s.ServiceName,
		Name:       s.Name,
		Kind:       s.Kind.String(),
		Status:     s.Status.String(),
		StatusMsg:  s.StatusMsg,
		Start:      s.StartTime,
		End:        s.EndTime,
		Duration:   s.DurationNanos(),
		Attributes: attrsToMap(s.Attributes),
	}
	if !s.ParentSpanID.IsZero() {
		out.ParentSpanID = s.ParentSpanID.String()
	}
	return out
}

func attrsToMap(attrs []model.Attribute) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]any, len(attrs))
	for _, a := range attrs {
		if _, ok := out[a.Key]; ok {
			continue
		}
		switch a.Type {
		case model.AttrString:
			out[a.Key] = a.StrVal
		case model.AttrInt:
			out[a.Key] = a.IntVal
		case model.AttrFloat:
			out[a.Key] = Number(a.FltVal)
		case model.AttrBool:
			out[a.Key] = a.BoolVal
		}
	}
	return out
}
