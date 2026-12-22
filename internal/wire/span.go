package wire

import (
	"math"
	"strconv"

	"github.com/pranav718/sabi/internal/model"
)

type EventData struct {
	Name       string         `json:"name"`
	Timestamp  int64          `json:"timestamp_ns,string"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

type LinkData struct {
	TraceID    string         `json:"trace_id"`
	SpanID     string         `json:"span_id"`
	TraceState string         `json:"trace_state,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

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
	Events       []EventData    `json:"events,omitempty"`
	Links        []LinkData     `json:"links,omitempty"`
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
	if len(s.Events) > 0 {
		out.Events = make([]EventData, len(s.Events))
		for i := range s.Events {
			out.Events[i] = EventData{
				Name:       s.Events[i].Name,
				Timestamp:  s.Events[i].Timestamp,
				Attributes: attrsToMap(s.Events[i].Attributes),
			}
		}
	}
	if len(s.Links) > 0 {
		out.Links = make([]LinkData, len(s.Links))
		for i := range s.Links {
			out.Links[i] = LinkData{
				TraceID:    s.Links[i].TraceID.String(),
				SpanID:     s.Links[i].SpanID.String(),
				TraceState: s.Links[i].TraceState,
				Attributes: attrsToMap(s.Links[i].Attributes),
			}
		}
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
