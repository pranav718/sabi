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
	out := SpanData{TraceID: s.TraceID.String(), SpanID: s.SpanID.String(), Service: s.ServiceName, Name: s.Name, Kind: s.Kind.String(), Status: s.Status.String(), StatusMsg: s.StatusMsg, Start: s.StartTime, End: s.EndTime, Duration: s.DurationNanos()}
	if !s.ParentSpanID.IsZero() {
		out.ParentSpanID = s.ParentSpanID.String()
	}
	if len(s.Attributes) > 0 {
		out.Attributes = make(map[string]any, len(s.Attributes))
	}
	for _, a := range s.Attributes {
		if _, ok := out.Attributes[a.Key]; ok {
			continue
		}
		switch a.Type {
		case model.AttrString:
			out.Attributes[a.Key] = a.StrVal
		case model.AttrInt:
			out.Attributes[a.Key] = a.IntVal
		case model.AttrFloat:
			out.Attributes[a.Key] = Number(a.FltVal)
		case model.AttrBool:
			out.Attributes[a.Key] = a.BoolVal
		}
	}
	return out
}
