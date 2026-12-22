package wire

import "github.com/pranav718/sabi/internal/model"

type LogData struct {
	TraceID      string         `json:"trace_id,omitempty"`
	SpanID       string         `json:"span_id,omitempty"`
	Service      string         `json:"service"`
	Severity     string         `json:"severity"`
	SeverityText string         `json:"severity_text,omitempty"`
	Timestamp    int64          `json:"timestamp_ns,string"`
	ObservedTime int64          `json:"observed_ns,string,omitempty"`
	Body         string         `json:"body"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

func Log(l model.LogRecord) LogData {
	out := LogData{
		Service:      l.ServiceName,
		Severity:     l.Severity.String(),
		SeverityText: l.SeverityText,
		Timestamp:    l.Timestamp,
		ObservedTime: l.ObservedTime,
		Body:         l.Body,
		Attributes:   attrsToMap(l.Attributes),
	}
	if !l.TraceID.IsZero() {
		out.TraceID = l.TraceID.String()
	}
	if !l.SpanID.IsZero() {
		out.SpanID = l.SpanID.String()
	}
	return out
}

func Logs(logs []model.LogRecord) []LogData {
	out := make([]LogData, len(logs))
	for i := range logs {
		out[i] = Log(logs[i])
	}
	return out
}
