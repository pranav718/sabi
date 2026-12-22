package wire

import "github.com/pranav718/sabi/internal/model"

type MetricData struct {
	Name       string         `json:"name"`
	Service    string         `json:"service"`
	Type       string         `json:"type"`
	Timestamp  int64          `json:"timestamp_ns,string"`
	Value      any            `json:"value"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

func Metric(m model.MetricPoint) MetricData {
	return MetricData{
		Name:       m.Name,
		Service:    m.ServiceName,
		Type:       m.Type.String(),
		Timestamp:  m.Timestamp,
		Value:      Number(m.Value),
		Attributes: attrsToMap(m.Attributes),
	}
}

func Metrics(metrics []model.MetricPoint) []MetricData {
	out := make([]MetricData, len(metrics))
	for i := range metrics {
		out[i] = Metric(metrics[i])
	}
	return out
}
