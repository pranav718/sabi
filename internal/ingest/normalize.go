package ingest

import (
	"context"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/pranav718/sabi/internal/model"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

const DefaultServiceName = "unknown_service"

type Sink interface {
	WriteSpans(ctx context.Context, spans []model.Span) error
	WriteLogs(ctx context.Context, logs []model.LogRecord) error
	WriteMetrics(ctx context.Context, metrics []model.MetricPoint) error
}

func NormalizeTraces(req *collectortracev1.ExportTraceServiceRequest) []model.Span {
	if req == nil {
		return nil
	}

	total := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			total += len(ss.GetSpans())
		}
	}
	if total == 0 {
		return nil
	}

	out := make([]model.Span, 0, total)
	for _, rs := range req.GetResourceSpans() {
		resAttrs := rs.GetResource().GetAttributes()
		serviceName := extractServiceName(resAttrs)

		for _, ss := range rs.GetScopeSpans() {
			scopeAttrs := ss.GetScope().GetAttributes()

			for _, sp := range ss.GetSpans() {
				out = append(out, model.Span{
					ServiceName:  serviceName,
					Name:         sp.GetName(),
					StatusMsg:    sp.GetStatus().GetMessage(),
					Attributes:   flattenAttrs(resAttrs, scopeAttrs, sp.GetAttributes()),
					Events:       normalizeSpanEvents(sp.GetEvents()),
					Links:        normalizeSpanLinks(sp.GetLinks()),
					StartTime:    int64(sp.GetStartTimeUnixNano()),
					EndTime:      int64(sp.GetEndTimeUnixNano()),
					TraceID:      bytesToTraceID(sp.GetTraceId()),
					SpanID:       bytesToSpanID(sp.GetSpanId()),
					ParentSpanID: bytesToSpanID(sp.GetParentSpanId()),
					Kind:         model.SpanKind(sp.GetKind()),
					Status:       model.StatusCode(sp.GetStatus().GetCode()),
				})
			}
		}
	}
	return out
}

func normalizeSpanEvents(events []*tracev1.Span_Event) []model.SpanEvent {
	if len(events) == 0 {
		return nil
	}
	out := make([]model.SpanEvent, len(events))
	for i, ev := range events {
		out[i] = model.SpanEvent{
			Name:       ev.GetName(),
			Timestamp:  int64(ev.GetTimeUnixNano()),
			Attributes: flattenAttrs(ev.GetAttributes()),
		}
	}
	return out
}

func normalizeSpanLinks(links []*tracev1.Span_Link) []model.SpanLink {
	if len(links) == 0 {
		return nil
	}
	out := make([]model.SpanLink, len(links))
	for i, lk := range links {
		out[i] = model.SpanLink{
			TraceID:    bytesToTraceID(lk.GetTraceId()),
			SpanID:     bytesToSpanID(lk.GetSpanId()),
			TraceState: lk.GetTraceState(),
			Attributes: flattenAttrs(lk.GetAttributes()),
		}
	}
	return out
}

func NormalizeLogs(req *collectorlogsv1.ExportLogsServiceRequest) []model.LogRecord {
	if req == nil {
		return nil
	}

	total := 0
	for _, rl := range req.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			total += len(sl.GetLogRecords())
		}
	}
	if total == 0 {
		return nil
	}

	out := make([]model.LogRecord, 0, total)
	for _, rl := range req.GetResourceLogs() {
		resAttrs := rl.GetResource().GetAttributes()
		serviceName := extractServiceName(resAttrs)

		for _, sl := range rl.GetScopeLogs() {
			scopeAttrs := sl.GetScope().GetAttributes()

			for _, lr := range sl.GetLogRecords() {
				out = append(out, model.LogRecord{
					ServiceName:  serviceName,
					SeverityText: lr.GetSeverityText(),
					Body:         anyValueToString(lr.GetBody()),
					Attributes:   flattenAttrs(resAttrs, scopeAttrs, lr.GetAttributes()),
					Timestamp:    int64(lr.GetTimeUnixNano()),
					ObservedTime: int64(lr.GetObservedTimeUnixNano()),
					TraceID:      bytesToTraceID(lr.GetTraceId()),
					SpanID:       bytesToSpanID(lr.GetSpanId()),
					Severity:     model.Severity(lr.GetSeverityNumber()),
				})
			}
		}
	}
	return out
}

func NormalizeMetrics(req *collectormetricsv1.ExportMetricsServiceRequest) []model.MetricPoint {
	if req == nil {
		return nil
	}

	var out []model.MetricPoint
	for _, rm := range req.GetResourceMetrics() {
		resAttrs := rm.GetResource().GetAttributes()
		serviceName := extractServiceName(resAttrs)

		for _, sm := range rm.GetScopeMetrics() {
			scopeAttrs := sm.GetScope().GetAttributes()

			for _, m := range sm.GetMetrics() {
				name := m.GetName()
				switch d := m.GetData().(type) {
				case *metricsv1.Metric_Gauge:
					points := d.Gauge.GetDataPoints()
					out = slices.Grow(out, len(points))
					for _, dp := range points {
						out = append(out, model.MetricPoint{
							Name:        name,
							ServiceName: serviceName,
							Attributes:  flattenAttrs(resAttrs, scopeAttrs, dp.GetAttributes()),
							Timestamp:   int64(dp.GetTimeUnixNano()),
							Value:       numberDataPointValue(dp),
							Type:        model.MetricGauge,
						})
					}
				case *metricsv1.Metric_Sum:
					points := d.Sum.GetDataPoints()
					out = slices.Grow(out, len(points))
					for _, dp := range points {
						out = append(out, model.MetricPoint{
							Name:        name,
							ServiceName: serviceName,
							Attributes:  flattenAttrs(resAttrs, scopeAttrs, dp.GetAttributes()),
							Timestamp:   int64(dp.GetTimeUnixNano()),
							Value:       numberDataPointValue(dp),
							Type:        model.MetricSum,
						})
					}
				case *metricsv1.Metric_Histogram:
					points := d.Histogram.GetDataPoints()
					out = slices.Grow(out, len(points))
					for _, dp := range points {
						out = append(out, model.MetricPoint{
							Name:        name,
							ServiceName: serviceName,
							Attributes:  flattenAttrs(resAttrs, scopeAttrs, dp.GetAttributes()),
							Timestamp:   int64(dp.GetTimeUnixNano()),
							Value:       histogramPointValue(dp),
							Type:        model.MetricHistogram,
						})
					}
				}
			}
		}
	}
	return out
}

func extractServiceName(attrs []*commonv1.KeyValue) string {
	for _, kv := range attrs {
		if kv.GetKey() == "service.name" {
			if s := anyValueToString(kv.GetValue()); s != "" {
				return s
			}
		}
	}
	return DefaultServiceName
}

func flattenAttrs(levels ...[]*commonv1.KeyValue) []model.Attribute {
	total := 0
	for _, lvl := range levels {
		total += len(lvl)
	}
	if total == 0 {
		return nil
	}
	if total > model.MaxAttrCount {
		total = model.MaxAttrCount
	}

	out := make([]model.Attribute, 0, total)
	for _, lvl := range levels {
		for _, kv := range lvl {
			if kv == nil {
				continue
			}
			attr, ok := convertAttr(kv)
			if !ok {
				continue
			}
			replaced := false
			for i := range out {
				if out[i].Key == attr.Key {
					out[i] = attr
					replaced = true
					break
				}
			}
			if !replaced && len(out) < model.MaxAttrCount {
				out = append(out, attr)
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func convertAttr(kv *commonv1.KeyValue) (model.Attribute, bool) {
	key := kv.GetKey()
	val := kv.GetValue()
	if val == nil {
		return model.StringAttr(key, ""), true
	}

	switch v := val.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return model.StringAttr(key, v.StringValue), true
	case *commonv1.AnyValue_IntValue:
		return model.IntAttr(key, v.IntValue), true
	case *commonv1.AnyValue_DoubleValue:
		return model.FloatAttr(key, v.DoubleValue), true
	case *commonv1.AnyValue_BoolValue:
		return model.BoolAttr(key, v.BoolValue), true
	case *commonv1.AnyValue_BytesValue:
		return model.StringAttr(key, hex.EncodeToString(v.BytesValue)), true
	case *commonv1.AnyValue_ArrayValue, *commonv1.AnyValue_KvlistValue:
		return model.StringAttr(key, anyValueToString(val)), true
	default:
		return model.Attribute{}, false
	}
}

func anyValueToString(val *commonv1.AnyValue) string {
	if val == nil {
		return ""
	}
	switch v := val.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return v.StringValue
	case *commonv1.AnyValue_IntValue:
		return strconv.FormatInt(v.IntValue, 10)
	case *commonv1.AnyValue_DoubleValue:
		return strconv.FormatFloat(v.DoubleValue, 'f', -1, 64)
	case *commonv1.AnyValue_BoolValue:
		return strconv.FormatBool(v.BoolValue)
	case *commonv1.AnyValue_BytesValue:
		return hex.EncodeToString(v.BytesValue)
	case *commonv1.AnyValue_ArrayValue:
		vals := v.ArrayValue.GetValues()
		parts := make([]string, len(vals))
		for i, item := range vals {
			parts[i] = anyValueToString(item)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case *commonv1.AnyValue_KvlistValue:
		vals := v.KvlistValue.GetValues()
		parts := make([]string, len(vals))
		for i, kv := range vals {
			parts[i] = kv.GetKey() + "=" + anyValueToString(kv.GetValue())
		}
		return "{" + strings.Join(parts, ",") + "}"
	default:
		return ""
	}
}

func bytesToTraceID(b []byte) model.TraceID {
	var id model.TraceID
	if len(b) == len(id) {
		copy(id[:], b)
	}
	return id
}

func bytesToSpanID(b []byte) model.SpanID {
	var id model.SpanID
	if len(b) == len(id) {
		copy(id[:], b)
	}
	return id
}

func numberDataPointValue(dp *metricsv1.NumberDataPoint) float64 {
	if dp == nil {
		return 0
	}
	switch v := dp.GetValue().(type) {
	case *metricsv1.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricsv1.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}

func histogramPointValue(dp *metricsv1.HistogramDataPoint) float64 {
	if dp == nil {
		return 0
	}
	if dp.Sum != nil {
		return dp.GetSum()
	}
	return float64(dp.GetCount())
}
