package ingest

import (
	"context"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/pranav718/sabi/internal/model"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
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
					Name:         truncateString(sp.GetName()),
					StatusMsg:    truncateString(sp.GetStatus().GetMessage()),
					Attributes:   flattenAttrs(resAttrs, scopeAttrs, sp.GetAttributes()),
					Events:       normalizeSpanEvents(sp.GetEvents()),
					Links:        normalizeSpanLinks(sp.GetLinks()),
					StartTime:    clampNano(sp.GetStartTimeUnixNano()),
					EndTime:      clampNano(sp.GetEndTimeUnixNano()),
					TraceID:      bytesToTraceID(sp.GetTraceId()),
					SpanID:       bytesToSpanID(sp.GetSpanId()),
					ParentSpanID: bytesToSpanID(sp.GetParentSpanId()),
					Kind:         clampSpanKind(sp.GetKind()),
					Status:       clampStatusCode(sp.GetStatus().GetCode()),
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
	if len(events) > model.MaxEventCount {
		events = events[:model.MaxEventCount]
	}
	out := make([]model.SpanEvent, len(events))
	for i, ev := range events {
		out[i] = model.SpanEvent{
			Name:       truncateString(ev.GetName()),
			Timestamp:  clampNano(ev.GetTimeUnixNano()),
			Attributes: flattenAttrs(ev.GetAttributes()),
		}
	}
	return out
}

func normalizeSpanLinks(links []*tracev1.Span_Link) []model.SpanLink {
	if len(links) == 0 {
		return nil
	}
	if len(links) > model.MaxLinkCount {
		links = links[:model.MaxLinkCount]
	}
	out := make([]model.SpanLink, len(links))
	for i, lk := range links {
		out[i] = model.SpanLink{
			TraceID:    bytesToTraceID(lk.GetTraceId()),
			SpanID:     bytesToSpanID(lk.GetSpanId()),
			TraceState: truncateString(lk.GetTraceState()),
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
					SeverityText: truncateString(lr.GetSeverityText()),
					Body:         truncateString(anyValueToString(lr.GetBody())),
					Attributes:   flattenAttrs(resAttrs, scopeAttrs, lr.GetAttributes()),
					Timestamp:    clampNano(lr.GetTimeUnixNano()),
					ObservedTime: clampNano(lr.GetObservedTimeUnixNano()),
					TraceID:      bytesToTraceID(lr.GetTraceId()),
					SpanID:       bytesToSpanID(lr.GetSpanId()),
					Severity:     clampSeverity(lr.GetSeverityNumber()),
				})
			}
		}
	}
	return out
}

func NormalizeMetrics(req *collectormetricsv1.ExportMetricsServiceRequest) ([]model.MetricPoint, *collectormetricsv1.ExportMetricsPartialSuccess) {
	var out []model.MetricPoint
	var rejected int64
	for _, rm := range req.GetResourceMetrics() {
		resAttrs := rm.GetResource().GetAttributes()
		serviceName := extractServiceName(resAttrs)

		for _, sm := range rm.GetScopeMetrics() {
			scopeAttrs := sm.GetScope().GetAttributes()

			for _, m := range sm.GetMetrics() {
				name := truncateString(m.GetName())
				switch d := m.GetData().(type) {
				case *metricsv1.Metric_Gauge:
					points := d.Gauge.GetDataPoints()
					out = slices.Grow(out, len(points))
					for _, dp := range points {
						out = append(out, model.MetricPoint{
							Name:        name,
							ServiceName: serviceName,
							Attributes:  flattenAttrs(resAttrs, scopeAttrs, dp.GetAttributes()),
							Timestamp:   clampNano(dp.GetTimeUnixNano()),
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
							Timestamp:   clampNano(dp.GetTimeUnixNano()),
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
							Timestamp:   clampNano(dp.GetTimeUnixNano()),
							Value:       histogramPointValue(dp),
							Type:        model.MetricHistogram,
						})
					}
				case *metricsv1.Metric_ExponentialHistogram:
					points := d.ExponentialHistogram.GetDataPoints()
					out = slices.Grow(out, len(points))
					for _, dp := range points {
						out = append(out, model.MetricPoint{
							Name:        name,
							ServiceName: serviceName,
							Attributes:  flattenAttrs(resAttrs, scopeAttrs, dp.GetAttributes()),
							Timestamp:   clampNano(dp.GetTimeUnixNano()),
							Value:       expHistogramPointValue(dp),
							Type:        model.MetricHistogram,
						})
					}
				case *metricsv1.Metric_Summary:
					rejected += int64(len(d.Summary.GetDataPoints()))
				}
			}
		}
	}
	if rejected == 0 {
		return out, nil
	}
	return out, &collectormetricsv1.ExportMetricsPartialSuccess{
		RejectedDataPoints: rejected,
		ErrorMessage:       "Summary data points are unsupported",
	}
}

func extractServiceName(attrs []*commonv1.KeyValue) string {
	for _, kv := range attrs {
		if kv.GetKey() == "service.name" {
			if s := truncateString(anyValueToString(kv.GetValue())); s != "" {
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
	capHint := min(total, model.MaxAttrCount)
	out := make([]model.Attribute, 0, capHint)
	var seen map[string]struct{}
	if total > 16 {
		seen = make(map[string]struct{}, capHint)
	}

	// Walk highest-precedence levels (and later entries within a level) first so
	// truncation preserves span/log/datapoint attributes over resource attributes.
	for li := len(levels) - 1; li >= 0; li-- {
		lvl := levels[li]
		for i := len(lvl) - 1; i >= 0; i-- {
			kv := lvl[i]
			if kv == nil {
				continue
			}
			attr, ok := convertAttr(kv)
			if !ok {
				continue
			}
			if seen != nil {
				if _, dup := seen[attr.Key]; dup {
					continue
				}
				seen[attr.Key] = struct{}{}
			} else {
				dup := false
				for j := range out {
					if out[j].Key == attr.Key {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
			}
			out = append(out, attr)
			if len(out) == model.MaxAttrCount {
				slices.Reverse(out)
				return out
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Reverse(out)
	return out
}

func convertAttr(kv *commonv1.KeyValue) (model.Attribute, bool) {
	key := truncateString(kv.GetKey())
	val := kv.GetValue()
	if val == nil || val.GetValue() == nil {
		return model.StringAttr(key, ""), true
	}

	switch v := val.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return model.StringAttr(key, truncateString(v.StringValue)), true
	case *commonv1.AnyValue_IntValue:
		return model.IntAttr(key, v.IntValue), true
	case *commonv1.AnyValue_DoubleValue:
		return model.FloatAttr(key, v.DoubleValue), true
	case *commonv1.AnyValue_BoolValue:
		return model.BoolAttr(key, v.BoolValue), true
	case *commonv1.AnyValue_BytesValue:
		return model.StringAttr(key, truncateString(hex.EncodeToString(v.BytesValue))), true
	case *commonv1.AnyValue_ArrayValue, *commonv1.AnyValue_KvlistValue:
		return model.StringAttr(key, truncateString(anyValueToString(val))), true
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

func expHistogramPointValue(dp *metricsv1.ExponentialHistogramDataPoint) float64 {
	if dp == nil {
		return 0
	}
	if dp.Sum != nil {
		return dp.GetSum()
	}
	return float64(dp.GetCount())
}

func clampNano(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func clampSpanKind(k tracev1.Span_SpanKind) model.SpanKind {
	if k < 0 || k > tracev1.Span_SPAN_KIND_CONSUMER {
		return model.SpanKindUnspecified
	}
	return model.SpanKind(k)
}

func clampStatusCode(c tracev1.Status_StatusCode) model.StatusCode {
	if c < 0 || c > tracev1.Status_STATUS_CODE_ERROR {
		return model.StatusUnset
	}
	return model.StatusCode(c)
}

func clampSeverity(s logsv1.SeverityNumber) model.Severity {
	if s <= 0 {
		return model.SeverityUnspecified
	}
	if s > 24 {
		return model.SeverityFatal
	}
	return model.Severity(s)
}

func truncateString(s string) string {
	if len(s) > model.MaxStringLen {
		return s[:model.MaxStringLen]
	}
	return s
}
