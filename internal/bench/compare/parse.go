package compare

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

func decodeJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("unexpected trailing JSON token")
		}
		return nil, fmt.Errorf("trailing JSON data: %w", err)
	}
	return v, nil
}

func getField(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

func asMap(v any) (map[string]any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected object, got %T", v)
	}
	return m, nil
}

func asSlice(v any) ([]any, error) {
	s, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("expected array, got %T", v)
	}
	return s, nil
}

func stringOrNumber(v any) (string, *float64, error) {
	switch x := v.(type) {
	case string:
		return x, nil, nil
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return "", nil, err
		}
		return "", &f, nil
	case float64:
		return "", &x, nil
	case float32:
		f := float64(x)
		return "", &f, nil
	case int:
		f := float64(x)
		return "", &f, nil
	case int64:
		f := float64(x)
		return "", &f, nil
	case nil:
		return "", nil, fmt.Errorf("missing value")
	default:
		return "", nil, fmt.Errorf("expected string or number, got %T", v)
	}
}

func asString(v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("expected string, got %T", v)
	}
	return s, nil
}

func asStringField(m map[string]any, keys ...string) (string, error) {
	v := getField(m, keys...)
	if v == nil {
		return "", fmt.Errorf("missing %s", strings.Join(keys, "/"))
	}
	return asString(v)
}

func asInt64(v any) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("missing integer")
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, nil
		}
		s = x.String()
	case float64:
		if x != math.Trunc(x) {
			return 0, fmt.Errorf("non-integer number %v", x)
		}
		return int64(x), nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	default:
		return 0, fmt.Errorf("expected integer, got %T", v)
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f != math.Trunc(f) {
		return 0, fmt.Errorf("invalid integer %q", s)
	}
	return int64(f), nil
}

func asInt64Field(m map[string]any, keys ...string) (int64, error) {
	v := getField(m, keys...)
	if v == nil {
		return 0, fmt.Errorf("missing %s", strings.Join(keys, "/"))
	}
	return asInt64(v)
}

func asFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case json.Number:
		return x.Float64()
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return 0, fmt.Errorf("invalid number %q", x)
		}
		return f, nil
	default:
		return 0, fmt.Errorf("expected number, got %T", v)
	}
}

func asInt64Value(v any, what string) (int64, error) {
	f, err := asFloat64(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", what, err)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f < math.MinInt64 || f > math.MaxInt64 {
		return 0, fmt.Errorf("%s: non-integer value %v", what, f)
	}
	return int64(f), nil
}

// otlpAnyValueString returns the string value of an OTLP AnyValue object.
func otlpAnyValueString(v any) (string, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		return "", false
	}
	for _, key := range []string{"stringValue", "string_value"} {
		if s, ok := m[key].(string); ok {
			return s, true
		}
	}
	return "", false
}

// otlpAttributesService extracts service.name from an OTLP attributes array.
func otlpAttributesService(v any) (string, bool) {
	arr, ok := v.([]any)
	if !ok {
		return "", false
	}
	for _, item := range arr {
		kv, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := kv["key"].(string)
		if key == "service.name" {
			return otlpAnyValueString(kv["value"])
		}
	}
	return "", false
}
