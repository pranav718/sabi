package model

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
)

var (
	ErrInvalidTraceID = errors.New("model: invalid trace id")
	ErrInvalidSpanID  = errors.New("model: invalid span id")
)

type TraceID [16]byte

func (id TraceID) IsZero() bool {
	return id == (TraceID{})
}

func (id TraceID) String() string {
	return hex.EncodeToString(id[:])
}

func ParseTraceID(s string) (TraceID, error) {
	var id TraceID
	if len(s) != 32 {
		return id, fmt.Errorf("%w: expected 32 hex chars, got %d", ErrInvalidTraceID, len(s))
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return TraceID{}, fmt.Errorf("%w: %v", ErrInvalidTraceID, err)
	}
	return id, nil
}

type SpanID [8]byte

func (id SpanID) IsZero() bool {
	return id == (SpanID{})
}

func (id SpanID) String() string {
	return hex.EncodeToString(id[:])
}

func ParseSpanID(s string) (SpanID, error) {
	var id SpanID
	if len(s) != 16 {
		return id, fmt.Errorf("%w: expected 16 hex chars, got %d", ErrInvalidSpanID, len(s))
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return SpanID{}, fmt.Errorf("%w: %v", ErrInvalidSpanID, err)
	}
	return id, nil
}

type AttrType uint8

const (
	AttrString AttrType = 1
	AttrInt    AttrType = 2
	AttrFloat  AttrType = 3
	AttrBool   AttrType = 4
)

type Attribute struct {
	Key     string
	StrVal  string
	IntVal  int64
	FltVal  float64
	Type    AttrType
	BoolVal bool
}

func StringAttr(key, val string) Attribute {
	return Attribute{Key: key, Type: AttrString, StrVal: val}
}

func IntAttr(key string, val int64) Attribute {
	return Attribute{Key: key, Type: AttrInt, IntVal: val}
}

func FloatAttr(key string, val float64) Attribute {
	return Attribute{Key: key, Type: AttrFloat, FltVal: val}
}

func BoolAttr(key string, val bool) Attribute {
	return Attribute{Key: key, Type: AttrBool, BoolVal: val}
}

func FindAttr(attrs []Attribute, key string) (Attribute, bool) {
	for i := range attrs {
		if attrs[i].Key == key {
			return attrs[i], true
		}
	}
	return Attribute{}, false
}

type SpanKind uint8

const (
	SpanKindUnspecified SpanKind = 0
	SpanKindInternal    SpanKind = 1
	SpanKindServer      SpanKind = 2
	SpanKindClient      SpanKind = 3
	SpanKindProducer    SpanKind = 4
	SpanKindConsumer    SpanKind = 5
)

func (k SpanKind) String() string {
	switch k {
	case SpanKindInternal:
		return "internal"
	case SpanKindServer:
		return "server"
	case SpanKindClient:
		return "client"
	case SpanKindProducer:
		return "producer"
	case SpanKindConsumer:
		return "consumer"
	default:
		return "unspecified"
	}
}

type StatusCode uint8

const (
	StatusUnset StatusCode = 0
	StatusOk    StatusCode = 1
	StatusError StatusCode = 2
)

func (s StatusCode) String() string {
	switch s {
	case StatusOk:
		return "ok"
	case StatusError:
		return "error"
	default:
		return "unset"
	}
}

type SpanEvent struct {
	Name       string
	Timestamp  int64
	Attributes []Attribute
}

type SpanLink struct {
	TraceID    TraceID
	SpanID     SpanID
	TraceState string
	Attributes []Attribute
}

type Span struct {
	ServiceName  string
	Name         string
	StatusMsg    string
	Attributes   []Attribute
	Events       []SpanEvent
	Links        []SpanLink
	StartTime    int64
	EndTime      int64
	TraceID      TraceID
	SpanID       SpanID
	ParentSpanID SpanID
	Kind         SpanKind
	Status       StatusCode
}

func (s *Span) DurationNanos() int64 {
	if s.EndTime <= s.StartTime {
		return 0
	}
	d := uint64(s.EndTime) - uint64(s.StartTime)
	if d > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(d)
}

type Severity uint8

const (
	SeverityUnspecified Severity = 0
	SeverityTrace       Severity = 1
	SeverityDebug       Severity = 5
	SeverityInfo        Severity = 9
	SeverityWarn        Severity = 13
	SeverityError       Severity = 17
	SeverityFatal       Severity = 21
)

func (s Severity) String() string {
	switch {
	case s >= SeverityFatal:
		return "FATAL"
	case s >= SeverityError:
		return "ERROR"
	case s >= SeverityWarn:
		return "WARN"
	case s >= SeverityInfo:
		return "INFO"
	case s >= SeverityDebug:
		return "DEBUG"
	case s >= SeverityTrace:
		return "TRACE"
	default:
		return "UNSPECIFIED"
	}
}

type LogRecord struct {
	ServiceName  string
	SeverityText string
	Body         string
	Attributes   []Attribute
	Timestamp    int64
	ObservedTime int64
	TraceID      TraceID
	SpanID       SpanID
	Severity     Severity
}

type MetricType uint8

const (
	MetricTypeUnspecified MetricType = 0
	MetricGauge           MetricType = 1
	MetricSum             MetricType = 2
	MetricHistogram       MetricType = 3
)

func (m MetricType) String() string {
	switch m {
	case MetricGauge:
		return "gauge"
	case MetricSum:
		return "sum"
	case MetricHistogram:
		return "histogram"
	default:
		return "unspecified"
	}
}

type MetricPoint struct {
	Name        string
	ServiceName string
	Attributes  []Attribute
	Timestamp   int64
	Value       float64
	Type        MetricType
}
