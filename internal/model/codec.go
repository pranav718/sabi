package model

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	CodecVersion uint8 = 1

	MaxStringLen  = 1 << 20
	MaxAttrCount  = 1024
	MaxEventCount = 4096
	MaxLinkCount  = 1024

	minEncodedAttrBytes  = 6
	minEncodedEventBytes = 16
	minEncodedLinkBytes  = 32
)

type RecordType uint8

const (
	RecordSpan   RecordType = 1
	RecordLog    RecordType = 2
	RecordMetric RecordType = 3
)

var (
	ErrNilRecord            = errors.New("model: nil record")
	ErrTruncated            = errors.New("model: truncated binary payload")
	ErrUnsupportedVersion   = errors.New("model: unsupported codec version")
	ErrUnexpectedRecordType = errors.New("model: unexpected record type")
	ErrInvalidAttrType      = errors.New("model: invalid attribute type")
	ErrInvalidBool          = errors.New("model: invalid boolean byte")
	ErrLimitExceeded        = errors.New("model: length limit exceeded")
	ErrTrailingBytes        = errors.New("model: trailing bytes after payload")
)

func PeekRecordType(data []byte) (RecordType, error) {
	if len(data) < 2 {
		return 0, ErrTruncated
	}
	if data[0] != CodecVersion {
		return 0, fmt.Errorf("%w: %d", ErrUnsupportedVersion, data[0])
	}
	rt := RecordType(data[1])
	switch rt {
	case RecordSpan, RecordLog, RecordMetric:
		return rt, nil
	default:
		return 0, fmt.Errorf("%w: %d", ErrUnexpectedRecordType, data[1])
	}
}

func EncodeSpan(dst []byte, s *Span) ([]byte, error) {
	if s == nil {
		return dst, ErrNilRecord
	}
	origLen := len(dst)

	dst = append(dst, CodecVersion, byte(RecordSpan))
	dst = append(dst, s.TraceID[:]...)
	dst = append(dst, s.SpanID[:]...)
	dst = append(dst, s.ParentSpanID[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(s.StartTime))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(s.EndTime))
	dst = append(dst, byte(s.Kind), byte(s.Status))

	var err error
	if dst, err = appendString(dst, s.ServiceName); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendString(dst, s.Name); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendString(dst, s.StatusMsg); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendAttrs(dst, s.Attributes); err != nil {
		return dst[:origLen], err
	}
	if len(s.Events) > 0 || len(s.Links) > 0 {
		if dst, err = appendSpanEvents(dst, s.Events); err != nil {
			return dst[:origLen], err
		}
		if dst, err = appendSpanLinks(dst, s.Links); err != nil {
			return dst[:origLen], err
		}
	}
	return dst, nil
}

func DecodeSpan(data []byte) (Span, error) {
	var s Span
	d := decoder{buf: data}

	if err := d.readHeader(RecordSpan); err != nil {
		return s, err
	}
	if err := d.readFixed(s.TraceID[:]); err != nil {
		return s, err
	}
	if err := d.readFixed(s.SpanID[:]); err != nil {
		return s, err
	}
	if err := d.readFixed(s.ParentSpanID[:]); err != nil {
		return s, err
	}

	start, err := d.readUint64()
	if err != nil {
		return s, err
	}
	end, err := d.readUint64()
	if err != nil {
		return s, err
	}
	kind, err := d.readByte()
	if err != nil {
		return s, err
	}
	status, err := d.readByte()
	if err != nil {
		return s, err
	}

	s.StartTime = int64(start)
	s.EndTime = int64(end)
	s.Kind = SpanKind(kind)
	s.Status = StatusCode(status)

	if s.ServiceName, err = d.readString(); err != nil {
		return Span{}, err
	}
	if s.Name, err = d.readString(); err != nil {
		return Span{}, err
	}
	if s.StatusMsg, err = d.readString(); err != nil {
		return Span{}, err
	}
	if s.Attributes, err = d.readAttrs(); err != nil {
		return Span{}, err
	}
	if d.remaining() == 0 {
		return s, nil
	}
	if s.Events, err = d.readSpanEvents(); err != nil {
		return Span{}, err
	}
	if s.Links, err = d.readSpanLinks(); err != nil {
		return Span{}, err
	}
	if d.remaining() != 0 {
		return Span{}, ErrTrailingBytes
	}
	return s, nil
}

func EncodeLog(dst []byte, l *LogRecord) ([]byte, error) {
	if l == nil {
		return dst, ErrNilRecord
	}
	origLen := len(dst)

	dst = append(dst, CodecVersion, byte(RecordLog))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(l.Timestamp))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(l.ObservedTime))
	dst = append(dst, l.TraceID[:]...)
	dst = append(dst, l.SpanID[:]...)
	dst = append(dst, byte(l.Severity))

	var err error
	if dst, err = appendString(dst, l.ServiceName); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendString(dst, l.SeverityText); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendString(dst, l.Body); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendAttrs(dst, l.Attributes); err != nil {
		return dst[:origLen], err
	}
	return dst, nil
}

func DecodeLog(data []byte) (LogRecord, error) {
	var l LogRecord
	d := decoder{buf: data}

	if err := d.readHeader(RecordLog); err != nil {
		return l, err
	}

	ts, err := d.readUint64()
	if err != nil {
		return l, err
	}
	obs, err := d.readUint64()
	if err != nil {
		return l, err
	}
	if err := d.readFixed(l.TraceID[:]); err != nil {
		return l, err
	}
	if err := d.readFixed(l.SpanID[:]); err != nil {
		return l, err
	}
	sev, err := d.readByte()
	if err != nil {
		return l, err
	}

	l.Timestamp = int64(ts)
	l.ObservedTime = int64(obs)
	l.Severity = Severity(sev)

	if l.ServiceName, err = d.readString(); err != nil {
		return LogRecord{}, err
	}
	if l.SeverityText, err = d.readString(); err != nil {
		return LogRecord{}, err
	}
	if l.Body, err = d.readString(); err != nil {
		return LogRecord{}, err
	}
	if l.Attributes, err = d.readAttrs(); err != nil {
		return LogRecord{}, err
	}
	if d.remaining() != 0 {
		return LogRecord{}, ErrTrailingBytes
	}
	return l, nil
}

func EncodeMetric(dst []byte, m *MetricPoint) ([]byte, error) {
	if m == nil {
		return dst, ErrNilRecord
	}
	origLen := len(dst)

	dst = append(dst, CodecVersion, byte(RecordMetric))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(m.Timestamp))
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(m.Value))
	dst = append(dst, byte(m.Type))

	var err error
	if dst, err = appendString(dst, m.Name); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendString(dst, m.ServiceName); err != nil {
		return dst[:origLen], err
	}
	if dst, err = appendAttrs(dst, m.Attributes); err != nil {
		return dst[:origLen], err
	}
	return dst, nil
}

func DecodeMetric(data []byte) (MetricPoint, error) {
	var m MetricPoint
	d := decoder{buf: data}

	if err := d.readHeader(RecordMetric); err != nil {
		return m, err
	}

	ts, err := d.readUint64()
	if err != nil {
		return m, err
	}
	valBits, err := d.readUint64()
	if err != nil {
		return m, err
	}
	mt, err := d.readByte()
	if err != nil {
		return m, err
	}

	m.Timestamp = int64(ts)
	m.Value = math.Float64frombits(valBits)
	m.Type = MetricType(mt)

	if m.Name, err = d.readString(); err != nil {
		return MetricPoint{}, err
	}
	if m.ServiceName, err = d.readString(); err != nil {
		return MetricPoint{}, err
	}
	if m.Attributes, err = d.readAttrs(); err != nil {
		return MetricPoint{}, err
	}
	if d.remaining() != 0 {
		return MetricPoint{}, ErrTrailingBytes
	}
	return m, nil
}

func appendString(dst []byte, s string) ([]byte, error) {
	if len(s) > MaxStringLen {
		return dst, fmt.Errorf("%w: string length %d exceeds max %d", ErrLimitExceeded, len(s), MaxStringLen)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
	dst = append(dst, s...)
	return dst, nil
}

func appendAttrs(dst []byte, attrs []Attribute) ([]byte, error) {
	if len(attrs) > MaxAttrCount {
		return dst, fmt.Errorf("%w: attribute count %d exceeds max %d", ErrLimitExceeded, len(attrs), MaxAttrCount)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(attrs)))

	var err error
	for i := range attrs {
		a := &attrs[i]
		if dst, err = appendString(dst, a.Key); err != nil {
			return dst, err
		}
		dst = append(dst, byte(a.Type))
		switch a.Type {
		case AttrString:
			if dst, err = appendString(dst, a.StrVal); err != nil {
				return dst, err
			}
		case AttrInt:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.IntVal))
		case AttrFloat:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(a.FltVal))
		case AttrBool:
			if a.BoolVal {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		default:
			return dst, fmt.Errorf("%w: %d", ErrInvalidAttrType, a.Type)
		}
	}
	return dst, nil
}

type decoder struct {
	buf []byte
	pos int
}

func (d *decoder) remaining() int {
	return len(d.buf) - d.pos
}

func (d *decoder) readHeader(expected RecordType) error {
	ver, err := d.readByte()
	if err != nil {
		return err
	}
	if ver != CodecVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, ver)
	}
	rt, err := d.readByte()
	if err != nil {
		return err
	}
	if RecordType(rt) != expected {
		return fmt.Errorf("%w: got %d, want %d", ErrUnexpectedRecordType, rt, expected)
	}
	return nil
}

func (d *decoder) readByte() (byte, error) {
	if d.remaining() < 1 {
		return 0, ErrTruncated
	}
	b := d.buf[d.pos]
	d.pos++
	return b, nil
}

func (d *decoder) readFixed(dst []byte) error {
	if d.remaining() < len(dst) {
		return ErrTruncated
	}
	copy(dst, d.buf[d.pos:d.pos+len(dst)])
	d.pos += len(dst)
	return nil
}

func (d *decoder) readUint32() (uint32, error) {
	if d.remaining() < 4 {
		return 0, ErrTruncated
	}
	v := binary.LittleEndian.Uint32(d.buf[d.pos : d.pos+4])
	d.pos += 4
	return v, nil
}

func (d *decoder) readUint64() (uint64, error) {
	if d.remaining() < 8 {
		return 0, ErrTruncated
	}
	v := binary.LittleEndian.Uint64(d.buf[d.pos : d.pos+8])
	d.pos += 8
	return v, nil
}

func (d *decoder) readString() (string, error) {
	n, err := d.readUint32()
	if err != nil {
		return "", err
	}
	if n > MaxStringLen {
		return "", fmt.Errorf("%w: string length %d exceeds max %d", ErrLimitExceeded, n, MaxStringLen)
	}
	if int(n) > d.remaining() {
		return "", ErrTruncated
	}
	if n == 0 {
		return "", nil
	}
	s := string(d.buf[d.pos : d.pos+int(n)])
	d.pos += int(n)
	return s, nil
}

func (d *decoder) readAttrs() ([]Attribute, error) {
	count, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	if count > MaxAttrCount {
		return nil, fmt.Errorf("%w: attribute count %d exceeds max %d", ErrLimitExceeded, count, MaxAttrCount)
	}
	if count == 0 {
		return nil, nil
	}
	if uint64(count)*minEncodedAttrBytes > uint64(d.remaining()) {
		return nil, ErrTruncated
	}

	attrs := make([]Attribute, count)
	for i := range attrs {
		key, err := d.readString()
		if err != nil {
			return nil, err
		}
		typ, err := d.readByte()
		if err != nil {
			return nil, err
		}
		attrs[i].Key = key
		attrs[i].Type = AttrType(typ)
		switch AttrType(typ) {
		case AttrString:
			val, err := d.readString()
			if err != nil {
				return nil, err
			}
			attrs[i].StrVal = val
		case AttrInt:
			v, err := d.readUint64()
			if err != nil {
				return nil, err
			}
			attrs[i].IntVal = int64(v)
		case AttrFloat:
			v, err := d.readUint64()
			if err != nil {
				return nil, err
			}
			attrs[i].FltVal = math.Float64frombits(v)
		case AttrBool:
			b, err := d.readByte()
			if err != nil {
				return nil, err
			}
			if b != 0 && b != 1 {
				return nil, fmt.Errorf("%w: %d", ErrInvalidBool, b)
			}
			attrs[i].BoolVal = b == 1
		default:
			return nil, fmt.Errorf("%w: %d", ErrInvalidAttrType, typ)
		}
	}
	return attrs, nil
}

func appendSpanEvents(dst []byte, events []SpanEvent) ([]byte, error) {
	if len(events) > MaxEventCount {
		return dst, fmt.Errorf("%w: event count %d exceeds max %d", ErrLimitExceeded, len(events), MaxEventCount)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(events)))
	var err error
	for i := range events {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(events[i].Timestamp))
		if dst, err = appendString(dst, events[i].Name); err != nil {
			return dst, err
		}
		if dst, err = appendAttrs(dst, events[i].Attributes); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func appendSpanLinks(dst []byte, links []SpanLink) ([]byte, error) {
	if len(links) > MaxLinkCount {
		return dst, fmt.Errorf("%w: link count %d exceeds max %d", ErrLimitExceeded, len(links), MaxLinkCount)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(links)))
	var err error
	for i := range links {
		dst = append(dst, links[i].TraceID[:]...)
		dst = append(dst, links[i].SpanID[:]...)
		if dst, err = appendString(dst, links[i].TraceState); err != nil {
			return dst, err
		}
		if dst, err = appendAttrs(dst, links[i].Attributes); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (d *decoder) readSpanEvents() ([]SpanEvent, error) {
	count, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	if count > MaxEventCount {
		return nil, fmt.Errorf("%w: event count %d exceeds max %d", ErrLimitExceeded, count, MaxEventCount)
	}
	if count == 0 {
		return nil, nil
	}
	if uint64(count)*minEncodedEventBytes > uint64(d.remaining()) {
		return nil, ErrTruncated
	}
	events := make([]SpanEvent, count)
	for i := range events {
		ts, err := d.readUint64()
		if err != nil {
			return nil, err
		}
		name, err := d.readString()
		if err != nil {
			return nil, err
		}
		attrs, err := d.readAttrs()
		if err != nil {
			return nil, err
		}
		events[i] = SpanEvent{Name: name, Timestamp: int64(ts), Attributes: attrs}
	}
	return events, nil
}

func (d *decoder) readSpanLinks() ([]SpanLink, error) {
	count, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	if count > MaxLinkCount {
		return nil, fmt.Errorf("%w: link count %d exceeds max %d", ErrLimitExceeded, count, MaxLinkCount)
	}
	if count == 0 {
		return nil, nil
	}
	if uint64(count)*minEncodedLinkBytes > uint64(d.remaining()) {
		return nil, ErrTruncated
	}
	links := make([]SpanLink, count)
	for i := range links {
		if err := d.readFixed(links[i].TraceID[:]); err != nil {
			return nil, err
		}
		if err := d.readFixed(links[i].SpanID[:]); err != nil {
			return nil, err
		}
		state, err := d.readString()
		if err != nil {
			return nil, err
		}
		attrs, err := d.readAttrs()
		if err != nil {
			return nil, err
		}
		links[i].TraceState = state
		links[i].Attributes = attrs
	}
	return links, nil
}
