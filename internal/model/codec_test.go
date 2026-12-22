package model

import (
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"
)

func sampleSpan() Span {
	tid, _ := ParseTraceID("0102030405060708090a0b0c0d0e0f10")
	sid, _ := ParseSpanID("1112131415161718")
	pid, _ := ParseSpanID("2122232425262728")
	return Span{
		TraceID:      tid,
		SpanID:       sid,
		ParentSpanID: pid,
		ServiceName:  "checkout",
		Name:         "POST /orders",
		StartTime:    1733400000000000000,
		EndTime:      1733400000125000000,
		Kind:         SpanKindServer,
		Status:       StatusError,
		StatusMsg:    "db timeout",
		Attributes: []Attribute{
			StringAttr("http.method", "POST"),
			IntAttr("http.status_code", 504),
			FloatAttr("db.pool.util", 0.92),
			BoolAttr("retry", true),
		},
	}
}

func TestSpanRoundTrip(t *testing.T) {
	want := sampleSpan()
	buf, err := EncodeSpan(nil, &want)
	if err != nil {
		t.Fatalf("EncodeSpan failed: %v", err)
	}

	rt, err := PeekRecordType(buf)
	if err != nil || rt != RecordSpan {
		t.Fatalf("PeekRecordType = (%v, %v), want (%v, nil)", rt, err, RecordSpan)
	}

	got, err := DecodeSpan(buf)
	if err != nil {
		t.Fatalf("DecodeSpan failed: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestLogRoundTrip(t *testing.T) {
	tid, _ := ParseTraceID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	sid, _ := ParseSpanID("bbbbbbbbbbbbbbbb")
	want := LogRecord{
		Timestamp:    1733400001000000000,
		ObservedTime: 1733400001005000000,
		TraceID:      tid,
		SpanID:       sid,
		ServiceName:  "payments",
		Severity:     SeverityError,
		SeverityText: "ERROR",
		Body:         "card declined for order 42",
		Attributes: []Attribute{
			StringAttr("provider", "stripe"),
			IntAttr("attempt", 3),
			BoolAttr("retriable", false),
		},
	}

	buf, err := EncodeLog(nil, &want)
	if err != nil {
		t.Fatalf("EncodeLog failed: %v", err)
	}

	rt, err := PeekRecordType(buf)
	if err != nil || rt != RecordLog {
		t.Fatalf("PeekRecordType = (%v, %v), want (%v, nil)", rt, err, RecordLog)
	}

	got, err := DecodeLog(buf)
	if err != nil {
		t.Fatalf("DecodeLog failed: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestMetricRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		val  float64
	}{
		{name: "normal", val: 42.75},
		{name: "neg-zero", val: math.Copysign(0, -1)},
		{name: "pos-inf", val: math.Inf(1)},
		{name: "neg-inf", val: math.Inf(-1)},
		{name: "nan", val: math.NaN()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := MetricPoint{
				Timestamp:   1733400002000000000,
				Name:        "http.server.duration",
				ServiceName: "gateway",
				Type:        MetricGauge,
				Value:       tc.val,
				Attributes: []Attribute{
					StringAttr("route", "/api/v1/search"),
					FloatAttr("sample", tc.val),
				},
			}

			buf, err := EncodeMetric(nil, &want)
			if err != nil {
				t.Fatalf("EncodeMetric failed: %v", err)
			}

			rt, err := PeekRecordType(buf)
			if err != nil || rt != RecordMetric {
				t.Fatalf("PeekRecordType = (%v, %v), want (%v, nil)", rt, err, RecordMetric)
			}

			got, err := DecodeMetric(buf)
			if err != nil {
				t.Fatalf("DecodeMetric failed: %v", err)
			}
			if math.Float64bits(got.Value) != math.Float64bits(want.Value) {
				t.Fatalf("value bits = %x, want %x", math.Float64bits(got.Value), math.Float64bits(want.Value))
			}
			if math.Float64bits(got.Attributes[1].FltVal) != math.Float64bits(want.Attributes[1].FltVal) {
				t.Fatalf("attr float bits mismatch")
			}
			got.Value, want.Value = 0, 0
			got.Attributes[1].FltVal, want.Attributes[1].FltVal = 0, 0
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
			}
		})
	}
}

func TestDecodeTruncated(t *testing.T) {
	span := sampleSpan()
	encoded, err := EncodeSpan(nil, &span)
	if err != nil {
		t.Fatalf("EncodeSpan failed: %v", err)
	}

	for i := 0; i < len(encoded); i++ {
		if _, err := DecodeSpan(encoded[:i]); !errors.Is(err, ErrTruncated) {
			t.Fatalf("DecodeSpan(encoded[:%d]) err = %v, want %v", i, err, ErrTruncated)
		}
	}
}

func TestDecodeHugeLengthPrefix(t *testing.T) {
	empty := Span{}
	base, err := EncodeSpan(nil, &empty)
	if err != nil {
		t.Fatalf("EncodeSpan failed: %v", err)
	}

	badString := append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(badString[52:56], 0xFFFFFFFF)
	if _, err := DecodeSpan(badString); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("huge string len err = %v, want %v", err, ErrLimitExceeded)
	}

	badAttrs := append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(badAttrs[64:68], 0xFFFFFFFF)
	if _, err := DecodeSpan(badAttrs); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("huge attr count err = %v, want %v", err, ErrLimitExceeded)
	}
}

func TestEmptyAndUnicodeStrings(t *testing.T) {
	want := Span{
		ServiceName: "",
		Name:        "GET /api/café",
		StatusMsg:   "timeout: 東京",
		Attributes: []Attribute{
			StringAttr("", ""),
			StringAttr("user.city", "München"),
		},
	}

	buf, err := EncodeSpan(nil, &want)
	if err != nil {
		t.Fatalf("EncodeSpan failed: %v", err)
	}
	got, err := DecodeSpan(buf)
	if err != nil {
		t.Fatalf("DecodeSpan failed: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func FuzzDecodeSpan(f *testing.F) {
	span := sampleSpan()
	if seed, err := EncodeSpan(nil, &span); err == nil {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Add([]byte{CodecVersion, byte(RecordSpan)})

	f.Fuzz(func(t *testing.T, data []byte) {
		s, err := DecodeSpan(data)
		if err != nil {
			return
		}
		reencoded, err := EncodeSpan(nil, &s)
		if err != nil {
			t.Fatalf("re-encoding decoded span failed: %v", err)
		}
		s2, err := DecodeSpan(reencoded)
		if err != nil {
			t.Fatalf("re-decoding span failed: %v", err)
		}
		if len(s.Attributes) != len(s2.Attributes) || s.Name != s2.Name || s.ServiceName != s2.ServiceName {
			t.Fatalf("fuzz round-trip mismatch")
		}
	})
}

func BenchmarkEncodeSpan(b *testing.B) {
	span := sampleSpan()
	buf := make([]byte, 0, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		buf, err = EncodeSpan(buf[:0], &span)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestSpanEventsAndLinksRoundTrip(t *testing.T) {
	linkTID, _ := ParseTraceID("f0e1d2c3b4a5968778695a4b3c2d1e0f")
	linkSID, _ := ParseSpanID("8877665544332211")

	want := sampleSpan()
	want.Events = []SpanEvent{
		{
			Name:      "exception",
			Timestamp: 1733400000050000000,
			Attributes: []Attribute{
				StringAttr("exception.type", "net.OpError"),
				BoolAttr("exception.escaped", true),
			},
		},
		{
			Name:      "retry.scheduled",
			Timestamp: 1733400000075000000,
		},
	}
	want.Links = []SpanLink{
		{
			TraceID:    linkTID,
			SpanID:     linkSID,
			TraceState: "rojo=00f067aa0ba902b7",
			Attributes: []Attribute{IntAttr("batch.index", 2)},
		},
	}

	encoded, err := EncodeSpan(nil, &want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSpan(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}

	baseOnly := sampleSpan()
	baseEncoded, err := EncodeSpan(nil, &baseOnly)
	if err != nil {
		t.Fatal(err)
	}
	for i := len(baseEncoded) + 1; i < len(encoded); i++ {
		if _, err := DecodeSpan(encoded[:i]); !errors.Is(err, ErrTruncated) {
			t.Fatalf("DecodeSpan(encoded[:%d]) = %v, want %v", i, err, ErrTruncated)
		}
	}
	if _, err := DecodeSpan(append(append([]byte(nil), encoded...), 0x99)); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("expected ErrTrailingBytes, got %v", err)
	}

	tooMany := sampleSpan()
	tooMany.Events = make([]SpanEvent, MaxEventCount+1)
	if _, err := EncodeSpan(nil, &tooMany); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded for events, got %v", err)
	}
	tooMany = sampleSpan()
	tooMany.Links = make([]SpanLink, MaxLinkCount+1)
	if _, err := EncodeSpan(nil, &tooMany); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded for links, got %v", err)
	}

	eventsOnly := sampleSpan()
	eventsOnly.Events = want.Events[:1]
	evBytes, err := EncodeSpan(nil, &eventsOnly)
	if err != nil {
		t.Fatal(err)
	}
	if gotEv, err := DecodeSpan(evBytes); err != nil || !reflect.DeepEqual(gotEv, eventsOnly) {
		t.Fatalf("events-only mismatch: %v %+v", err, gotEv)
	}

	linksOnly := sampleSpan()
	linksOnly.Links = want.Links
	lkBytes, err := EncodeSpan(nil, &linksOnly)
	if err != nil {
		t.Fatal(err)
	}
	if gotLk, err := DecodeSpan(lkBytes); err != nil || !reflect.DeepEqual(gotLk, linksOnly) {
		t.Fatalf("links-only mismatch: %v %+v", err, gotLk)
	}
}

func TestSpanDurationNanosClampsOverflow(t *testing.T) {
	s := Span{StartTime: math.MinInt64, EndTime: 1}
	if got := s.DurationNanos(); got != math.MaxInt64 {
		t.Fatalf("DurationNanos() = %d, want math.MaxInt64", got)
	}
}
