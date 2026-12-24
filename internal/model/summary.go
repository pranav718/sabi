package model

import "math"

const (
	DefaultSummaryRelError = 0.05
	MinSummaryRelError     = 1e-4
)

// HistBin stores the span count for a single log-histogram bucket.
// Bucket -1 represents [0, 0]; bucket b >= 0 covers [(1+r)^b, (1+r)^(b+1)).
type HistBin struct {
	Bucket int32 `json:"b"`
	Count  int   `json:"c"`
}

// SummaryBucket holds minute-aligned exact rollups and a log-histogram for a
// (MinuteNS, Service, Name, Routes, Status) group of omitted routine spans.
type SummaryBucket struct {
	MinuteNS      int64      `json:"minute_ns"`
	Service       string     `json:"service"`
	Name          string     `json:"name"`
	Routes        []string   `json:"routes,omitempty"`
	Status        StatusCode `json:"status"`
	SpanCount     int        `json:"span_count"`
	DurationSumNS float64    `json:"duration_sum_ns"`
	DurationMinNS int64      `json:"duration_min_ns"`
	DurationMaxNS int64      `json:"duration_max_ns"`
	HistBins      []HistBin  `json:"hist_bins,omitempty"`
}

// SummaryData is the read-only view of an archive summary consumed by query execution.
type SummaryData struct {
	WindowStart    int64
	WindowEnd      int64
	RelError       float64
	DroppedTraces  int
	HasDroppedLogs bool
	Buckets        []SummaryBucket
}

// HistBinBounds returns the inclusive lower and upper bounds for bucket b.
// Bucket -1 is [0, 0]; bucket b >= 0 covers [(1+relError)^b, (1+relError)^(b+1)].
func HistBinBounds(bucket int32, relError float64) (lo, hi float64) {
	if bucket < 0 {
		return 0, 0
	}
	base := 1.0 + relError
	return math.Pow(base, float64(bucket)), math.Pow(base, float64(bucket+1))
}

// HistBinIndex maps a non-negative duration (in nanoseconds) to its log-histogram bucket
// such that HistBinBounds(b, relError) strictly satisfies lo <= float64(d) <= hi.
func HistBinIndex(d int64, relError float64) int32 {
	if d <= 0 {
		return -1
	}
	x := float64(d)
	base := 1.0 + relError
	raw := math.Floor(math.Log(x) / math.Log(base))
	if raw < 0 {
		raw = 0
	}
	if raw > float64(math.MaxInt32-4) {
		raw = float64(math.MaxInt32 - 4)
	}
	b := int32(raw)
	lo, hi := HistBinBounds(b, relError)
	for steps := 0; steps < 4 && b > 0 && x < lo; steps++ {
		b--
		lo, hi = HistBinBounds(b, relError)
	}
	for steps := 0; steps < 4 && x >= hi; steps++ {
		nextLo, nextHi := HistBinBounds(b+1, relError)
		if x < nextLo {
			break
		}
		b++
		lo, hi = nextLo, nextHi
	}
	if x > hi {
		b++
	}
	return b
}
