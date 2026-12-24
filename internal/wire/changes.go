package wire

import "github.com/pranav718/sabi/internal/trace"

type ChangeWindow struct {
	StartNS   string `json:"start_ns"`
	SplitNS   string `json:"split_ns"`
	EndNS     string `json:"end_ns"`
	Included  int    `json:"included"`
	Excluded  int    `json:"excluded"`
	Total     int    `json:"total"`
	Truncated bool   `json:"truncated"`
}

type ChangeSummary struct {
	Kind             string            `json:"kind"`
	Path             []trace.Operation `json:"path"`
	PreviousRequests int               `json:"previous_requests"`
	RecentRequests   int               `json:"recent_requests"`
	Before           int64             `json:"before"`
	After            int64             `json:"after"`
	Unit             string            `json:"unit"`
	Example          string            `json:"example_trace_id"`
}

type Change struct {
	ChangeSummary
	Pattern     string `json:"pattern,omitempty"`
	FromVersion string `json:"from_version,omitempty"`
	ToVersion   string `json:"to_version,omitempty"`
}

type ChangeReport struct {
	ChangeWindow
	Changes []Change `json:"changes"`
}
