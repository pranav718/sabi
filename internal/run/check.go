package run

import (
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

func ReadSummary(r io.Reader) (Summary, error) {
	const limit = 256 << 10
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return Summary{}, err
	}
	if len(data) > limit {
		return Summary{}, errors.New("summary exceeds 256 KiB")
	}
	var in struct {
		Summary
		ExitCode   *int  `json:"exit_code"`
		Incomplete *bool `json:"incomplete"`
		Operations []struct {
			Operation
			Errors  *int64 `json:"errors"`
			TotalNS *int64 `json:"total_ns"`
		} `json:"operations"`
	}
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil {
		return Summary{}, fmt.Errorf("invalid run summary: %w", err)
	}
	s := in.Summary
	switch {
	case s.Version != 1:
		return Summary{}, fmt.Errorf("unsupported summary version %d", s.Version)
	case in.ExitCode == nil || in.Incomplete == nil:
		return Summary{}, errors.New("missing capture status")
	case *in.ExitCode != 0:
		return Summary{}, fmt.Errorf("captured command exited with status %d", *in.ExitCode)
	case *in.Incomplete || s.Roots <= 0:
		return Summary{}, errors.New("incomplete capture or no root spans")
	case strings.TrimSpace(s.Workload) == "" || len(s.Workload) > 128 || len(s.Revision) > 128:
		return Summary{}, errors.New("invalid workload or revision")
	case s.Roots > s.Spans || s.Logs < 0 || s.Metrics < 0 || len(in.Operations) > maxOperations:
		return Summary{}, errors.New("invalid capture counts")
	}
	remaining := s.Spans
	seen := make(map[string]bool, len(in.Operations))
	for i, op := range in.Operations {
		id, err := hex.DecodeString(op.ID)
		if err != nil || len(id) != 16 || op.ID != strings.ToLower(op.ID) || seen[op.ID] {
			return Summary{}, fmt.Errorf("invalid or duplicate operation ID at index %d", i)
		}
		if op.Calls < 1 || op.Calls > remaining || op.Errors == nil || *op.Errors < 0 || *op.Errors > op.Calls || op.TotalNS == nil || *op.TotalNS < 0 {
			return Summary{}, fmt.Errorf("invalid counts or duration for operation %s", op.ID)
		}
		seen[op.ID] = true
		remaining -= op.Calls
		s.Operations = append(s.Operations, Operation{ID: op.ID, Calls: op.Calls, Errors: *op.Errors, TotalNS: *op.TotalNS})
	}
	if remaining != 0 {
		return Summary{}, errors.New("operation calls do not add up to span count")
	}
	return s, nil
}

type Comparison struct {
	Workload       string   `json:"workload"`
	BeforeRevision string   `json:"before_revision,omitempty"`
	AfterRevision  string   `json:"after_revision,omitempty"`
	Roots          int64    `json:"roots"`
	BeforeSpans    int64    `json:"before_spans"`
	AfterSpans     int64    `json:"after_spans"`
	ExtraCalls     int64    `json:"extra_calls"`
	NewErrors      int64    `json:"new_errors"`
	Missing        int      `json:"missing_operations"`
	Changes        []Change `json:"changes"`
}

type Change struct {
	ID            string `json:"id"`
	BeforeCalls   int64  `json:"before_calls"`
	AfterCalls    int64  `json:"after_calls"`
	BeforeErrors  int64  `json:"before_errors"`
	AfterErrors   int64  `json:"after_errors"`
	BeforeTotalNS int64  `json:"before_total_ns"`
	AfterTotalNS  int64  `json:"after_total_ns"`
}

func Compare(before, after Summary) (Comparison, error) {
	if before.Workload != after.Workload {
		return Comparison{}, errors.New("different workloads: use the same command or --workload label for both captures")
	}
	if before.Roots != after.Roots {
		return Comparison{}, fmt.Errorf("different root span counts (%d vs %d), cannot compare call counts", before.Roots, after.Roots)
	}
	c := Comparison{
		Workload: before.Workload, BeforeRevision: before.Revision, AfterRevision: after.Revision,
		Roots: before.Roots, BeforeSpans: before.Spans, AfterSpans: after.Spans,
		Changes: []Change{},
	}
	operations := make(map[string]Change, len(before.Operations))
	for _, op := range before.Operations {
		operations[op.ID] = Change{ID: op.ID, BeforeCalls: op.Calls, BeforeErrors: op.Errors, BeforeTotalNS: op.TotalNS}
	}
	for _, op := range after.Operations {
		d := operations[op.ID]
		d.ID, d.AfterCalls, d.AfterErrors, d.AfterTotalNS = op.ID, op.Calls, op.Errors, op.TotalNS
		operations[op.ID] = d
	}
	for _, d := range operations {
		if d.BeforeCalls == d.AfterCalls && d.BeforeErrors == d.AfterErrors {
			continue
		}
		c.ExtraCalls += max(0, d.AfterCalls-d.BeforeCalls)
		c.NewErrors += max(0, d.AfterErrors-d.BeforeErrors)
		if d.AfterCalls == 0 {
			c.Missing++
		}
		c.Changes = append(c.Changes, d)
	}
	slices.SortFunc(c.Changes, func(a, b Change) int { return strings.Compare(a.ID, b.ID) })
	return c, nil
}
