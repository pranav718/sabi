package run

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCompareOperations(t *testing.T) {
	a, b := "11111111111111111111111111111111", "22222222222222222222222222222222"
	before := Summary{Version: 1, Workload: "checkout", Roots: 1, Spans: 3, Operations: []Operation{
		{ID: b, Calls: 2, Errors: 1}, {ID: a, Calls: 1},
	}}
	after := Summary{Version: 1, Workload: "checkout", Roots: 1, Spans: 3, Operations: []Operation{
		{ID: a, Calls: 3, Errors: 1},
	}}
	c, err := Compare(before, after)
	if err != nil || c.ExtraCalls != 2 || c.NewErrors != 1 || c.Missing != 1 || len(c.Changes) != 2 || c.Changes[0].ID != a {
		t.Fatal(c, err)
	}
	after.Roots++
	if _, err := Compare(before, after); err == nil {
		t.Fatal("accepted different request counts")
	}
}

func TestReadSummaryRejectsBadCoverage(t *testing.T) {
	op := Operation{ID: "11111111111111111111111111111111", Calls: 1}
	s := Summary{Version: 1, Workload: "checkout", Roots: 1, Spans: 2, Operations: []Operation{op, op}}
	for _, ops := range [][]Operation{{op, op}, {op}, {{ID: op.ID, Calls: 2, Errors: 3}}} {
		s.Operations = ops
		data, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadSummary(bytes.NewReader(data)); err == nil {
			t.Fatalf("accepted %s", data)
		}
	}
}
