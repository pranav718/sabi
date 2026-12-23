package run

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/pranav718/sabi/internal/model"
)

func TestSummaryGroupsAcrossTracesWithoutPayloads(t *testing.T) {
	var r Recorder
	a := model.Span{
		ServiceName: "private", Name: "query", TraceID: model.TraceID{1}, SpanID: model.SpanID{1},
		StartTime: 10, EndTime: 20, Attributes: []model.Attribute{model.StringAttr("token", "private")},
	}
	b := a
	b.TraceID, b.Status = model.TraceID{2}, model.StatusError
	c := b
	c.ServiceName, c.Name = "privateq", "uery"
	c.ParentSpanID, c.SpanID = b.SpanID, model.SpanID{2}
	if err := r.WriteSpans(t.Context(), []model.Span{a, b, c}); err != nil {
		t.Fatal(err)
	}
	if err := r.WriteLogs(t.Context(), []model.LogRecord{{Body: "private"}}); err != nil {
		t.Fatal(err)
	}
	s := r.Summary()
	if s.Incomplete || s.Roots != 2 || s.Spans != 3 || s.Logs != 1 || len(s.Operations) != 2 {
		t.Fatal(s)
	}
	if s.Operations[0].Calls+s.Operations[1].Calls != 3 || s.Operations[0].ID >= s.Operations[1].ID {
		t.Fatal(s.Operations)
	}
	for _, op := range s.Operations {
		if op.ID == "" || op.Errors != 1 || op.TotalNS != 10*op.Calls {
			t.Fatal(op)
		}
	}
	raw, err := json.Marshal(s)
	if err != nil || bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("query")) || bytes.Contains(raw, []byte(a.TraceID.String())) {
		t.Fatal("summary must serialize without raw telemetry", err)
	}
}
