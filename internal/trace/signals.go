package trace

import (
	"cmp"
	"slices"
	"sort"
	"strconv"

	"github.com/pranav718/sabi/internal/model"
)

type Comparison struct {
	Slow        int          `json:"slow"`
	Typical     int          `json:"typical"`
	Differences []Difference `json:"differences,omitempty"`
}

type Difference struct {
	Label   string `json:"label"`
	Slow    int    `json:"slow"`
	Typical int    `json:"typical"`
	SpanID  string `json:"span_id"`
}

func compareSignals(target *TraceTree, sorted []*TraceTree, median int64) *Comparison {
	if target.DurationNanos/2 < median || target.TraceID.IsZero() || !completeTrace(target) {
		return nil
	}
	labels := traceLabels(target)
	if labels == nil {
		return nil
	}
	typical := sort.Search(len(sorted), func(i int) bool { return sorted[i].DurationNanos/2 >= median })
	c := &Comparison{Slow: len(sorted) - typical + 1, Typical: typical}
	if c.Slow < 3 || c.Typical < 3 || len(labels) == 0 {
		return c
	}
	counts := make(map[string]*Difference, len(labels))
	for label, id := range labels {
		counts[label] = &Difference{Label: label, Slow: 1, SpanID: id.String()}
	}
	for i, tree := range sorted {
		for label := range traceLabels(tree) {
			d := counts[label]
			if d == nil {
				continue
			}
			if i < typical {
				d.Typical++
			} else {
				d.Slow++
			}
		}
	}
	score := func(d Difference) int { return d.Slow*c.Typical - d.Typical*c.Slow }
	for _, d := range counts {
		if d.Slow >= 3 && score(*d) > 0 {
			c.Differences = append(c.Differences, *d)
		}
	}
	slices.SortFunc(c.Differences, func(a, b Difference) int {
		return cmp.Or(cmp.Compare(score(b), score(a)), cmp.Compare(a.Label, b.Label))
	})
	c.Differences = c.Differences[:min(5, len(c.Differences))]
	return c
}

func traceLabels(tree *TraceTree) map[string]model.SpanID {
	labels := make(map[string]model.SpanID)
	pending := slices.Clone(tree.Roots)
	for len(pending) > 0 {
		node := pending[len(pending)-1]
		pending = append(pending[:len(pending)-1], node.Children...)
		s := &node.Span
		if s.Status == model.StatusError {
			return nil
		}
		for _, attr := range s.Attributes {
			if label := attributeLabel(attr); label != "" {
				labels[label] = s.SpanID
			}
		}
		for _, event := range s.Events {
			if isEvidenceEvent(event.Name) {
				labels["event="+event.Name] = s.SpanID
			}
		}
	}
	return labels
}

func isEvidenceEvent(name string) bool {
	return name == "retry" || name == "retry.scheduled" || name == "exception"
}

func attributeLabel(a model.Attribute) string {
	switch a.Key {
	case "http.status_code", "http.response.status_code":
		if a.Type == model.AttrInt && a.IntVal >= 100 && a.IntVal < 600 {
			return "http.status_code=" + strconv.FormatInt(a.IntVal/100, 10) + "xx"
		}
	case "http.method", "http.request.method":
		if a.Type != model.AttrString {
			return ""
		}
		switch a.StrVal {
		case "GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "TRACE", "CONNECT":
			return "http.method=" + a.StrVal
		}
	case "db.system", "db.system.name":
		if a.Type != model.AttrString {
			return ""
		}
		switch a.StrVal {
		case "postgresql", "mysql", "mariadb", "mongodb", "redis", "sqlite", "cassandra", "mssql", "elasticsearch":
			return "db.system=" + a.StrVal
		}
	}
	return ""
}
