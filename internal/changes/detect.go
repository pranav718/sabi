package changes

import (
	"bytes"
	"cmp"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/trace"
)

const (
	maxPaths    = 4096
	maxSpans    = 65536
	minRequests = 10
)

var ErrLimit = errors.New("change detection limit exceeded")

type Windows struct {
	StartNS, SplitNS, EndNS int64
}

func CompletedWindows(now time.Time, width time.Duration) (Windows, error) {
	if width < time.Minute || width > 24*time.Hour {
		return Windows{}, errors.New("change window must be between one minute and one day")
	}
	end := now.Add(-time.Minute).Truncate(time.Minute)
	return Windows{end.Add(-2 * width).UnixNano(), end.Add(-width).UnixNano(), end.UnixNano()}, nil
}

type Report struct {
	Windows
	Included, Excluded int
	Changes            []Change
}

type Change struct {
	Kind                             string
	Path                             []trace.Operation
	PreviousRequests, RecentRequests int
	Before, After                    int64
	Example                          model.TraceID
	FromVersion, ToVersion           string
}

type sample struct {
	value int64
	id    model.TraceID
}

type key struct {
	parent *series
	op     trace.Operation
}

type series struct {
	key
	root     *series
	depth    int
	samples  [2][]sample
	versions [2]string
}

type seriesSet map[key]*series

func (all seriesSet) get(k key) (*series, error) {
	if s := all[k]; s != nil {
		return s, nil
	}
	if len(all) >= maxPaths || len(k.op.Name)+len(k.op.Service) > 1024 {
		return nil, ErrLimit
	}
	s := &series{key: k}
	s.root = s
	if k.parent != nil {
		s.root = k.parent.root
		s.depth = k.parent.depth + 1
		if s.depth > 64 {
			return nil, ErrLimit
		}
	}
	all[k] = s
	return s, nil
}

func (w Windows) Detect(traces [][]model.Span) (Report, error) {
	report := Report{Windows: w}
	seen := make(map[model.TraceID]bool)
	all := make(seriesSet)
	budget := maxSpans
	for _, spans := range traces {
		budget -= len(spans)
		if budget < 0 || len(spans) > 4096 {
			return Report{}, ErrLimit
		}
		root, calls := trace.SummarizeCalls(spans)
		if root == nil || seen[root.TraceID] || root.StartTime < w.StartNS || root.EndTime > w.EndNS ||
			root.StartTime < w.SplitNS && root.EndTime > w.SplitNS {
			report.Excluded++
			continue
		}
		seen[root.TraceID] = true
		report.Included++
		side := 0
		if root.StartTime >= w.SplitNS {
			side = 1
		}
		if err := all.record(root, calls, side); err != nil {
			return Report{}, err
		}
	}

	for _, s := range all {
		if change, ok := s.compare(); ok {
			report.Changes = append(report.Changes, change)
		}
	}
	slices.SortFunc(report.Changes, func(a, b Change) int {
		order := slices.CompareFunc(a.Path, b.Path, func(a, b trace.Operation) int {
			return cmp.Or(strings.Compare(a.Service, b.Service), strings.Compare(a.Name, b.Name))
		})
		return cmp.Or(order, strings.Compare(a.Kind, b.Kind))
	})
	return report, nil
}

func (all seriesSet) record(root *model.Span, calls []trace.Call, side int) error {
	paths := make([]*series, len(calls))
	for i, call := range calls {
		k := key{op: call.Operation}
		if call.Parent >= 0 {
			k.parent = paths[call.Parent]
		}
		s, err := all.get(k)
		if err != nil {
			return err
		}
		paths[i] = s
		value := int64(call.Count)
		if i == 0 {
			value = root.DurationNanos()
			version := serviceVersion(root)
			if len(s.samples[side]) == 0 {
				s.versions[side] = version
			} else if s.versions[side] != version {
				s.versions[side] = ""
			}
		}
		s.samples[side] = append(s.samples[side], sample{value, root.TraceID})

	}
	return nil
}

func serviceVersion(root *model.Span) string {
	for _, a := range root.Attributes {
		if a.Key == "service.version" && a.Type == model.AttrString && len(a.StrVal) <= 128 {
			return strings.TrimSpace(a.StrVal)
		}
	}
	return ""
}

// Requests missing a path contribute zero calls without storing a sample.
func median(samples []sample, requests int) sample {
	i := (requests-1)/2 - (requests - len(samples))
	if i < 0 {
		return sample{}
	}
	slices.SortFunc(samples, func(a, b sample) int {
		return cmp.Or(cmp.Compare(a.value, b.value), bytes.Compare(a.id[:], b.id[:]))
	})
	return samples[i]
}

func (s *series) compare() (Change, bool) {
	prev, recent := len(s.root.samples[0]), len(s.root.samples[1])
	if prev < minRequests || recent < minRequests || len(s.samples[1]) == 0 {
		return Change{}, false
	}
	c := Change{PreviousRequests: prev, RecentRequests: recent}
	path := s
	before, after := median(s.samples[0], prev), median(s.samples[1], recent)
	c.Before, c.After, c.Example = before.value, after.value, after.id
	switch {
	case s == s.root:
		if c.After-c.Before < max(int64(10*time.Millisecond), c.Before/2) {
			return Change{}, false
		}
		c.Kind = "slower"
	case len(s.samples[0]) == 0 && c.After > 0:
		c.Kind = "new_call"
	case c.After >= c.Before*3 && c.After-c.Before >= 3:
		c.Kind = "more_calls"
	default:
		return Change{}, false
	}
	for ; path != nil; path = path.parent {
		c.Path = append(c.Path, path.op)
	}
	slices.Reverse(c.Path)
	v := s.root.versions
	if v[0] != "" && v[1] != "" && v[0] != v[1] {
		c.FromVersion, c.ToVersion = v[0], v[1]
	}
	return c, true
}
