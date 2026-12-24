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
	Pattern                          string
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
	parent  *series
	op      trace.Operation
	pattern string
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
		s.depth = k.parent.depth
		if k.pattern == "" {
			s.depth++
		}
		if s.depth > 64 {
			return nil, ErrLimit
		}
	}
	all[k] = s
	return s, nil
}

func (w Windows) Detect(traces [][]model.Span) (Report, error) {
	if w.StartNS >= w.SplitNS || w.SplitNS >= w.EndNS || w.SplitNS-w.StartNS != w.EndNS-w.SplitNS {
		return Report{}, errors.New("change detection requires two equal consecutive windows")
	}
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
		return cmp.Or(order, strings.Compare(a.Kind, b.Kind), strings.Compare(a.Pattern, b.Pattern))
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
		for _, failed := range call.Errors {
			group, err := all.get(key{parent: s, pattern: errorPattern(failed)})
			if err != nil {
				return err
			}
			samples := group.samples[side]
			if len(samples) == 0 || samples[len(samples)-1].id != root.TraceID {
				group.samples[side] = append(samples, sample{1, root.TraceID})
			}
		}
	}
	return nil
}

func serviceVersion(root *model.Span) string {
	a, ok := model.FindAttr(root.Attributes, "service.version")
	if !ok || a.Type != model.AttrString || len(a.StrVal) > 128 {
		return ""
	}
	return strings.TrimSpace(a.StrVal)
}

// Requests missing a path contribute zero calls without storing a sample.
func (s *series) typical(side int) sample {
	samples := s.samples[side]
	requests := len(s.root.samples[side])
	i := (requests-1)/2 - (requests - len(samples))
	if i < 0 {
		return sample{}
	}
	slices.SortFunc(samples, func(a, b sample) int {
		return cmp.Or(cmp.Compare(a.value, b.value), bytes.Compare(a.id[:], b.id[:]))
	})
	if s == s.root && requests%2 == 0 {
		lo, hi := samples[i], samples[i+1]
		return sample{lo.value + (hi.value-lo.value)/2, hi.id}
	}
	return samples[i]
}

func (s *series) compare() (Change, bool) {
	prev, recent := len(s.root.samples[0]), len(s.root.samples[1])
	if prev < minRequests || recent < minRequests || len(s.samples[1]) == 0 {
		return Change{}, false
	}
	c := Change{PreviousRequests: prev, RecentRequests: recent, Pattern: s.pattern}
	path := s
	if s.pattern != "" {
		n := len(s.samples[1])
		if len(s.samples[0]) != 0 || n < 3 || n*10 < recent {
			return Change{}, false
		}
		c.Kind, c.After = "new_error", int64(n)
		c.Example = slices.MinFunc(s.samples[1], func(a, b sample) int {
			return bytes.Compare(a.id[:], b.id[:])
		}).id
		path = s.parent
	} else {
		before, after := s.typical(0), s.typical(1)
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
