package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/pranav718/sabi/internal/changes"
	"github.com/pranav718/sabi/internal/wire"
)

func (s *Server) recentChanges(w http.ResponseWriter, r *http.Request) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(params["window"]) > 1 || len(params["limit"]) > 1 {
		fail(w, 400, "invalid changes parameters")
		return
	}
	width := changes.DefaultWindow
	if params.Has("window") {
		width, err = time.ParseDuration(params.Get("window"))
		if err != nil || width < time.Minute || width > 24*time.Hour {
			fail(w, 400, "window must be between 1m and 24h")
			return
		}
	}
	limit, ok := parseLimit(w, params, 20)
	if !ok {
		return
	}
	if limit > 100 {
		fail(w, 400, "changes limit must be between 1 and 100")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	report, err := changes.Read(ctx, s.engine, time.Now(), width)
	switch {
	case r.Context().Err() != nil:
		return
	case ctx.Err() != nil:
		fail(w, 504, "change detection timed out")
		return
	case errors.Is(err, changes.ErrLimit):
		fail(w, 422, "change detection limit exceeded, try a shorter window")
		return
	case err != nil:
		s.failStorage(w, err, "could not read changes")
		return
	}
	respond(w, 200, rankChanges(report, limit))
}

func rankChanges(report changes.Report, limit int) wire.ChangeReport {
	priority := map[string]int{"new_error": 0, "slower": 1, "more_calls": 2, "new_call": 3}
	slices.SortStableFunc(report.Changes, func(a, b changes.Change) int {
		return cmp.Or(cmp.Compare(priority[a.Kind], priority[b.Kind]), cmp.Compare(b.After-b.Before, a.After-a.Before), cmp.Compare(b.RecentRequests, a.RecentRequests))
	})
	out := wire.ChangeReport{
		ChangeWindow: wire.ChangeWindow{
			StartNS: strconv.FormatInt(report.StartNS, 10), SplitNS: strconv.FormatInt(report.SplitNS, 10), EndNS: strconv.FormatInt(report.EndNS, 10),
			Included: report.Included, Excluded: report.Excluded, Total: len(report.Changes),
		},
		Changes: make([]wire.Change, 0, min(limit, len(report.Changes))),
	}
	remaining := 1 << 20
	for _, c := range report.Changes[:min(limit, len(report.Changes))] {
		unit := "calls_per_request"
		switch c.Kind {
		case "new_error":
			unit = "requests"
		case "slower":
			unit = "ns"
		}
		row := wire.Change{
			ChangeSummary: wire.ChangeSummary{
				Kind: c.Kind, Path: c.Path, PreviousRequests: c.PreviousRequests, RecentRequests: c.RecentRequests,
				Before: c.Before, After: c.After, Unit: unit, Example: c.Example.String(),
			},
			Pattern: c.Pattern, FromVersion: c.FromVersion, ToVersion: c.ToVersion,
		}
		data, _ := json.Marshal(row)
		remaining -= len(data)
		if remaining < 0 {
			break
		}
		out.Changes = append(out.Changes, row)
	}
	out.Truncated = len(out.Changes) < out.Total
	return out
}
