package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/changes"
	"github.com/pranav718/sabi/internal/wire"
	"github.com/spf13/cobra"
)

func newChangesCmd() *cobra.Command {
	var window time.Duration
	var limit int
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "changes",
		Short: "Compare two completed windows for slower requests, changed calls and new errors",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			path, err := changesPath(window, limit)
			if err != nil {
				return err
			}
			data, err := clientFor(cmd).fetch(cmd.Context(), path)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if jsonOut {
				return writeIndentedJSON(out, data)
			}
			var report wire.ChangeReport
			if err := json.Unmarshal(data, &report); err != nil {
				return err
			}
			return writeChanges(out, report, window)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().DurationVar(&window, "window", changes.DefaultWindow, "Length of each comparison window (1m to 24h)")
	cmd.Flags().IntVar(&limit, "limit", 20, "Maximum findings to show (1-100)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func changesPath(width time.Duration, limit int) (string, error) {
	if width < time.Minute || width > 24*time.Hour {
		return "", errors.New("window must be between 1m and 24h")
	}
	if limit < 1 || limit > 100 {
		return "", errors.New("limit must be between 1 and 100")
	}
	params := url.Values{"window": {width.String()}, "limit": {strconv.Itoa(limit)}}
	return "/api/changes?" + params.Encode(), nil
}

func writeChanges(out io.Writer, r wire.ChangeReport, width time.Duration) error {
	w := bufio.NewWriter(out)
	start, err1 := strconv.ParseInt(r.StartNS, 10, 64)
	split, err2 := strconv.ParseInt(r.SplitNS, 10, 64)
	end, err3 := strconv.ParseInt(r.EndNS, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || start >= split || split >= end || r.Changes == nil {
		return errors.New("invalid comparison windows from Sabi API")
	}
	fmt.Fprintf(w, "previous %s to %s\nrecent   %s to %s\n", formatTimestampNS(start), formatTimestampNS(split), formatTimestampNS(split), formatTimestampNS(end))
	fmt.Fprintf(w, "changes=%d showing=%d requests=%d excluded=%d\n", r.Total, len(r.Changes), r.Included, r.Excluded)
	if r.Total == 0 {
		fmt.Fprintln(w, "No changes detected. A route needs 10 complete requests in each window.")
	}
	for _, c := range r.Changes {
		id, err := parseNonzeroTraceID(c.Example, "example trace ID")
		if err != nil || len(c.Path) == 0 {
			return errors.New("invalid change from Sabi API")
		}
		fmt.Fprintln(w)
		for i, op := range c.Path {
			if i > 0 {
				fmt.Fprint(w, " -> ")
			}
			fmt.Fprintf(w, "%s / %s", terminalText(op.Service), terminalText(op.Name))
		}
		fmt.Fprintln(w)
		switch c.Kind {
		case "slower":
			fmt.Fprintf(w, "  median duration %s -> %s\n", formatDurationNS(c.Before), formatDurationNS(c.After))
		case "new_error":
			fmt.Fprintf(w, "  new error in %d requests  %s\n", c.After, terminalText(c.Pattern))
		case "more_calls", "new_call":
			fmt.Fprintf(w, "  calls per request %d -> %d\n", c.Before, c.After)
		default:
			return errors.New("unknown change kind")
		}
		fmt.Fprintf(w, "  requests %d -> %d", c.PreviousRequests, c.RecentRequests)
		if c.FromVersion != "" && c.ToVersion != "" {
			fmt.Fprintf(w, "  root service version %s -> %s", terminalText(c.FromVersion), terminalText(c.ToVersion))
		}
		fmt.Fprintf(w, "\n  sabi explain %s\n  sabi logs --trace %s\n", id, id)
		root := c.Path[0]
		lookback := 2*width + 2*time.Minute
		step := max(1, int(lookback/time.Minute)/60)
		query := fmt.Sprintf("service=%q AND name=%q | bucket(%dm) p50(duration)", root.Service, root.Name, step)
		fmt.Fprintf(w, "  sabi query '%s' --since %s\n", strings.ReplaceAll(query, "'", "'\\''"), lookback)
	}
	return w.Flush()
}
