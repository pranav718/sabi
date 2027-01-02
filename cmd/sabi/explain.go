package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wire"
	"github.com/spf13/cobra"
)

func newExplainCmd() *cobra.Command {
	var against string
	var service string
	var since time.Duration
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "explain [trace-id]",
		Short: "Show where a request spent time (defaults to the slowest recent trace)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("against") && strings.TrimSpace(against) == "" {
				return errors.New("invalid --against trace ID: expected a nonzero 32-digit hexadecimal trace ID")
			}
			client := clientFor(cmd)
			var traceID string
			if len(args) == 1 {
				traceID = args[0]
			} else {
				var err error
				traceID, err = pickSlowestTraceID(cmd.Context(), client, since, service)
				if err != nil {
					return err
				}
			}
			return runExplain(cmd.Context(), cmd.OutOrStdout(), client, traceID, against, jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().StringVar(&against, "against", "", "Reference trace ID")
	cmd.Flags().DurationVar(&since, "since", 15*time.Minute, "Lookback window when trace-id is omitted")
	cmd.Flags().StringVar(&service, "service", "", "Filter by service when trace-id is omitted")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func pickSlowestTraceID(ctx context.Context, client apiClient, since time.Duration, service string) (string, error) {
	if since <= 0 {
		return "", errors.New("--since must be positive")
	}
	now := time.Now()
	params := url.Values{}
	params.Set("start", strconv.FormatInt(now.Add(-since).UnixNano(), 10))
	params.Set("end", strconv.FormatInt(now.UnixNano(), 10))
	params.Set("limit", "500")
	if svc := strings.TrimSpace(service); svc != "" {
		params.Set("q", "service="+strconv.Quote(svc))
	}
	raw, err := client.fetch(ctx, "/api/search?"+params.Encode())
	if err != nil {
		return "", err
	}
	var resp struct {
		Spans []wire.SpanData `json:"spans"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return "", err
	}
	var bestRoot *wire.SpanData
	var bestAny *wire.SpanData
	for i := range resp.Spans {
		s := &resp.Spans[i]
		if _, err := parseNonzeroTraceID(s.TraceID, "trace ID"); err != nil {
			continue
		}
		if bestAny == nil || s.Duration > bestAny.Duration {
			bestAny = s
		}
		if s.ParentSpanID == "" && (bestRoot == nil || s.Duration > bestRoot.Duration) {
			bestRoot = s
		}
	}
	if bestRoot != nil {
		return bestRoot.TraceID, nil
	}
	if bestAny != nil {
		return bestAny.TraceID, nil
	}
	return "", fmt.Errorf("no traces found in the last %s (pass a trace ID or widen --since)", since)
}

func parseNonzeroTraceID(raw, label string) (model.TraceID, error) {
	id, err := model.ParseTraceID(strings.TrimSpace(raw))
	if err != nil || id.IsZero() {
		return model.TraceID{}, fmt.Errorf("invalid %s: expected a nonzero 32-digit hexadecimal trace ID", label)
	}
	return id, nil
}

func runExplain(ctx context.Context, out io.Writer, client apiClient, traceID, against string, jsonOut bool) error {
	tid, err := parseNonzeroTraceID(traceID, "trace ID")
	if err != nil {
		return err
	}
	path := "/api/traces/" + tid.String() + "/explain"
	if against != "" {
		ref, err := parseNonzeroTraceID(against, "--against trace ID")
		if err != nil {
			return err
		}
		path += "?against=" + ref.String()
	}

	raw, err := client.fetch(ctx, path)
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}

	var exp trace.Explanation
	if err := json.Unmarshal(raw, &exp); err != nil {
		return err
	}
	return writeExplanation(out, &exp)
}

func writeExplanation(out io.Writer, exp *trace.Explanation) error {
	var buf strings.Builder
	fmt.Fprintf(&buf, "trace=%s elapsed=%s", terminalText(exp.TraceID), formatDurationNS(exp.DurationNS))
	if exp.ReferenceID != "" {
		fmt.Fprintf(&buf, " against=%s reference=%s", terminalText(exp.ReferenceID), formatDurationNS(exp.ReferenceDurationNS))
	}
	buf.WriteByte('\n')
	if b := exp.Baseline; b != nil {
		fmt.Fprintf(&buf, "baseline: %d healthy, %d excluded, window=%s", b.Samples, b.Excluded, time.Duration(b.EndNS-b.StartNS))
		if b.Samples > 0 {
			fmt.Fprintf(&buf, " median=%s", formatDurationNS(b.MedianNS))
		}
		buf.WriteByte('\n')
	}
	for _, warning := range exp.Warnings {
		fmt.Fprintln(&buf, "warning:", terminalText(warning))
	}

	tw := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "OPERATION\tCALLS\tSUM\tCHILDREN\tUNCOVERED\tSPAN")
	for _, op := range exp.Operations {
		if len(op.Path) == 0 {
			continue
		}
		leaf := op.Path[len(op.Path)-1]
		indent := strings.Repeat("  ", min(max(0, len(op.Path)-1), 16))
		calls := strconv.Itoa(op.Calls)
		total := formatDurationNS(op.TotalNS)
		if exp.ReferenceID != "" {
			if op.Calls != op.ReferenceCalls {
				calls = fmt.Sprintf("%d->%d (%+d)", op.ReferenceCalls, op.Calls, op.Calls-op.ReferenceCalls)
			}
			total = formatDurationNS(op.ReferenceTotalNS) + "->" + total
		}
		span := "-"
		if len(op.SpanIDs) != 0 {
			span = terminalText(clipUTF8(op.SpanIDs[0], 64))
			if len(op.SpanIDs) > 1 {
				span += fmt.Sprintf(" (+%d)", len(op.SpanIDs)-1)
			}
		}
		fmt.Fprintf(tw, "%s%s / %s\t%s\t%s\t%s\t%s\t%s\n", indent, tableField(leaf.Service), tableField(leaf.Name),
			calls, total, formatDurationNS(op.CoveredNS), formatDurationNS(op.UncoveredNS), span)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	_, err := io.WriteString(out, buf.String())
	return err
}

func terminalText(s string) string {
	quoted := strconv.Quote(s)
	return quoted[1 : len(quoted)-1]
}

func clipUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 3 {
		return s[:max(0, maxBytes)]
	}
	n := maxBytes - 3
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
