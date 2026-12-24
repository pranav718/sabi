package main

import (
	"bufio"
	"cmp"
	"fmt"
	"io"

	"github.com/pranav718/sabi/internal/wire"
)

func writeLogJoin(out io.Writer, matched int, join *wire.LogJoin) error {
	w := bufio.NewWriter(out)
	fmt.Fprintf(w, "matched=%d selected=%d traces=%d matched_logs=%d\n", matched, join.SelectedSpans, len(join.Traces), join.MatchedLogs)
	if join.SpansTruncated {
		fmt.Fprintln(w, "span limit reached, only selected spans were used for the join")
	}
	if join.TracesTruncated {
		fmt.Fprintln(w, "trace limit reached, some traces were skipped")
	}
	if join.LogsTruncated {
		fmt.Fprintln(w, "log results truncated, some traces may have more logs")
	}
	for _, trace := range join.Traces {
		fmt.Fprintf(w, "\ntrace=%s spans=%d logs=%d\n", terminalText(trace.TraceID), trace.Spans, len(trace.Logs))
		for _, log := range trace.Logs {
			ts := cmp.Or(log.Timestamp, log.ObservedTime)
			level := cmp.Or(log.SeverityText, log.Severity)
			fmt.Fprintf(w, "  %s  %s  %s  %s\n", formatTimestampNS(ts), terminalText(level), terminalText(log.Service), terminalText(log.Body))
		}
	}
	if m := join.MetricContext; m != nil {
		fmt.Fprintf(w, "\nmetric context by service and time (showing %d of %d)\n", len(m.Points), m.Matched)
		for _, pt := range m.Points {
			fmt.Fprintf(w, "  %s  %s  %s=%s\n", formatTimestampNS(pt.Timestamp), terminalText(pt.Service), terminalText(pt.Name), terminalText(fmt.Sprint(pt.Value)))
		}
	}
	return w.Flush()
}
