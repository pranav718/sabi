package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pranav718/sabi/internal/wire"
)

func writeTimeSeries(out io.Writer, data wire.TimeSeries) error {
	if _, err := fmt.Fprintf(out, "matched=%d series=%d interval=%s truncated=%t\n", data.Matched, len(data.Series), time.Duration(data.BucketNS), data.Truncated); err != nil {
		return err
	}
	peak := 0.0
	for _, series := range data.Series {
		if len(series.Points) != data.BucketCount {
			return fmt.Errorf("expected %d points, got %d", data.BucketCount, len(series.Points))
		}
		for _, p := range series.Points {
			if v, ok := p.Value.(json.Number); ok {
				f, err := v.Float64()
				if err != nil {
					return err
				}
				peak = max(peak, math.Abs(f))
			}
		}
	}
	for _, series := range data.Series {
		if data.GroupBy != "" {
			if _, err := fmt.Fprintf(out, "\n%s=%q\n", terminalText(data.GroupBy), series.Group); err != nil {
				return err
			}
		}
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		fmt.Fprintf(tw, "BUCKET_START_UTC\tSPANS\t%s\n", terminalText(strings.ToUpper(data.Aggregate)))
		for i, p := range series.Points {
			start := time.Unix(0, data.StartNS+int64(i)*data.BucketNS).UTC().Format(time.RFC3339Nano)
			value, bar := "-", ""
			if v, ok := p.Value.(json.Number); ok {
				f, _ := v.Float64()
				value = v.String()
				if data.Aggregate != "count" && strings.EqualFold(data.Field, "duration") {
					value = formatDurationValue(f)
				}
				if f != 0 {
					bar = strings.Repeat("█", max(1, int(math.Round(math.Abs(f)/peak*24))))
					if f < 0 {
						bar = "-" + bar
					}
				}
			} else if p.Value != nil {
				value = terminalText(fmt.Sprint(p.Value))
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t%s\n", start, p.Count, value, bar)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	return nil
}
