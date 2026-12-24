package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pranav718/sabi/internal/run"
	"github.com/spf13/cobra"
)

func newCheckCmd() *cobra.Command {
	var rules []string
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "check <before.json> <after.json>",
		Short: "Compare two sabi run captures of the same workload",
		Long: `Compare two sabi run captures with the same workload and root span count.
Show duration totals only for operations whose call or error counts changed.
Timing never fails a check. Missing coverage means an operation disappeared.
Exit 0 for a completed check, 2 for a matched failure rule, 1 for invalid input.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			before, err := readCapture(args[0])
			if err != nil {
				return err
			}
			after, err := readCapture(args[1])
			if err != nil {
				return err
			}
			c, err := run.Compare(before, after)
			if err != nil {
				return fmt.Errorf("incompatible captures: %w", err)
			}
			failures := []string{}
			triggers := map[string]bool{
				"extra-calls":      c.ExtraCalls > 0,
				"new-errors":       c.NewErrors > 0,
				"missing-coverage": c.Missing > 0,
			}
			for _, rule := range rules {
				matched, ok := triggers[rule]
				if !ok {
					return fmt.Errorf("unknown --fail-on rule %q", rule)
				}
				if matched {
					failures = append(failures, rule)
					triggers[rule] = false
				}
			}
			if err := writeCheck(cmd.OutOrStdout(), c, failures, jsonOut); err != nil {
				return err
			}
			if len(failures) != 0 {
				cmd.SilenceErrors = true
				return exitStatus(2)
			}
			return nil
		},
	}
	cmd.Flags().StringArrayVar(&rules, "fail-on", nil, "Fail on extra-calls, new-errors or missing-coverage (repeatable)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print the comparison and failed rules as JSON")
	return cmd
}

func readCapture(path string) (run.Summary, error) {
	f, err := os.Open(path)
	if err != nil {
		return run.Summary{}, err
	}
	defer f.Close()
	s, err := run.ReadSummary(f)
	if err != nil {
		return run.Summary{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

func writeCheck(out io.Writer, c run.Comparison, failures []string, jsonOut bool) error {
	if jsonOut {
		return json.NewEncoder(out).Encode(struct {
			run.Comparison
			Failed []string `json:"failed_rules"`
		}{c, failures})
	}
	var b strings.Builder
	fmt.Fprintf(&b, "workload=%s roots=%d spans=%d->%d\n", terminalText(c.Workload), c.Roots, c.BeforeSpans, c.AfterSpans)
	if c.BeforeRevision != "" || c.AfterRevision != "" {
		fmt.Fprintf(&b, "revision=%s->%s\n", terminalText(c.BeforeRevision), terminalText(c.AfterRevision))
	}
	fmt.Fprintf(&b, "%d extra calls, %d new errors, %d missing operations\n", c.ExtraCalls, c.NewErrors, c.Missing)
	for _, d := range c.Changes {
		fmt.Fprintf(&b, "%s calls=%d->%d (%+d) errors=%d->%d", d.ID, d.BeforeCalls, d.AfterCalls, d.AfterCalls-d.BeforeCalls, d.BeforeErrors, d.AfterErrors)
		if d.AfterCalls == 0 {
			b.WriteString(" missing\n")
		} else {
			fmt.Fprintf(&b, " total=%s->%s\n", formatDurationNS(d.BeforeTotalNS), formatDurationNS(d.AfterTotalNS))
		}
	}
	if len(failures) > 0 {
		fmt.Fprintln(&b, "failed:", strings.Join(failures, ", "))
	}
	_, err := io.WriteString(out, b.String())
	return err
}
