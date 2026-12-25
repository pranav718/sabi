package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/pranav718/sabi/internal/bench/compare"
)

// runCompare is a variable so CLI tests can avoid launching benchmarks.
var runCompare = compare.Run

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func parseTargets(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := map[string]bool{}
	targets := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, errors.New("empty target in -targets")
		}
		if p != compare.TargetSabi && p != compare.TargetOtelLGTM && p != compare.TargetSignoz {
			return nil, fmt.Errorf("unknown target %q (want sabi, otel-lgtm or signoz)", p)
		}
		if seen[p] {
			return nil, fmt.Errorf("duplicate target %q", p)
		}
		seen[p] = true
		targets = append(targets, p)
	}
	return targets, nil
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("bench-compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	profile := flags.String("profile", "small", "small or 10m spans per configuration")
	protocol := flags.String("protocol", "http", "http, grpc or all")
	syncMode := flags.String("sync", "batch", "Sabi WAL durability mode: always, batch or off")
	rawTargets := flags.String("targets", "sabi,otel-lgtm,signoz", "comma-separated targets: sabi, otel-lgtm, signoz")
	runs := flags.Int("runs", compare.MinRuns, "alternating runs per configuration (at least 5)")
	offline := flags.Bool("offline", false, "do not pull images; require pinned images locally")
	sabiBin := flags.String("sabi-bin", "bin/sabi", "path to the Sabi binary used by the sabi target")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		flags.Usage()
		return 2
	}
	if *profile != "small" && *profile != "10m" {
		flags.Usage()
		return 2
	}
	if *protocol != "http" && *protocol != "grpc" && *protocol != "all" {
		flags.Usage()
		return 2
	}
	if *syncMode != "always" && *syncMode != "batch" && *syncMode != "off" {
		flags.Usage()
		return 2
	}
	if *runs < compare.MinRuns {
		fmt.Fprintf(stderr, "-runs must be at least %d\n", compare.MinRuns)
		return 2
	}
	targets, err := parseTargets(*rawTargets)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	report, err := runCompare(ctx, compare.Config{
		Profile: *profile, Protocol: *protocol, Sync: *syncMode, Targets: targets,
		Runs: *runs, Offline: *offline, SabiBinary: *sabiBin, Flags: append([]string{}, args...),
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if len(report.Failures) > 0 {
		return 1
	}
	return 0
}
