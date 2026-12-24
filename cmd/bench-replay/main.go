package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/bench/cold"
	"github.com/pranav718/sabi/internal/bench/replay"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

type report struct {
	Revision     string          `json:"revision"`
	Dirty        bool            `json:"dirty"`
	Go           string          `json:"go"`
	OS           string          `json:"os"`
	Arch         string          `json:"arch"`
	CPU          string          `json:"cpu_model,omitempty"`
	CPUs         int             `json:"logical_cpus"`
	Procs        int             `json:"gomaxprocs"`
	MemoryLimit  int64           `json:"go_memory_limit_bytes"`
	Flags        []string        `json:"flags"`
	Profile      string          `json:"profile"`
	Seed         int             `json:"seed"`
	BatchSize    int             `json:"batch_size"`
	Workload     replay.Workload `json:"workload"`
	FlushBytes   int64           `json:"flush_bytes"`
	SyncInterval time.Duration   `json:"batch_sync_interval_ns"`
	Maintenance  time.Duration   `json:"maintenance_interval_ns"`
	Started      time.Time       `json:"started_utc"`
	DurationNS   int64           `json:"duration_ns"`
	Runs         []replay.Result `json:"runs"`
	Cold         []cold.Result   `json:"cold_reads"`
	Failures     []string        `json:"failures"`
}

func cpuModel() string {
	switch runtime.GOOS {
	case "darwin":
		b, _ := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output()
		return strings.TrimSpace(string(b))
	case "linux":
		b, _ := os.ReadFile("/proc/cpuinfo")
		for line := range strings.SplitSeq(string(b), "\n") {
			key, v, ok := strings.Cut(line, ":")
			if ok && strings.TrimSpace(key) == "model name" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

var (
	replayRun = replay.Run
	coldRun   = cold.Run
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("bench-replay", flag.ContinueOnError)
	flags.SetOutput(stderr)
	profile := flags.String("profile", "small", "small or 10m spans per configuration")
	protocol := flags.String("protocol", "all", "all, http or grpc")
	mode := flags.String("sync", "all", "all, batch, always or off")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	rows := map[string]int{"small": 100_000, "10m": 10_000_000}[*profile]
	if rows == 0 || flags.NArg() != 0 || (*protocol != "all" && *protocol != "http" && *protocol != "grpc") ||
		(*mode != "all" && *mode != "always" && *mode != "batch" && *mode != "off") {
		flags.Usage()
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	r := report{
		Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPU: cpuModel(),
		CPUs: runtime.NumCPU(), Procs: runtime.GOMAXPROCS(0), MemoryLimit: debug.SetMemoryLimit(-1),
		Flags: args, Profile: *profile, Seed: replay.Seed, BatchSize: replay.BatchSize,
		Workload:   replay.Workload{Rows: rows, StartNS: 1700000000000000000},
		FlushBytes: storage.DefaultFlushBytes, SyncInterval: wal.DefaultSyncInterval,
		Maintenance: replay.MaintenanceInterval, Failures: []string{},
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				r.Revision = s.Value
			case "vcs.modified":
				r.Dirty = s.Value == "true"
			}
		}
	}
	start := time.Now()
	r.Started = start.UTC()
	for _, p := range []string{"grpc", "http"} {
		if *protocol != "all" && *protocol != p {
			continue
		}
		for _, m := range []string{"batch", "always", "off"} {
			if *mode != "all" && *mode != m || ctx.Err() != nil {
				continue
			}
			result := replayRun(ctx, r.Workload, p, m)
			r.Runs = append(r.Runs, result)
			if !result.Valid {
				r.Failures = append(r.Failures, fmt.Sprintf("%s/%s: %s", p, m, result.Failure))
			}
		}
	}
	if ctx.Err() == nil {
		reads, err := coldRun(ctx)
		r.Cold = reads
		if err != nil {
			r.Failures = append(r.Failures, err.Error())
		}
		for _, read := range reads {
			if !read.Skipped && (!read.Fresh.Correct || !read.Warm.Correct) {
				r.Failures = append(r.Failures, "incorrect trace from "+read.Backend)
			}
		}
	}
	if ctx.Err() != nil {
		r.Failures = append(r.Failures, ctx.Err().Error())
	}
	r.DurationNS = time.Since(start).Nanoseconds()
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if len(r.Failures) > 0 {
		return 1
	}
	return 0
}
