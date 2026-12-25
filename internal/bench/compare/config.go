package compare

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

const (
	MinRuns          = 5
	RankingMetric    = "spans_per_second"
	NoiseThreshold   = 0.20
	GeneratorLimit   = 0.10
	anchorLeadMargin = 2 * time.Minute
)

// Profiles maps a CLI profile name to its span count.
var Profiles = map[string]int{
	"small": 100_000,
	"10m":   10_000_000,
}

// Config controls one comparison invocation.
type Config struct {
	Profile     string
	Protocol    string // all, http or grpc
	Sync        string // always, batch or off (Sabi WAL mode)
	Targets     []string
	Runs        int
	Offline     bool
	WorkRoot    string
	KeepWorkDir bool
	SabiBinary  string
	Flags       []string

	ReadyTimeout         time.Duration
	ReadbackTimeout      time.Duration
	RunTimeout           time.Duration
	SabiSampleInterval   time.Duration
	DockerSampleInterval time.Duration

	Now           func() time.Time
	Drivers       map[string]Driver // tests replace real drivers by target name
	Runner        CommandRunner
	PortAllocator func(n int) ([]int, error)
}

func normalizeConfig(cfg Config) (Config, error) {
	if cfg.Profile == "" {
		cfg.Profile = "small"
	}
	if _, ok := Profiles[cfg.Profile]; !ok {
		return cfg, fmt.Errorf("unknown profile %q", cfg.Profile)
	}
	if cfg.Protocol == "" {
		cfg.Protocol = "http"
	}
	if cfg.Protocol != "all" && cfg.Protocol != "http" && cfg.Protocol != "grpc" {
		return cfg, fmt.Errorf("unknown protocol %q", cfg.Protocol)
	}
	if cfg.Sync == "" {
		cfg.Sync = "batch"
	}
	if cfg.Sync != "always" && cfg.Sync != "batch" && cfg.Sync != "off" {
		return cfg, fmt.Errorf("unknown sync mode %q", cfg.Sync)
	}
	if len(cfg.Targets) == 0 {
		cfg.Targets = []string{TargetSabi, TargetOtelLGTM, TargetSignoz}
	}
	seenTargets := map[string]bool{}
	targets := make([]string, 0, len(cfg.Targets))
	for _, target := range cfg.Targets {
		target = strings.TrimSpace(target)
		if target == "" {
			return cfg, errors.New("empty target")
		}
		if target != TargetSabi && target != TargetOtelLGTM && target != TargetSignoz {
			return cfg, fmt.Errorf("unknown target %q", target)
		}
		if seenTargets[target] {
			return cfg, fmt.Errorf("duplicate target %q", target)
		}
		seenTargets[target] = true
		targets = append(targets, target)
	}
	cfg.Targets = targets
	if cfg.Runs == 0 {
		cfg.Runs = MinRuns
	}
	if cfg.Runs < MinRuns {
		return cfg, fmt.Errorf("runs must be at least %d, got %d", MinRuns, cfg.Runs)
	}
	if cfg.ReadyTimeout <= 0 {
		cfg.ReadyTimeout = 3 * time.Minute
	}
	if cfg.ReadbackTimeout <= 0 {
		cfg.ReadbackTimeout = 2 * time.Minute
	}
	if cfg.RunTimeout < 0 {
		return cfg, errors.New("run timeout must not be negative")
	}
	if cfg.SabiSampleInterval <= 0 {
		cfg.SabiSampleInterval = 200 * time.Millisecond
	}
	if cfg.DockerSampleInterval <= 0 {
		cfg.DockerSampleInterval = time.Second
	}
	if cfg.SabiBinary == "" {
		cfg.SabiBinary = filepath.Join("bin", "sabi")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Runner == nil {
		cfg.Runner = ExecRunner{}
	}
	if cfg.PortAllocator == nil {
		cfg.PortAllocator = allocateLoopbackPorts
	}
	return cfg, nil
}

func durabilityFor(target, sync string) string {
	switch target {
	case TargetSabi:
		return sabiDurability(sync)
	case TargetOtelLGTM:
		return DurabilityOtelLGTM
	case TargetSignoz:
		return DurabilitySignoz
	default:
		return ""
	}
}

func ackDurabilityFor(target, sync string) string {
	switch target {
	case TargetSabi:
		switch sync {
		case "always":
			return AckDurabilitySabiAlways
		case "off":
			return AckDurabilitySabiOff
		default:
			return AckDurabilitySabiBatch
		}
	case TargetOtelLGTM, TargetSignoz:
		return AckDurabilityCollectorBatch
	default:
		return ""
	}
}

func storageDurabilityFor(target string) string {
	switch target {
	case TargetSabi:
		return StorageDurabilitySabi
	case TargetOtelLGTM:
		return StorageDurabilityOtelLGTM
	case TargetSignoz:
		return StorageDurabilitySignoz
	default:
		return ""
	}
}

// RunSpec describes one scheduled target run.
type RunSpec struct {
	Target            string
	Protocol          string
	Sync              string
	Durability        string
	AckDurability     string
	StorageDurability string
	Iteration         int
	Sequence          int
	Workload          replay.Workload
}

// Driver executes one target environment, either Sabi or a container stack.
type Driver interface {
	Environment() Environment
	SkipReason(ctx context.Context) string
	Prepare(ctx context.Context) error
	Run(ctx context.Context, spec RunSpec, ref Reference) RunRecord
}

// RunRecord is one raw run (or one explicit skip marker) in the report.
type RunRecord struct {
	Target            string          `json:"target"`
	Protocol          string          `json:"protocol"`
	Sync              string          `json:"sync,omitempty"`
	Durability        string          `json:"durability"`
	AckDurability     string          `json:"ack_durability,omitempty"`
	StorageDurability string          `json:"storage_durability,omitempty"`
	Iteration         int             `json:"iteration"`
	Sequence          int             `json:"sequence"`
	StartedUTC        time.Time       `json:"started_utc"`
	Skipped           bool            `json:"skipped,omitempty"`
	SkipReason        string          `json:"skip_reason,omitempty"`
	Valid             bool            `json:"valid"`
	Failure           string          `json:"failure,omitempty"`
	ReadinessNS       int64           `json:"readiness_ns"`
	Ingest            IngestStats     `json:"ingest"`
	Verification      Verification    `json:"verification"`
	Resources         ResourceSummary `json:"resources"`
}

func allocateLoopbackPorts(n int) ([]int, error) {
	if n <= 0 {
		return nil, fmt.Errorf("invalid port count %d", n)
	}
	listeners := make([]net.Listener, 0, n)
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	ports := make([]int, 0, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		listeners = append(listeners, ln)
		addr, ok := ln.Addr().(*net.TCPAddr)
		if !ok {
			return nil, fmt.Errorf("unexpected listener address %s", ln.Addr())
		}
		ports = append(ports, addr.Port)
	}
	return ports, nil
}
