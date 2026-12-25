package compare

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ResourceSample is one observation of a target's OS processes, RSS, and
// container cgroup telemetry.
type ResourceSample struct {
	Processes         int     `json:"processes"`
	RSSBytes          int64   `json:"rss_bytes"`
	Containers        int     `json:"containers,omitempty"`
	StartupContainers int     `json:"startup_containers,omitempty"`
	ContainerThreads  int     `json:"container_threads,omitempty"`
	ContainerMemBytes int64   `json:"container_mem_bytes,omitempty"`
	DockerCPUPerc     float64 `json:"docker_cpu_percent,omitempty"`
}

// ResourceSummary records the observed process/memory range, the final disk
// footprint (including Compose data volumes and container writable layers), and
// exact process CPU time where available.
type ResourceSummary struct {
	ProcessCountMin      int     `json:"process_count_min"`
	ProcessCountMax      int     `json:"process_count_max"`
	ContainersMax        int     `json:"containers_max,omitempty"`
	StartupContainers    int     `json:"startup_containers,omitempty"`
	ContainerThreadsMax  int     `json:"container_threads_max,omitempty"`
	RSSBytesMax          int64   `json:"rss_bytes_max"`
	ContainerMemBytesMax int64   `json:"container_mem_bytes_max,omitempty"`
	DiskBytes            int64   `json:"disk_bytes"`
	DiskVolumeBytes      int64   `json:"disk_volume_bytes,omitempty"`
	DiskWritableBytes    int64   `json:"disk_writable_layer_bytes,omitempty"`
	Samples              int     `json:"samples"`
	SampleErrors         int     `json:"sample_errors,omitempty"`
	DockerCPUPercMax     float64 `json:"docker_cpu_percent_max,omitempty"`
	CPUUserNS            int64   `json:"cpu_user_ns,omitempty"`
	CPUSystemNS          int64   `json:"cpu_system_ns,omitempty"`
}

// parseProcessTree counts rootPID and all of its descendants from
// `ps -axo pid=,ppid=,rss=` output and sums their resident memory. RSS is
// reported by ps in KiB on the supported platforms.
func parseProcessTree(out []byte, rootPID int) (processes int, rssBytes int64, err error) {
	if rootPID <= 0 {
		return 0, 0, fmt.Errorf("invalid root pid %d", rootPID)
	}
	type proc struct {
		pid, ppid int
		rssKiB    int64
	}
	procs := make(map[int]proc)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil || pid <= 0 {
			continue
		}
		ppid, err := strconv.Atoi(fields[1])
		if err != nil || ppid < 0 {
			continue
		}
		rss, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || rss < 0 {
			continue
		}
		procs[pid] = proc{pid: pid, ppid: ppid, rssKiB: rss}
	}
	if _, ok := procs[rootPID]; !ok {
		return 0, 0, fmt.Errorf("root pid %d not found in process list", rootPID)
	}
	children := make(map[int][]int)
	for pid, p := range procs {
		children[p.ppid] = append(children[p.ppid], pid)
	}
	queue := []int{rootPID}
	seen := map[int]bool{rootPID: true}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		p := procs[pid]
		processes++
		rssBytes += p.rssKiB * 1024
		kids := append([]int(nil), children[pid]...)
		sort.Ints(kids)
		for _, kid := range kids {
			if seen[kid] {
				continue
			}
			seen[kid] = true
			queue = append(queue, kid)
		}
	}
	return processes, rssBytes, nil
}

func sampleProcessTree(ctx context.Context, rootPID int) (ResourceSample, error) {
	cmd := exec.CommandContext(ctx, "ps", "-axo", "pid=,ppid=,rss=")
	out, err := cmd.Output()
	if err != nil {
		return ResourceSample{}, fmt.Errorf("sample process tree: %w", err)
	}
	procs, rss, err := parseProcessTree(out, rootPID)
	if err != nil {
		return ResourceSample{}, err
	}
	return ResourceSample{Processes: procs, RSSBytes: rss}, nil
}

// summarizeResources aggregates samples into the report's resource summary.
func summarizeResources(samples []ResourceSample, sampleErrors int, diskBytes, cpuUserNS, cpuSystemNS int64) ResourceSummary {
	out := ResourceSummary{
		DiskBytes:    diskBytes,
		Samples:      len(samples),
		SampleErrors: sampleErrors,
		CPUUserNS:    cpuUserNS,
		CPUSystemNS:  cpuSystemNS,
	}
	if len(samples) == 0 {
		return out
	}
	out.ProcessCountMin = samples[0].Processes
	out.ProcessCountMax = samples[0].Processes
	for _, s := range samples {
		if s.Processes < out.ProcessCountMin {
			out.ProcessCountMin = s.Processes
		}
		if s.Processes > out.ProcessCountMax {
			out.ProcessCountMax = s.Processes
		}
		if s.RSSBytes > out.RSSBytesMax {
			out.RSSBytesMax = s.RSSBytes
		}
		if s.Containers > out.ContainersMax {
			out.ContainersMax = s.Containers
		}
		if s.StartupContainers > out.StartupContainers {
			out.StartupContainers = s.StartupContainers
		}
		if s.ContainerThreads > out.ContainerThreadsMax {
			out.ContainerThreadsMax = s.ContainerThreads
		}
		if s.ContainerMemBytes > out.ContainerMemBytesMax {
			out.ContainerMemBytesMax = s.ContainerMemBytes
		}
		if s.DockerCPUPerc > out.DockerCPUPercMax {
			out.DockerCPUPercMax = s.DockerCPUPerc
		}
	}
	return out
}

// dirBytes returns the total size of regular files below dir.
func dirBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total, err
}

// CommandResult is the captured output of an external command.
type CommandResult struct {
	Stdout []byte
	Stderr []byte
}

// CommandRunner executes external commands. Tests inject fakes.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (CommandResult, error)
}

// ExecRunner runs real processes.
type ExecRunner struct{}

func (ExecRunner) Run(ctx context.Context, name string, args ...string) (CommandResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return CommandResult{Stdout: []byte(stdout.String()), Stderr: []byte(stderr.String())}, err
}

func runCommand(ctx context.Context, runner CommandRunner, name string, args ...string) ([]byte, error) {
	res, err := runner.Run(ctx, name, args...)
	if err == nil {
		return res.Stdout, nil
	}
	detail := strings.TrimSpace(string(res.Stderr))
	if detail == "" {
		detail = strings.TrimSpace(string(res.Stdout))
	}
	if len(detail) > 1500 {
		detail = detail[:1500] + "..."
	}
	call := name
	if len(args) > 0 {
		call += " " + strings.Join(args, " ")
	}
	if len(call) > 256 {
		call = call[:256] + "..."
	}
	if detail != "" {
		return res.Stdout, fmt.Errorf("%s: %w: %s", call, err, detail)
	}
	return res.Stdout, fmt.Errorf("%s: %w", call, err)
}

// parseDockerStats parses lines of `PIDs|MemUsage|CPUPerc` produced by
// docker stats --format. PIDs is the container cgroup task/thread count and
// MemUsage is cgroup memory usage (not ps RSS).
func parseDockerStats(out []byte) (threads int, memBytes int64, cpuPercent float64, containers int, err error) {
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 3 {
			return 0, 0, 0, 0, fmt.Errorf("unexpected docker stats line %q", line)
		}
		pids, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil || pids < 0 {
			return 0, 0, 0, 0, fmt.Errorf("invalid container PIDs %q", parts[0])
		}
		mem, err := parseDockerSize(strings.SplitN(strings.TrimSpace(parts[1]), "/", 2)[0])
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("container memory %q: %w", parts[1], err)
		}
		cpu, err := parseDockerPercent(parts[2])
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("container CPU %q: %w", parts[2], err)
		}
		threads += pids
		memBytes += mem
		cpuPercent += cpu
		containers++
	}
	if containers == 0 {
		return 0, 0, 0, 0, fmt.Errorf("docker stats returned no containers")
	}
	return threads, memBytes, cpuPercent, containers, nil
}

func matchDockerContainerID(got string, expected []string) (string, bool) {
	got = strings.TrimSpace(got)
	if got == "" {
		return "", false
	}
	var match string
	for _, want := range expected {
		if want == got || strings.HasPrefix(want, got) || strings.HasPrefix(got, want) {
			if match != "" {
				return "", false
			}
			match = want
		}
	}
	return match, match != ""
}

// parseDockerStatsByID parses lines of `ID|PIDs|MemUsage|CPUPerc` and requires
// every expected container ID to appear exactly once.
func parseDockerStatsByID(out []byte, expectedIDs []string) (threads int, memBytes int64, cpuPercent float64, err error) {
	if len(expectedIDs) == 0 {
		return 0, 0, 0, fmt.Errorf("no expected containers for docker stats")
	}
	seen := make(map[string]bool, len(expectedIDs))
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 4 {
			return 0, 0, 0, fmt.Errorf("unexpected docker stats line %q", line)
		}
		canonicalID, ok := matchDockerContainerID(parts[0], expectedIDs)
		if !ok {
			return 0, 0, 0, fmt.Errorf("unexpected container %q in docker stats", parts[0])
		}
		if seen[canonicalID] {
			return 0, 0, 0, fmt.Errorf("duplicate container %q in docker stats", canonicalID)
		}
		seen[canonicalID] = true
		pids, err := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil || pids < 0 {
			return 0, 0, 0, fmt.Errorf("invalid container PIDs %q", parts[1])
		}
		mem, err := parseDockerSize(strings.SplitN(strings.TrimSpace(parts[2]), "/", 2)[0])
		if err != nil {
			return 0, 0, 0, fmt.Errorf("container memory %q: %w", parts[2], err)
		}
		cpu, err := parseDockerPercent(parts[3])
		if err != nil {
			return 0, 0, 0, fmt.Errorf("container CPU %q: %w", parts[3], err)
		}
		threads += pids
		memBytes += mem
		cpuPercent += cpu
	}
	for _, want := range expectedIDs {
		if !seen[want] {
			return 0, 0, 0, fmt.Errorf("docker stats missing container %s", want)
		}
	}
	return threads, memBytes, cpuPercent, nil
}

// parseDockerTop parses `docker top <id> -eo pid=,rss=` output and returns
// actual OS process count and summed resident set size (RSS in bytes).
func parseDockerTop(out []byte) (processes int, rssBytes int64, err error) {
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) >= 2 && strings.EqualFold(fields[0], "PID") && strings.EqualFold(fields[1], "RSS") {
			continue
		}
		if len(fields) < 2 {
			return 0, 0, fmt.Errorf("unexpected docker top line %q", strings.TrimSpace(line))
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil || pid <= 0 {
			return 0, 0, fmt.Errorf("invalid docker top pid %q", fields[0])
		}
		rssKiB, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || rssKiB < 0 {
			return 0, 0, fmt.Errorf("invalid docker top rss %q", fields[1])
		}
		processes++
		rssBytes += rssKiB * 1024
	}
	if processes == 0 {
		return 0, 0, fmt.Errorf("docker top returned no processes")
	}
	return processes, rssBytes, nil
}

// parseDockerWritableSizes parses `docker ps -a --size --format "{{.ID}}|{{.Size}}"`
// lines (e.g. `id|12.4MB (virtual 412MB)`) and returns summed writable-layer bytes.
func parseDockerWritableSizes(out []byte, expectedIDs []string) (int64, error) {
	if len(expectedIDs) == 0 {
		return 0, fmt.Errorf("no expected containers for writable layer sizing")
	}
	seen := make(map[string]bool, len(expectedIDs))
	var total int64
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 2 {
			return 0, fmt.Errorf("unexpected docker ps size line %q", line)
		}
		canonicalID, ok := matchDockerContainerID(parts[0], expectedIDs)
		if !ok {
			return 0, fmt.Errorf("unexpected container %q in docker ps size output", parts[0])
		}
		if seen[canonicalID] {
			return 0, fmt.Errorf("duplicate container %q in docker ps size output", canonicalID)
		}
		seen[canonicalID] = true
		writableField := strings.TrimSpace(strings.SplitN(parts[1], "(", 2)[0])
		n, err := parseDockerSize(writableField)
		if err != nil {
			return 0, fmt.Errorf("container %s writable size %q: %w", canonicalID, parts[1], err)
		}
		total += n
	}
	for _, want := range expectedIDs {
		if !seen[want] {
			return 0, fmt.Errorf("docker ps size missing container %s", want)
		}
	}
	return total, nil
}

func parseDockerPercent(s string) (float64, error) {
	s = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), "%"))
	if s == "" {
		return 0, fmt.Errorf("empty percentage")
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("invalid percentage %q", s)
	}
	return f, nil
}

func parseDockerSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	i := 0
	for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || s[i] == '.') {
		i++
	}
	if i == 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	num, err := strconv.ParseFloat(s[:i], 64)
	if err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num < 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	unit := strings.ToLower(strings.TrimSpace(s[i:]))
	var mult float64
	switch unit {
	case "b", "":
		mult = 1
	case "kb", "k":
		mult = 1e3
	case "kib", "ki":
		mult = 1 << 10
	case "mb", "m":
		mult = 1e6
	case "mib", "mi":
		mult = 1 << 20
	case "gb", "g":
		mult = 1e9
	case "gib", "gi":
		mult = 1 << 30
	case "tb", "t":
		mult = 1e12
	case "tib", "ti":
		mult = 1 << 40
	case "pb":
		mult = 1e15
	case "pib":
		mult = 1 << 50
	default:
		return 0, fmt.Errorf("unknown size unit %q", s[i:])
	}
	return int64(num * mult), nil
}

// resourceSampler periodically collects ResourceSamples until stopped.
type resourceSampler struct {
	interval time.Duration
	sample   func(context.Context) (ResourceSample, error)

	mu      sync.Mutex
	samples []ResourceSample
	errors  int

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
}

func newResourceSampler(interval time.Duration, fn func(context.Context) (ResourceSample, error)) *resourceSampler {
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	return &resourceSampler{interval: interval, sample: fn, stop: make(chan struct{}), done: make(chan struct{})}
}

func (rs *resourceSampler) Start(ctx context.Context) {
	go func() {
		defer close(rs.done)
		rs.collect(ctx)
		ticker := time.NewTicker(rs.interval)
		defer ticker.Stop()
		for {
			select {
			case <-rs.stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				rs.collect(ctx)
			}
		}
	}()
}

func (rs *resourceSampler) collect(ctx context.Context) {
	sampleCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s, err := rs.sample(sampleCtx)
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if err != nil {
		rs.errors++
		return
	}
	rs.samples = append(rs.samples, s)
}

func (rs *resourceSampler) Stop() {
	if rs == nil {
		return
	}
	rs.stopOnce.Do(func() { close(rs.stop) })
	<-rs.done
}

func (rs *resourceSampler) Summary(diskBytes, cpuUserNS, cpuSystemNS int64) ResourceSummary {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	samples := append([]ResourceSample(nil), rs.samples...)
	errs := rs.errors
	return summarizeResources(samples, errs, diskBytes, cpuUserNS, cpuSystemNS)
}
