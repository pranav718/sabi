package compare

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

type verifyFunc func(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error)

type dockerDriver struct {
	target   string
	cfg      Config
	workDir  string
	env      Environment
	readback verifyFunc
}

// NewDockerDriver returns a Driver that runs one target stack with Docker
// Compose from the pinned embedded configuration.
func NewDockerDriver(target string, cfg Config, workDir string) Driver {
	hashes, _ := embeddedConfigHashes(target)
	var images []string
	switch target {
	case TargetOtelLGTM:
		images = otelLGTMImages()
	case TargetSignoz:
		images = signozImages()
	}
	d := &dockerDriver{
		target: target, cfg: cfg, workDir: workDir,
		env: Environment{
			Target:            target,
			SignalScope:       SignalScopeTracesOnly,
			Durability:        durabilityFor(target, cfg.Sync),
			AckDurability:     ackDurabilityFor(target, cfg.Sync),
			StorageDurability: storageDurabilityFor(target),
			Images:            images,
			ConfigSHA256:      hashes,
		},
	}
	switch target {
	case TargetOtelLGTM:
		d.readback = func(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error) {
			return VerifyTempo(ctx, client, base, w, time.Now())
		}
	case TargetSignoz:
		d.readback = func(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error) {
			return VerifySignoz(ctx, client, base, w)
		}
	}
	return d
}

func (d *dockerDriver) Environment() Environment {
	env := d.env
	env.Images = append([]string(nil), d.env.Images...)
	if d.env.ConfigSHA256 != nil {
		env.ConfigSHA256 = make(map[string]string, len(d.env.ConfigSHA256))
		for k, v := range d.env.ConfigSHA256 {
			env.ConfigSHA256[k] = v
		}
	}
	return env
}

func (d *dockerDriver) SkipReason(ctx context.Context) string {
	if ctx.Err() != nil {
		return ""
	}
	if _, err := runCommand(ctx, d.cfg.Runner, "docker", "version", "--format", "{{.Server.Version}}"); err != nil {
		return "docker unavailable: " + truncateText(err.Error(), 300)
	}
	if _, err := runCommand(ctx, d.cfg.Runner, "docker", "compose", "version"); err != nil {
		return "docker unavailable: docker compose: " + truncateText(err.Error(), 300)
	}
	if d.cfg.Offline {
		for _, image := range d.env.Images {
			if _, err := runCommand(ctx, d.cfg.Runner, "docker", "image", "inspect", image); err != nil {
				return "docker offline: image not present: " + image
			}
		}
	}
	return ""
}

func truncateText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func (d *dockerDriver) Prepare(ctx context.Context) error {
	if d.cfg.Offline {
		for _, image := range d.env.Images {
			if _, err := runCommand(ctx, d.cfg.Runner, "docker", "image", "inspect", image); err != nil {
				return fmt.Errorf("offline image %s: %w", image, err)
			}
		}
		return nil
	}
	for _, image := range d.env.Images {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := runCommand(ctx, d.cfg.Runner, "docker", "pull", image); err != nil {
			return fmt.Errorf("pull %s: %w", image, err)
		}
	}
	return nil
}

func loopbackURL(port int, path string) string {
	return "http://127.0.0.1:" + strconv.Itoa(port) + path
}

func (d *dockerDriver) allocatePorts() (composePorts, error) {
	type assignment struct {
		count int
		build func([]int) composePorts
	}
	var a assignment
	switch d.target {
	case TargetOtelLGTM:
		a.count = 8
		a.build = func(p []int) composePorts {
			return composePorts{
				HTTP: p[0], GRPC: p[1], Tempo: p[2], CollectorHealth: p[3],
				Grafana: p[4], Loki: p[5], Prometheus: p[6], Pyroscope: p[7],
			}
		}
	case TargetSignoz:
		a.count = 5
		a.build = func(p []int) composePorts {
			return composePorts{
				GRPC: p[0], HTTP: p[1], CollectorHealth: p[2], ClickHouse: p[3], Signoz: p[4],
			}
		}
	default:
		return composePorts{}, fmt.Errorf("unknown docker target %q", d.target)
	}
	ports, err := d.cfg.PortAllocator(a.count)
	if err != nil {
		return composePorts{}, fmt.Errorf("allocate ports: %w", err)
	}
	if len(ports) != a.count {
		return composePorts{}, fmt.Errorf("allocate ports: got %d ports, want %d", len(ports), a.count)
	}
	seen := map[int]bool{}
	for _, p := range ports {
		if p < 1 || p > 65535 {
			return composePorts{}, fmt.Errorf("allocated port %d out of range", p)
		}
		if seen[p] {
			return composePorts{}, fmt.Errorf("allocated duplicate port %d", p)
		}
		seen[p] = true
	}
	return a.build(ports), nil
}

func newProjectName(target string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("sabicmp-%s-%d", target, time.Now().UnixNano())
	}
	return "sabicmp-" + target + "-" + hex.EncodeToString(b[:])
}

type composeServiceState struct {
	Service  string
	State    string
	Health   string
	ExitCode int
}

func getFieldFold(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	for mk, mv := range m {
		for _, k := range keys {
			if strings.EqualFold(mk, k) {
				return mv
			}
		}
	}
	return nil
}

func asOptionalString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func parseComposePS(out []byte) ([]composeServiceState, error) {
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return nil, nil
	}
	var maps []map[string]any
	if strings.HasPrefix(trimmed, "[") {
		root, err := decodeJSON([]byte(trimmed))
		if err != nil {
			return nil, fmt.Errorf("decode compose ps: %w", err)
		}
		arr, err := asSlice(root)
		if err != nil {
			return nil, fmt.Errorf("decode compose ps: %w", err)
		}
		for _, item := range arr {
			m, err := asMap(item)
			if err != nil {
				return nil, fmt.Errorf("decode compose ps entry: %w", err)
			}
			maps = append(maps, m)
		}
	} else {
		for _, line := range strings.Split(trimmed, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			root, err := decodeJSON([]byte(line))
			if err != nil {
				return nil, fmt.Errorf("decode compose ps line: %w", err)
			}
			m, err := asMap(root)
			if err != nil {
				return nil, fmt.Errorf("decode compose ps line: %w", err)
			}
			maps = append(maps, m)
		}
	}
	states := make([]composeServiceState, 0, len(maps))
	for _, m := range maps {
		svc := asOptionalString(getFieldFold(m, "Service", "service", "Name", "name"))
		if svc == "" {
			return nil, fmt.Errorf("compose ps entry missing service")
		}
		st := composeServiceState{
			Service: svc,
			State:   strings.ToLower(strings.TrimSpace(asOptionalString(getFieldFold(m, "State", "state", "Status", "status")))),
			Health:  strings.ToLower(strings.TrimSpace(asOptionalString(getFieldFold(m, "Health", "health")))),
		}
		if v := getFieldFold(m, "ExitCode", "exit_code", "exitcode"); v != nil {
			if code, err := asInt64(v); err == nil {
				st.ExitCode = int(code)
			}
		}
		states = append(states, st)
	}
	return states, nil
}

func checkComposeStates(target string, states []composeServiceState) error {
	byService := make(map[string]composeServiceState, len(states))
	for _, st := range states {
		byService[st.Service] = st
	}
	required := requiredRuntimeServices(target)
	if len(required) == 0 {
		return fmt.Errorf("unknown target %q", target)
	}
	for _, svc := range required {
		st, ok := byService[svc]
		if !ok {
			return fmt.Errorf("service %s not present", svc)
		}
		if st.State != "running" {
			return fmt.Errorf("service %s state=%s", svc, st.State)
		}
		if st.Health != "" && st.Health != "healthy" {
			return fmt.Errorf("service %s health=%s", svc, st.Health)
		}
	}
	for _, svc := range startupOnlyServices(target) {
		st, ok := byService[svc]
		if !ok {
			return fmt.Errorf("service %s not present", svc)
		}
		switch st.State {
		case "running":
			return fmt.Errorf("service %s is still running", svc)
		case "exited":
			if st.ExitCode != 0 {
				return fmt.Errorf("service %s exited with code %d", svc, st.ExitCode)
			}
		default:
			return fmt.Errorf("service %s state=%s", svc, st.State)
		}
	}
	return nil
}

func (d *dockerDriver) probeHTTP(ctx context.Context, client *http.Client, port int, path, name string, validate func([]byte) error) error {
	body, err := httpGet(ctx, client, loopbackURL(port, path), map[string]string{"Accept": "application/json"})
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if validate != nil {
		if err := validate(body); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func probeCollectorHealth(ctx context.Context, client *http.Client, port int) error {
	body, err := httpGet(ctx, client, loopbackURL(port, "/"), nil)
	if err == nil {
		return validateCollectorHealth(body)
	}
	body, err2 := httpGet(ctx, client, loopbackURL(port, "/ready"), nil)
	if err2 != nil {
		return fmt.Errorf("collector health: %v (and /ready: %v)", err, err2)
	}
	return validateCollectorHealth(body)
}

func validateCollectorHealth(body []byte) error {
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "{") {
		root, err := decodeJSON(body)
		if err != nil {
			return nil
		}
		if m, err := asMap(root); err == nil {
			if status, ok := getFieldFold(m, "status").(string); ok && status != "" {
				if strings.EqualFold(status, "ok") ||
					strings.EqualFold(status, "serving") ||
					strings.EqualFold(status, "up") ||
					strings.EqualFold(status, "server available") {
					return nil
				}
				return fmt.Errorf("collector health status=%q", status)
			}
		}
	}
	return nil
}

func validateGrafanaHealth(body []byte) error {
	root, err := decodeJSON(body)
	if err != nil {
		return fmt.Errorf("decode health: %w", err)
	}
	m, err := asMap(root)
	if err != nil {
		return err
	}
	if db, ok := getFieldFold(m, "database").(string); ok && db != "" && db != "ok" {
		return fmt.Errorf("database=%q", db)
	}
	return nil
}

func (d *dockerDriver) checkEndpointsAndCompose(ctx context.Context, client *http.Client, compose func(context.Context, ...string) ([]byte, error), ports composePorts) error {
	psOut, err := compose(ctx, "ps", "-a", "--format", "json")
	if err != nil {
		return fmt.Errorf("compose ps: %w", err)
	}
	states, err := parseComposePS(psOut)
	if err != nil {
		return err
	}
	if err := checkComposeStates(d.target, states); err != nil {
		return err
	}
	switch d.target {
	case TargetOtelLGTM:
		if err := d.probeHTTP(ctx, client, ports.Tempo, "/ready", "tempo /ready", nil); err != nil {
			return err
		}
		if err := d.probeHTTP(ctx, client, ports.Grafana, "/api/health", "grafana /api/health", validateGrafanaHealth); err != nil {
			return err
		}
		if err := d.probeHTTP(ctx, client, ports.Loki, "/ready", "loki /ready", nil); err != nil {
			return err
		}
		if err := d.probeHTTP(ctx, client, ports.Prometheus, "/-/ready", "prometheus /-/ready", nil); err != nil {
			return err
		}
		if err := d.probeHTTP(ctx, client, ports.Pyroscope, "/ready", "pyroscope /ready", nil); err != nil {
			return err
		}
		if err := probeCollectorHealth(ctx, client, ports.CollectorHealth); err != nil {
			return err
		}
	case TargetSignoz:
		if err := d.probeHTTP(ctx, client, ports.Signoz, "/api/v1/health", "signoz /api/v1/health", nil); err != nil {
			return err
		}
		if err := d.probeHTTP(ctx, client, ports.ClickHouse, "/ping", "clickhouse /ping", nil); err != nil {
			return err
		}
		if err := probeCollectorHealth(ctx, client, ports.CollectorHealth); err != nil {
			return err
		}
	}
	return nil
}

type projectContainer struct {
	ID      string
	Service string
	State   string
}

func parseProjectContainers(out []byte) ([]projectContainer, error) {
	var containers []projectContainer
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 3 {
			return nil, fmt.Errorf("unexpected docker ps line %q", line)
		}
		c := projectContainer{
			ID:      strings.TrimSpace(parts[0]),
			Service: strings.TrimSpace(parts[1]),
			State:   strings.ToLower(strings.TrimSpace(parts[2])),
		}
		if c.ID == "" || c.Service == "" {
			return nil, fmt.Errorf("incomplete docker ps entry %q", line)
		}
		containers = append(containers, c)
	}
	return containers, nil
}

func (d *dockerDriver) projectContainers(ctx context.Context, project string) (runningIDs, allIDs []string, startupCount int, err error) {
	out, err := runCommand(ctx, d.cfg.Runner, "docker", "ps", "-a",
		"--filter", "label=com.docker.compose.project="+project,
		"--format", `{{.ID}}|{{.Label "com.docker.compose.service"}}|{{.State}}`,
	)
	if err != nil {
		return nil, nil, 0, err
	}
	containers, err := parseProjectContainers(out)
	if err != nil {
		return nil, nil, 0, err
	}
	byService := make(map[string]projectContainer, len(containers))
	for _, c := range containers {
		byService[c.Service] = c
		allIDs = append(allIDs, c.ID)
	}
	for _, svc := range requiredRuntimeServices(d.target) {
		c, ok := byService[svc]
		if !ok {
			return nil, nil, 0, fmt.Errorf("project %s missing required container %s", project, svc)
		}
		if c.State != "running" {
			return nil, nil, 0, fmt.Errorf("project %s required container %s state=%s", project, svc, c.State)
		}
		runningIDs = append(runningIDs, c.ID)
	}
	for _, svc := range startupOnlyServices(d.target) {
		if _, ok := byService[svc]; ok {
			startupCount++
		}
	}
	sort.Strings(runningIDs)
	sort.Strings(allIDs)
	return runningIDs, allIDs, startupCount, nil
}

func (d *dockerDriver) sampleResources(ctx context.Context, project string) (ResourceSample, error) {
	runningIDs, _, startupCount, err := d.projectContainers(ctx, project)
	if err != nil {
		return ResourceSample{}, err
	}
	args := append([]string{"stats", "--no-stream", "--format", "{{.ID}}|{{.PIDs}}|{{.MemUsage}}|{{.CPUPerc}}"}, runningIDs...)
	out, err := runCommand(ctx, d.cfg.Runner, "docker", args...)
	if err != nil {
		return ResourceSample{}, err
	}
	threads, memBytes, cpu, err := parseDockerStatsByID(out, runningIDs)
	if err != nil {
		return ResourceSample{}, err
	}
	var totalProcs int
	var totalRSS int64
	for _, id := range runningIDs {
		topOut, err := runCommand(ctx, d.cfg.Runner, "docker", "top", id, "-eo", "pid,rss")
		if err != nil {
			return ResourceSample{}, fmt.Errorf("docker top %s: %w", id, err)
		}
		procs, rss, err := parseDockerTop(topOut)
		if err != nil {
			return ResourceSample{}, fmt.Errorf("docker top %s: %w", id, err)
		}
		totalProcs += procs
		totalRSS += rss
	}
	return ResourceSample{
		Processes:         totalProcs,
		RSSBytes:          totalRSS,
		Containers:        len(runningIDs),
		StartupContainers: startupCount,
		ContainerThreads:  threads,
		ContainerMemBytes: memBytes,
		DockerCPUPerc:     cpu,
	}, nil
}

func (d *dockerDriver) measureWritableLayers(ctx context.Context, project string) (int64, error) {
	out, err := runCommand(ctx, d.cfg.Runner, "docker", "ps", "-a",
		"--filter", "label=com.docker.compose.project="+project,
		"--format", `{{.ID}}|{{.Label "com.docker.compose.service"}}|{{.State}}`,
	)
	if err != nil {
		return 0, fmt.Errorf("list project containers for disk sizing: %w", err)
	}
	containers, err := parseProjectContainers(out)
	if err != nil {
		return 0, err
	}
	byService := make(map[string]projectContainer, len(containers))
	expectedIDs := make([]string, 0, len(containers))
	for _, c := range containers {
		byService[c.Service] = c
		expectedIDs = append(expectedIDs, c.ID)
	}
	for _, svc := range requiredRuntimeServices(d.target) {
		if _, ok := byService[svc]; !ok {
			return 0, fmt.Errorf("writable layer sizing missing required container %s", svc)
		}
	}
	for _, svc := range startupOnlyServices(d.target) {
		if _, ok := byService[svc]; !ok {
			return 0, fmt.Errorf("writable layer sizing missing startup container %s", svc)
		}
	}
	sizeOut, err := runCommand(ctx, d.cfg.Runner, "docker", "ps", "-a", "--size",
		"--filter", "label=com.docker.compose.project="+project,
		"--format", "{{.ID}}|{{.Size}}",
	)
	if err != nil {
		return 0, fmt.Errorf("measure container writable layers: %w", err)
	}
	return parseDockerWritableSizes(sizeOut, expectedIDs)
}

const volumeSizeShellScript = `set -eu
total=0
for d in /measure/*; do
  if out=$(du -sb "$d" 2>/dev/null); then
    set -- $out
    b=${1:-}
    case "$b" in ''|*[!0-9]*) exit 1 ;; esac
    total=$((total + b))
  else
    out=$(du -sk "$d")
    set -- $out
    k=${1:-}
    case "$k" in ''|*[!0-9]*) exit 1 ;; esac
    total=$((total + k * 1024))
  fi
done
printf '%s\n' "$total"`

func (d *dockerDriver) measureProjectVolumes(ctx context.Context, project string) (int64, error) {
	volOut, err := runCommand(ctx, d.cfg.Runner, "docker", "volume", "ls", "-q",
		"--filter", "label=com.docker.compose.project="+project,
	)
	if err != nil {
		return 0, fmt.Errorf("list project volumes: %w", err)
	}
	found := strings.Fields(string(volOut))
	foundSet := make(map[string]bool, len(found))
	for _, v := range found {
		foundSet[v] = true
	}
	expectedNames := expectedComposeVolumes(d.target)
	if len(expectedNames) == 0 {
		return 0, fmt.Errorf("no expected volumes configured for %s", d.target)
	}
	for _, short := range expectedNames {
		full := project + "_" + short
		if !foundSet[full] {
			return 0, fmt.Errorf("project %s missing expected volume %s", project, full)
		}
	}
	sort.Strings(found)
	image := volumeMeasureImage(d.target)
	if image == "" {
		return 0, fmt.Errorf("no volume sizing image for %s", d.target)
	}
	args := []string{"run", "--rm", "--pull=never", "--network=none", "--entrypoint", "/bin/sh"}
	for i, vol := range found {
		args = append(args, "-v", fmt.Sprintf("%s:/measure/v%d:ro", vol, i))
	}
	args = append(args, image, "-c", volumeSizeShellScript)
	out, err := runCommand(ctx, d.cfg.Runner, "docker", args...)
	if err != nil {
		return 0, fmt.Errorf("measure project volumes: %w", err)
	}
	s := strings.TrimSpace(string(out))
	bytes, err := strconv.ParseInt(s, 10, 64)
	if err != nil || bytes < 0 {
		return 0, fmt.Errorf("invalid volume byte count %q", s)
	}
	return bytes, nil
}

func (d *dockerDriver) Run(ctx context.Context, spec RunSpec, ref Reference) (rec RunRecord) {
	rec = RunRecord{
		Target: spec.Target, Protocol: spec.Protocol, Sync: spec.Sync, Durability: spec.Durability,
		AckDurability: spec.AckDurability, StorageDurability: spec.StorageDurability,
		Iteration: spec.Iteration, Sequence: spec.Sequence, StartedUTC: time.Now().UTC(),
	}
	err := d.run(ctx, spec, ref, &rec)
	if err != nil {
		rec.Valid = false
		rec.Failure = err.Error()
	} else {
		rec.Valid = true
	}
	return rec
}

func (d *dockerDriver) run(ctx context.Context, spec RunSpec, ref Reference, rec *RunRecord) (retErr error) {
	ports, err := d.allocatePorts()
	if err != nil {
		return err
	}
	runDir, err := os.MkdirTemp(d.workDir, d.target+"-*")
	if err != nil {
		return fmt.Errorf("create run directory: %w", err)
	}
	project := newProjectName(d.target)
	upStarted := false
	downDone := false
	defer func() {
		if upStarted && !downDone {
			// Preserve runDir (including compose.yaml) for manual recovery when
			// container teardown did not succeed cleanly.
			return
		}
		if err := os.RemoveAll(runDir); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("remove run dir %s (project %s): %w", runDir, project, err))
		}
	}()
	envDir := filepath.Join(runDir, "env")
	if err := os.MkdirAll(envDir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", envDir, err)
	}
	if d.target == TargetOtelLGTM {
		if err := materializeOtelLGTMConfigs(envDir); err != nil {
			return fmt.Errorf("materialize otel-lgtm configs: %w", err)
		}
	}
	if d.target == TargetSignoz {
		if err := materializeSignozConfigs(envDir); err != nil {
			return fmt.Errorf("materialize signoz configs: %w", err)
		}
	}
	composeBytes, err := renderCompose(d.target, composeData{
		Project: project, RunDir: runDir, EnvDir: envDir,
		ImageOtelLGTM: ImageOtelLGTM, ImageSignoz: ImageSignoz,
		ImageCollector: ImageCollector, ImageClickhouse: ImageClickhouse, ImageZookeeper: ImageZookeeper,
		Ports: ports,
	})
	if err != nil {
		return fmt.Errorf("render compose: %w", err)
	}
	composePath := filepath.Join(runDir, "compose.yaml")
	if err := os.WriteFile(composePath, composeBytes, 0o644); err != nil {
		return fmt.Errorf("write compose: %w", err)
	}
	compose := func(c context.Context, args ...string) ([]byte, error) {
		full := append([]string{"compose", "-p", project, "-f", composePath}, args...)
		return runCommand(c, d.cfg.Runner, "docker", full...)
	}
	down := func() error {
		var lastErr error
		for attempt := 0; attempt < 2; attempt++ {
			downCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			_, err := compose(downCtx, "down", "-v", "--remove-orphans")
			cancel()
			if err == nil {
				verifyCtx, vcancel := context.WithTimeout(context.Background(), 30*time.Second)
				leftOut, leftErr := runCommand(verifyCtx, d.cfg.Runner, "docker", "ps", "-aq", "--filter", "label=com.docker.compose.project="+project)
				vcancel()
				if leftErr != nil {
					lastErr = fmt.Errorf("verify project %s removed: %w (run_dir=%s)", project, leftErr, runDir)
					continue
				}
				left := strings.Fields(string(leftOut))
				if len(left) != 0 {
					lastErr = fmt.Errorf("compose down left %d container(s) for project %s (%s; run_dir=%s)", len(left), project, strings.Join(left, ","), runDir)
					continue
				}
				volCtx, volCancel := context.WithTimeout(context.Background(), 30*time.Second)
				volOut, volErr := runCommand(volCtx, d.cfg.Runner, "docker", "volume", "ls", "-q", "--filter", "label=com.docker.compose.project="+project)
				volCancel()
				if volErr != nil {
					lastErr = fmt.Errorf("verify project %s volumes removed: %w (run_dir=%s)", project, volErr, runDir)
					continue
				}
				leftVols := strings.Fields(string(volOut))
				if len(leftVols) != 0 {
					lastErr = fmt.Errorf("compose down left %d volume(s) for project %s (%s; run_dir=%s)", len(leftVols), project, strings.Join(leftVols, ","), runDir)
					continue
				}
				downDone = true
				return nil
			}
			lastErr = fmt.Errorf("compose down (project=%s run_dir=%s): %w", project, runDir, err)
		}
		return lastErr
	}
	defer func() {
		if upStarted && !downDone {
			if err := down(); err != nil {
				retErr = errors.Join(retErr, err)
			}
		}
	}()

	readyStart := time.Now()
	upStarted = true
	upCtx, cancelUp := context.WithTimeout(ctx, d.cfg.ReadyTimeout)
	_, err = compose(upCtx, "up", "-d", "--no-build", "--remove-orphans")
	cancelUp()
	if err != nil {
		return fmt.Errorf("compose up: %w", err)
	}

	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	endpointPort := ports.HTTP
	if spec.Protocol == "grpc" {
		endpointPort = ports.GRPC
	}
	sender, err := NewSender(spec.Protocol, "127.0.0.1:"+strconv.Itoa(endpointPort), ref)
	if err != nil {
		return fmt.Errorf("create sender: %w", err)
	}
	defer sender.Close()

	deadline := readyStart.Add(d.cfg.ReadyTimeout)
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("readiness: %w", err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("readiness timeout after %s: %v", d.cfg.ReadyTimeout, lastErr)
		}
		attempt := 5 * time.Second
		if remaining < attempt {
			attempt = remaining
		}
		probeCtx, cancel := context.WithTimeout(ctx, attempt)
		err := d.checkEndpointsAndCompose(probeCtx, client, compose, ports)
		cancel()
		if err == nil {
			remaining = time.Until(deadline)
			if remaining <= 0 {
				return fmt.Errorf("readiness timeout after %s: %v", d.cfg.ReadyTimeout, lastErr)
			}
			attempt = 5 * time.Second
			if remaining < attempt {
				attempt = remaining
			}
			readyCtx, cancel := context.WithTimeout(ctx, attempt)
			err = sender.Readiness(readyCtx)
			cancel()
		}
		if err == nil {
			break
		}
		lastErr = err
		if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
			return fmt.Errorf("readiness: %w", err)
		}
	}
	rec.ReadinessNS = time.Since(readyStart).Nanoseconds()

	sampler := newResourceSampler(d.cfg.DockerSampleInterval, func(sctx context.Context) (ResourceSample, error) {
		return d.sampleResources(sctx, project)
	})
	sampler.Start(ctx)
	defer sampler.Stop()

	ingest, sendErr := sender.Send(ctx, spec.Workload)
	rec.Ingest = ingest
	if sendErr != nil {
		return fmt.Errorf("send: %w", sendErr)
	}
	if ingest.AcceptedSpans != spec.Workload.Rows || ingest.AttemptedSpans != spec.Workload.Rows {
		return fmt.Errorf("send accepted %d/%d attempted spans", ingest.AcceptedSpans, spec.Workload.Rows)
	}
	if !ingest.Generator.ReferenceMatched || ingest.Generator.ReferenceSHA != ref.ReferenceSHA {
		return fmt.Errorf("generator batches did not match reference digest")
	}

	base := loopbackURL(ports.Tempo, "")
	if d.target == TargetSignoz {
		base = loopbackURL(ports.ClickHouse, "")
	}
	readbackStart := time.Now()
	readbackDeadline := readbackStart.Add(d.cfg.ReadbackTimeout)
	var lastReadback error
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("readback: %w", err)
		}
		remaining := time.Until(readbackDeadline)
		if remaining <= 0 {
			return fmt.Errorf("readback timeout after %s: %v", d.cfg.ReadbackTimeout, lastReadback)
		}
		attempt := 30 * time.Second
		if remaining < attempt {
			attempt = remaining
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attempt)
		v, err := d.readback(attemptCtx, client, base, spec.Workload)
		cancel()
		if err == nil {
			v.ReadbackNS = time.Since(readbackStart).Nanoseconds()
			rec.Verification = v
			break
		}
		lastReadback = err
		if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
			return fmt.Errorf("readback: %w", err)
		}
	}

	sampler.Stop()
	stopCtx, cancelStop := context.WithTimeout(context.Background(), time.Minute)
	_, stopErr := compose(stopCtx, "stop")
	cancelStop()
	if stopErr != nil {
		return fmt.Errorf("compose stop: %w", stopErr)
	}
	sizeCtx, cancelSize := context.WithTimeout(context.Background(), 30*time.Second)
	writableBytes, writableErr := d.measureWritableLayers(sizeCtx, project)
	cancelSize()
	if writableErr != nil {
		return writableErr
	}
	volSizeCtx, cancelVolSize := context.WithTimeout(context.Background(), time.Minute)
	volumeBytes, volErr := d.measureProjectVolumes(volSizeCtx, project)
	cancelVolSize()
	if volErr != nil {
		return volErr
	}
	if err := down(); err != nil {
		return err
	}
	resourceSummary := sampler.Summary(volumeBytes+writableBytes, 0, 0)
	resourceSummary.DiskVolumeBytes = volumeBytes
	resourceSummary.DiskWritableBytes = writableBytes
	if resourceSummary.Samples == 0 {
		return fmt.Errorf("no container resource samples collected (%d sampling error(s))", resourceSummary.SampleErrors)
	}
	rec.Resources = resourceSummary
	return nil
}

// SampleErrorCount exposes the sampling error count for error messages.
