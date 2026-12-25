package compare

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type dockerTestRunner struct {
	mu          sync.Mutex
	commands    []string
	pulls       []string
	inspects    []string
	upCalls     int
	psCalls     int
	stopCalls   int
	downCalls   int
	statsArgs   [][]string
	topCalls    int
	downFails   int

	failVersion    bool
	failCompose    bool
	failPull       bool
	failStats      bool
	failTop        bool
	missingService string
	leftoverIDs    string
	leftoverVols   string
	psOutput       string
	psEmpty        bool
	upErr          error
	stopErr        error
	downErr        error
	present        map[string]bool
	upHook         func(args []string) error
}

func (r *dockerTestRunner) Run(ctx context.Context, name string, args ...string) (CommandResult, error) {
	r.mu.Lock()
	r.commands = append(r.commands, name+" "+strings.Join(args, " "))
	r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return CommandResult{}, err
	}
	if name != "docker" {
		return CommandResult{}, fmt.Errorf("unexpected executable %q", name)
	}
	if len(args) == 0 {
		return CommandResult{}, errors.New("missing docker subcommand")
	}
	ok := func(out string) (CommandResult, error) {
		return CommandResult{Stdout: []byte(out)}, nil
	}
	fail := func(msg string) (CommandResult, error) {
		return CommandResult{Stderr: []byte(msg)}, errors.New("exit status 1")
	}
	switch args[0] {
	case "version":
		if r.failVersion {
			return fail("Cannot connect to the Docker daemon")
		}
		return ok("27.1.0\n")
	case "compose":
		if len(args) > 1 && args[1] == "version" {
			if r.failCompose {
				return fail("compose missing")
			}
			return ok("2.30.0\n")
		}
		project, composePath, sub, rest := "", "", "", []string(nil)
		for i := 1; i < len(args); i++ {
			switch args[i] {
			case "-p":
				i++
				if i < len(args) {
					project = args[i]
				}
			case "-f":
				i++
				if i < len(args) {
					composePath = args[i]
				}
			default:
				if sub == "" {
					sub = args[i]
					rest = append([]string(nil), args[i+1:]...)
				}
			}
		}
		if project == "" || composePath == "" || sub == "" {
			return fail("malformed compose command")
		}
		switch sub {
		case "up":
			r.mu.Lock()
			r.upCalls++
			hook := r.upHook
			upErr := r.upErr
			r.mu.Unlock()
			if hook != nil {
				if err := hook(args); err != nil {
					return CommandResult{}, err
				}
			}
			if upErr != nil {
				return CommandResult{}, upErr
			}
			if !strings.Contains(strings.Join(rest, " "), "-d") || !containsArg(rest, "--no-build") || !containsArg(rest, "--remove-orphans") {
				return fail("compose up missing expected flags: " + strings.Join(rest, " "))
			}
			return ok("")
		case "ps":
			r.mu.Lock()
			r.psCalls++
			out := r.psOutput
			r.mu.Unlock()
			if out != "" {
				return ok(out)
			}
			if strings.Contains(project, "otel-lgtm") {
				return ok(`[{"Service":"otel-lgtm","State":"running","Health":"healthy"}]`)
			}
			if strings.Contains(project, "signoz") {
				return ok(strings.Join([]string{
					`{"Service":"zookeeper-1","State":"running","Health":"healthy"}`,
					`{"Service":"clickhouse","State":"running","Health":"healthy"}`,
					`{"Service":"signoz-telemetrystore-migrator","State":"exited","ExitCode":0}`,
					`{"Service":"signoz","State":"running","Health":"healthy"}`,
					`{"Service":"otel-collector","State":"running","Health":"healthy"}`,
				}, "\n"))
			}
			return fail("unknown project " + project)
		case "stop":
			r.mu.Lock()
			r.stopCalls++
			stopErr := r.stopErr
			r.mu.Unlock()
			if stopErr != nil {
				return CommandResult{}, stopErr
			}
			return ok("")
		case "down":
			r.mu.Lock()
			r.downCalls++
			downErr := r.downErr
			if r.downFails > 0 {
				r.downFails--
				downErr = errors.New("transient down failure")
			}
			r.mu.Unlock()
			if downErr != nil {
				return CommandResult{}, downErr
			}
			if !containsArg(rest, "-v") || !containsArg(rest, "--remove-orphans") {
				return fail("compose down missing expected flags: " + strings.Join(rest, " "))
			}
			return ok("")
		default:
			return fail("unexpected compose subcommand " + sub)
		}
	case "pull":
		if len(args) < 2 {
			return fail("missing image")
		}
		r.mu.Lock()
		r.pulls = append(r.pulls, args[1])
		failPull := r.failPull
		if r.present == nil {
			r.present = map[string]bool{}
		}
		if !failPull {
			r.present[args[1]] = true
		}
		r.mu.Unlock()
		if failPull {
			return fail("pull denied")
		}
		return ok("")
	case "image":
		if len(args) < 3 || args[1] != "inspect" {
			return fail("unexpected image command")
		}
		r.mu.Lock()
		r.inspects = append(r.inspects, args[2])
		present := r.present[args[2]]
		r.mu.Unlock()
		if !present {
			return fail("Error response from daemon: No such image: " + args[2])
		}
		return ok("[]")
	case "ps":
		r.mu.Lock()
		outEmpty := r.psEmpty
		missing := r.missingService
		leftover := r.leftoverIDs
		r.mu.Unlock()
		if containsArg(args, "-aq") {
			return ok(leftover)
		}
		if outEmpty {
			return ok("")
		}
		joined := strings.Join(args, " ")
		isSignoz := strings.Contains(joined, "sabicmp-signoz-")
		if containsArg(args, "--size") {
			if isSignoz {
				return ok(strings.Join([]string{
					"zk1|1MiB (virtual 200MiB)",
					"ch1|4MiB (virtual 800MiB)",
					"sig1|2MiB (virtual 300MiB)",
					"col1|1MiB (virtual 250MiB)",
					"mig1|0B (virtual 100MiB)",
				}, "\n"))
			}
			return ok("otel1|3MiB (virtual 600MiB)\n")
		}
		var rows []string
		if isSignoz {
			rows = []string{
				"zk1|zookeeper-1|running",
				"ch1|clickhouse|running",
				"sig1|signoz|running",
				"col1|otel-collector|running",
				"mig1|signoz-telemetrystore-migrator|exited",
			}
		} else {
			rows = []string{"otel1|otel-lgtm|running"}
		}
		if missing != "" {
			var filtered []string
			for _, row := range rows {
				if !strings.Contains(row, "|"+missing+"|") {
					filtered = append(filtered, row)
				}
			}
			rows = filtered
		}
		return ok(strings.Join(rows, "\n") + "\n")
	case "stats":
		r.mu.Lock()
		r.statsArgs = append(r.statsArgs, append([]string(nil), args...))
		failStats := r.failStats
		r.mu.Unlock()
		if failStats {
			return fail("stats failed")
		}
		var lines []string
		for _, id := range args[4:] {
			switch id {
			case "otel1":
				lines = append(lines, "otel1|12|250MiB / 2GiB|1.5%")
			case "zk1":
				lines = append(lines, "zk1|10|50MiB / 1GiB|0.5%")
			case "ch1":
				lines = append(lines, "ch1|25|200MiB / 2GiB|2.0%")
			case "sig1":
				lines = append(lines, "sig1|8|100MiB / 1GiB|1.0%")
			case "col1":
				lines = append(lines, "col1|7|80MiB / 1GiB|0.75%")
			default:
				return fail("unexpected stats container " + id)
			}
		}
		return ok(strings.Join(lines, "\n") + "\n")
	case "top":
		r.mu.Lock()
		r.topCalls++
		failTop := r.failTop
		r.mu.Unlock()
		if failTop {
			return fail("top failed")
		}
		if len(args) != 4 || args[2] != "-eo" || args[3] != "pid,rss" {
			return fail("docker top must use -eo pid,rss (PID header required by Moby): " + strings.Join(args, " "))
		}
		switch args[1] {
		case "otel1":
			return ok("PID RSS\n1 102400\n2 51200\n3 25600\n")
		case "zk1":
			return ok("PID RSS\n1 40960\n")
		case "ch1":
			return ok("PID RSS\n1 153600\n2 10240\n")
		case "sig1":
			return ok("PID RSS\n1 81920\n")
		case "col1":
			return ok("PID RSS\n1 61440\n")
		default:
			return fail("unexpected top container " + args[1])
		}
	case "volume":
		if len(args) < 3 || args[1] != "ls" {
			return fail("unexpected volume command " + strings.Join(args, " "))
		}
		r.mu.Lock()
		downCalls := r.downCalls
		leftVols := r.leftoverVols
		r.mu.Unlock()
		if downCalls > 0 {
			return ok(leftVols)
		}
		project := ""
		for _, a := range args {
			if strings.HasPrefix(a, "label=com.docker.compose.project=") {
				project = strings.TrimPrefix(a, "label=com.docker.compose.project=")
			}
		}
		if project == "" {
			return fail("volume ls missing project filter")
		}
		if strings.Contains(project, "signoz") {
			return ok(strings.Join([]string{
				project + "_zookeeper-data",
				project + "_clickhouse-data",
				project + "_signoz-data",
			}, "\n") + "\n")
		}
		return ok(project + "_lgtm-data\n")
	case "run":
		if !containsArg(args, "--rm") || !containsArg(args, "--pull=never") || !containsArg(args, "--network=none") {
			return fail("volume sizing run missing required flags: " + strings.Join(args, " "))
		}
		if !containsArg(args, ImageOtelLGTM) && !containsArg(args, ImageClickhouse) {
			return fail("volume sizing run must use a pinned target image: " + strings.Join(args, " "))
		}
		for i, a := range args {
			if a == "-v" && i+1 < len(args) && !strings.HasSuffix(args[i+1], ":ro") {
				return fail("volume sizing mount must be read-only: " + args[i+1])
			}
		}
		return ok("456\n")
	default:
		return fail("unexpected docker command " + args[0])
	}
}

func containsArg(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

func (r *dockerTestRunner) count() (pulls, inspects, up, ps, down, stats int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pulls), len(r.inspects), r.upCalls, r.psCalls, r.downCalls, len(r.statsArgs)
}

func (r *dockerTestRunner) commandLog() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.commands, "\n")
}

type dockerPortHarness struct {
	mu         sync.Mutex
	grpcIndex  int
	listeners  []net.Listener
	servers    []*http.Server
	grpcs      []*grpc.Server
	fakes      []*fakeTraceServer
	lastPorts  []int
	httpCalls  int
	emptyExports int
}

func (h *dockerPortHarness) Allocate(n int) ([]int, error) {
	ports := make([]int, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		port := ln.Addr().(*net.TCPAddr).Port
		ports[i] = port
		if i == h.grpcIndex {
			srv := grpc.NewServer()
			fake := &fakeTraceServer{}
			collector.RegisterTraceServiceServer(srv, fake)
			go func() { _ = srv.Serve(ln) }()
			h.grpcs = append(h.grpcs, srv)
			h.fakes = append(h.fakes, fake)
		} else {
			srv := &http.Server{Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/v1/traces" {
					if req.Method != http.MethodPost {
						http.Error(rw, "method", http.StatusMethodNotAllowed)
						return
					}
					if req.Header.Get("Content-Type") != "application/x-protobuf" {
						http.Error(rw, "bad content type", http.StatusUnsupportedMediaType)
						return
					}
					body, err := io.ReadAll(req.Body)
					if err != nil {
						http.Error(rw, err.Error(), http.StatusBadRequest)
						return
					}
					var batch collector.ExportTraceServiceRequest
					if err := proto.Unmarshal(body, &batch); err != nil {
						http.Error(rw, err.Error(), http.StatusBadRequest)
						return
					}
					h.mu.Lock()
					h.httpCalls++
					if len(batch.ResourceSpans) == 0 {
						h.emptyExports++
					}
					h.mu.Unlock()
					rw.Header().Set("Content-Type", "application/x-protobuf")
					rw.WriteHeader(http.StatusOK)
					return
				}
				rw.Header().Set("Content-Type", "application/json")
				rw.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(rw, `{"status":"Server available","database":"ok","upSince":"2026-01-01T00:00:00Z"}`)
			})}
			go func() { _ = srv.Serve(ln) }()
			h.servers = append(h.servers, srv)
		}
		h.listeners = append(h.listeners, ln)
	}
	h.mu.Lock()
	h.lastPorts = append([]int(nil), ports...)
	h.mu.Unlock()
	return ports, nil
}

func (h *dockerPortHarness) portAt(i int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if i < 0 || i >= len(h.lastPorts) {
		return -1
	}
	return h.lastPorts[i]
}

func (h *dockerPortHarness) lastFake() *fakeTraceServer {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.fakes) == 0 {
		return nil
	}
	return h.fakes[len(h.fakes)-1]
}

func (h *dockerPortHarness) Close() {
	for _, srv := range h.grpcs {
		srv.Stop()
	}
	for _, srv := range h.servers {
		_ = srv.Close()
	}
	for _, ln := range h.listeners {
		_ = ln.Close()
	}
}

func TestDockerAllocatePorts(t *testing.T) {
	var gotN int
	cfg := Config{PortAllocator: func(n int) ([]int, error) {
		gotN = n
		out := make([]int, n)
		for i := range out {
			out[i] = 100 + i
		}
		return out, nil
	}}
	d := NewDockerDriver(TargetOtelLGTM, cfg, t.TempDir()).(*dockerDriver)
	ports, err := d.allocatePorts()
	if err != nil || gotN != 8 {
		t.Fatalf("otel ports=%+v err=%v n=%d", ports, err, gotN)
	}
	wantOtel := composePorts{HTTP: 100, GRPC: 101, Tempo: 102, CollectorHealth: 103, Grafana: 104, Loki: 105, Prometheus: 106, Pyroscope: 107}
	if ports != wantOtel {
		t.Errorf("otel ports=%+v, want %+v", ports, wantOtel)
	}
	d = NewDockerDriver(TargetSignoz, cfg, t.TempDir()).(*dockerDriver)
	ports, err = d.allocatePorts()
	if err != nil || gotN != 5 {
		t.Fatalf("signoz ports=%+v err=%v n=%d", ports, err, gotN)
	}
	wantSignoz := composePorts{GRPC: 100, HTTP: 101, CollectorHealth: 102, ClickHouse: 103, Signoz: 104}
	if ports != wantSignoz {
		t.Errorf("signoz ports=%+v, want %+v", ports, wantSignoz)
	}

	allocErr := errors.New("no ports")
	badAllocators := map[string]func(int) ([]int, error){
		"error": func(int) ([]int, error) { return nil, allocErr },
		"short": func(n int) ([]int, error) { return []int{1, 2}, nil },
		"duplicate": func(n int) ([]int, error) {
			out := make([]int, n)
			for i := range out {
				out[i] = 100
			}
			return out, nil
		},
		"range": func(n int) ([]int, error) {
			out := make([]int, n)
			for i := range out {
				out[i] = 70000
			}
			return out, nil
		},
	}
	for name, alloc := range badAllocators {
		d := NewDockerDriver(TargetOtelLGTM, Config{PortAllocator: alloc}, t.TempDir()).(*dockerDriver)
		if _, err := d.allocatePorts(); err == nil {
			t.Errorf("%s allocator accepted", name)
		}
	}
	unknown := NewDockerDriver("unknown", Config{PortAllocator: func(n int) ([]int, error) { return make([]int, n), nil }}, t.TempDir()).(*dockerDriver)
	if _, err := unknown.allocatePorts(); err == nil {
		t.Error("unknown target allocated ports")
	}
}

func TestDockerSkipAndPrepare(t *testing.T) {
	newDriver := func(target string, runner *dockerTestRunner, offline bool) *dockerDriver {
		return NewDockerDriver(target, Config{
			Sync: "batch", Offline: offline, Runner: runner, ReadyTimeout: time.Second,
			ReadbackTimeout: time.Second, DockerSampleInterval: time.Millisecond,
		}, t.TempDir()).(*dockerDriver)
	}

	unavailable := newDriver(TargetOtelLGTM, &dockerTestRunner{failVersion: true}, false)
	if reason := unavailable.SkipReason(context.Background()); !strings.HasPrefix(reason, "docker unavailable:") || !strings.Contains(reason, "docker version") {
		t.Errorf("version unavailable reason=%q", reason)
	}
	composeMissing := newDriver(TargetOtelLGTM, &dockerTestRunner{failCompose: true}, false)
	if reason := composeMissing.SkipReason(context.Background()); !strings.HasPrefix(reason, "docker unavailable:") || !strings.Contains(reason, "docker compose") {
		t.Errorf("compose unavailable reason=%q", reason)
	}

	runner := &dockerTestRunner{}
	missing := newDriver(TargetOtelLGTM, runner, true)
	if reason := missing.SkipReason(context.Background()); reason != "docker offline: image not present: "+ImageOtelLGTM {
		t.Errorf("offline missing reason=%q", reason)
	}
	if err := missing.Prepare(context.Background()); err == nil || !strings.Contains(err.Error(), "offline image") {
		t.Errorf("offline Prepare error=%v", err)
	}
	pulls, inspects, _, _, _, _ := runner.count()
	if pulls != 0 || inspects != 2 {
		t.Errorf("offline missing calls: pulls=%d inspects=%d", pulls, inspects)
	}

	runner = &dockerTestRunner{present: map[string]bool{}}
	for _, image := range signozImages() {
		runner.present[image] = true
	}
	ready := newDriver(TargetSignoz, runner, true)
	if reason := ready.SkipReason(context.Background()); reason != "" {
		t.Errorf("offline present reason=%q", reason)
	}
	if err := ready.Prepare(context.Background()); err != nil {
		t.Errorf("offline present Prepare: %v", err)
	}
	pulls, inspects, _, _, _, _ = runner.count()
	if pulls != 0 || inspects != 2*len(signozImages()) {
		t.Errorf("offline present calls: pulls=%d inspects=%d", pulls, inspects)
	}

	runner = &dockerTestRunner{present: map[string]bool{}}
	online := newDriver(TargetOtelLGTM, runner, false)
	if reason := online.SkipReason(context.Background()); reason != "" {
		t.Errorf("online skip reason=%q", reason)
	}
	if err := online.Prepare(context.Background()); err != nil {
		t.Fatalf("online Prepare: %v", err)
	}
	pulls, inspects, _, _, _, _ = runner.count()
	if pulls != 1 || inspects != 0 || !runner.present[ImageOtelLGTM] {
		t.Errorf("online Prepare calls: pulls=%d inspects=%d present=%v", pulls, inspects, runner.present)
	}

	runner = &dockerTestRunner{failPull: true}
	failing := newDriver(TargetOtelLGTM, runner, false)
	if err := failing.Prepare(context.Background()); err == nil || !strings.Contains(err.Error(), "pull "+ImageOtelLGTM) {
		t.Errorf("pull failure error=%v", err)
	}
	if err := failing.Prepare(context.Background()); err == nil {
		t.Error("pull failure succeeded on retry")
	}

	env := ready.Environment()
	if env.Target != TargetSignoz || env.SignalScope != SignalScopeTracesOnly || env.Durability != DurabilitySignoz {
		t.Errorf("environment=%+v", env)
	}
	if len(env.Images) != len(signozImages()) || env.ConfigSHA256 == nil || len(env.ConfigSHA256) == 0 {
		t.Errorf("environment pins=%+v", env)
	}
	// Returned environment must be a copy.
	env.Images[0] = "mutated"
	env.ConfigSHA256["x"] = "mutated"
	if again := ready.Environment(); again.Images[0] == "mutated" || again.ConfigSHA256["x"] == "mutated" {
		t.Error("Environment returned aliased fields")
	}
}

func TestParseComposePSAndStates(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []composeServiceState
	}{
		{
			name: "array",
			in:   `[{"Service":"otel-lgtm","State":"Running","Health":"healthy"},{"Name":"signoz","Status":"exited","ExitCode":"2"}]`,
			want: []composeServiceState{
				{Service: "otel-lgtm", State: "running", Health: "healthy"},
				{Service: "signoz", State: "exited", ExitCode: 2},
			},
		},
		{
			name: "ndjson",
			in:   "{\"service\":\"a\",\"state\":\"running\"}\n{\"SERVICE\":\"b\",\"HEALTH\":\"starting\",\"exit_code\":0}\n",
			want: []composeServiceState{
				{Service: "a", State: "running"},
				{Service: "b", Health: "starting", ExitCode: 0},
			},
		},
		{name: "empty", in: "  \n", want: nil},
		{name: "empty array", in: "[]", want: []composeServiceState{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseComposePS([]byte(tc.in))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("entry %d=%+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}
	for _, bad := range []string{"[", "[1]", `[{"State":"running"}]`, `{"state":"running"}`, `"string"`} {
		got, err := parseComposePS([]byte(bad))
		if err == nil {
			t.Errorf("parseComposePS(%q)=%+v succeeded", bad, got)
		}
	}

	otelRunning := composeServiceState{Service: "otel-lgtm", State: "running", Health: "healthy"}
	otelNoHealth := composeServiceState{Service: "otel-lgtm", State: "running"}
	if err := checkComposeStates(TargetOtelLGTM, []composeServiceState{otelRunning}); err != nil {
		t.Errorf("valid otel states rejected: %v", err)
	}
	if err := checkComposeStates(TargetOtelLGTM, []composeServiceState{otelNoHealth}); err != nil {
		t.Errorf("otel without healthcheck rejected: %v", err)
	}
	for name, states := range map[string][]composeServiceState{
		"missing":  nil,
		"exited":   {{Service: "otel-lgtm", State: "exited"}},
		"starting": {{Service: "otel-lgtm", State: "running", Health: "starting"}},
		"no state": {{Service: "otel-lgtm", Health: "healthy"}},
	} {
		if err := checkComposeStates(TargetOtelLGTM, states); err == nil {
			t.Errorf("otel %s states accepted", name)
		}
	}

	validSignoz := []composeServiceState{
		{Service: "zookeeper-1", State: "running"},
		{Service: "clickhouse", State: "running", Health: "healthy"},
		{Service: "signoz-telemetrystore-migrator", State: "exited"},
		{Service: "signoz", State: "running", Health: "healthy"},
		{Service: "otel-collector", State: "running"},
	}
	if err := checkComposeStates(TargetSignoz, validSignoz); err != nil {
		t.Errorf("valid signoz states rejected: %v", err)
	}
	for name, mutate := range map[string]func([]composeServiceState) []composeServiceState{
		"missing zookeeper": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			return out[1:]
		},
		"missing migrator": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			return append(out[:2], out[3:]...)
		},
		"migrator running": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			out[2].State = "running"
			return out
		},
		"migrator failed": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			out[2].ExitCode = 1
			return out
		},
		"collector unhealthy": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			out[4].Health = "unhealthy"
			return out
		},
		"clickhouse pending": func(s []composeServiceState) []composeServiceState {
			out := append([]composeServiceState(nil), s...)
			out[1].State = "created"
			return out
		},
	} {
		if err := checkComposeStates(TargetSignoz, mutate(validSignoz)); err == nil {
			t.Errorf("signoz %s states accepted", name)
		}
	}
	if err := checkComposeStates("unknown", nil); err == nil {
		t.Error("unknown target states accepted")
	}
}

func TestDockerHealthValidators(t *testing.T) {
	for _, body := range []string{"", "ok", `{"status":"ok"}`, `{"status":"serving"}`, `{"status":"UP"}`, `{"other":1}`, `{bad json`} {
		if err := validateCollectorHealth([]byte(body)); err != nil {
			t.Errorf("validateCollectorHealth(%q)=%v", body, err)
		}
	}
	for _, body := range []string{`{"status":"down"}`, `{"status":"starting"}`} {
		if err := validateCollectorHealth([]byte(body)); err == nil {
			t.Errorf("validateCollectorHealth(%q) accepted", body)
		}
	}
	for _, body := range []string{`{}`, `{"database":"ok"}`, `{"database":""}`} {
		if err := validateGrafanaHealth([]byte(body)); err != nil {
			t.Errorf("validateGrafanaHealth(%q)=%v", body, err)
		}
	}
	for _, body := range []string{`{"database":"down"}`, `not json`, `[]`} {
		if err := validateGrafanaHealth([]byte(body)); err == nil {
			t.Errorf("validateGrafanaHealth(%q) accepted", body)
		}
	}
}

func TestDockerDriverRunFake(t *testing.T) {
	cases := []struct {
		target        string
		grpcIndex     int
		httpIndex     int
		readbackPort  int
		source        string
		envFiles      []string
		composeMounts []string
	}{
		{
			target: TargetOtelLGTM, grpcIndex: 1, httpIndex: 0, readbackPort: 2, source: SourceTempo,
			envFiles: []string{"otel-lgtm/otelcol-config.yaml", "otel-lgtm/tempo-config.yaml"},
			composeMounts: []string{
				"/env/otel-lgtm/otelcol-config.yaml:/otel-lgtm/otelcol-config.yaml:ro",
				"/env/otel-lgtm/tempo-config.yaml:/otel-lgtm/tempo-config.yaml:ro",
			},
		},
		{
			target: TargetSignoz, grpcIndex: 0, httpIndex: 1, readbackPort: 3, source: SourceSignoz,
			envFiles: []string{
				"signoz/otel-collector-config.yaml", "signoz/otel-collector-opamp-config.yaml",
				"clickhouse/config.xml", "clickhouse/users.xml", "clickhouse/custom-function.xml",
				"clickhouse/cluster.xml", "clickhouse/user_scripts/histogramQuantile",
			},
			composeMounts: []string{
				"/env/signoz/otel-collector-config.yaml:/etc/otel-collector-config.yaml:ro",
				"/env/clickhouse/user_scripts:/etc/clickhouse-server/user_scripts:ro",
				"clickhouse-data:/var/lib/clickhouse",
			},
		},
	}
	for _, tc := range cases {
		for _, protocol := range []string{"http", "grpc"} {
			t.Run(tc.target+"/"+protocol, func(t *testing.T) {
				harness := &dockerPortHarness{grpcIndex: tc.grpcIndex}
				defer harness.Close()
				runner := &dockerTestRunner{present: map[string]bool{}}
				var composeSaw []string
				runner.upHook = func(args []string) error {
					composePath := ""
					for i, a := range args {
						if a == "-f" && i+1 < len(args) {
							composePath = args[i+1]
						}
					}
					if composePath == "" {
						return errors.New("compose up lacks -f")
					}
					data, err := os.ReadFile(composePath)
					if err != nil {
						return err
					}
					composeSaw = append(composeSaw, string(data))
					runDir := filepath.Dir(composePath)
					for _, rel := range tc.envFiles {
						info, err := os.Stat(filepath.Join(runDir, "env", filepath.FromSlash(rel)))
						if err != nil {
							return fmt.Errorf("materialized %s: %w", rel, err)
						}
						if rel == "clickhouse/user_scripts/histogramQuantile" && info.Mode().Perm()&0o111 == 0 {
							return errors.New("histogramQuantile stub is not executable")
						}
					}
					return nil
				}

				workDir := t.TempDir()
				cfg := Config{
					Sync: "batch", Offline: true, Runner: runner, PortAllocator: harness.Allocate,
					ReadyTimeout: 5 * time.Second, ReadbackTimeout: 5 * time.Second,
					DockerSampleInterval: 5 * time.Millisecond,
				}
				d := NewDockerDriver(tc.target, cfg, workDir)
				impl, ok := d.(*dockerDriver)
				if !ok {
					t.Fatal("unexpected driver type")
				}
				readbackCalls := 0
				impl.readback = func(ctx context.Context, client *http.Client, base string, w replay.Workload) (Verification, error) {
					readbackCalls++
					wantBase := "http://127.0.0.1:" + fmt.Sprint(harness.portAt(tc.readbackPort))
					if base != wantBase {
						return Verification{}, fmt.Errorf("readback base=%q, want %q", base, wantBase)
					}
					obs, err := expectedObserved(w)
					if err != nil {
						return Verification{}, err
					}
					return verificationFrom(tc.source, obs, 1), nil
				}

				w := replay.Workload{Rows: 8, StartNS: 1_700_000_000_000_000_000}
				ref, err := BuildReference(w)
				if err != nil {
					t.Fatal(err)
				}
				expectedObs, err := expectedObserved(w)
				if err != nil {
					t.Fatal(err)
				}
				spec := RunSpec{
					Target: tc.target, Protocol: protocol, Sync: "batch",
					Durability: durabilityFor(tc.target, "batch"), Iteration: 0, Sequence: 0, Workload: w,
				}
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				rec := d.Run(ctx, spec, ref)
				if !rec.Valid || rec.Failure != "" {
					t.Fatalf("run invalid: valid=%v failure=%q", rec.Valid, rec.Failure)
				}
				if readbackCalls != 1 {
					t.Errorf("readback calls=%d, want 1", readbackCalls)
				}
				if len(composeSaw) != 1 {
					t.Fatalf("compose up calls=%d", len(composeSaw))
				}
				composeText := composeSaw[0]
				for _, want := range tc.composeMounts {
					if !strings.Contains(composeText, want) {
						t.Errorf("compose file missing mount %q:\n%s", want, composeText)
					}
				}
				if !rec.Verification.ExactTotal || !rec.Verification.ExactErrors || !rec.Verification.SampleTracesOK || !rec.Verification.NoTruncation {
					t.Errorf("verification flags incomplete: %+v", rec.Verification)
				}
				if rec.Verification.ObservedDigest != expectedObs.Digest() || rec.Verification.ReadbackSource != tc.source {
					t.Errorf("verification=%+v", rec.Verification)
				}
				if rec.Verification.TotalSpans != w.Rows || rec.Verification.ErrorSpans != w.ErrorCount() {
					t.Errorf("verification counts=%+v", rec.Verification)
				}
				if rec.Ingest.AcceptedSpans != w.Rows || rec.Ingest.AttemptedSpans != w.Rows || !rec.Ingest.Generator.ReferenceMatched ||
					rec.Ingest.Generator.ReferenceSHA != ref.ReferenceSHA || rec.Ingest.Generator.Batches != ref.BatchCount {
					t.Errorf("ingest=%+v", rec.Ingest)
				}
				wantContainers := 1
				wantStartup := 0
				wantProcs := 3
				wantRSS := int64((102400 + 51200 + 25600) * 1024)
				wantThreads := 12
				wantCgroupMem := int64(250 * (1 << 20))
				wantCPU := 1.5
				wantWritable := int64(3 * (1 << 20))
				wantIDs := "otel1"
				if tc.target == TargetSignoz {
					wantContainers = 4
					wantStartup = 1
					wantProcs = 5
					wantRSS = int64((40960 + 153600 + 10240 + 81920 + 61440) * 1024)
					wantThreads = 50
					wantCgroupMem = int64(430 * (1 << 20))
					wantCPU = 4.25
					wantWritable = int64(8 * (1 << 20))
					wantIDs = "ch1,col1,sig1,zk1"
				}
				if rec.Resources.Samples < 1 || rec.Resources.ProcessCountMax != wantProcs ||
					rec.Resources.ContainersMax != wantContainers || rec.Resources.StartupContainers != wantStartup {
					t.Errorf("resources=%+v want procs=%d containers=%d startup=%d", rec.Resources, wantProcs, wantContainers, wantStartup)
				}
				if rec.Resources.RSSBytesMax != wantRSS || rec.Resources.ContainerMemBytesMax != wantCgroupMem || rec.Resources.ContainerThreadsMax != wantThreads {
					t.Errorf("memory/threads=%+v want rss=%d cgroupMem=%d threads=%d", rec.Resources, wantRSS, wantCgroupMem, wantThreads)
				}
				if rec.Resources.DockerCPUPercMax != wantCPU {
					t.Errorf("docker cpu=%v, want %v", rec.Resources.DockerCPUPercMax, wantCPU)
				}
				if rec.Resources.DiskVolumeBytes != 456 || rec.Resources.DiskWritableBytes != wantWritable || rec.Resources.DiskBytes != 456+wantWritable {
					t.Errorf("disk=%+v want volume=456 writable=%d total=%d", rec.Resources, wantWritable, 456+wantWritable)
				}
				if rec.ReadinessNS < 0 || rec.Resources.SampleErrors != 0 {
					t.Errorf("readiness/sample errors: %+v", rec)
				}

				pulls, inspects, up, ps, down, stats := runner.count()
				if pulls != 0 || inspects != 0 || up != 1 || ps < 1 || down != 1 || stats < 1 {
					t.Errorf("runner counts: pulls=%d inspects=%d up=%d ps=%d down=%d stats=%d", pulls, inspects, up, ps, down, stats)
				}
				log := runner.commandLog()
				for _, want := range []string{
					"compose -p sabicmp-" + tc.target + "-", "up -d --no-build --remove-orphans",
					"ps -a --format json", "stop", "down -v --remove-orphans",
					"ps -a --size --filter label=com.docker.compose.project=sabicmp-" + tc.target + "-",
					"volume ls -q --filter label=com.docker.compose.project=sabicmp-" + tc.target + "-",
					"stats --no-stream --format {{.ID}}|{{.PIDs}}|{{.MemUsage}}|{{.CPUPerc}}",
					"top ",
					"-eo pid,rss",
				} {
					if !strings.Contains(log, want) {
						t.Errorf("runner log missing %q:\n%s", want, log)
					}
				}
				runner.mu.Lock()
				for _, args := range runner.statsArgs {
					if len(args) < 4+wantContainers {
						t.Errorf("stats args=%v", args)
						continue
					}
					ids := args[4:]
					if !sort.StringsAreSorted(ids) || strings.Join(ids, ",") != wantIDs {
						t.Errorf("stats container IDs=%v, want sorted %s", ids, wantIDs)
					}
				}
				runner.mu.Unlock()

				if protocol == "grpc" {
					fake := harness.lastFake()
					if fake == nil {
						t.Fatal("missing gRPC fake server")
					}
					fake.mu.Lock()
					requests, spans := len(fake.requests), append([]int(nil), fake.spans...)
					fake.mu.Unlock()
					if requests <= ref.BatchCount || spans[0] != 0 {
						t.Errorf("gRPC requests=%d spans=%v", requests, spans)
					}
					total := 0
					for _, n := range spans[1:] {
						total += n
					}
					if total != w.Rows {
						t.Errorf("gRPC spans sent=%d, want %d", total, w.Rows)
					}
				} else {
					harness.mu.Lock()
					if harness.emptyExports < 1 {
						t.Errorf("expected an empty OTLP readiness export, got http calls=%d", harness.httpCalls)
					}
					harness.mu.Unlock()
				}

				entries, err := os.ReadDir(workDir)
				if err != nil {
					t.Fatal(err)
				}
				if len(entries) != 0 {
					t.Errorf("run directory was not cleaned up: %v", entries)
				}
			})
		}
	}
}

func TestDockerDriverReadbackRetry(t *testing.T) {
	harness := &dockerPortHarness{grpcIndex: 1}
	defer harness.Close()
	runner := &dockerTestRunner{present: map[string]bool{}}
	workDir := t.TempDir()
	cfg := Config{
		Sync: "batch", Offline: true, Runner: runner, PortAllocator: harness.Allocate,
		ReadyTimeout: 5 * time.Second, ReadbackTimeout: 2 * time.Second,
		DockerSampleInterval: time.Hour,
	}
	d := NewDockerDriver(TargetOtelLGTM, cfg, workDir).(*dockerDriver)
	calls := 0
	d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
		calls++
		if calls == 1 {
			return Verification{}, errors.New("not ready yet")
		}
		obs, err := expectedObserved(w)
		if err != nil {
			return Verification{}, err
		}
		return verificationFrom(SourceTempo, obs, 1), nil
	}
	w := replay.Workload{Rows: 8, StartNS: 1_700_000_000_000_000_000}
	ref, _ := BuildReference(w)
	rec := d.Run(context.Background(), RunSpec{Target: TargetOtelLGTM, Protocol: "http", Sync: "batch", Durability: DurabilityOtelLGTM, Workload: w}, ref)
	if !rec.Valid {
		t.Fatalf("retry run failed: %s", rec.Failure)
	}
	if calls != 2 {
		t.Errorf("readback calls=%d, want 2", calls)
	}
	_, _, up, _, down, _ := runner.count()
	if up != 1 || down != 1 {
		t.Errorf("up=%d down=%d", up, down)
	}
}

func TestDockerDriverFailurePaths(t *testing.T) {
	newHarness := func() *dockerPortHarness { return &dockerPortHarness{grpcIndex: 1} }
	baseCfg := func(runner *dockerTestRunner, harness *dockerPortHarness) Config {
		return Config{
			Sync: "batch", Offline: true, Runner: runner, PortAllocator: harness.Allocate,
			ReadyTimeout: 3 * time.Second, ReadbackTimeout: 3 * time.Second,
			DockerSampleInterval: time.Millisecond,
		}
	}
	w := replay.Workload{Rows: 8, StartNS: 1_700_000_000_000_000_000}
	ref, _ := BuildReference(w)
	spec := RunSpec{Target: TargetOtelLGTM, Protocol: "http", Sync: "batch", Durability: DurabilityOtelLGTM, Workload: w}

	t.Run("compose up failure cleans up", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		runner := &dockerTestRunner{upErr: errors.New("up failed")}
		d := NewDockerDriver(TargetOtelLGTM, baseCfg(runner, harness), t.TempDir())
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "compose up:") || !strings.Contains(rec.Failure, "up failed") {
			t.Errorf("record=%+v", rec)
		}
		_, _, up, _, down, _ := runner.count()
		if up != 1 || down != 1 {
			t.Errorf("up=%d down=%d, want cleanup down", up, down)
		}
	})

	t.Run("readiness timeout", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		runner := &dockerTestRunner{psOutput: `[{"Service":"otel-lgtm","State":"exited"}]`}
		cfg := baseCfg(runner, harness)
		cfg.ReadyTimeout = 20 * time.Millisecond
		d := NewDockerDriver(TargetOtelLGTM, cfg, t.TempDir())
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "readiness timeout") || !strings.Contains(rec.Failure, "service otel-lgtm state=exited") {
			t.Errorf("record=%+v", rec)
		}
		_, _, up, ps, down, _ := runner.count()
		if up != 1 || ps < 1 || down != 1 {
			t.Errorf("up=%d ps=%d down=%d", up, ps, down)
		}
	})

	t.Run("readback timeout", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		runner := &dockerTestRunner{}
		cfg := baseCfg(runner, harness)
		cfg.ReadbackTimeout = 20 * time.Millisecond
		d := NewDockerDriver(TargetOtelLGTM, cfg, t.TempDir()).(*dockerDriver)
		d.readback = func(context.Context, *http.Client, string, replay.Workload) (Verification, error) {
			return Verification{}, errors.New("readback not ready")
		}
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "readback timeout") {
			t.Errorf("record=%+v", rec)
		}
		_, _, up, _, down, _ := runner.count()
		if up != 1 || down != 1 {
			t.Errorf("up=%d down=%d", up, down)
		}
	})

	t.Run("no resource samples", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		runner := &dockerTestRunner{failStats: true}
		cfg := baseCfg(runner, harness)
		cfg.ReadbackTimeout = 3 * time.Second
		d := NewDockerDriver(TargetOtelLGTM, cfg, t.TempDir()).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "no container resource samples collected") {
			t.Errorf("record=%+v", rec)
		}
		_, _, _, _, down, _ := runner.count()
		if down != 1 {
			t.Errorf("down=%d", down)
		}
	})

	t.Run("missing required container fails sampling", func(t *testing.T) {
		harness := &dockerPortHarness{grpcIndex: 0}
		defer harness.Close()
		runner := &dockerTestRunner{missingService: "clickhouse"}
		cfg := baseCfg(runner, harness)
		d := NewDockerDriver(TargetSignoz, cfg, t.TempDir()).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceSignoz, obs, 1), nil
		}
		signozSpec := spec
		signozSpec.Target = TargetSignoz
		signozSpec.Durability = DurabilitySignoz
		rec := d.Run(context.Background(), signozSpec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "missing required container clickhouse") {
			t.Errorf("record=%+v", rec)
		}
	})

	t.Run("down failure retries and preserves run dir", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		workDir := t.TempDir()
		runner := &dockerTestRunner{downErr: errors.New("down failed")}
		cfg := baseCfg(runner, harness)
		cfg.ReadbackTimeout = 3 * time.Second
		d := NewDockerDriver(TargetOtelLGTM, cfg, workDir).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "compose down") || !strings.Contains(rec.Failure, "down failed") || !strings.Contains(rec.Failure, "run_dir=") {
			t.Errorf("record=%+v", rec)
		}
		_, _, _, _, down, _ := runner.count()
		if down < 2 {
			t.Errorf("down called %d times, want retry (>=2)", down)
		}
		entries, err := os.ReadDir(workDir)
		if err != nil || len(entries) != 1 {
			t.Errorf("expected preserved run dir on down failure: entries=%v err=%v", entries, err)
		}
	})

	t.Run("leftover container after down fails and preserves run dir", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		workDir := t.TempDir()
		runner := &dockerTestRunner{leftoverIDs: "orphan123\n"}
		cfg := baseCfg(runner, harness)
		d := NewDockerDriver(TargetOtelLGTM, cfg, workDir).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "orphan123") {
			t.Errorf("record=%+v", rec)
		}
		entries, err := os.ReadDir(workDir)
		if err != nil || len(entries) != 1 {
			t.Errorf("expected preserved run dir on leftover container: entries=%v err=%v", entries, err)
		}
	})

	t.Run("transient down failure recovers on retry", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		workDir := t.TempDir()
		runner := &dockerTestRunner{downFails: 1}
		cfg := baseCfg(runner, harness)
		d := NewDockerDriver(TargetOtelLGTM, cfg, workDir).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		rec := d.Run(context.Background(), spec, ref)
		if !rec.Valid {
			t.Errorf("expected retry recovery, got failure: %s", rec.Failure)
		}
		_, _, _, _, down, _ := runner.count()
		if down != 2 {
			t.Errorf("down called %d times, want 2", down)
		}
	})

	t.Run("leftover volume after down fails and preserves run dir", func(t *testing.T) {
		harness := newHarness()
		defer harness.Close()
		workDir := t.TempDir()
		runner := &dockerTestRunner{leftoverVols: "orphan_vol\n"}
		cfg := baseCfg(runner, harness)
		d := NewDockerDriver(TargetOtelLGTM, cfg, workDir).(*dockerDriver)
		d.readback = func(_ context.Context, _ *http.Client, _ string, w replay.Workload) (Verification, error) {
			obs, err := expectedObserved(w)
			if err != nil {
				return Verification{}, err
			}
			return verificationFrom(SourceTempo, obs, 1), nil
		}
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "orphan_vol") {
			t.Errorf("record=%+v", rec)
		}
		entries, err := os.ReadDir(workDir)
		if err != nil || len(entries) != 1 {
			t.Errorf("expected preserved run dir on leftover volume: entries=%v err=%v", entries, err)
		}
	})

	t.Run("allocate error", func(t *testing.T) {
		d := NewDockerDriver(TargetOtelLGTM, Config{
			Sync: "batch", Offline: true, Runner: &dockerTestRunner{},
			PortAllocator: func(int) ([]int, error) { return nil, errors.New("no ports") },
		}, t.TempDir())
		rec := d.Run(context.Background(), spec, ref)
		if rec.Valid || !strings.Contains(rec.Failure, "allocate ports: no ports") {
			t.Errorf("record=%+v", rec)
		}
	})
}

func TestValidateCollectorHealthStatuses(t *testing.T) {
	for _, okBody := range []string{
		`{"status":"Server available","upSince":"2026-01-01T00:00:00Z"}`,
		`{"status":"ok"}`,
		`{"status":"SERVING"}`,
		`{"status":"up"}`,
	} {
		if err := validateCollectorHealth([]byte(okBody)); err != nil {
			t.Errorf("validateCollectorHealth(%s) = %v, want nil", okBody, err)
		}
	}
	for _, badBody := range []string{
		`{"status":"Server not available"}`,
		`{"status":"unhealthy"}`,
	} {
		if err := validateCollectorHealth([]byte(badBody)); err == nil {
			t.Errorf("validateCollectorHealth(%s) succeeded, want error", badBody)
		}
	}
}

func TestVolumeSizeShellScriptRejectsDuFailure(t *testing.T) {
	measureRoot := t.TempDir()
	volDir := filepath.Join(measureRoot, "v0")
	if err := os.MkdirAll(volDir, 0o755); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(volumeSizeShellScript, "/measure/*", measureRoot+"/*")

	runWithFakeDu := func(duBody string) (string, error) {
		binDir := t.TempDir()
		duPath := filepath.Join(binDir, "du")
		if err := os.WriteFile(duPath, []byte("#!/bin/sh\n"+duBody+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("/bin/sh", "-c", script)
		cmd.Env = append(os.Environ(), "PATH="+binDir+":"+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	// Failing du that prints partial output must fail non-zero.
	if out, err := runWithFakeDu("printf '4096\\t%s\\n' \"$2\"; exit 1"); err == nil {
		t.Fatalf("failing du succeeded with output %q, want error", out)
	}
	// Working du -sb returns exact bytes.
	if out, err := runWithFakeDu("if [ \"$1\" = \"-sb\" ]; then printf '1234\\t%s\\n' \"$2\"; exit 0; fi; exit 1"); err != nil || out != "1234" {
		t.Fatalf("du -sb: out=%q err=%v, want 1234", out, err)
	}
	// Fallback to du -sk when -sb is unsupported multiplies KiB by 1024.
	if out, err := runWithFakeDu("if [ \"$1\" = \"-sk\" ]; then printf '3\\t%s\\n' \"$2\"; exit 0; fi; exit 1"); err != nil || out != "3072" {
		t.Fatalf("du -sk fallback: out=%q err=%v, want 3072", out, err)
	}
}
