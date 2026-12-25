package compare

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type sabiDriver struct {
	cfg      Config
	workDir  string
	binary   string
	shaOnce  sync.Once
	shaValue string
	shaErr   error
}

// NewSabiDriver returns a Driver that launches the Sabi binary as a separate
// OS process for each run.
func NewSabiDriver(cfg Config, workDir string) Driver {
	return &sabiDriver{cfg: cfg, workDir: workDir, binary: cfg.SabiBinary}
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (d *sabiDriver) binarySHA() (string, error) {
	d.shaOnce.Do(func() {
		d.shaValue, d.shaErr = fileSHA256(d.binary)
	})
	return d.shaValue, d.shaErr
}

func (d *sabiDriver) Environment() Environment {
	sha, _ := d.binarySHA()
	return Environment{
		Target:            TargetSabi,
		SignalScope:       SignalScopeTracesOnly,
		Durability:        sabiDurability(d.cfg.Sync),
		AckDurability:     ackDurabilityFor(TargetSabi, d.cfg.Sync),
		StorageDurability: storageDurabilityFor(TargetSabi),
		BinarySHA256:      sha,
	}
}

func (d *sabiDriver) SkipReason(context.Context) string { return "" }

func (d *sabiDriver) Prepare(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Stat(d.binary)
	if err != nil {
		return fmt.Errorf("sabi binary %q: %w", d.binary, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("sabi binary %q is not a regular file", d.binary)
	}
	if info.Mode()&0o111 == 0 {
		return fmt.Errorf("sabi binary %q is not executable", d.binary)
	}
	if _, err := d.binarySHA(); err != nil {
		return fmt.Errorf("hash sabi binary: %w", err)
	}
	return nil
}

type sabiAddrs struct {
	API      string
	GRPC     string
	OTLPHTTP string
}

type lineSink struct {
	mu        sync.Mutex
	pending   string
	tailBuf   string
	startup   chan sabiAddrs
	announced bool
}

func newLineSink() *lineSink {
	return &lineSink{startup: make(chan sabiAddrs, 1)}
}

func parseSabiStartupLine(line string) (sabiAddrs, bool) {
	var a sabiAddrs
	fields := strings.Fields(line)
	if len(fields) == 0 || fields[0] != "sabi" {
		return a, false
	}
	for _, f := range fields[1:] {
		key, val, ok := strings.Cut(f, "=")
		if !ok {
			continue
		}
		switch key {
		case "api":
			a.API = val
		case "otlp-grpc":
			a.GRPC = val
		case "otlp-http":
			a.OTLPHTTP = val
		}
	}
	return a, a.API != "" && a.GRPC != "" && a.OTLPHTTP != ""
}

func (s *lineSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tailBuf += string(p)
	if len(s.tailBuf) > 4096 {
		s.tailBuf = s.tailBuf[len(s.tailBuf)-4096:]
	}
	s.pending += string(p)
	for {
		i := strings.IndexByte(s.pending, '\n')
		if i < 0 {
			break
		}
		line := strings.TrimRight(s.pending[:i], "\r")
		s.pending = s.pending[i+1:]
		if !s.announced {
			if addrs, ok := parseSabiStartupLine(line); ok {
				s.announced = true
				s.startup <- addrs
			}
		}
	}
	return len(p), nil
}

func (s *lineSink) tail() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.TrimSpace(s.tailBuf)
}

type sabiProcess struct {
	cmd     *exec.Cmd
	sink    *lineSink
	waitCh  chan error
	waitErr error
	reaped  bool
}

func (p *sabiProcess) waitFor(ctx context.Context, timeout time.Duration) (bool, error) {
	if p.reaped {
		return true, p.waitErr
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p.waitErr = <-p.waitCh:
		p.reaped = true
		return true, p.waitErr
	case <-ctx.Done():
		return false, nil
	case <-timer.C:
		return false, nil
	}
}

func (p *sabiProcess) cleanup() {
	if p == nil || p.reaped {
		return
	}
	_ = p.cmd.Process.Kill()
	p.waitFor(context.Background(), 5*time.Second)
}

func (d *sabiDriver) start(dataDir string) (*sabiProcess, error) {
	args := []string{
		"serve",
		"--data-dir", dataDir,
		"--api-addr", "127.0.0.1:0",
		"--otlp-grpc-addr", "127.0.0.1:0",
		"--otlp-http-addr", "127.0.0.1:0",
		"--wal-sync", d.cfg.Sync,
	}
	cmd := exec.Command(d.binary, args...)
	sink := newLineSink()
	cmd.Stderr = sink
	cmd.Stdout = io.Discard
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start sabi: %w", err)
	}
	p := &sabiProcess{cmd: cmd, sink: sink, waitCh: make(chan error, 1)}
	go func() { p.waitCh <- cmd.Wait() }()
	return p, nil
}

func checkSabiHealth(ctx context.Context, client *http.Client, base string) error {
	body, err := httpGet(ctx, client, base+"/healthz", map[string]string{"Accept": "application/json"})
	if err != nil {
		return err
	}
	root, err := decodeJSON(body)
	if err != nil {
		return fmt.Errorf("decode healthz: %w", err)
	}
	m, err := asMap(root)
	if err != nil {
		return fmt.Errorf("healthz: %w", err)
	}
	status, err := asStringField(m, "status")
	if err != nil {
		return fmt.Errorf("healthz: %w", err)
	}
	if status != "ok" {
		return fmt.Errorf("healthz status=%q", status)
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (d *sabiDriver) Run(ctx context.Context, spec RunSpec, ref Reference) (rec RunRecord) {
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

func (d *sabiDriver) run(ctx context.Context, spec RunSpec, ref Reference, rec *RunRecord) (retErr error) {
	readyStart := time.Now()
	dir, err := os.MkdirTemp(d.workDir, "sabi-*")
	if err != nil {
		return fmt.Errorf("create run directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("remove sabi run dir %s: %w", dir, err))
		}
	}()
	dataDir := filepath.Join(dir, "data")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}

	readyDeadline := readyStart.Add(d.cfg.ReadyTimeout)
	p, err := d.start(dataDir)
	if err != nil {
		return err
	}
	defer p.cleanup()

	var addrs sabiAddrs
	startupTimer := time.NewTimer(time.Until(readyDeadline))
	select {
	case addrs = <-p.sink.startup:
		startupTimer.Stop()
	case waitErr := <-p.waitCh:
		startupTimer.Stop()
		p.reaped = true
		p.waitErr = waitErr
		return fmt.Errorf("sabi exited before startup (%v): %s", waitErr, p.sink.tail())
	case <-startupTimer.C:
		return fmt.Errorf("sabi startup timeout after %s: %s", d.cfg.ReadyTimeout, p.sink.tail())
	case <-ctx.Done():
		startupTimer.Stop()
		return fmt.Errorf("sabi startup: %w", ctx.Err())
	}
	// Wait select above only observes readiness; recover exact exit status.
	// (The startup case leaves the wait goroutine running.)

	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	apiBase := "http://" + addrs.API
	endpoint := addrs.OTLPHTTP
	if spec.Protocol == "grpc" {
		endpoint = addrs.GRPC
	}
	sender, err := NewSender(spec.Protocol, endpoint, ref)
	if err != nil {
		return fmt.Errorf("create sender: %w", err)
	}
	defer sender.Close()

	var ready bool
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("sabi readiness: %w", err)
		}
		remaining := time.Until(readyDeadline)
		if remaining <= 0 {
			return fmt.Errorf("sabi readiness timeout after %s: %v", d.cfg.ReadyTimeout, lastErr)
		}
		attemptTimeout := 3 * time.Second
		if remaining < attemptTimeout {
			attemptTimeout = remaining
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := checkSabiHealth(attemptCtx, client, apiBase)
		if err == nil {
			err = sender.Readiness(attemptCtx)
		}
		cancel()
		if err == nil {
			ready = true
			break
		}
		lastErr = err
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return fmt.Errorf("sabi readiness: %w", err)
		}
	}
	if !ready {
		return fmt.Errorf("sabi not ready: %v", lastErr)
	}
	rec.ReadinessNS = time.Since(readyStart).Nanoseconds()

	pid := p.cmd.Process.Pid
	sampler := newResourceSampler(d.cfg.SabiSampleInterval, func(sctx context.Context) (ResourceSample, error) {
		return sampleProcessTree(sctx, pid)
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

	readbackStart := time.Now()
	readbackDeadline := readbackStart.Add(d.cfg.ReadbackTimeout)
	var lastReadback error
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("sabi readback: %w", err)
		}
		remaining := time.Until(readbackDeadline)
		if remaining <= 0 {
			return fmt.Errorf("sabi readback timeout after %s: %v", d.cfg.ReadbackTimeout, lastReadback)
		}
		attemptTimeout := 30 * time.Second
		if remaining < attemptTimeout {
			attemptTimeout = remaining
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		v, err := VerifySabi(attemptCtx, client, apiBase, spec.Workload)
		cancel()
		if err == nil {
			v.ReadbackNS = time.Since(readbackStart).Nanoseconds()
			rec.Verification = v
			break
		}
		lastReadback = err
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return fmt.Errorf("sabi readback: %w", err)
		}
	}

	sampler.Stop()
	// Graceful shutdown with SIGTERM.
	sigErr := p.cmd.Process.Signal(syscall.SIGTERM)
	reaped, waitErr := p.waitFor(ctx, 20*time.Second)
	if !reaped {
		p.cleanup()
		return fmt.Errorf("sabi shutdown timeout")
	}
	if waitErr != nil {
		return fmt.Errorf("sabi exit: %w: %s", waitErr, p.sink.tail())
	}
	if sigErr != nil {
		return fmt.Errorf("sabi process was not running at shutdown: %w", sigErr)
	}
	if p.cmd.ProcessState == nil {
		return errors.New("sabi exit state unavailable")
	}
	var cpuUserNS, cpuSystemNS int64
	cpuUserNS = p.cmd.ProcessState.UserTime().Nanoseconds()
	cpuSystemNS = p.cmd.ProcessState.SystemTime().Nanoseconds()

	diskBytes, err := dirBytes(dataDir)
	if err != nil {
		return fmt.Errorf("measure data directory: %w", err)
	}
	resourceSummary := sampler.Summary(diskBytes, cpuUserNS, cpuSystemNS)
	if resourceSummary.Samples == 0 {
		return fmt.Errorf("no process resource samples collected (%d sampling error(s))", resourceSummary.SampleErrors)
	}
	rec.Resources = resourceSummary
	return nil
}
