package compare

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/bench/replay"
)

func TestParseSabiStartupLine(t *testing.T) {
	got, ok := parseSabiStartupLine("sabi api=127.0.0.1:1234 otlp-grpc=127.0.0.1:5678 otlp-http=127.0.0.1:9012")
	if !ok || got.API != "127.0.0.1:1234" || got.GRPC != "127.0.0.1:5678" || got.OTLPHTTP != "127.0.0.1:9012" {
		t.Fatalf("parse=%+v ok=%v", got, ok)
	}
	got, ok = parseSabiStartupLine("sabi otlp-http=127.0.0.1:1 extra=value api=127.0.0.1:2 otlp-grpc=127.0.0.1:3")
	if !ok || got.API != "127.0.0.1:2" || got.GRPC != "127.0.0.1:3" || got.OTLPHTTP != "127.0.0.1:1" {
		t.Fatalf("reordered parse=%+v ok=%v", got, ok)
	}
	for _, line := range []string{
		"", "not-sabi api=a otlp-grpc=b otlp-http=c", "SABI api=a otlp-grpc=b otlp-http=c",
		"sabi api=a otlp-grpc=b", "sabi api= otlp-grpc=b otlp-http=c",
		"sabi api=a otlp-grpc=b otlp-http=", "sabi api=a otlp-grpc otlp-http=c",
	} {
		if _, ok := parseSabiStartupLine(line); ok {
			t.Errorf("parseSabiStartupLine(%q) accepted", line)
		}
	}
}

func TestLineSink(t *testing.T) {
	sink := newLineSink()
	writes := []string{
		"sabi api=127.0.0.1:1 otlp-grpc=127.0.0.1:2 ",
		"otlp-http=127.0.0.1:3\r\n",
		"sabi api=127.0.0.1:9 otlp-grpc=127.0.0.1:8 otlp-http=127.0.0.1:7\n",
	}
	for _, w := range writes {
		n, err := sink.Write([]byte(w))
		if err != nil || n != len(w) {
			t.Fatalf("Write(%q)=%d,%v", w, n, err)
		}
	}
	select {
	case addrs := <-sink.startup:
		if addrs.API != "127.0.0.1:1" || addrs.GRPC != "127.0.0.1:2" || addrs.OTLPHTTP != "127.0.0.1:3" {
			t.Errorf("addrs=%+v", addrs)
		}
	default:
		t.Fatal("startup line was not announced")
	}
	select {
	case addrs := <-sink.startup:
		t.Errorf("second startup line announced: %+v", addrs)
	default:
	}
	if tail := sink.tail(); tail != "" {
		// Both lines ended with newline; the tail buffer still retains them.
		if !strings.Contains(tail, "sabi api=127.0.0.1:9") {
			t.Errorf("tail=%q", tail)
		}
	}

	long := strings.Repeat("x", 5000)
	if _, err := sink.Write([]byte(long)); err != nil {
		t.Fatal(err)
	}
	if got := len(sink.tail()); got > 4096 {
		t.Errorf("tail length=%d, want <=4096", got)
	}
}

func TestSabiPrepareAndEnvironment(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Sync: "batch"}

	missing := NewSabiDriver(cfg, dir)
	if missing.SkipReason(context.Background()) != "" {
		t.Error("sabi must never be skipped")
	}
	if err := missing.Prepare(context.Background()); err == nil {
		t.Error("prepare succeeded for missing binary")
	}
	env := missing.Environment()
	if env.Target != TargetSabi || env.SignalScope != SignalScopeTracesOnly || env.Durability != DurabilitySabiBatch || env.BinarySHA256 != "" {
		t.Errorf("missing binary environment=%+v", env)
	}

	nonExec := filepath.Join(dir, "non-exec")
	if err := os.WriteFile(nonExec, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := NewSabiDriver(Config{Sync: "always", SabiBinary: nonExec}, dir).Prepare(context.Background()); err == nil || !strings.Contains(err.Error(), "not executable") {
		t.Errorf("non-executable error=%v", err)
	}

	subdir := filepath.Join(dir, "subdir")
	if err := os.Mkdir(subdir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := NewSabiDriver(Config{SabiBinary: subdir}, dir).Prepare(context.Background()); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("directory error=%v", err)
	}

	bin := filepath.Join(dir, "sabi")
	content := []byte("#!/bin/sh\necho hi\n")
	if err := os.WriteFile(bin, content, 0o755); err != nil {
		t.Fatal(err)
	}
	d := NewSabiDriver(Config{Sync: "off", SabiBinary: bin}, dir)
	if err := d.Prepare(context.Background()); err != nil {
		t.Fatalf("prepare valid binary: %v", err)
	}
	sum := sha256.Sum256(content)
	wantSHA := hex.EncodeToString(sum[:])
	if env := d.Environment(); env.BinarySHA256 != wantSHA || env.Durability != DurabilitySabiOff || env.Target != TargetSabi {
		t.Errorf("environment=%+v, want sha %s", env, wantSHA)
	}
	if err := d.Prepare(context.Background()); err != nil {
		t.Errorf("second prepare: %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Prepare(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled prepare error=%v", err)
	}

	if got, err := fileSHA256(bin); err != nil || got != wantSHA {
		t.Errorf("fileSHA256=%q,%v", got, err)
	}
	if _, err := fileSHA256(filepath.Join(dir, "absent")); err == nil {
		t.Error("fileSHA256 succeeded for missing file")
	}
}

func TestSabiProcessWaitFor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := &sabiProcess{waitCh: make(chan error)}
	if reaped, err := p.waitFor(ctx, time.Second); reaped || err != nil {
		t.Errorf("canceled waitFor=%v,%v", reaped, err)
	}
	if reaped, err := p.waitFor(context.Background(), time.Millisecond); reaped || err != nil {
		t.Errorf("timeout waitFor=%v,%v", reaped, err)
	}
	wantErr := errors.New("done")
	ch := make(chan error, 1)
	ch <- wantErr
	p = &sabiProcess{waitCh: ch}
	if reaped, err := p.waitFor(context.Background(), time.Second); !reaped || !errors.Is(err, wantErr) {
		t.Errorf("first waitFor=%v,%v", reaped, err)
	}
	// Once reaped, the cached status is returned immediately.
	if reaped, err := p.waitFor(context.Background(), 0); !reaped || !errors.Is(err, wantErr) {
		t.Errorf("cached waitFor=%v,%v", reaped, err)
	}
	var nilProcess *sabiProcess
	nilProcess.cleanup()
}

func TestSabiDriverRealProcess(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	buildDir := t.TempDir()
	bin := filepath.Join(buildDir, "sabi")
	build := exec.Command("go", "build", "-o", bin, "./cmd/sabi")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build sabi: %v\n%s", err, out)
	}

	w := replay.Workload{Rows: 16, StartNS: time.Now().Add(-time.Minute).Truncate(time.Second).UnixNano()}
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	expectedObs, err := expectedObserved(w)
	if err != nil {
		t.Fatal(err)
	}
	wantDigest := expectedObs.Digest()

	for _, protocol := range []string{"http", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			workDir := t.TempDir()
			cfg := Config{
				Sync: "batch", SabiBinary: bin,
				ReadyTimeout: 20 * time.Second, ReadbackTimeout: 10 * time.Second,
				SabiSampleInterval: 5 * time.Millisecond,
			}
			d := NewSabiDriver(cfg, workDir)
			if err := d.Prepare(context.Background()); err != nil {
				t.Fatal(err)
			}
			spec := RunSpec{
				Target: TargetSabi, Protocol: protocol, Sync: cfg.Sync, Durability: DurabilitySabiBatch,
				Iteration: 0, Sequence: 0, Workload: w,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			rec := d.Run(ctx, spec, ref)
			if !rec.Valid || rec.Failure != "" {
				t.Fatalf("run invalid: valid=%v failure=%q", rec.Valid, rec.Failure)
			}
			if !rec.Verification.ExactTotal || !rec.Verification.ExactErrors || !rec.Verification.SampleTracesOK || !rec.Verification.NoTruncation {
				t.Errorf("verification flags incomplete: %+v", rec.Verification)
			}
			if rec.Verification.ObservedDigest != wantDigest || rec.Verification.ReadbackSource != SourceSabi {
				t.Errorf("verification=%+v, want digest %s", rec.Verification, wantDigest)
			}
			if rec.Verification.TotalSpans != w.Rows || rec.Verification.ErrorSpans != w.ErrorCount() || rec.Verification.SampleTraces != len(w.SampleTraceIDs()) {
				t.Errorf("verification counts=%+v", rec.Verification)
			}
			if rec.Ingest.AcceptedSpans != w.Rows || rec.Ingest.AttemptedSpans != w.Rows || rec.Ingest.IngestNS <= 0 || rec.Ingest.SpansPerSecond <= 0 {
				t.Errorf("ingest=%+v", rec.Ingest)
			}
			if !rec.Ingest.Generator.ReferenceMatched || rec.Ingest.Generator.ReferenceSHA != ref.ReferenceSHA || rec.Ingest.Generator.Batches != ref.BatchCount {
				t.Errorf("generator=%+v", rec.Ingest.Generator)
			}
			if rec.ReadinessNS <= 0 {
				t.Errorf("readiness_ns=%d", rec.ReadinessNS)
			}
			if rec.Resources.Samples < 1 || rec.Resources.ProcessCountMax < 1 || rec.Resources.RSSBytesMax <= 0 || rec.Resources.DiskBytes <= 0 {
				t.Errorf("resources=%+v", rec.Resources)
			}
			if rec.Target != TargetSabi || rec.Protocol != protocol || rec.Sync != "batch" || rec.Durability != DurabilitySabiBatch {
				t.Errorf("record metadata: %+v", rec)
			}
			entries, err := os.ReadDir(workDir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Errorf("run data directory was not cleaned up: %v", entries)
			}
		})
	}
}

func TestSabiDriverRunStartFailure(t *testing.T) {
	workDir := t.TempDir()
	cfg := Config{
		Sync: "batch", SabiBinary: filepath.Join(workDir, "missing-sabi"),
		ReadyTimeout: time.Second, ReadbackTimeout: time.Second, SabiSampleInterval: time.Millisecond,
	}
	d := NewSabiDriver(cfg, workDir)
	w := replay.Workload{Rows: 8, StartNS: 1_700_000_000_000_000_000}
	ref, err := BuildReference(w)
	if err != nil {
		t.Fatal(err)
	}
	rec := d.Run(context.Background(), RunSpec{Target: TargetSabi, Protocol: "http", Sync: "batch", Durability: DurabilitySabiBatch, Workload: w}, ref)
	if rec.Valid || rec.Failure == "" {
		t.Fatalf("missing binary run record: %+v", rec)
	}
	if !strings.Contains(rec.Failure, "start sabi") {
		t.Errorf("failure=%q", rec.Failure)
	}
}

func TestParseSabiNodeAndTrace(t *testing.T) {
	id := mustTraceID("0123456789abcdef0123456789abcdef")
	want := id.String()
	// Missing trace_id on root.
	if _, err := parseSabiTrace(map[string]any{}, want); err == nil {
		t.Error("empty trace accepted")
	}
	if _, err := parseSabiTrace(map[string]any{"trace_id": "ffffffffffffffffffffffffffffffff"}, want); err == nil {
		t.Error("wrong trace id accepted")
	}
	span := map[string]any{
		"trace_id": want, "span_id": "0000000000000001", "service": "checkout",
		"name": "op", "kind": "server", "status": "error", "start_ns": "10", "end_ns": "20",
	}
	root := map[string]any{"trace_id": want, "total_spans": 1, "roots": []any{span}}
	tr, err := parseSabiTrace(root, strings.ToUpper(want))
	if err != nil {
		t.Fatal(err)
	}
	if tr.TraceID != want || len(tr.Spans) != 1 || tr.Spans[0].Kind != "server" || tr.Spans[0].Status != "error" {
		t.Errorf("trace=%+v", tr)
	}
	// Tree total mismatch.
	root["total_spans"] = 2
	if _, err := parseSabiTrace(root, want); err == nil {
		t.Error("tree total mismatch accepted")
	}
	// Non-string field.
	badSpan := map[string]any{"trace_id": want, "span_id": 1, "service": "checkout", "name": "op", "kind": "server", "status": "ok", "start_ns": "1", "end_ns": "2"}
	root = map[string]any{"trace_id": want, "total_spans": 1, "roots": []any{badSpan}}
	if _, err := parseSabiTrace(root, want); err == nil {
		t.Error("bad span id accepted")
	}
}
