package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/pranav718/sabi/internal/run"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
)

type runOptions struct {
	out, protocol, workload, revision string
}

func newRunCmd() *cobra.Command {
	var opts runOptions
	cmd := &cobra.Command{
		Use:   "run --out <file> -- <command> [args...]",
		Short: "Record a command that already exports OpenTelemetry data",
		Args: func(cmd *cobra.Command, args []string) error {
			if cmd.ArgsLenAtDash() != 0 || len(args) == 0 {
				return errors.New("expected -- followed by a command")
			}
			if opts.out == "" {
				return errors.New("--out is required")
			}
			if !utf8.ValidString(opts.workload) || !utf8.ValidString(opts.revision) {
				return errors.New("workload and revision must be valid UTF-8")
			}
			if len(opts.workload) > 128 || len(opts.revision) > 128 {
				return errors.New("workload and revision must be at most 128 bytes")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error { return captureRun(cmd, opts, args) },
	}
	f := cmd.Flags()
	f.StringVar(&opts.out, "out", "", "Write the JSON summary to this file")
	f.StringVar(&opts.protocol, "protocol", "", "OTLP protocol (grpc, http/protobuf or http/json, defaults to the environment or http/protobuf)")
	f.StringVar(&opts.workload, "workload", "", "Public workload label (defaults to a digest of the command)")
	f.StringVar(&opts.revision, "revision", "", "Public revision label (defaults to the current Git commit)")
	return cmd
}

func captureRun(cmd *cobra.Command, opts runOptions, args []string) error {
	ctx := cmd.Context()
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.HasSuffix(opts.out, string(os.PathSeparator)) {
		return errors.New("--out must name a file")
	}
	if info, err := os.Lstat(opts.out); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("--out %q is not a regular file", opts.out)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir := filepath.Dir(opts.out)
	if err := unix.Access(dir, unix.W_OK|unix.X_OK); err != nil {
		return fmt.Errorf("cannot write summary in %q: %w", dir, err)
	}
	if strings.TrimSpace(opts.workload) == "" {
		sum := sha256.Sum256([]byte(strings.Join(args, "\x00")))
		opts.workload = fmt.Sprintf("%x", sum[:16])
	}
	if opts.revision == "" {
		gitCtx, cancel := context.WithTimeout(ctx, time.Second)
		rev, err := exec.CommandContext(gitCtx, "git", "rev-parse", "--verify", "HEAD").Output()
		cancel()
		if err == nil {
			opts.revision = strings.TrimSpace(string(rev))
		}
	}

	var recorder run.Recorder
	receiver, err := startRunReceiver(&recorder, opts.protocol)
	if err != nil {
		return err
	}
	child := exec.Command(args[0], args[1:]...)
	child.Env = receiver.env
	child.Stdin, child.Stdout, child.Stderr = cmd.InOrStdin(), cmd.OutOrStdout(), cmd.ErrOrStderr()
	code, interrupted, childErr := runChild(ctx, child)
	drainErr := receiver.stop()
	if childErr != nil {
		return errors.Join(childErr, drainErr)
	}

	summary := recorder.Summary()
	summary.Workload, summary.Revision, summary.ExitCode = opts.workload, opts.revision, code
	summary.Incomplete = summary.Incomplete || interrupted || drainErr != nil || code != 0
	if summary.Spans == 0 && summary.Logs == 0 && summary.Metrics == 0 {
		fmt.Fprintln(cmd.ErrOrStderr(), "sabi: no telemetry received")
	} else if summary.Incomplete {
		fmt.Fprintln(cmd.ErrOrStderr(), "sabi: incomplete capture")
	}
	err = errors.Join(saveRun(opts.out, summary), drainErr)
	if code != 0 {
		if err != nil {
			fmt.Fprintln(cmd.ErrOrStderr(), "sabi:", err)
		}
		cmd.SilenceErrors = true
		return exitStatus(code)
	}
	return err
}

func saveRun(path string, summary run.Summary) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".sabi-run-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(summary)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func runChild(ctx context.Context, child *exec.Cmd) (code int, interrupted bool, err error) {
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)

	// A separate background process group cannot read the controlling terminal.
	foreground := false
	if f, ok := child.Stdin.(*os.File); ok {
		pgrp, err := unix.IoctlGetInt(int(f.Fd()), unix.TIOCGPGRP)
		foreground = err == nil && pgrp == syscall.Getpgrp()
	}
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: !foreground}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if err := child.Start(); err != nil {
		return 0, false, err
	}
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	var force <-chan time.Time
	cancelled := ctx.Done()
	for {
		var sig syscall.Signal
		select {
		case err := <-done:
			if err == nil {
				return 0, interrupted, nil
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				return 0, false, err
			}
			status := exit.Sys().(syscall.WaitStatus)
			if status.Signaled() {
				return 128 + int(status.Signal()), true, nil
			}
			return exit.ExitCode(), interrupted, nil
		case s := <-signals:
			sig = s.(syscall.Signal)
		case <-cancelled:
			cancelled = nil
			sig = syscall.SIGTERM
		case <-force:
			sig = syscall.SIGKILL
		}
		interrupted = true
		if force != nil {
			sig = syscall.SIGKILL
		} else {
			force = time.After(5 * time.Second)
		}
		if !foreground {
			_ = syscall.Kill(-child.Process.Pid, sig)
		} else if sig != syscall.SIGINT {
			// The terminal already delivered Ctrl-C to the whole foreground group.
			_ = child.Process.Signal(sig)
		}
	}
}
