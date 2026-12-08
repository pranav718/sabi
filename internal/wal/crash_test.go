package wal

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	crashHelperEnv = "SABI_WAL_CRASH_HELPER"
	crashDirEnv    = "SABI_WAL_CRASH_DIR"
)

func TestWALCrashKill9Helper(t *testing.T) {
	if os.Getenv(crashHelperEnv) != "1" {
		return
	}
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Fatal("missing crash dir")
	}

	w, err := Open(dir, Options{SyncMode: SyncAlways, SegmentSize: 1024})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer w.Close()

	for seq := uint64(1); ; seq++ {
		payload := fmt.Sprintf("crash-rec-%06d", seq)
		lsn, err := w.Append([]byte(payload))
		if err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "ACK %d\n", lsn)
	}
}

func TestWALCrashKill9(t *testing.T) {
	dir := t.TempDir()

	cmd := exec.Command(os.Args[0], "-test.run=^TestWALCrashKill9Helper$")
	cmd.Env = append(os.Environ(), crashHelperEnv+"=1", crashDirEnv+"="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe failed: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start failed: %v", err)
	}

	targetAcks := uint64(10 + rand.IntN(35))
	var maxAcked uint64
	killed := false

	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "ACK ") {
			continue
		}
		lsn, err := strconv.ParseUint(strings.TrimPrefix(line, "ACK "), 10, 64)
		if err != nil {
			continue
		}
		maxAcked = lsn
		if !killed && maxAcked >= targetAcks {
			killed = true
			time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond)
			if err := cmd.Process.Kill(); err != nil {
				t.Fatalf("Kill failed: %v", err)
			}
		}
	}

	if err := cmd.Wait(); err == nil {
		t.Fatal("expected helper process to exit due to SIGKILL")
	}
	if maxAcked < targetAcks {
		t.Fatalf("maxAcked = %d, want >= %d", maxAcked, targetAcks)
	}

	var replayed uint64
	err = Replay(dir, 1, func(lsn uint64, payload []byte) error {
		replayed++
		if lsn != replayed {
			return fmt.Errorf("lsn = %d, want %d", lsn, replayed)
		}
		want := fmt.Sprintf("crash-rec-%06d", lsn)
		if string(payload) != want {
			return fmt.Errorf("lsn %d payload = %q, want %q", lsn, payload, want)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after SIGKILL failed: %v", err)
	}
	if replayed < maxAcked {
		t.Fatalf("lost acknowledged records: replayed %d < maxAcked %d", replayed, maxAcked)
	}

	w, err := Open(dir, Options{SyncMode: SyncAlways, SegmentSize: 1024})
	if err != nil {
		t.Fatalf("Open after SIGKILL failed: %v", err)
	}
	nextLSN, err := w.Append([]byte("post-crash"))
	if err != nil {
		t.Fatalf("Append after recovery failed: %v", err)
	}
	if nextLSN != replayed+1 {
		t.Fatalf("post-crash lsn = %d, want %d", nextLSN, replayed+1)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var total uint64
	var lastPayload string
	err = Replay(dir, 1, func(lsn uint64, payload []byte) error {
		total++
		if lsn != total {
			return fmt.Errorf("post-recovery lsn = %d, want %d", lsn, total)
		}
		lastPayload = string(payload)
		return nil
	})
	if err != nil {
		t.Fatalf("final Replay failed: %v", err)
	}
	if total != replayed+1 || lastPayload != "post-crash" {
		t.Fatalf("final state = (%d, %q), want (%d, %q)", total, lastPayload, replayed+1, "post-crash")
	}
}
