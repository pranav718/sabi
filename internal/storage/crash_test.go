package storage

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/wal"
)

const (
	engineCrashHelperEnv = "SABI_ENGINE_CRASH_HELPER"
	engineCrashDirEnv    = "SABI_ENGINE_CRASH_DIR"
)

func TestEngineCrashLoopHelper(t *testing.T) {
	if os.Getenv(engineCrashHelperEnv) != "1" {
		return
	}
	dir := os.Getenv(engineCrashDirEnv)
	if dir == "" {
		t.Fatal("missing crash dir")
	}

	eng, err := Open(dir, Options{
		SyncMode:       wal.SyncAlways,
		WALSegmentSize: 2048,
		FlushBytes:     2048,
		FlushInterval:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	for seq := 1; ; seq++ {
		if err := eng.WriteSpans(ctx, []model.Span{makeSpan(seq)}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "ACK %d\n", seq)
	}
}

func TestEngineCrashLoop(t *testing.T) {
	iterations := 50
	if testing.Short() {
		iterations = 5
	}

	for iter := 0; iter < iterations; iter++ {
		dir := t.TempDir()

		cmd := exec.Command(os.Args[0], "-test.run=^TestEngineCrashLoopHelper$")
		cmd.Env = append(os.Environ(), engineCrashHelperEnv+"=1", engineCrashDirEnv+"="+dir)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("iter %d StdoutPipe failed: %v", iter, err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("iter %d cmd.Start failed: %v", iter, err)
		}

		target := 15 + rand.IntN(45)
		maxAcked := 0
		killed := false

		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, "ACK ") {
				continue
			}
			seq, err := strconv.Atoi(strings.TrimPrefix(line, "ACK "))
			if err != nil {
				continue
			}
			maxAcked = seq
			if !killed && maxAcked >= target {
				killed = true
				time.Sleep(time.Duration(rand.IntN(1000)) * time.Microsecond)
				if err := cmd.Process.Kill(); err != nil {
					t.Fatalf("iter %d Kill failed: %v", iter, err)
				}
			}
		}

		if err := cmd.Wait(); err == nil {
			t.Fatalf("iter %d expected SIGKILL exit error", iter)
		}
		if maxAcked < target {
			t.Fatalf("iter %d maxAcked = %d, want >= %d", iter, maxAcked, target)
		}

		eng, err := Open(dir, Options{
			SyncMode:       wal.SyncAlways,
			WALSegmentSize: 2048,
			FlushBytes:     2048,
			FlushInterval:  time.Hour,
		})
		if err != nil {
			t.Fatalf("iter %d reopen after SIGKILL failed: %v", iter, err)
		}

		entries, err := os.ReadDir(filepath.Join(dir, "segments"))
		if err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d ReadDir segments failed: %v", iter, err)
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), segmentTmpSuffix) {
				_ = eng.Close()
				t.Fatalf("iter %d leftover tmp dir %s after Open", iter, e.Name())
			}
		}

		seen := make(map[int64]int)
		maxSeen := int64(0)
		err = eng.ScanSpans(func(s model.Span) bool {
			attr, ok := model.FindAttr(s.Attributes, "seq")
			if !ok {
				t.Errorf("iter %d missing seq attr", iter)
				return false
			}
			seen[attr.IntVal]++
			if attr.IntVal > maxSeen {
				maxSeen = attr.IntVal
			}
			return true
		})
		if err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d ScanSpans failed: %v", iter, err)
		}

		if int(maxSeen) < maxAcked {
			_ = eng.Close()
			t.Fatalf("iter %d lost acked spans: maxSeen=%d < maxAcked=%d", iter, maxSeen, maxAcked)
		}
		for seq := int64(1); seq <= maxSeen; seq++ {
			if seen[seq] != 1 {
				_ = eng.Close()
				t.Fatalf("iter %d span seq %d appeared %d times (want 1)", iter, seq, seen[seq])
			}
		}

		postSeq := int(maxSeen) + 1
		if err := eng.WriteSpans(context.Background(), []model.Span{makeSpan(postSeq)}); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash WriteSpans failed: %v", iter, err)
		}
		if err := eng.Flush(); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash Flush failed: %v", iter, err)
		}
		if err := eng.Close(); err != nil {
			t.Fatalf("iter %d Close failed: %v", iter, err)
		}
	}
}
