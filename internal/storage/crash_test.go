package storage

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

const (
	engineCrashHelperEnv = "SABI_ENGINE_CRASH_HELPER"
	engineCrashDirEnv    = "SABI_ENGINE_CRASH_DIR"
	engineCrashColdEnv   = "SABI_ENGINE_CRASH_COLD_DIR"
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

func runCrashHelper(t *testing.T, iter int, testRun string, extraEnv []string, target int, maxDelay time.Duration, ready func([]string) bool) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+testRun+"$")
	cmd.Env = append(os.Environ(), extraEnv...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("iter %d StdoutPipe failed: %v", iter, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("iter %d cmd.Start failed: %v", iter, err)
	}

	maxAcked := 0
	killed := false
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 || fields[0] != "ACK" {
			continue
		}
		seq, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}
		maxAcked = seq
		if !killed && maxAcked >= target && (ready == nil || ready(fields[2:])) {
			killed = true
			if maxDelay > 0 {
				time.Sleep(time.Duration(rand.Int64N(int64(maxDelay))))
			}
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
	return maxAcked
}

func verifyNoCrashTmpFiles(t *testing.T, iter int, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, manifestTmpName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("iter %d leftover %s", iter, manifestTmpName)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "segments"))
	if err != nil {
		t.Fatalf("iter %d ReadDir segments failed: %v", iter, err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), segmentTmpSuffix) {
			t.Fatalf("iter %d leftover tmp dir %s after Open", iter, e.Name())
		}
	}
}

func verifyCrashSeqSpans(t *testing.T, iter int, eng *Engine, maxAcked int) int64 {
	t.Helper()
	seen := make(map[int64]int)
	var maxSeen int64
	err := eng.ScanSpans(func(s model.Span) bool {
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
		t.Fatalf("iter %d ScanSpans failed: %v", iter, err)
	}
	if int(maxSeen) < maxAcked {
		t.Fatalf("iter %d lost acked spans: maxSeen=%d < maxAcked=%d", iter, maxSeen, maxAcked)
	}
	for seq := int64(1); seq <= maxSeen; seq++ {
		if seen[seq] != 1 {
			t.Fatalf("iter %d span seq %d appeared %d times (want 1)", iter, seq, seen[seq])
		}
	}
	return maxSeen
}

func TestEngineCrashLoop(t *testing.T) {
	iterations := 50
	if testing.Short() {
		iterations = 5
	}

	for iter := 0; iter < iterations; iter++ {
		dir := t.TempDir()
		target := 15 + rand.IntN(45)
		maxAcked := runCrashHelper(t, iter, "TestEngineCrashLoopHelper", []string{
			engineCrashHelperEnv + "=1",
			engineCrashDirEnv + "=" + dir,
		}, target, time.Millisecond, nil)

		eng, err := Open(dir, Options{
			SyncMode:       wal.SyncAlways,
			WALSegmentSize: 2048,
			FlushBytes:     2048,
			FlushInterval:  time.Hour,
		})
		if err != nil {
			t.Fatalf("iter %d reopen after SIGKILL failed: %v", iter, err)
		}

		verifyNoCrashTmpFiles(t, iter, dir)
		maxSeen := verifyCrashSeqSpans(t, iter, eng, maxAcked)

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

func TestEngineCompactionCrashHelper(t *testing.T) {
	if os.Getenv(engineCrashHelperEnv) != "2" {
		return
	}
	dir := os.Getenv(engineCrashDirEnv)
	coldDir := os.Getenv(engineCrashColdEnv)
	if dir == "" || coldDir == "" {
		t.Fatal("missing crash dirs")
	}
	store, err := objstore.NewLocalStore(coldDir)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := Open(dir, Options{
		SyncMode:              wal.SyncAlways,
		WALSegmentSize:        2048,
		FlushBytes:            2048,
		FlushInterval:         10 * time.Millisecond,
		CompactionMinSegments: 2,
		MaintenanceInterval:   10 * time.Millisecond,
		ColdTierAfter:         time.Millisecond,
		ObjStore:              store,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer eng.Close()

	base := time.Now().Add(-time.Hour)
	ctx := context.Background()
	for seq := 1; ; seq++ {
		s := makeSpan(seq)
		s.StartTime = base.Add(time.Duration(seq) * time.Millisecond).UnixNano()
		s.EndTime = s.StartTime + int64(time.Millisecond)
		if err := eng.WriteSpans(ctx, []model.Span{s}); err != nil {
			t.Fatalf("WriteSpans failed: %v", err)
		}
		l := makeTimedLog(seq, base.Add(time.Duration(seq)*time.Millisecond), "api")
		l.Attributes = append(l.Attributes, model.IntAttr("seq", int64(seq)))
		if err := eng.WriteLogs(ctx, []model.LogRecord{l}); err != nil {
			t.Fatalf("WriteLogs failed: %v", err)
		}
		st := eng.Stats()
		_, _ = fmt.Fprintf(os.Stdout, "ACK %d %d %d\n", seq, st.Compactions, st.TieredSegments)
		time.Sleep(300 * time.Microsecond)
	}
}

func TestEngineCompactionAndColdCrashLoop(t *testing.T) {
	iterations := 15
	if testing.Short() {
		iterations = 3
	}

	for iter := range iterations {
		dir := t.TempDir()
		coldDir := t.TempDir()
		target := 40 + rand.IntN(40)
		maxAcked := runCrashHelper(t, iter, "TestEngineCompactionCrashHelper", []string{
			engineCrashHelperEnv + "=2",
			engineCrashDirEnv + "=" + dir,
			engineCrashColdEnv + "=" + coldDir,
		}, target, 15*time.Millisecond, func(extra []string) bool {
			if len(extra) < 2 {
				return false
			}
			compactions, _ := strconv.Atoi(extra[0])
			tiered, _ := strconv.Atoi(extra[1])
			return compactions > 0 || tiered > 0
		})

		store, err := objstore.NewLocalStore(coldDir)
		if err != nil {
			t.Fatal(err)
		}
		eng, err := Open(dir, Options{
			SyncMode:                    wal.SyncAlways,
			WALSegmentSize:              2048,
			FlushBytes:                  2048,
			FlushInterval:               time.Hour,
			CompactionMinSegments:       2,
			DisableBackgroundCompaction: true,
			ObjStore:                    store,
		})
		if err != nil {
			t.Fatalf("iter %d reopen failed: %v", iter, err)
		}

		verifyNoCrashTmpFiles(t, iter, dir)
		maxSpanSeq := verifyCrashSeqSpans(t, iter, eng, maxAcked)

		seenLogs := make(map[int64]int)
		var maxLogSeq int64
		if err := eng.ScanLogs(func(l model.LogRecord) bool {
			attr, ok := model.FindAttr(l.Attributes, "seq")
			if !ok {
				t.Errorf("iter %d missing log seq attr", iter)
				return false
			}
			seenLogs[attr.IntVal]++
			if attr.IntVal > maxLogSeq {
				maxLogSeq = attr.IntVal
			}
			return true
		}); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d ScanLogs: %v", iter, err)
		}
		if int(maxLogSeq) < maxAcked {
			_ = eng.Close()
			t.Fatalf("iter %d lost acked logs: maxLogSeq=%d < maxAcked=%d", iter, maxLogSeq, maxAcked)
		}
		for seq := int64(1); seq <= maxLogSeq; seq++ {
			if seenLogs[seq] != 1 {
				_ = eng.Close()
				t.Fatalf("iter %d log seq %d appeared %d times", iter, seq, seenLogs[seq])
			}
		}

		if err := eng.CompactAll(); err != nil {
			_ = eng.Close()
			t.Fatalf("iter %d post-crash CompactAll: %v", iter, err)
		}
		svcs, err := eng.ServiceNamesContext(t.Context(), 0, 0)
		if err != nil || len(svcs) == 0 {
			_ = eng.Close()
			t.Fatalf("iter %d ServiceNamesContext: len=%d err=%v", iter, len(svcs), err)
		}
		if maxSpanSeq == 0 {
			_ = eng.Close()
			t.Fatalf("iter %d unexpected 0 spans", iter)
		}
		if err := eng.Close(); err != nil {
			t.Fatalf("iter %d Close: %v", iter, err)
		}
	}
}

func TestCrashRecoveryCleansOrphansAndTmpArtifacts(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.WriteSpans(t.Context(), []model.Span{makeSpan(1), makeSpan(2)}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate crash artifacts: MANIFEST.tmp, seg-*.tmp, and an unlinked post-compaction orphan segment.
	if err := os.WriteFile(filepath.Join(dir, manifestTmpName), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	tmpSeg := filepath.Join(dir, "segments", segmentDirName(999)+segmentTmpSuffix)
	if err := os.MkdirAll(tmpSeg, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := WriteSegmentData(filepath.Join(dir, "segments"), 888, []model.Span{makeSpan(888)}, nil, nil, 99, 99); err != nil {
		t.Fatal(err)
	}

	eng2, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer eng2.Close()

	for _, stale := range []string{filepath.Join(dir, manifestTmpName), tmpSeg, filepath.Join(dir, "segments", segmentDirName(888))} {
		if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected stale crash artifact %s to be removed, err=%v", stale, err)
		}
	}
	got, err := eng2.QuerySpans(0, 0, nil)
	if err != nil || len(got) != 2 {
		t.Fatalf("expected 2 live spans, got %d err=%v", len(got), err)
	}
}

func TestColdRetentionDefersDeleteWhileReaderActive(t *testing.T) {
	dir := t.TempDir()
	coldRoot := t.TempDir()
	localObj, err := objstore.NewLocalStore(coldRoot)
	if err != nil {
		t.Fatal(err)
	}
	inRange := make(chan struct{})
	releaseRange := make(chan struct{})
	var gateOnce atomic.Bool
	store := &blockingRangeStore{
		Store: localObj,
		onRange: func() {
			if gateOnce.CompareAndSwap(false, true) {
				close(inRange)
				<-releaseRange
			}
		},
	}

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng, err := Open(dir, Options{
		SyncMode:                    wal.SyncAlways,
		FlushBytes:                  1 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		RetentionDuration:           24 * time.Hour,
		ObjStore:                    store,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	oldSpan := makeTimedSpan(1, now.Add(-12*time.Hour), "payments")
	if err := eng.WriteSpans(t.Context(), []model.Span{oldSpan}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if tiered, err := eng.TierColdSegments(t.Context(), now); err != nil || tiered != 1 {
		t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
	}

	objs, err := localObj.List(t.Context(), "stores/")
	if err != nil || len(objs) != 1 {
		t.Fatalf("List: len=%d err=%v", len(objs), err)
	}
	objKey := objs[0].Key

	type queryRes struct {
		spans []model.Span
		err   error
	}
	resCh := make(chan queryRes, 1)
	go func() {
		spans, err := eng.QuerySpansContext(t.Context(), 0, 0, nil)
		resCh <- queryRes{spans: spans, err: err}
	}()

	<-inRange
	removed, err := eng.EnforceRetention(now.Add(48 * time.Hour))
	if err != nil || removed != 1 {
		close(releaseRange)
		t.Fatalf("EnforceRetention: removed=%d err=%v", removed, err)
	}
	if _, err := localObj.Stat(t.Context(), objKey); err != nil {
		close(releaseRange)
		t.Fatalf("expected cold object %s to remain while active reader holds ref, got %v", objKey, err)
	}

	close(releaseRange)
	res := <-resCh
	if res.err != nil || len(res.spans) != 1 {
		t.Fatalf("active reader failed after retention: len=%d err=%v", len(res.spans), res.err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, err := localObj.Stat(t.Context(), objKey)
		if errors.Is(err, objstore.ErrNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected cold object %s deleted after reader release, got %v", objKey, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type blockingRangeStore struct {
	objstore.Store
	onRange func()
}

func (b *blockingRangeStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if b.onRange != nil {
		b.onRange()
	}
	return b.Store.GetRange(ctx, key, offset, length)
}
