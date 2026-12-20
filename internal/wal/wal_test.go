package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestWALAppendReplay(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncBatch})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	want := make([][]byte, 25)
	for i := range want {
		want[i] = []byte(fmt.Sprintf("record-%03d", i))
		lsn, err := w.Append(want[i])
		if err != nil {
			t.Fatalf("Append(%d) failed: %v", i, err)
		}
		if lsn != uint64(i+1) {
			t.Fatalf("lsn = %d, want %d", lsn, i+1)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var got [][]byte
	var lsns []uint64
	err = Replay(dir, 1, func(lsn uint64, payload []byte) error {
		lsns = append(lsns, lsn)
		got = append(got, append([]byte(nil), payload...))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if lsns[i] != uint64(i+1) || !bytes.Equal(got[i], want[i]) {
			t.Fatalf("record %d = (%d, %q), want (%d, %q)", i, lsns[i], got[i], i+1, want[i])
		}
	}

	var partial int
	err = Replay(dir, 11, func(lsn uint64, _ []byte) error {
		if lsn < 11 {
			t.Fatalf("unexpected lsn %d < 11", lsn)
		}
		partial++
		return nil
	})
	if err != nil {
		t.Fatalf("partial Replay failed: %v", err)
	}
	if partial != 15 {
		t.Fatalf("partial replay count = %d, want 15", partial)
	}
}

func TestWALTornTail(t *testing.T) {
	cases := []struct {
		name      string
		corruptFn func(raw []byte) []byte
	}{
		{
			name: "truncated-header",
			corruptFn: func(raw []byte) []byte {
				return raw[:len(raw)-len("record-4")-10]
			},
		},
		{
			name: "truncated-payload",
			corruptFn: func(raw []byte) []byte {
				return raw[:len(raw)-3]
			},
		},
		{
			name: "trailing-zeros",
			corruptFn: func(raw []byte) []byte {
				trimmed := raw[:len(raw)-4]
				return append(trimmed, make([]byte, 32)...)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w, err := Open(dir, Options{SyncMode: SyncOff})
			if err != nil {
				t.Fatalf("Open failed: %v", err)
			}
			for i := 0; i < 5; i++ {
				if _, err := w.Append([]byte(fmt.Sprintf("record-%d", i))); err != nil {
					t.Fatalf("Append failed: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}

			segPath := filepath.Join(dir, segmentName(1))
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile failed: %v", err)
			}
			if err := os.WriteFile(segPath, tc.corruptFn(raw), 0o644); err != nil {
				t.Fatalf("WriteFile failed: %v", err)
			}

			count := 0
			if err := Replay(dir, 1, func(uint64, []byte) error { count++; return nil }); err != nil {
				t.Fatalf("Replay failed: %v", err)
			}
			if count != 4 {
				t.Fatalf("replayed %d records, want 4", count)
			}

			w2, err := Open(dir, Options{SyncMode: SyncOff})
			if err != nil {
				t.Fatalf("reopen failed: %v", err)
			}
			lsn, err := w2.Append([]byte("after-recovery"))
			if err != nil {
				t.Fatalf("Append after recovery failed: %v", err)
			}
			if lsn != 5 {
				t.Fatalf("next lsn = %d, want 5", lsn)
			}
			if err := w2.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}

			var last []byte
			count = 0
			if err := Replay(dir, 1, func(_ uint64, p []byte) error {
				count++
				last = append(last[:0], p...)
				return nil
			}); err != nil {
				t.Fatalf("Replay after recovery failed: %v", err)
			}
			if count != 5 || string(last) != "after-recovery" {
				t.Fatalf("post-recovery = (%d, %q), want (5, %q)", count, last, "after-recovery")
			}
		})
	}
}

func TestWALCorruptTailCRC(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncOff})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("payload-%d", i))); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	segPath := filepath.Join(dir, segmentName(1))
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(segPath, raw, 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	count := 0
	if err := Replay(dir, 1, func(uint64, []byte) error { count++; return nil }); err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if count != 3 {
		t.Fatalf("replayed %d records, want 3", count)
	}

	w2, err := Open(dir, Options{SyncMode: SyncOff})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer w2.Close()
	if w2.LastLSN() != 3 {
		t.Fatalf("LastLSN = %d, want 3", w2.LastLSN())
	}
}

func TestWALCorruptMiddle(t *testing.T) {
	t.Run("middle-of-single-segment", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		for i := 0; i < 6; i++ {
			if _, err := w.Append([]byte(fmt.Sprintf("entry-%02d", i))); err != nil {
				t.Fatalf("Append failed: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		segPath := filepath.Join(dir, segmentName(1))
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile failed: %v", err)
		}
		frameLen := headerSize + len("entry-00")
		raw[frameLen*2+headerSize+2] ^= 0xAA
		if err := os.WriteFile(segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}

		if err := Replay(dir, 1, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Replay err = %v, want %v", err, ErrCorrupt)
		}
		if _, err := Open(dir, Options{SyncMode: SyncOff}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Open err = %v, want %v", err, ErrCorrupt)
		}
	})

	t.Run("older-rotated-segment", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff, SegmentSize: 128})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		for i := 0; i < 20; i++ {
			if _, err := w.Append([]byte(fmt.Sprintf("item-%04d", i))); err != nil {
				t.Fatalf("Append failed: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		segs, err := listSegments(dir)
		if err != nil || len(segs) < 2 {
			t.Fatalf("expected >= 2 segments, got %d (err=%v)", len(segs), err)
		}
		raw, err := os.ReadFile(segs[0].path)
		if err != nil {
			t.Fatalf("ReadFile failed: %v", err)
		}
		raw[len(raw)-1] ^= 0x55
		if err := os.WriteFile(segs[0].path, raw, 0o644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}

		if err := Replay(dir, 1, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Replay err = %v, want %v", err, ErrCorrupt)
		}
	})
}

func TestWALRotation(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncOff, SegmentSize: 256})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	const total = 60
	for i := 0; i < total; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("span-batch-%04d", i))); err != nil {
			t.Fatalf("Append(%d) failed: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	segs, err := listSegments(dir)
	if err != nil {
		t.Fatalf("listSegments failed: %v", err)
	}
	if len(segs) < 4 {
		t.Fatalf("segment count = %d, want >= 4", len(segs))
	}

	w2, err := Open(dir, Options{SyncMode: SyncOff, SegmentSize: 256})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	lsn, err := w2.Append([]byte("reopened"))
	if err != nil || lsn != total+1 {
		t.Fatalf("post-reopen Append = (%d, %v), want (%d, nil)", lsn, err, total+1)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var expected uint64 = 1
	err = Replay(dir, 1, func(lsn uint64, _ []byte) error {
		if lsn != expected {
			t.Fatalf("lsn = %d, want %d", lsn, expected)
		}
		expected++
		return nil
	})
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if expected != total+2 {
		t.Fatalf("replayed %d records, want %d", expected-1, total+1)
	}
}

func TestWALConcurrentAppends(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncBatch, SyncInterval: 2 * time.Millisecond, SegmentSize: 4 << 10})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	const workers = 16
	const perWorker = 100
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if _, err := w.Append([]byte(fmt.Sprintf("w%02d-r%03d", id, i))); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Append failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var count uint64
	err = Replay(dir, 1, func(lsn uint64, _ []byte) error {
		count++
		if lsn != count {
			t.Fatalf("lsn = %d, want %d", lsn, count)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if count != workers*perWorker {
		t.Fatalf("count = %d, want %d", count, workers*perWorker)
	}
}

func TestWALGroupCommit(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var once sync.Once
	w.beforeSync = func() {
		once.Do(func() {
			close(syncEntered)
			<-releaseSync
		})
	}

	const workers = 16
	errCh := make(chan error, workers)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, err := w.Append([]byte("gc-0")); err != nil {
			errCh <- err
		}
	}()
	<-syncEntered

	for g := 1; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if _, err := w.Append([]byte(fmt.Sprintf("gc-%d", id))); err != nil {
				errCh <- err
			}
		}(g)
	}
	for w.LastLSN() < workers {
		runtime.Gosched()
	}
	close(releaseSync)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Append failed: %v", err)
	}

	syncs := w.SyncCount()
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if syncs != 2 {
		t.Fatalf("syncCount = %d for %d writes, want 2", syncs, workers)
	}
}

func TestWALDeleteBefore(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncOff, SegmentSize: 128})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	for i := 0; i < 40; i++ {
		if _, err := w.Append([]byte(fmt.Sprintf("rec-%04d", i))); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
	}
	before, err := listSegments(dir)
	if err != nil || len(before) < 4 {
		t.Fatalf("expected >= 4 segments, got %d (err=%v)", len(before), err)
	}

	cutoff := before[2].firstLSN - 1
	if err := w.DeleteBefore(cutoff); err != nil {
		t.Fatalf("DeleteBefore failed: %v", err)
	}
	after, err := listSegments(dir)
	if err != nil {
		t.Fatalf("listSegments failed: %v", err)
	}
	if len(after) != len(before)-2 {
		t.Fatalf("segments after prune = %d, want %d", len(after), len(before)-2)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var count uint64
	err = Replay(dir, cutoff+1, func(lsn uint64, _ []byte) error {
		if lsn <= cutoff {
			t.Fatalf("unexpected lsn %d <= %d", lsn, cutoff)
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after DeleteBefore failed: %v", err)
	}
	if count != 40-cutoff {
		t.Fatalf("replayed %d records, want %d", count, 40-cutoff)
	}
}

func TestWALAppendNoSyncWaitSynced(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	const workers = 16
	var appendWG sync.WaitGroup
	var syncWG sync.WaitGroup
	syncStart := make(chan struct{})
	errCh := make(chan error, workers*2)

	for g := 0; g < workers; g++ {
		appendWG.Add(1)
		syncWG.Add(1)
		go func(id int) {
			defer syncWG.Done()
			lsn, err := w.AppendNoSync([]byte(fmt.Sprintf("batch-%02d", id)))
			appendWG.Done()
			if err != nil {
				errCh <- err
				return
			}
			<-syncStart
			if err := w.WaitSynced(lsn); err != nil {
				errCh <- err
			}
		}(g)
	}
	appendWG.Wait()
	if got := w.SyncCount(); got != 0 {
		t.Fatalf("SyncCount after AppendNoSync = %d, want 0", got)
	}
	close(syncStart)
	syncWG.Wait()

	firstBatchSyncs := w.SyncCount()
	if firstBatchSyncs == 0 || firstBatchSyncs >= workers {
		t.Fatalf("SyncCount after coalesced WaitSynced = %d, want in [1, %d)", firstBatchSyncs, workers)
	}

	const perWorker = 20
	start := make(chan struct{})
	for g := 0; g < workers; g++ {
		syncWG.Add(1)
		go func(id int) {
			defer syncWG.Done()
			<-start
			for i := 0; i < perWorker; i++ {
				lsn, err := w.AppendNoSync([]byte(fmt.Sprintf("gc-%02d-%02d", id, i)))
				if err != nil {
					errCh <- err
					return
				}
				if err := w.WaitSynced(lsn); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	close(start)
	syncWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("AppendNoSync/WaitSynced failed: %v", err)
	}

	totalRecords := uint64(workers + workers*perWorker)
	if syncs := w.SyncCount(); syncs >= totalRecords {
		t.Fatalf("SyncCount = %d for %d writes; expected group commit coalescing", syncs, totalRecords)
	}
	lastLSN := w.LastLSN()
	if lastLSN != totalRecords {
		t.Fatalf("LastLSN = %d, want %d", lastLSN, totalRecords)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := w.WaitSynced(lastLSN); err != nil {
		t.Fatalf("WaitSynced(lastLSN) after Close = %v, want nil", err)
	}
	if err := w.WaitSynced(lastLSN + 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("WaitSynced(lastLSN+1) after Close = %v, want %v", err, ErrClosed)
	}

	var count uint64
	err = Replay(dir, 1, func(lsn uint64, _ []byte) error {
		count++
		if lsn != count {
			t.Fatalf("lsn = %d, want %d", lsn, count)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if count != totalRecords {
		t.Fatalf("replayed %d records, want %d", count, totalRecords)
	}
}

func TestWALConcurrentDeleteBeforeAndAppend(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncBatch, SyncInterval: 2 * time.Millisecond, SegmentSize: 128})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	const writers = 4
	const perWriter = 80
	const pruners = 3

	stopPrune := make(chan struct{})
	errCh := make(chan error, writers+pruners)

	var pruneWG sync.WaitGroup
	for p := 0; p < pruners; p++ {
		pruneWG.Add(1)
		go func() {
			defer pruneWG.Done()
			for {
				select {
				case <-stopPrune:
					return
				default:
				}
				if last := w.LastLSN(); last > 10 {
					if err := w.DeleteBefore(last - 10); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()
	}

	var writeWG sync.WaitGroup
	for g := 0; g < writers; g++ {
		writeWG.Add(1)
		go func(id int) {
			defer writeWG.Done()
			for i := 0; i < perWriter; i++ {
				if _, err := w.Append([]byte(fmt.Sprintf("w%d-rec-%04d", id, i))); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}

	writeWG.Wait()
	close(stopPrune)
	pruneWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Append/DeleteBefore failed: %v", err)
	}

	finalLSN, err := w.Append([]byte("final-record"))
	if err != nil {
		t.Fatalf("final Append failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	segs, err := listSegments(dir)
	if err != nil {
		t.Fatalf("listSegments failed: %v", err)
	}
	if len(segs) == 0 {
		t.Fatalf("expected >= 1 remaining segment, got 0")
	}

	expected := segs[0].firstLSN
	err = Replay(dir, expected, func(lsn uint64, _ []byte) error {
		if lsn != expected {
			t.Fatalf("lsn = %d, want %d", lsn, expected)
		}
		expected++
		return nil
	})
	if err != nil {
		t.Fatalf("Replay failed: %v", err)
	}
	if expected != finalLSN+1 {
		t.Fatalf("last replayed lsn = %d, want %d", expected-1, finalLSN)
	}
}

func TestWALMinNextLSN(t *testing.T) {
	t.Run("empty-dir", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff, MinNextLSN: 10})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		if got := w.LastLSN(); got != 9 {
			t.Fatalf("LastLSN = %d, want 9", got)
		}
		lsn, err := w.Append([]byte("first"))
		if err != nil || lsn != 10 {
			t.Fatalf("Append = (%d, %v), want (10, nil)", lsn, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		var gotLSNs []uint64
		var gotPayloads []string
		err = Replay(dir, 10, func(lsn uint64, payload []byte) error {
			gotLSNs = append(gotLSNs, lsn)
			gotPayloads = append(gotPayloads, string(payload))
			return nil
		})
		if err != nil {
			t.Fatalf("Replay failed: %v", err)
		}
		if len(gotLSNs) != 1 || gotLSNs[0] != 10 || gotPayloads[0] != "first" {
			t.Fatalf("Replay got (%v, %q), want ([10], [\"first\"])", gotLSNs, gotPayloads)
		}
	})

	t.Run("existing-dir-gap", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		for i := 1; i <= 3; i++ {
			lsn, err := w.Append([]byte(fmt.Sprintf("pre-%d", i)))
			if err != nil || lsn != uint64(i) {
				t.Fatalf("Append(%d) = (%d, %v)", i, lsn, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		w2, err := Open(dir, Options{SyncMode: SyncOff, MinNextLSN: 10})
		if err != nil {
			t.Fatalf("reopen failed: %v", err)
		}
		if got := w2.LastLSN(); got != 9 {
			t.Fatalf("LastLSN = %d, want 9", got)
		}
		lsn, err := w2.Append([]byte("after-gap"))
		if err != nil || lsn != 10 {
			t.Fatalf("Append = (%d, %v), want (10, nil)", lsn, err)
		}
		lsn2, err := w2.Append([]byte("after-gap-2"))
		if err != nil || lsn2 != 11 {
			t.Fatalf("Append = (%d, %v), want (11, nil)", lsn2, err)
		}
		if err := w2.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		var gotLSNs []uint64
		var gotPayloads []string
		err = Replay(dir, 10, func(lsn uint64, payload []byte) error {
			gotLSNs = append(gotLSNs, lsn)
			gotPayloads = append(gotPayloads, string(payload))
			return nil
		})
		if err != nil {
			t.Fatalf("Replay(10) failed: %v", err)
		}
		if len(gotLSNs) != 2 || gotLSNs[0] != 10 || gotLSNs[1] != 11 || gotPayloads[0] != "after-gap" || gotPayloads[1] != "after-gap-2" {
			t.Fatalf("Replay(10) got (%v, %q), want ([10 11], [\"after-gap\" \"after-gap-2\"])", gotLSNs, gotPayloads)
		}

		w3, err := Open(dir, Options{SyncMode: SyncOff, MinNextLSN: 5})
		if err != nil {
			t.Fatalf("reopen with lower MinNextLSN failed: %v", err)
		}
		lsn3, err := w3.Append([]byte("monotonic"))
		if err != nil || lsn3 != 12 {
			t.Fatalf("Append after lower MinNextLSN = (%d, %v), want (12, nil)", lsn3, err)
		}
		if err := w3.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	})
}

func TestWALWaitSyncedUnwrittenLSN(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SyncMode: SyncOff})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := w.WaitSynced(0); err != nil {
		t.Fatalf("WaitSynced(0) = %v, want nil", err)
	}
	if err := w.WaitSynced(1); !errors.Is(err, ErrInvalidLSN) {
		t.Fatalf("WaitSynced(1) on empty WAL = %v, want %v", err, ErrInvalidLSN)
	}

	lsn, err := w.Append([]byte("rec-1"))
	if err != nil || lsn != 1 {
		t.Fatalf("Append = (%d, %v), want (1, nil)", lsn, err)
	}
	if err := w.WaitSynced(w.LastLSN() + 1); !errors.Is(err, ErrInvalidLSN) {
		t.Fatalf("WaitSynced(LastLSN+1) = %v, want %v", err, ErrInvalidLSN)
	}
	if err := w.WaitSynced(lsn); err != nil {
		t.Fatalf("WaitSynced(1) = %v, want nil", err)
	}
	if err := w.WaitSynced(w.LastLSN() + 1); !errors.Is(err, ErrInvalidLSN) {
		t.Fatalf("WaitSynced(LastLSN+1) after sync = %v, want %v", err, ErrInvalidLSN)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := w.WaitSynced(lsn); err != nil {
		t.Fatalf("WaitSynced(1) after Close = %v, want nil", err)
	}
	if err := w.WaitSynced(lsn + 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("WaitSynced(2) after Close = %v, want %v", err, ErrClosed)
	}
}

func TestWALErrExposed(t *testing.T) {
	t.Run("write-failure", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		if err := w.Err(); err != nil {
			t.Fatalf("initial Err() = %v, want nil", err)
		}
		if _, err := w.Append([]byte("ok")); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := w.Err(); err != nil {
			t.Fatalf("Err() after ok Append = %v, want nil", err)
		}

		if err := w.f.Close(); err != nil {
			t.Fatalf("close underlying file: %v", err)
		}
		_, appendErr := w.Append([]byte("fail"))
		if appendErr == nil {
			t.Fatalf("expected Append to fail on closed file")
		}
		if got := w.Err(); got != appendErr {
			t.Fatalf("Err() = %v, want %v", got, appendErr)
		}
		if got := w.ErrCount(); got != 1 {
			t.Fatalf("ErrCount() = %d, want 1", got)
		}
		if got := w.WaitSynced(w.LastLSN() + 1); got != appendErr {
			t.Fatalf("WaitSynced after sticky error = %v, want %v", got, appendErr)
		}
		if got := w.Close(); got != appendErr {
			t.Fatalf("Close = %v, want %v", got, appendErr)
		}
	})

	t.Run("sync-failure", func(t *testing.T) {
		dir := t.TempDir()
		w, err := Open(dir, Options{SyncMode: SyncOff})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		lsn, err := w.Append([]byte("unsynced"))
		if err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if err := w.Err(); err != nil {
			t.Fatalf("Err() before sync failure = %v, want nil", err)
		}

		if err := w.f.Close(); err != nil {
			t.Fatalf("close underlying file: %v", err)
		}
		syncErr := w.WaitSynced(lsn)
		if syncErr == nil {
			t.Fatalf("expected WaitSynced to fail on closed file")
		}
		if got := w.Err(); got != syncErr {
			t.Fatalf("Err() = %v, want %v", got, syncErr)
		}
		if got := w.ErrCount(); got != 1 {
			t.Fatalf("ErrCount() = %d, want 1", got)
		}
		if got := w.Close(); got != syncErr {
			t.Fatalf("Close = %v, want %v", got, syncErr)
		}
	})

	t.Run("background-sync-batch-failure", func(t *testing.T) {
		dir := t.TempDir()
		errCh := make(chan error, 4)
		w, err := Open(dir, Options{
			SyncMode:     SyncBatch,
			SyncInterval: 5 * time.Millisecond,
			OnError: func(err error) {
				select {
				case errCh <- err:
				default:
				}
			},
		})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		var closeOnce sync.Once
		w.mu.Lock()
		w.beforeSync = func() {
			closeOnce.Do(func() {
				w.mu.Lock()
				_ = w.f.Close()
				w.mu.Unlock()
			})
		}
		w.mu.Unlock()
		if _, err := w.Append([]byte("unsynced")); err != nil {
			t.Fatalf("Append failed: %v", err)
		}

		select {
		case gotErr := <-errCh:
			if gotErr == nil {
				t.Fatal("expected non-nil background sync error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background SyncBatch OnError")
		}
		if w.Err() == nil {
			t.Fatal("expected WAL.Err() to be non-nil after background sync failure")
		}
		if w.ErrCount() == 0 {
			t.Fatal("expected WAL.ErrCount() >= 1 after background sync failure")
		}
		_ = w.Close()
	})

	t.Run("background-sync-batch-on-error-calls-close", func(t *testing.T) {
		dir := t.TempDir()
		closedCh := make(chan error, 1)
		var w *WAL
		var openErr error
		w, openErr = Open(dir, Options{
			SyncMode:     SyncBatch,
			SyncInterval: 5 * time.Millisecond,
			OnError: func(error) {
				closedCh <- w.Close()
			},
		})
		if openErr != nil {
			t.Fatalf("Open failed: %v", openErr)
		}
		var closeOnce sync.Once
		w.mu.Lock()
		w.beforeSync = func() {
			closeOnce.Do(func() {
				w.mu.Lock()
				_ = w.f.Close()
				w.mu.Unlock()
			})
		}
		w.mu.Unlock()
		if _, err := w.Append([]byte("unsynced")); err != nil {
			t.Fatalf("Append failed: %v", err)
		}

		select {
		case <-closedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("WAL OnError calling Close deadlocked")
		}
	})
}

func FuzzWALReplay(f *testing.F) {
	seed := appendFrame(nil, 1, []byte("hello"))
	seed = appendFrame(seed, 2, []byte("world"))
	f.Add(seed)
	f.Add(seed[:len(seed)-5])
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, segmentName(1))
		if err := os.WriteFile(segPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		_ = Replay(dir, 1, func(uint64, []byte) error { return nil })
	})
}

func BenchmarkWALAppend(b *testing.B) {
	payload := bytes.Repeat([]byte("a"), 256)

	for _, tc := range []struct {
		name string
		mode SyncMode
	}{
		{name: "SyncOff", mode: SyncOff},
		{name: "SyncBatch", mode: SyncBatch},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			w, err := Open(dir, Options{SyncMode: tc.mode})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := w.Append(payload); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
