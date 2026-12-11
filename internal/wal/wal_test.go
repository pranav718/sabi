package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

	const workers = 16
	const perWorker = 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < perWorker; i++ {
				if _, err := w.Append([]byte(fmt.Sprintf("gc-%d-%d", id, i))); err != nil {
					t.Errorf("Append failed: %v", err)
					return
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()

	syncs := w.syncCount
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if syncs >= workers*perWorker {
		t.Fatalf("syncCount = %d for %d writes; expected group commit coalescing", syncs, workers*perWorker)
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
