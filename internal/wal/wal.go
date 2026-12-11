package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type SyncMode uint8

const (
	SyncBatch SyncMode = iota
	SyncAlways
	SyncOff
)

const (
	DefaultSegmentSize  int64 = 32 << 20
	DefaultSyncInterval       = 10 * time.Millisecond

	maxRetainedBuf = 1 << 20
)

var (
	ErrClosed         = errors.New("wal: closed")
	ErrRecordTooLarge = errors.New("wal: record too large")
)

type Options struct {
	SyncMode     SyncMode
	SyncInterval time.Duration
	SegmentSize  int64
}

type WAL struct {
	dir  string
	opts Options

	mu         sync.Mutex
	cond       *sync.Cond
	f          *os.File
	segSize    int64
	nextLSN    uint64
	writtenLSN uint64
	syncedLSN  uint64
	syncing    bool
	closed     bool
	err        error
	buf        []byte
	syncCount  uint64

	done chan struct{}
	wg   sync.WaitGroup
}

func Open(dir string, opts Options) (*WAL, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.SyncInterval <= 0 {
		opts.SyncInterval = DefaultSyncInterval
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}

	w := &WAL{dir: dir, opts: opts, done: make(chan struct{})}
	w.cond = sync.NewCond(&w.mu)

	if len(segs) == 0 {
		f, err := createSegment(dir, 1)
		if err != nil {
			return nil, err
		}
		w.f = f
		w.nextLSN = 1
	} else {
		last := segs[len(segs)-1]
		res, err := scanSegment(last, true, 0, nil)
		if err != nil {
			return nil, err
		}
		f, err := os.OpenFile(last.path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return nil, err
		}
		if res.torn {
			if err := f.Truncate(res.validEnd); err != nil {
				f.Close()
				return nil, err
			}
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
		w.f = f
		w.segSize = res.validEnd
		w.nextLSN = last.firstLSN
		if res.lastLSN != 0 {
			w.nextLSN = res.lastLSN + 1
		}
	}

	w.writtenLSN = w.nextLSN - 1
	w.syncedLSN = w.writtenLSN

	if opts.SyncMode == SyncBatch {
		w.wg.Add(1)
		go w.syncLoop()
	}
	return w, nil
}

func (w *WAL) Append(payload []byte) (uint64, error) {
	if len(payload) > MaxRecordSize {
		return 0, ErrRecordTooLarge
	}
	frameLen := int64(headerSize + len(payload))

	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.usableLocked(); err != nil {
		return 0, err
	}
	for w.segSize > 0 && w.segSize+frameLen > w.opts.SegmentSize {
		if w.syncing {
			w.cond.Wait()
			if err := w.usableLocked(); err != nil {
				return 0, err
			}
			continue
		}
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}

	lsn := w.nextLSN
	w.buf = appendFrame(w.buf[:0], lsn, payload)
	if _, err := w.f.Write(w.buf); err != nil {
		w.err = fmt.Errorf("wal: write: %w", err)
		return 0, w.err
	}
	if cap(w.buf) > maxRetainedBuf {
		w.buf = nil
	}
	w.nextLSN++
	w.writtenLSN = lsn
	w.segSize += frameLen

	if w.opts.SyncMode != SyncAlways {
		return lsn, nil
	}
	if err := w.waitSyncedLocked(lsn); err != nil {
		return 0, err
	}
	return lsn, nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usableLocked(); err != nil {
		return err
	}
	return w.waitSyncedLocked(w.writtenLSN)
}

func (w *WAL) LastLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writtenLSN
}

func (w *WAL) DeleteBefore(upToLSN uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usableLocked(); err != nil {
		return err
	}
	segs, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	removed := false
	for i := 0; i < len(segs)-1; i++ {
		if segs[i+1].firstLSN-1 <= upToLSN {
			if err := os.Remove(segs[i].path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			removed = true
		}
	}
	if removed {
		return syncDir(w.dir)
	}
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	for w.syncing {
		w.cond.Wait()
	}
	err := w.err
	if err == nil {
		if serr := w.f.Sync(); serr != nil {
			err = fmt.Errorf("wal: fsync: %w", serr)
			w.err = err
		} else {
			w.syncedLSN = w.writtenLSN
		}
	}
	if cerr := w.f.Close(); cerr != nil && err == nil {
		err = cerr
	}
	w.cond.Broadcast()
	w.mu.Unlock()

	close(w.done)
	w.wg.Wait()
	return err
}

func (w *WAL) usableLocked() error {
	if w.closed {
		return ErrClosed
	}
	return w.err
}

func (w *WAL) waitSyncedLocked(lsn uint64) error {
	for w.syncedLSN < lsn {
		if w.err != nil {
			return w.err
		}
		if w.syncing {
			w.cond.Wait()
			continue
		}
		if w.closed {
			return ErrClosed
		}
		w.syncLocked()
	}
	return nil
}

func (w *WAL) syncLocked() {
	w.syncing = true
	f, target := w.f, w.writtenLSN
	w.mu.Unlock()
	err := f.Sync()
	w.mu.Lock()
	w.syncing = false
	w.syncCount++
	if err != nil {
		if w.err == nil {
			w.err = fmt.Errorf("wal: fsync: %w", err)
		}
	} else if target > w.syncedLSN {
		w.syncedLSN = target
	}
	w.cond.Broadcast()
}

func (w *WAL) rotateLocked() error {
	if err := w.f.Sync(); err != nil {
		w.err = fmt.Errorf("wal: fsync: %w", err)
		return w.err
	}
	w.syncCount++
	w.syncedLSN = w.writtenLSN
	w.cond.Broadcast()
	if err := w.f.Close(); err != nil {
		w.err = fmt.Errorf("wal: close segment: %w", err)
		return w.err
	}
	f, err := createSegment(w.dir, w.nextLSN)
	if err != nil {
		w.err = fmt.Errorf("wal: create segment: %w", err)
		return w.err
	}
	w.f = f
	w.segSize = 0
	return nil
}

func (w *WAL) syncLoop() {
	defer w.wg.Done()
	t := time.NewTicker(w.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-w.done:
			return
		case <-t.C:
		}
		w.mu.Lock()
		if !w.closed && w.err == nil && !w.syncing && w.writtenLSN > w.syncedLSN {
			w.syncLocked()
		}
		w.mu.Unlock()
	}
}

func createSegment(dir string, firstLSN uint64) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, segmentName(firstLSN)), os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
