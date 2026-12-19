package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/wal"
)

const (
	DefaultFlushBytes    int64 = 16 << 20
	DefaultFlushInterval       = 30 * time.Second

	batchTagSpans   byte = 1
	batchTagLogs    byte = 2
	batchTagMetrics byte = 3
)

var (
	ErrEngineClosed = errors.New("storage: engine closed")
	ErrCorruptWAL   = errors.New("storage: corrupt wal batch")
)

type Options struct {
	SyncMode                    wal.SyncMode
	SyncInterval                time.Duration
	WALSegmentSize              int64
	FlushBytes                  int64
	FlushInterval               time.Duration
	CompactionMinSegments       int
	CompactionMaxBatch          int
	CompactionMaxLevel          int
	MaintenanceInterval         time.Duration
	DisableBackgroundCompaction bool
	RetentionDuration           time.Duration
	MaxDiskBytes                int64
	ColdTierAfter               time.Duration
	ObjStore                    objstore.Store
	Now                         func() time.Time
}

type EngineStats struct {
	LocalSegments   int
	ColdSegments    int
	LocalBytes      int64
	ColdBytes       int64
	Compactions     uint64
	ExpiredSegments uint64
	TieredSegments  uint64
}

type Engine struct {
	dir         string
	walDir      string
	segmentsDir string
	opts        Options
	wal         *wal.WAL

	writeMu    sync.Mutex
	manifestMu sync.Mutex
	manifest   *Manifest

	mu           sync.RWMutex
	flushCond    *sync.Cond
	active       *Memtable
	flushing     *Memtable
	segments     []*SegmentReader
	coldSegments []*ColdSegmentReader
	segLevels    map[uint64]int
	compacting   map[uint64]bool
	nextSegID    uint64
	closed       bool
	flushErr     error

	compactions     atomic.Uint64
	expiredSegments atomic.Uint64
	tieredSegments  atomic.Uint64

	flushCh chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup

	beforeFlush  func()
	skipWALPrune bool
}

func Open(dir string, opts Options) (*Engine, error) {
	if opts.FlushBytes <= 0 {
		opts.FlushBytes = DefaultFlushBytes
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = DefaultFlushInterval
	}
	if opts.CompactionMinSegments <= 0 {
		opts.CompactionMinSegments = DefaultCompactionMinSegments
	}
	if opts.CompactionMaxBatch <= 0 {
		opts.CompactionMaxBatch = DefaultCompactionMaxBatch
	}
	if opts.CompactionMaxLevel <= 0 {
		opts.CompactionMaxLevel = DefaultCompactionMaxLevel
	}
	if opts.MaintenanceInterval <= 0 {
		opts.MaintenanceInterval = DefaultMaintenanceInterval
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	walDir := filepath.Join(dir, "wal")
	segmentsDir := filepath.Join(dir, "segments")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(segmentsDir, 0o755); err != nil {
		return nil, err
	}
	if err := cleanTmpSegments(segmentsDir); err != nil {
		return nil, err
	}

	entries, err := listSegmentDirs(segmentsDir)
	if err != nil {
		return nil, err
	}
	diskByID := make(map[uint64]string, len(entries))
	for _, entry := range entries {
		diskByID[entry.id] = entry.dir
	}

	m, hasManifest, err := loadManifest(dir)
	if err != nil {
		return nil, err
	}

	segments := make([]*SegmentReader, 0, len(entries))
	var coldSegments []*ColdSegmentReader
	segLevels := make(map[uint64]int)
	closeSegments := func() {
		for _, sr := range segments {
			_ = sr.Close()
		}
	}

	var maxSegID uint64
	var maxSegLSN uint64
	if hasManifest {
		liveLocal := make(map[uint64]bool, len(m.Segments))
		for _, ms := range m.Segments {
			if ms.ID > maxSegID {
				maxSegID = ms.ID
			}
			if ms.MaxLSN > maxSegLSN {
				maxSegLSN = ms.MaxLSN
			}
			if ms.Tier == TierCold {
				if opts.ObjStore != nil {
					coldSegments = append(coldSegments, NewColdSegmentReader(opts.ObjStore, ms))
				}
				continue
			}
			segDir, ok := diskByID[ms.ID]
			if !ok {
				closeSegments()
				return nil, fmt.Errorf("%w: missing local segment %d", ErrCorruptManifest, ms.ID)
			}
			sr, err := OpenSegment(segDir)
			if err != nil {
				closeSegments()
				return nil, err
			}
			segments = append(segments, sr)
			segLevels[ms.ID] = ms.Level
			liveLocal[ms.ID] = true
		}
		removedOrphan := false
		for id, segDir := range diskByID {
			if !liveLocal[id] {
				if err := os.RemoveAll(segDir); err != nil {
					closeSegments()
					return nil, err
				}
				removedOrphan = true
			}
		}
		if removedOrphan {
			if err := syncDir(segmentsDir); err != nil {
				closeSegments()
				return nil, err
			}
		}
		if m.MaxLSN > maxSegLSN {
			maxSegLSN = m.MaxLSN
		}
		if m.NextSegID > maxSegID+1 {
			maxSegID = m.NextSegID - 1
		}
	} else {
		m = newManifest()
		for _, entry := range entries {
			sr, err := OpenSegment(entry.dir)
			if err != nil {
				closeSegments()
				return nil, err
			}
			segments = append(segments, sr)
			segLevels[entry.id] = 0
			m.Segments = append(m.Segments, manifestSegmentFromReader(sr, 0))
			if entry.id > maxSegID {
				maxSegID = entry.id
			}
			if sr.meta.MaxLSN > maxSegLSN {
				maxSegLSN = sr.meta.MaxLSN
			}
		}
		m.NextSegID = maxSegID + 1
		m.MaxLSN = maxSegLSN
		if len(segments) > 0 {
			if err := saveManifest(dir, m); err != nil {
				closeSegments()
				return nil, err
			}
		}
	}

	w, err := wal.Open(walDir, wal.Options{
		SyncMode:     opts.SyncMode,
		SyncInterval: opts.SyncInterval,
		SegmentSize:  opts.WALSegmentSize,
	})
	if err != nil {
		closeSegments()
		return nil, err
	}

	active := NewMemtable()
	replayFrom := maxSegLSN + 1
	err = wal.Replay(walDir, replayFrom, func(lsn uint64, payload []byte) error {
		return applyWALBatch(active, lsn, payload)
	})
	if err != nil {
		_ = w.Close()
		closeSegments()
		return nil, err
	}

	e := &Engine{
		dir:          dir,
		walDir:       walDir,
		segmentsDir:  segmentsDir,
		opts:         opts,
		wal:          w,
		manifest:     m,
		active:       active,
		segments:     segments,
		coldSegments: coldSegments,
		segLevels:    segLevels,
		compacting:   make(map[uint64]bool),
		nextSegID:    maxSegID + 1,
		flushCh:      make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
	}
	e.flushCond = sync.NewCond(&e.mu)

	e.wg.Add(1)
	go e.flushLoop()
	if !opts.DisableBackgroundCompaction {
		e.wg.Add(1)
		go e.maintenanceLoop()
	}
	return e, nil
}

func (e *Engine) WriteSpans(ctx context.Context, spans []model.Span) error {
	if len(spans) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p := encoding.GetScratchBuf(len(spans) * 128)
	buf, err := encodeSpanBatch(*p, spans)
	if err != nil {
		*p = buf
		encoding.PutScratchBuf(p)
		return err
	}
	*p = buf
	if len(buf) > wal.MaxRecordSize {
		encoding.PutScratchBuf(p)
		if len(spans) == 1 {
			return wal.ErrRecordTooLarge
		}
		mid := len(spans) / 2
		if err := e.WriteSpans(ctx, spans[:mid]); err != nil {
			return err
		}
		return e.WriteSpans(ctx, spans[mid:])
	}

	e.writeMu.Lock()
	if err := e.checkWritable(); err != nil {
		e.writeMu.Unlock()
		encoding.PutScratchBuf(p)
		return err
	}

	lsn, err := e.wal.Append(buf)
	encoding.PutScratchBuf(p)
	if err != nil {
		e.writeMu.Unlock()
		return err
	}

	e.mu.RLock()
	active := e.active
	e.mu.RUnlock()

	active.InsertSpans(lsn, spans)
	needsRotate := active.ApproxBytes() >= e.opts.FlushBytes
	e.writeMu.Unlock()

	if needsRotate {
		e.maybeRotate()
	}
	return nil
}

func (e *Engine) WriteLogs(ctx context.Context, logs []model.LogRecord) error {
	if len(logs) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p := encoding.GetScratchBuf(len(logs) * 128)
	buf, err := encodeLogBatch(*p, logs)
	if err != nil {
		*p = buf
		encoding.PutScratchBuf(p)
		return err
	}
	*p = buf
	if len(buf) > wal.MaxRecordSize {
		encoding.PutScratchBuf(p)
		if len(logs) == 1 {
			return wal.ErrRecordTooLarge
		}
		mid := len(logs) / 2
		if err := e.WriteLogs(ctx, logs[:mid]); err != nil {
			return err
		}
		return e.WriteLogs(ctx, logs[mid:])
	}

	e.writeMu.Lock()
	if err := e.checkWritable(); err != nil {
		e.writeMu.Unlock()
		encoding.PutScratchBuf(p)
		return err
	}

	lsn, err := e.wal.Append(buf)
	encoding.PutScratchBuf(p)
	if err != nil {
		e.writeMu.Unlock()
		return err
	}

	e.mu.RLock()
	active := e.active
	e.mu.RUnlock()

	active.InsertLogs(lsn, logs)
	needsRotate := active.ApproxBytes() >= e.opts.FlushBytes
	e.writeMu.Unlock()

	if needsRotate {
		e.maybeRotate()
	}
	return nil
}

func (e *Engine) WriteMetrics(ctx context.Context, metrics []model.MetricPoint) error {
	if len(metrics) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p := encoding.GetScratchBuf(len(metrics) * 96)
	buf, err := encodeMetricBatch(*p, metrics)
	if err != nil {
		*p = buf
		encoding.PutScratchBuf(p)
		return err
	}
	*p = buf
	if len(buf) > wal.MaxRecordSize {
		encoding.PutScratchBuf(p)
		if len(metrics) == 1 {
			return wal.ErrRecordTooLarge
		}
		mid := len(metrics) / 2
		if err := e.WriteMetrics(ctx, metrics[:mid]); err != nil {
			return err
		}
		return e.WriteMetrics(ctx, metrics[mid:])
	}

	e.writeMu.Lock()
	if err := e.checkWritable(); err != nil {
		e.writeMu.Unlock()
		encoding.PutScratchBuf(p)
		return err
	}

	lsn, err := e.wal.Append(buf)
	encoding.PutScratchBuf(p)
	if err != nil {
		e.writeMu.Unlock()
		return err
	}

	e.mu.RLock()
	active := e.active
	e.mu.RUnlock()

	active.InsertMetrics(lsn, metrics)
	needsRotate := active.ApproxBytes() >= e.opts.FlushBytes
	e.writeMu.Unlock()

	if needsRotate {
		e.maybeRotate()
	}
	return nil
}

func (e *Engine) Flush() error {
	for {
		e.writeMu.Lock()
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return ErrEngineClosed
		}
		if e.flushErr != nil {
			err := e.flushErr
			e.mu.Unlock()
			e.writeMu.Unlock()
			return err
		}
		if e.flushing == nil {
			if e.active.Count() == 0 {
				e.mu.Unlock()
				e.writeMu.Unlock()
				return nil
			}
			e.flushing = e.active
			e.active = NewMemtable()
			e.mu.Unlock()
			e.writeMu.Unlock()
			break
		}
		e.writeMu.Unlock()
		for e.flushing != nil && !e.closed && e.flushErr == nil {
			e.flushCond.Wait()
		}
		e.mu.Unlock()
	}

	e.signalFlush()

	e.mu.Lock()
	defer e.mu.Unlock()
	for e.flushing != nil && !e.closed && e.flushErr == nil {
		e.flushCond.Wait()
	}
	return e.flushErr
}

func (e *Engine) FindTrace(traceID model.TraceID) ([]model.Span, error) {
	return e.FindTraceContext(context.Background(), traceID)
}

func (e *Engine) FindTraceContext(ctx context.Context, traceID model.TraceID) ([]model.Span, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, err
	}
	defer releaseSegments(segs)

	var out []model.Span
	for _, cr := range coldSegs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := cr.FindSpansByTraceID(ctx, traceID)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := sr.FindSpansByTraceID(traceID)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	if flushing != nil {
		flushing.ScanSpans(func(s model.Span) bool {
			if s.TraceID == traceID {
				out = append(out, s)
			}
			return ctx.Err() == nil
		})
	}
	active.ScanSpans(func(s model.Span) bool {
		if s.TraceID == traceID {
			out = append(out, s)
		}
		return ctx.Err() == nil
	})
	return out, ctx.Err()
}

func (e *Engine) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	return e.QuerySpansContext(context.Background(), minTime, maxTime, expr)
}

func (e *Engine) QuerySpansContext(ctx context.Context, minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, err
	}
	defer releaseSegments(segs)

	var out []model.Span
	addBatch := func(batch []model.Span) {
		if len(batch) == 0 {
			return
		}
		if out == nil && len(batch) == cap(batch) {
			out = batch
			return
		}
		out = append(out, batch...)
	}
	for _, cr := range coldSegs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := cr.QuerySpans(ctx, minTime, maxTime, expr)
		if err != nil {
			return nil, err
		}
		addBatch(matched)
	}
	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := sr.QuerySpans(minTime, maxTime, expr)
		if err != nil {
			return nil, err
		}
		addBatch(matched)
	}
	if minTime == 0 && maxTime == 0 && expr == nil {
		if flushing != nil {
			out = append(out, flushing.snapshot().spans...)
		}
		return append(out, active.snapshot().spans...), ctx.Err()
	}
	matchMem := func(s model.Span) bool {
		if spanInTimeRange(&s, minTime, maxTime) && (expr == nil || index.MatchSpan(&s, *expr)) {
			out = append(out, s)
		}
		return ctx.Err() == nil
	}
	if flushing != nil {
		flushing.ScanSpans(matchMem)
	}
	active.ScanSpans(matchMem)
	return out, ctx.Err()
}

func (e *Engine) ScanSpans(fn func(model.Span) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)

	ctx := context.Background()
	for _, cr := range coldSegs {
		spans, err := cr.ReadSpans(ctx)
		if err != nil {
			return err
		}
		for i := range spans {
			if !fn(spans[i]) {
				return nil
			}
		}
	}
	for _, sr := range segs {
		spans, err := sr.ReadSpans()
		if err != nil {
			return err
		}
		for i := range spans {
			if !fn(spans[i]) {
				return nil
			}
		}
	}
	stopped := false
	if flushing != nil {
		flushing.ScanSpans(func(s model.Span) bool {
			if !fn(s) {
				stopped = true
				return false
			}
			return true
		})
	}
	if stopped {
		return nil
	}
	active.ScanSpans(fn)
	return nil
}

func (e *Engine) ScanLogs(fn func(model.LogRecord) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)

	ctx := context.Background()
	for _, cr := range coldSegs {
		logs, err := cr.ReadLogs(ctx)
		if err != nil {
			return err
		}
		for i := range logs {
			if !fn(logs[i]) {
				return nil
			}
		}
	}
	for _, sr := range segs {
		logs, err := sr.ReadLogs()
		if err != nil {
			return err
		}
		for i := range logs {
			if !fn(logs[i]) {
				return nil
			}
		}
	}
	stopped := false
	if flushing != nil {
		flushing.ScanLogs(func(l model.LogRecord) bool {
			if !fn(l) {
				stopped = true
				return false
			}
			return true
		})
	}
	if stopped {
		return nil
	}
	active.ScanLogs(fn)
	return nil
}

func (e *Engine) ScanMetrics(fn func(model.MetricPoint) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)

	ctx := context.Background()
	for _, cr := range coldSegs {
		metrics, err := cr.ReadMetrics(ctx)
		if err != nil {
			return err
		}
		for i := range metrics {
			if !fn(metrics[i]) {
				return nil
			}
		}
	}
	for _, sr := range segs {
		metrics, err := sr.ReadMetrics()
		if err != nil {
			return err
		}
		for i := range metrics {
			if !fn(metrics[i]) {
				return nil
			}
		}
	}
	stopped := false
	if flushing != nil {
		flushing.ScanMetrics(func(m model.MetricPoint) bool {
			if !fn(m) {
				stopped = true
				return false
			}
			return true
		})
	}
	if stopped {
		return nil
	}
	active.ScanMetrics(fn)
	return nil
}

func (e *Engine) SegmentCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.segments)
}

func (e *Engine) ColdSegmentCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.coldSegments)
}

func (e *Engine) Stats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var localBytes int64
	for _, sr := range e.segments {
		localBytes += sr.SizeBytes()
	}
	var coldBytes int64
	for _, cr := range e.coldSegments {
		coldBytes += cr.SizeBytes()
	}
	return EngineStats{
		LocalSegments:   len(e.segments),
		ColdSegments:    len(e.coldSegments),
		LocalBytes:      localBytes,
		ColdBytes:       coldBytes,
		Compactions:     e.compactions.Load(),
		ExpiredSegments: e.expiredSegments.Load(),
		TieredSegments:  e.tieredSegments.Load(),
	}
}

func (e *Engine) Close() error {
	e.writeMu.Lock()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.writeMu.Unlock()
		return nil
	}
	e.closed = true
	e.flushCond.Broadcast()
	e.mu.Unlock()
	e.writeMu.Unlock()

	close(e.stopCh)
	e.wg.Wait()

	var firstErr error
	if err := e.wal.Close(); err != nil {
		firstErr = err
	}

	e.manifestMu.Lock()
	e.mu.Lock()
	segs := e.segments
	e.segments = nil
	e.coldSegments = nil
	flushErr := e.flushErr
	e.mu.Unlock()
	e.manifestMu.Unlock()

	for _, sr := range segs {
		if err := sr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		firstErr = flushErr
	}
	return firstErr
}

func (e *Engine) checkWritable() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return ErrEngineClosed
	}
	return e.flushErr
}

func (e *Engine) maybeRotate() {
	for {
		e.writeMu.Lock()
		e.mu.Lock()
		if e.closed || e.flushErr != nil || e.active.ApproxBytes() < e.opts.FlushBytes {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return
		}
		if e.flushing == nil {
			e.flushing = e.active
			e.active = NewMemtable()
			e.mu.Unlock()
			e.writeMu.Unlock()
			e.signalFlush()
			return
		}
		if e.active.ApproxBytes() < e.opts.FlushBytes*2 {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return
		}
		e.writeMu.Unlock()
		for e.flushing != nil && !e.closed && e.flushErr == nil {
			e.flushCond.Wait()
		}
		e.mu.Unlock()
	}
}

func (e *Engine) signalFlush() {
	select {
	case e.flushCh <- struct{}{}:
	default:
	}
}

func (e *Engine) maintenanceLoop() {
	defer e.wg.Done()
	ticker := time.NewTicker(e.opts.MaintenanceInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			_, _ = e.CompactOnce()
			now := e.opts.Now()
			_, _ = e.TierColdSegments(context.Background(), now)
			_, _ = e.EnforceRetention(now)
		}
	}
}

func (e *Engine) flushLoop() {
	defer e.wg.Done()
	ticker := time.NewTicker(e.opts.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			e.drainFlushingSlot()
			return
		case <-e.flushCh:
			e.drainFlushingSlot()
		case <-ticker.C:
			e.tryRotateForPeriodicFlush()
			e.drainFlushingSlot()
		}
	}
}

func (e *Engine) tryRotateForPeriodicFlush() {
	e.writeMu.Lock()
	e.mu.Lock()
	if !e.closed && e.flushErr == nil && e.flushing == nil && e.active.Count() > 0 {
		e.flushing = e.active
		e.active = NewMemtable()
	}
	e.mu.Unlock()
	e.writeMu.Unlock()
}

func (e *Engine) drainFlushingSlot() {
	e.mu.Lock()
	slot := e.flushing
	if slot == nil || e.flushErr != nil {
		e.mu.Unlock()
		return
	}
	segID := e.nextSegID
	e.nextSegID++
	hook := e.beforeFlush
	skipPrune := e.skipWALPrune
	e.mu.Unlock()

	if hook != nil {
		hook()
	}

	snap := slot.snapshot()
	segDir, _, err := writeSegment(e.segmentsDir, segID, snap)
	var sr *SegmentReader
	if err == nil {
		sr, err = OpenSegment(segDir)
	}

	if err == nil {
		e.manifestMu.Lock()
		candidate := e.manifest.clone()
		candidate.Segments = append(candidate.Segments, manifestSegmentFromReader(sr, 0))
		if segID+1 > candidate.NextSegID {
			candidate.NextSegID = segID + 1
		}
		if snap.maxLSN > candidate.MaxLSN {
			candidate.MaxLSN = snap.maxLSN
		}
		err = saveManifest(e.dir, candidate)
		if err == nil {
			e.manifest = candidate
			e.mu.Lock()
			e.segments = append(e.segments, sr)
			e.segLevels[segID] = 0
			e.flushing = nil
			e.flushCond.Broadcast()
			e.mu.Unlock()
			e.manifestMu.Unlock()
			if !skipPrune && snap.maxLSN > 0 {
				_ = e.wal.DeleteBefore(snap.maxLSN)
			}
			return
		}
		e.manifestMu.Unlock()
	}

	e.mu.Lock()
	if sr != nil {
		sr.MarkDeleteOnRelease()
		_ = sr.Close()
	}
	e.flushErr = err
	e.flushing = nil
	e.flushCond.Broadcast()
	e.mu.Unlock()
}

func (e *Engine) acquireReadView() ([]*SegmentReader, []*ColdSegmentReader, *Memtable, *Memtable, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, nil, nil, nil, ErrEngineClosed
	}
	segs := make([]*SegmentReader, 0, len(e.segments))
	for _, sr := range e.segments {
		if sr.IncRef() {
			segs = append(segs, sr)
		}
	}
	var coldSegs []*ColdSegmentReader
	if len(e.coldSegments) > 0 {
		coldSegs = make([]*ColdSegmentReader, len(e.coldSegments))
		copy(coldSegs, e.coldSegments)
	}
	return segs, coldSegs, e.flushing, e.active, nil
}

func releaseSegments(segs []*SegmentReader) {
	for _, sr := range segs {
		_ = sr.DecRef()
	}
}

func encodeSpanBatch(dst []byte, spans []model.Span) ([]byte, error) {
	dst = append(dst, batchTagSpans)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(spans)))
	for i := range spans {
		lenPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		var err error
		dst, err = model.EncodeSpan(dst, &spans[i])
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-lenPos-4))
	}
	return dst, nil
}

func encodeLogBatch(dst []byte, logs []model.LogRecord) ([]byte, error) {
	dst = append(dst, batchTagLogs)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(logs)))
	for i := range logs {
		lenPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		var err error
		dst, err = model.EncodeLog(dst, &logs[i])
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-lenPos-4))
	}
	return dst, nil
}

func encodeMetricBatch(dst []byte, metrics []model.MetricPoint) ([]byte, error) {
	dst = append(dst, batchTagMetrics)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(metrics)))
	for i := range metrics {
		lenPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		var err error
		dst, err = model.EncodeMetric(dst, &metrics[i])
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-lenPos-4))
	}
	return dst, nil
}

func applyWALBatch(m *Memtable, lsn uint64, payload []byte) error {
	if len(payload) < 5 {
		return fmt.Errorf("%w: batch too short", ErrCorruptWAL)
	}
	tag := payload[0]
	count := binary.LittleEndian.Uint32(payload[1:5])
	pos := 5

	nextRecord := func() ([]byte, error) {
		if len(payload)-pos < 4 {
			return nil, fmt.Errorf("%w: truncated item length", ErrCorruptWAL)
		}
		n := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4
		if int(n) > len(payload)-pos {
			return nil, fmt.Errorf("%w: truncated item body", ErrCorruptWAL)
		}
		rec := payload[pos : pos+int(n)]
		pos += int(n)
		return rec, nil
	}

	switch tag {
	case batchTagSpans:
		spans := make([]model.Span, 0, count)
		for i := uint32(0); i < count; i++ {
			rec, err := nextRecord()
			if err != nil {
				return err
			}
			s, err := model.DecodeSpan(rec)
			if err != nil {
				return err
			}
			spans = append(spans, s)
		}
		if pos != len(payload) {
			return fmt.Errorf("%w: trailing bytes", ErrCorruptWAL)
		}
		m.InsertSpans(lsn, spans)
		return nil
	case batchTagLogs:
		logs := make([]model.LogRecord, 0, count)
		for i := uint32(0); i < count; i++ {
			rec, err := nextRecord()
			if err != nil {
				return err
			}
			l, err := model.DecodeLog(rec)
			if err != nil {
				return err
			}
			logs = append(logs, l)
		}
		if pos != len(payload) {
			return fmt.Errorf("%w: trailing bytes", ErrCorruptWAL)
		}
		m.InsertLogs(lsn, logs)
		return nil
	case batchTagMetrics:
		metrics := make([]model.MetricPoint, 0, count)
		for i := uint32(0); i < count; i++ {
			rec, err := nextRecord()
			if err != nil {
				return err
			}
			mp, err := model.DecodeMetric(rec)
			if err != nil {
				return err
			}
			metrics = append(metrics, mp)
		}
		if pos != len(payload) {
			return fmt.Errorf("%w: trailing bytes", ErrCorruptWAL)
		}
		m.InsertMetrics(lsn, metrics)
		return nil
	default:
		return fmt.Errorf("%w: unknown batch tag %d", ErrCorruptWAL, tag)
	}
}
