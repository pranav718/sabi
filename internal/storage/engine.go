package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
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
	ErrTraceLimit      = errors.New("storage: trace exceeds span limit")
	ErrTraceSummarized = errors.New("storage: trace omitted by archive summarization")
	ErrEngineClosed    = errors.New("storage: engine closed")
	ErrCorruptWAL      = errors.New("storage: corrupt wal batch")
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
	CatalogTTL                  time.Duration
	CatalogRetainVersions       int
	PublishCatalog              bool
	Now                         func() time.Time
	OnError                     func(op string, err error)
}

type EngineStats struct {
	LocalSegments    int
	ColdSegments     int
	LocalBytes       int64
	ColdBytes        int64
	Compactions      uint64
	ExpiredSegments  uint64
	TieredSegments   uint64
	WALSyncs         uint64
	WALErrors        uint64
	FlushErrors      uint64
	CompactionErrors uint64
	TierErrors       uint64
	RetentionErrors  uint64
	LastError        string
	Degraded         bool
}

type engineError struct {
	op  string
	err error
}

type Engine struct {
	dir            string
	walDir         string
	segmentsDir    string
	storeID        string
	readOnly       bool
	archiveCatalog *ArchiveCatalog
	archiveSummary *ArchiveSummary
	opts           Options
	wal            *wal.WAL

	writeMu          sync.Mutex
	closeMu          sync.Mutex
	catalogSem       chan struct{}
	manifestMu       sync.Mutex
	manifest         *Manifest
	manifestDirDirty atomic.Bool
	coldStateSeq     atomic.Uint64
	publishedColdSeq atomic.Uint64
	catalogExpiresAt atomic.Int64
	catalogReconcile atomic.Bool

	mu                 sync.RWMutex
	flushCond          *sync.Cond
	active             *Memtable
	flushing           *Memtable
	segments           []*SegmentReader
	traceCache         traceGranuleCache
	coldSegments       []*ColdSegmentReader
	segLevels          map[uint64]int
	compacting         map[uint64]bool
	pendingColdDeletes []string
	nextSegID          uint64
	closed             bool
	errChClosed        bool
	flushErr           error
	flushSeq           uint64
	lastErr            string

	compactions      atomic.Uint64
	expiredSegments  atomic.Uint64
	tieredSegments   atomic.Uint64
	walPruneErrors   atomic.Uint64
	flushErrors      atomic.Uint64
	compactionErrors atomic.Uint64
	tierErrors       atomic.Uint64
	retentionErrors  atomic.Uint64

	flushCh      chan struct{}
	coldDeleteCh chan string
	stopCh       chan struct{}
	stopCtx      context.Context
	stopCancel   context.CancelFunc
	errCh        chan engineError
	wg           sync.WaitGroup

	beforeFlush    func()
	beforeWaitSync func()
	skipWALPrune   bool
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
	if opts.CompactionMaxBatch < opts.CompactionMinSegments {
		opts.CompactionMaxBatch = opts.CompactionMinSegments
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
			if sr.Meta().ID != ms.ID {
				_ = sr.Close()
				closeSegments()
				return nil, fmt.Errorf("%w: local segment %d has mismatched header ID %d", ErrCorruptManifest, ms.ID, sr.Meta().ID)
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
		if len(m.PendingColdDeletes) > 0 {
			if err := syncManifestDir(dir); err != nil {
				closeSegments()
				return nil, err
			}
		}
		if m.StoreID == "" {
			id, err := newStoreID()
			if err != nil {
				closeSegments()
				return nil, err
			}
			m.StoreID = id
		}
	} else {
		var err error
		m, err = newManifest()
		if err != nil {
			closeSegments()
			return nil, err
		}
		for _, entry := range entries {
			sr, err := OpenSegment(entry.dir)
			if err != nil {
				closeSegments()
				return nil, err
			}
			if sr.Meta().ID != entry.id {
				_ = sr.Close()
				closeSegments()
				return nil, fmt.Errorf("%w: segment directory %d has mismatched header ID %d", ErrCorruptManifest, entry.id, sr.Meta().ID)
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

	stopCtx, stopCancel := context.WithCancel(context.Background())
	active := NewMemtable()
	e := &Engine{
		dir:                dir,
		walDir:             walDir,
		segmentsDir:        segmentsDir,
		storeID:            m.StoreID,
		opts:               opts,
		manifest:           m,
		active:             active,
		segments:           segments,
		coldSegments:       coldSegments,
		segLevels:          segLevels,
		compacting:         make(map[uint64]bool),
		pendingColdDeletes: append([]string(nil), m.PendingColdDeletes...),
		nextSegID:          maxSegID + 1,
		catalogSem:         make(chan struct{}, 1),
		flushCh:            make(chan struct{}, 1),
		coldDeleteCh:       make(chan string, 256),
		stopCh:             make(chan struct{}),
		stopCtx:            stopCtx,
		stopCancel:         stopCancel,
	}
	e.catalogReconcile.Store(opts.ObjStore != nil && opts.PublishCatalog)
	for _, sr := range segments {
		sr.traceCache = &e.traceCache
	}
	e.flushCond = sync.NewCond(&e.mu)
	if opts.OnError != nil {
		e.errCh = make(chan engineError, 64)
	}

	w, err := wal.Open(walDir, wal.Options{
		SyncMode:     opts.SyncMode,
		SyncInterval: opts.SyncInterval,
		SegmentSize:  opts.WALSegmentSize,
		MinNextLSN:   maxSegLSN + 1,
		OnError: func(err error) {
			e.recordError("wal", err)
		},
	})
	if err != nil {
		stopCancel()
		closeSegments()
		return nil, err
	}
	e.wal = w

	replayFrom := maxSegLSN + 1
	err = wal.Replay(walDir, replayFrom, func(lsn uint64, payload []byte) error {
		return applyWALBatch(active, lsn, payload)
	})
	if err != nil {
		stopCancel()
		_ = w.Close()
		closeSegments()
		return nil, err
	}

	if opts.OnError != nil {
		go e.errorLoop(opts.OnError)
	}

	e.wg.Add(1)
	go e.flushLoop()
	if opts.ObjStore != nil {
		e.wg.Add(1)
		go e.coldDeleteLoop()
	}
	if !opts.DisableBackgroundCompaction {
		e.wg.Add(1)
		go e.maintenanceLoop()
	}
	return e, nil
}

type encodedChunk[T any] struct {
	payload []byte
	items   []T
}

func splitEncodedChunks[T any](items []T, encode func([]byte, []T) ([]byte, error)) ([]encodedChunk[T], error) {
	buf, err := encode(nil, items)
	if err != nil {
		return nil, err
	}
	if len(buf) <= wal.MaxRecordSize {
		return []encodedChunk[T]{{payload: buf, items: items}}, nil
	}
	if len(items) == 1 {
		return nil, wal.ErrRecordTooLarge
	}
	mid := len(items) / 2
	left, err := splitEncodedChunks(items[:mid], encode)
	if err != nil {
		return nil, err
	}
	right, err := splitEncodedChunks(items[mid:], encode)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

func writeEncodedChunks[T any](e *Engine, chunks []encodedChunk[T], insert func(*Memtable, uint64, []T)) error {
	active, err := e.acquireWriteSlot()
	if err != nil {
		return err
	}

	var lastLSN uint64
	for _, ch := range chunks {
		lsn, err := e.wal.AppendNoSync(ch.payload)
		if err != nil {
			e.writeMu.Unlock()
			if !errors.Is(err, wal.ErrClosed) {
				e.recordError("wal", err)
			}
			return err
		}
		insert(active, lsn, ch.items)
		lastLSN = lsn
	}
	needsRotate := active.ApproxBytes() >= e.opts.FlushBytes
	e.writeMu.Unlock()

	if e.opts.SyncMode == wal.SyncAlways && lastLSN > 0 {
		if e.beforeWaitSync != nil {
			e.beforeWaitSync()
		}
		if err := e.wal.WaitSynced(lastLSN); err != nil {
			if !errors.Is(err, wal.ErrClosed) {
				e.recordError("wal", err)
			}
			return err
		}
	}

	if needsRotate {
		e.tryRotate()
	}
	return nil
}

func (e *Engine) WriteSpans(ctx context.Context, spans []model.Span) error {
	if e.readOnly {
		return ErrArchiveReadOnly
	}
	return writeItems(e, ctx, spans, 128, encodeSpanBatch, (*Memtable).InsertSpans)
}

func (e *Engine) WriteLogs(ctx context.Context, logs []model.LogRecord) error {
	if e.readOnly {
		return ErrArchiveReadOnly
	}
	return writeItems(e, ctx, logs, 128, encodeLogBatch, (*Memtable).InsertLogs)
}

func (e *Engine) WriteMetrics(ctx context.Context, metrics []model.MetricPoint) error {
	if e.readOnly {
		return ErrArchiveReadOnly
	}
	return writeItems(e, ctx, metrics, 96, encodeMetricBatch, (*Memtable).InsertMetrics)
}

func writeItems[T any](
	e *Engine,
	ctx context.Context,
	items []T,
	estBytes int,
	encode func([]byte, []T) ([]byte, error),
	insert func(*Memtable, uint64, []T),
) error {
	if len(items) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p := encoding.GetScratchBuf(len(items) * estBytes)
	buf, err := encode(*p, items)
	if err != nil {
		*p = buf
		encoding.PutScratchBuf(p)
		return err
	}
	*p = buf
	if len(buf) > wal.MaxRecordSize {
		encoding.PutScratchBuf(p)
		chunks, err := splitEncodedChunks(items, encode)
		if err != nil {
			return err
		}
		return writeEncodedChunks(e, chunks, insert)
	}

	active, err := e.acquireWriteSlot()
	if err != nil {
		encoding.PutScratchBuf(p)
		return err
	}

	lsn, err := e.wal.AppendNoSync(buf)
	encoding.PutScratchBuf(p)
	if err != nil {
		e.writeMu.Unlock()
		if !errors.Is(err, wal.ErrClosed) {
			e.recordError("wal", err)
		}
		return err
	}

	insert(active, lsn, items)
	needsRotate := active.ApproxBytes() >= e.opts.FlushBytes
	e.writeMu.Unlock()

	if e.opts.SyncMode == wal.SyncAlways {
		if e.beforeWaitSync != nil {
			e.beforeWaitSync()
		}
		if err := e.wal.WaitSynced(lsn); err != nil {
			if !errors.Is(err, wal.ErrClosed) {
				e.recordError("wal", err)
			}
			return err
		}
	}

	if needsRotate {
		e.tryRotate()
	}
	return nil
}

func (e *Engine) Flush() error {
	if e.readOnly {
		return ErrArchiveReadOnly
	}
	for {
		e.writeMu.Lock()
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return ErrEngineClosed
		}
		if e.flushing == nil {
			if e.active.Count() == 0 {
				e.mu.Unlock()
				e.writeMu.Unlock()
				e.manifestMu.Lock()
				if !e.manifestDirDirty.Load() {
					e.manifestMu.Unlock()
					return nil
				}
				syncErr := e.ensureManifestDurableLocked()
				e.mu.Lock()
				closed := e.closed
				if syncErr == nil {
					if isManifestSyncError(e.flushErr) {
						e.flushErr = nil
					}
				} else {
					e.flushErr = syncErr
					e.lastErr = "manifest_sync: " + syncErr.Error()
				}
				e.mu.Unlock()
				e.manifestMu.Unlock()
				if syncErr != nil {
					e.flushErrors.Add(1)
					e.recordError("manifest_sync", syncErr)
					return syncErr
				}
				if closed {
					return ErrEngineClosed
				}
				return nil
			}
			e.flushing = e.active
			e.active = NewMemtable()
			seq := e.flushSeq
			e.writeMu.Unlock()
			e.signalFlush()
			for e.flushSeq == seq && !e.closed {
				e.flushCond.Wait()
			}
			if e.flushSeq == seq {
				e.mu.Unlock()
				return ErrEngineClosed
			}
			err := e.flushErr
			e.mu.Unlock()
			return err
		}
		seq := e.flushSeq
		e.writeMu.Unlock()
		e.signalFlush()
		for e.flushSeq == seq && !e.closed {
			e.flushCond.Wait()
		}
		if e.flushSeq == seq {
			e.mu.Unlock()
			return ErrEngineClosed
		}
		if e.flushErr != nil {
			err := e.flushErr
			e.mu.Unlock()
			return err
		}
		e.mu.Unlock()
	}
}

func (e *Engine) FindTrace(traceID model.TraceID) ([]model.Span, error) {
	return e.FindTraceContext(context.Background(), traceID)
}

func (e *Engine) FindTraceContext(ctx context.Context, traceID model.TraceID) ([]model.Span, error) {
	return e.FindTraceLimitContext(ctx, traceID, 0)
}

// A positive limit rejects oversized traces before decoding all their spans.
func (e *Engine) FindTraceLimitContext(ctx context.Context, traceID model.TraceID, limit int) ([]model.Span, error) {
	var remaining *atomic.Int64
	if limit > 0 {
		remaining = new(atomic.Int64)
		remaining.Store(int64(limit))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return nil, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	coldBatches := make([][]model.Span, len(coldSegs))
	if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(gctx context.Context, i int) error {
		matched, err := coldSegs[i].findSpansByTraceID(gctx, traceID, remaining)
		if err != nil {
			return err
		}
		coldBatches[i] = matched
		return nil
	}); err != nil {
		return nil, err
	}
	var out []model.Span
	for _, matched := range coldBatches {
		out = append(out, matched...)
	}
	view := localTraceView{segs, flushing, active, e.archiveSummary}
	return view.appendTrace(ctx, out, traceID, limit, remaining)
}

// The caller transfers ownership of batch. Only keep its backing array
// when it has no spare capacity that might retain unrelated spans.
func appendSpanBatch(out, batch []model.Span) []model.Span {
	if out == nil && len(batch) > 0 && len(batch) == cap(batch) {
		return batch
	}
	return append(out, batch...)
}

// Single and batched lookups share the indexed local and in-memory paths.
type localTraceView struct {
	segments         []*SegmentReader
	flushing, active *Memtable
	summary          *ArchiveSummary
}

func (v localTraceView) appendTrace(ctx context.Context, out []model.Span, traceID model.TraceID, limit int, remaining *atomic.Int64) ([]model.Span, error) {
	for _, sr := range v.segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := sr.findSpansByTraceID(ctx, traceID, remaining)
		if err != nil {
			return nil, err
		}
		out = appendSpanBatch(out, matched)
	}
	for _, mem := range []*Memtable{v.flushing, v.active} {
		if mem == nil {
			continue
		}
		var err error
		out, err = mem.appendTrace(ctx, out, traceID, limit)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 && v.summary != nil && !traceID.IsZero() {
		if omitted, uncertain := v.summary.TraceStatus(traceID); omitted {
			return nil, ErrTraceSummarized
		} else if uncertain {
			return nil, ErrTraceUncertainInSummary
		}
	}
	return out, nil
}

func (e *Engine) QuerySpans(minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	return e.QuerySpansContext(context.Background(), minTime, maxTime, expr)
}

func (e *Engine) QuerySpansContext(ctx context.Context, minTime, maxTime int64, expr *index.Expr) ([]model.Span, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	segs, coldSegs, flushing, active, err := e.acquireQueryView(batchTagSpans, minTime, maxTime)
	if err != nil {
		return nil, err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

	var out []model.Span
	coldBatches := make([][]model.Span, len(coldSegs))
	if err := parallelDo(ctx, maxColdReadWorkers, len(coldSegs), func(gctx context.Context, i int) error {
		matched, err := coldSegs[i].QuerySpans(gctx, minTime, maxTime, expr)
		if err != nil {
			return err
		}
		coldBatches[i] = matched
		return nil
	}); err != nil {
		return nil, err
	}
	for _, matched := range coldBatches {
		out = appendSpanBatch(out, matched)
	}
	for _, sr := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		matched, err := sr.QuerySpans(minTime, maxTime, expr)
		if err != nil {
			return nil, err
		}
		out = appendSpanBatch(out, matched)
	}
	if minTime == 0 && maxTime == 0 && expr == nil {
		if flushing != nil {
			out = append(out, flushing.snapshot().spans...)
		}
		if active != nil {
			out = append(out, active.snapshot().spans...)
		}
		return out, ctx.Err()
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
	if active != nil {
		active.ScanSpans(matchMem)
	}
	return out, ctx.Err()
}

func (e *Engine) ScanSpans(fn func(model.Span) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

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
	if active != nil {
		active.ScanSpans(fn)
	}
	return nil
}

func (e *Engine) ScanLogs(fn func(model.LogRecord) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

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
	if active != nil {
		active.ScanLogs(fn)
	}
	return nil
}

func (e *Engine) ScanMetrics(fn func(model.MetricPoint) bool) error {
	segs, coldSegs, flushing, active, err := e.acquireReadView()
	if err != nil {
		return err
	}
	defer releaseSegments(segs)
	defer releaseColdSegments(coldSegs)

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
	if active != nil {
		active.ScanMetrics(fn)
	}
	return nil
}

func (e *Engine) StoreID() string {
	return e.storeID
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
	var walErr error
	var walSyncs, walErrs uint64
	if e.wal != nil {
		walErr = e.wal.Err()
		walSyncs = e.wal.SyncCount()
		walErrs = e.wal.ErrCount()
	}
	e.mu.RLock()
	var localBytes int64
	for _, sr := range e.segments {
		localBytes += sr.SizeBytes()
	}
	var coldBytes int64
	for _, cr := range e.coldSegments {
		coldBytes += cr.SizeBytes()
	}
	localSegments := len(e.segments)
	coldSegments := len(e.coldSegments)
	lastErr := e.lastErr
	degraded := e.flushErr != nil || walErr != nil || e.manifestDirDirty.Load()
	e.mu.RUnlock()

	if lastErr == "" && walErr != nil {
		lastErr = "wal: " + walErr.Error()
	}

	return EngineStats{
		LocalSegments:    localSegments,
		ColdSegments:     coldSegments,
		LocalBytes:       localBytes,
		ColdBytes:        coldBytes,
		Compactions:      e.compactions.Load(),
		ExpiredSegments:  e.expiredSegments.Load(),
		TieredSegments:   e.tieredSegments.Load(),
		WALSyncs:         walSyncs,
		WALErrors:        walErrs + e.walPruneErrors.Load(),
		FlushErrors:      e.flushErrors.Load(),
		CompactionErrors: e.compactionErrors.Load(),
		TierErrors:       e.tierErrors.Load(),
		RetentionErrors:  e.retentionErrors.Load(),
		LastError:        lastErr,
		Degraded:         degraded,
	}
}

func (e *Engine) Close() error {
	e.closeMu.Lock()
	defer e.closeMu.Unlock()

	if e.readOnly {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return nil
		}
		e.closed = true
		coldSegs := e.coldSegments
		e.coldSegments = nil
		e.mu.Unlock()
		releaseColdSegments(coldSegs)
		return nil
	}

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

	e.stopCancel()
	close(e.stopCh)
	e.wg.Wait()

	// Wait for any in-flight manual PublishArchiveCatalog to finish after stopCancel.
	e.catalogSem <- struct{}{}
	<-e.catalogSem

	var firstErr error
	if err := e.wal.Close(); err != nil {
		firstErr = err
	}

	if e.errCh != nil {
		e.mu.Lock()
		e.errChClosed = true
		close(e.errCh)
		e.mu.Unlock()
	}

	e.manifestMu.Lock()
	syncErr := e.ensureManifestDurableLocked()
	if syncErr != nil && firstErr == nil {
		firstErr = syncErr
	}
	e.mu.Lock()
	if syncErr == nil && isManifestSyncError(e.flushErr) {
		e.flushErr = nil
	}
	segs := e.segments
	coldSegs := e.coldSegments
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
	releaseColdSegments(coldSegs)
	if firstErr == nil {
		firstErr = flushErr
	}
	return firstErr
}

func (e *Engine) acquireWriteSlot() (*Memtable, error) {
	for {
		e.writeMu.Lock()
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			e.writeMu.Unlock()
			return nil, ErrEngineClosed
		}
		if e.active.ApproxBytes() >= e.opts.FlushBytes*2 && e.flushing != nil {
			seq := e.flushSeq
			e.writeMu.Unlock()
			e.signalFlush()
			for e.flushSeq == seq && e.flushing != nil && !e.closed {
				e.flushCond.Wait()
			}
			if e.closed {
				e.mu.Unlock()
				return nil, ErrEngineClosed
			}
			if e.flushErr != nil {
				err := e.flushErr
				e.mu.Unlock()
				return nil, err
			}
			e.mu.Unlock()
			continue
		}
		active := e.active
		e.mu.Unlock()
		return active, nil
	}
}

func (e *Engine) tryRotate() {
	e.writeMu.Lock()
	e.mu.Lock()
	rotate := !e.closed && e.flushing == nil && e.active.ApproxBytes() >= e.opts.FlushBytes
	if rotate {
		e.flushing = e.active
		e.active = NewMemtable()
	}
	e.mu.Unlock()
	e.writeMu.Unlock()
	if rotate {
		e.signalFlush()
	}
}

func (e *Engine) recordError(op string, err error) {
	if err == nil {
		return
	}
	e.mu.Lock()
	e.lastErr = op + ": " + err.Error()
	if e.errCh != nil && !e.errChClosed {
		select {
		case e.errCh <- engineError{op: op, err: err}:
		default:
		}
	}
	e.mu.Unlock()
}

func (e *Engine) errorLoop(fn func(string, error)) {
	for ev := range e.errCh {
		fn(ev.op, ev.err)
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
			if _, err := e.CompactOnce(); err != nil && !errors.Is(err, ErrEngineClosed) && !isManifestSyncError(err) {
				e.compactionErrors.Add(1)
				e.recordError("compact", err)
			}
			now := e.opts.Now()
			tiered, err := e.TierColdSegments(e.stopCtx, now)
			if err != nil && !errors.Is(err, ErrEngineClosed) && !errors.Is(err, context.Canceled) && !isManifestSyncError(err) {
				e.tierErrors.Add(1)
				e.recordError("tier", err)
			}
			if e.opts.ObjStore != nil && e.opts.PublishCatalog && e.shouldPublishCatalog(tiered, now) {
				if _, err := e.PublishArchiveCatalog(e.stopCtx); err != nil && !errors.Is(err, ErrEngineClosed) && !errors.Is(err, context.Canceled) && !isManifestSyncError(err) {
					e.recordError("catalog", err)
				}
			}
			if _, err := e.EnforceRetention(now); err != nil && !errors.Is(err, ErrEngineClosed) && !errors.Is(err, context.Canceled) && !isManifestSyncError(err) && !isColdDeleteError(err) {
				e.retentionErrors.Add(1)
				e.recordError("retention", err)
			}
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
	if !e.closed && e.flushing == nil && e.active.Count() > 0 {
		e.flushing = e.active
		e.active = NewMemtable()
	}
	e.mu.Unlock()
	e.writeMu.Unlock()
}

func (e *Engine) drainFlushingSlot() {
	e.mu.Lock()
	slot := e.flushing
	if slot == nil {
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
	var segDir string
	var sr *SegmentReader
	var err error
	if e.opts.SyncMode == wal.SyncAlways && snap.maxLSN > 0 {
		err = e.wal.WaitSynced(snap.maxLSN)
	}
	if err == nil {
		// Clone before sorting so concurrent readers scanning the flushing memtable do not race.
		if len(snap.spans) > 0 {
			snap.spans = sortAndDedupSpans(slices.Clone(snap.spans))
		}
		if len(snap.logs) > 0 {
			snap.logs = slices.Clone(snap.logs)
			sortLogsForCompaction(snap.logs)
		}
		if len(snap.metrics) > 0 {
			snap.metrics = slices.Clone(snap.metrics)
			sortMetricsForCompaction(snap.metrics)
		}
		snap.sorted = true
		segDir, _, err = writeSegment(e.segmentsDir, segID, snap)
	}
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
		if err == nil || isManifestSyncError(err) {
			syncErr := err
			e.manifestDirDirty.Store(syncErr != nil)
			e.manifest = candidate
			e.mu.Lock()
			sr.traceCache = &e.traceCache
			e.segments = append(e.segments, sr)
			e.segLevels[segID] = 0
			e.flushing = nil
			e.flushErr = syncErr
			if syncErr != nil {
				e.lastErr = "manifest_sync: " + syncErr.Error()
			}
			e.flushSeq++
			e.flushCond.Broadcast()
			e.mu.Unlock()
			e.manifestMu.Unlock()
			if syncErr != nil {
				e.flushErrors.Add(1)
				e.recordError("manifest_sync", syncErr)
				return
			}
			if !skipPrune && snap.maxLSN > 0 {
				if perr := e.wal.DeleteBefore(snap.maxLSN); perr != nil && !errors.Is(perr, wal.ErrClosed) {
					e.walPruneErrors.Add(1)
					e.recordError("wal_prune", perr)
				}
			}
			return
		}
		e.manifestMu.Unlock()
	}

	if sr != nil {
		sr.MarkDeleteOnRelease()
		_ = sr.Close()
	} else if segDir != "" {
		_ = os.RemoveAll(segDir)
	}
	e.flushErrors.Add(1)
	e.mu.Lock()
	e.flushErr = err
	e.lastErr = "flush: " + err.Error()
	e.flushSeq++
	e.flushCond.Broadcast()
	e.mu.Unlock()
	e.recordError("flush", err)
}

func (e *Engine) acquireReadView() ([]*SegmentReader, []*ColdSegmentReader, *Memtable, *Memtable, error) {
	return e.acquireQueryView(0, 0, 0)
}

// A zero signal includes every segment. Filter immutable metadata under the
// engine lock so excluded segments need neither a reference nor a cold job.
func (e *Engine) acquireQueryView(signal byte, start, end int64) ([]*SegmentReader, []*ColdSegmentReader, *Memtable, *Memtable, error) {
	matches := func(minTime, maxTime int64, spans, logs, metrics uint32) bool {
		switch signal {
		case batchTagSpans:
			return !outsideTimeWindow(spans, minTime, maxTime, start, end)
		case batchTagLogs:
			return !outsideTimeWindow(logs, minTime, maxTime, start, end)
		case batchTagMetrics:
			return !outsideTimeWindow(metrics, minTime, maxTime, start, end)
		default:
			return true
		}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, nil, nil, nil, ErrEngineClosed
	}
	if e.archiveCatalog != nil && e.archiveCatalog.ExpiresAt > 0 && e.opts.Now().UnixNano() >= e.archiveCatalog.ExpiresAt {
		return nil, nil, nil, nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, e.archiveCatalog.Generation)
	}
	var segs []*SegmentReader
	var coldSegs []*ColdSegmentReader
	if start == 0 && end == 0 {
		segs = make([]*SegmentReader, 0, len(e.segments))
		coldSegs = make([]*ColdSegmentReader, 0, len(e.coldSegments))
	}
	for _, sr := range e.segments {
		m := &sr.meta
		if (signal == 0 || matches(m.MinTime, m.MaxTime, m.SpanCount, m.LogCount, m.MetricCount)) && sr.IncRef() {
			segs = append(segs, sr)
		}
	}
	for _, cr := range e.coldSegments {
		m := &cr.manifestSeg
		if signal != 0 && !matches(m.MinTime, m.MaxTime, m.SpanCount, m.LogCount, m.MetricCount) {
			// Archive readers still check access and verify zero counts against the footer.
			if _, checked := cr.store.(storeAccessChecker); !checked {
				continue
			}
		}
		if cr.IncRef() {
			coldSegs = append(coldSegs, cr)
		}
	}
	return segs, coldSegs, e.flushing, e.active, nil
}

func releaseSegments(segs []*SegmentReader) {
	for _, sr := range segs {
		_ = sr.DecRef()
	}
}

func releaseColdSegments(coldSegs []*ColdSegmentReader) {
	for _, cr := range coldSegs {
		cr.DecRef()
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
	if uint64(count)*4 > uint64(len(payload)-pos) {
		return fmt.Errorf("%w: count %d exceeds payload size %d", ErrCorruptWAL, count, len(payload)-pos)
	}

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
