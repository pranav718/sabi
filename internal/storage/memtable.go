package storage

import (
	"context"
	"hash/maphash"
	"slices"
	"sync"

	"github.com/pranav718/sabi/internal/model"
)

const (
	baseSpanBytes   = 144
	baseLogBytes    = 128
	baseMetricBytes = 96
	baseAttrBytes   = 56
)

type Memtable struct {
	mu          sync.RWMutex
	spans       []model.Span
	logs        []model.LogRecord
	metrics     []model.MetricPoint
	minLSN      uint64
	maxLSN      uint64
	approxBytes int64

	traceMu    sync.Mutex
	traceReady chan struct{}
	traces     *traceRowIndex
}

// Point reads build this index. Each row adds one link, even when
// every span has a different trace ID. Zero terminates a bucket chain.
type traceRowIndex struct {
	seed maphash.Seed
	head [4096]int
	prev []int
}

func (idx *traceRowIndex) bucket(id model.TraceID) int {
	return int(maphash.Bytes(idx.seed, id[:]) % uint64(len(idx.head)))
}

func (idx *traceRowIndex) extend(spans []model.Span) {
	idx.prev = slices.Grow(idx.prev, len(spans)-len(idx.prev))
	for i := len(idx.prev); i < len(spans); i++ {
		b := idx.bucket(spans[i].TraceID)
		idx.prev = append(idx.prev, idx.head[b])
		idx.head[b] = i + 1
	}
}

// Rows and links are append-only. Capture both slices at the same length so
// walking a chain doesn't hold up the writer or include a later append.
func (m *Memtable) traceSnapshot(ctx context.Context, id model.TraceID) ([]model.Span, []int, int, error) {
	m.traceMu.Lock()
	for m.traceReady != nil {
		ready := m.traceReady
		m.traceMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, 0, ctx.Err()
		case <-ready:
		}
		m.traceMu.Lock()
	}
	defer m.traceMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	m.mu.RLock()
	spans := m.spans
	m.mu.RUnlock()
	if len(spans) < 1024 {
		return spans, nil, len(spans), nil
	}
	if m.traces == nil {
		m.traces = &traceRowIndex{seed: maphash.MakeSeed()}
	}
	idx := m.traces
	if len(idx.prev) < len(spans) {
		if err := m.extendTraceIndexLocked(ctx, spans); err != nil {
			return nil, nil, 0, err
		}
	}
	return spans, idx.prev, idx.head[idx.bucket(id)], nil
}

func (m *Memtable) extendTraceIndexLocked(ctx context.Context, spans []model.Span) error {
	idx := m.traces
	// Only multi-chunk builds need a channel. While it is set, the builder
	// owns the index and other readers can abandon their wait.
	const chunk = 1024
	if len(spans)-len(idx.prev) > chunk {
		m.traceReady = make(chan struct{})
		m.traceMu.Unlock()
		defer func() {
			m.traceMu.Lock()
			close(m.traceReady)
			m.traceReady = nil
		}()
	}
	// Each completed prefix remains valid if the builder is canceled.
	for len(idx.prev) < len(spans) {
		idx.extend(spans[:min(len(idx.prev)+chunk, len(spans))])
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (m *Memtable) appendTrace(ctx context.Context, dst []model.Span, id model.TraceID, limit int) ([]model.Span, error) {
	spans, prev, pos, err := m.traceSnapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	start := len(dst)
	for pos > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		i := pos - 1
		pos = i
		if prev != nil {
			pos = prev[i]
		}
		if spans[i].TraceID == id {
			if limit > 0 && len(dst) == limit {
				return nil, ErrTraceLimit
			}
			dst = append(dst, spans[i])
		}
	}
	slices.Reverse(dst[start:])
	return dst, nil
}

func NewMemtable() *Memtable {
	return &Memtable{}
}

func (m *Memtable) InsertSpans(lsn uint64, spans []model.Span) {
	if len(spans) == 0 {
		return
	}
	var added int64
	for i := range spans {
		added += estimateSpanBytes(&spans[i])
	}

	m.mu.Lock()
	m.recordLSNLocked(lsn)
	m.spans = append(m.spans, spans...)
	m.approxBytes += added
	m.mu.Unlock()
}

func (m *Memtable) InsertLogs(lsn uint64, logs []model.LogRecord) {
	if len(logs) == 0 {
		return
	}
	var added int64
	for i := range logs {
		added += estimateLogBytes(&logs[i])
	}

	m.mu.Lock()
	m.recordLSNLocked(lsn)
	m.logs = append(m.logs, logs...)
	m.approxBytes += added
	m.mu.Unlock()
}

func (m *Memtable) InsertMetrics(lsn uint64, metrics []model.MetricPoint) {
	if len(metrics) == 0 {
		return
	}
	var added int64
	for i := range metrics {
		added += estimateMetricBytes(&metrics[i])
	}

	m.mu.Lock()
	m.recordLSNLocked(lsn)
	m.metrics = append(m.metrics, metrics...)
	m.approxBytes += added
	m.mu.Unlock()
}

func (m *Memtable) ScanSpans(fn func(model.Span) bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := range m.spans {
		if !fn(m.spans[i]) {
			return
		}
	}
}

func (m *Memtable) ScanLogs(fn func(model.LogRecord) bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := range m.logs {
		if !fn(m.logs[i]) {
			return
		}
	}
}

func (m *Memtable) ScanMetrics(fn func(model.MetricPoint) bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := range m.metrics {
		if !fn(m.metrics[i]) {
			return
		}
	}
}

func (m *Memtable) ApproxBytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.approxBytes
}

func (m *Memtable) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.spans) + len(m.logs) + len(m.metrics)
}

func (m *Memtable) MinLSN() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.minLSN
}

func (m *Memtable) MaxLSN() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.maxLSN
}

type memtableSnapshot struct {
	spans   []model.Span
	logs    []model.LogRecord
	metrics []model.MetricPoint
	minLSN  uint64
	maxLSN  uint64
	sorted  bool
}

func (m *Memtable) snapshot() memtableSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return memtableSnapshot{
		spans:   m.spans,
		logs:    m.logs,
		metrics: m.metrics,
		minLSN:  m.minLSN,
		maxLSN:  m.maxLSN,
	}
}

func (m *Memtable) recordLSNLocked(lsn uint64) {
	if lsn == 0 {
		return
	}
	if m.minLSN == 0 || lsn < m.minLSN {
		m.minLSN = lsn
	}
	if lsn > m.maxLSN {
		m.maxLSN = lsn
	}
}

func estimateSpanBytes(s *model.Span) int64 {
	n := int64(baseSpanBytes + len(s.ServiceName) + len(s.Name) + len(s.StatusMsg))
	n += estimateAttrsBytes(s.Attributes)
	for i := range s.Events {
		n += int64(16+len(s.Events[i].Name)) + estimateAttrsBytes(s.Events[i].Attributes)
	}
	for i := range s.Links {
		n += int64(32+len(s.Links[i].TraceState)) + estimateAttrsBytes(s.Links[i].Attributes)
	}
	return n
}

func estimateLogBytes(l *model.LogRecord) int64 {
	n := int64(baseLogBytes + len(l.ServiceName) + len(l.SeverityText) + len(l.Body))
	return n + estimateAttrsBytes(l.Attributes)
}

func estimateMetricBytes(m *model.MetricPoint) int64 {
	n := int64(baseMetricBytes + len(m.Name) + len(m.ServiceName))
	return n + estimateAttrsBytes(m.Attributes)
}

func estimateAttrsBytes(attrs []model.Attribute) int64 {
	var n int64
	for i := range attrs {
		n += int64(baseAttrBytes + len(attrs[i].Key) + len(attrs[i].StrVal))
	}
	return n
}
