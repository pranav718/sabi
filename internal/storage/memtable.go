package storage

import (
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
	minTime     int64
	maxTime     int64
	hasTime     bool
	approxBytes int64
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
	for i := range spans {
		m.recordTimeLocked(spans[i].StartTime)
		if spans[i].EndTime > spans[i].StartTime {
			m.recordTimeLocked(spans[i].EndTime)
		}
	}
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
	for i := range logs {
		ts := logs[i].Timestamp
		if ts == 0 {
			ts = logs[i].ObservedTime
		}
		m.recordTimeLocked(ts)
	}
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
	for i := range metrics {
		m.recordTimeLocked(metrics[i].Timestamp)
	}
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

func (m *Memtable) TimeRange() (int64, int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.minTime, m.maxTime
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

func (m *Memtable) recordTimeLocked(ts int64) {
	if !m.hasTime {
		m.minTime = ts
		m.maxTime = ts
		m.hasTime = true
		return
	}
	if ts < m.minTime {
		m.minTime = ts
	}
	if ts > m.maxTime {
		m.maxTime = ts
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
