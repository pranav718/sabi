package storage

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
)

const (
	manifestFileName   = "MANIFEST"
	manifestTmpName    = "MANIFEST.tmp"
	manifestMagic      = "SABIMNF\x01"
	manifestHeaderSize = 16
	manifestVersion    = 1
)

var ErrCorruptManifest = errors.New("storage: corrupt manifest")

var syncManifestDir = syncDir

type manifestSyncError struct {
	err error
}

func (e *manifestSyncError) Error() string {
	return e.err.Error()
}

func (e *manifestSyncError) Unwrap() error {
	return e.err
}

func isManifestSyncError(err error) bool {
	var syncErr *manifestSyncError
	return errors.As(err, &syncErr)
}

type SegmentTier string

const (
	TierLocal SegmentTier = "local"
	TierCold  SegmentTier = "cold"
)

type ManifestSegment struct {
	ID          uint64      `json:"id"`
	Level       int         `json:"level"`
	MinLSN      uint64      `json:"min_lsn"`
	MaxLSN      uint64      `json:"max_lsn"`
	MinTime     int64       `json:"min_time"`
	MaxTime     int64       `json:"max_time"`
	SpanCount   uint32      `json:"span_count"`
	LogCount    uint32      `json:"log_count"`
	MetricCount uint32      `json:"metric_count"`
	SizeBytes   int64       `json:"size_bytes"`
	FooterLen   uint32      `json:"footer_len,omitempty"`
	Tier        SegmentTier `json:"tier"`
	ObjectKey   string      `json:"object_key,omitempty"`
}

type Manifest struct {
	Version            uint32            `json:"version"`
	StoreID            string            `json:"store_id,omitempty"`
	NextSegID          uint64            `json:"next_seg_id"`
	MaxLSN             uint64            `json:"max_lsn"`
	Segments           []ManifestSegment `json:"segments"`
	PendingColdDeletes []string          `json:"pending_cold_deletes,omitempty"`
	NextCatalogGen     uint64            `json:"next_catalog_gen,omitempty"`
	CatalogGeneration  uint64            `json:"catalog_generation,omitempty"`
	CatalogDirty       bool              `json:"catalog_dirty,omitempty"`
}

func newStoreID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func newManifest() (*Manifest, error) {
	id, err := newStoreID()
	if err != nil {
		return nil, err
	}
	return &Manifest{
		Version:   manifestVersion,
		StoreID:   id,
		NextSegID: 1,
	}, nil
}

func (m *Manifest) clone() *Manifest {
	out := &Manifest{
		Version:           m.Version,
		StoreID:           m.StoreID,
		NextSegID:         m.NextSegID,
		MaxLSN:            m.MaxLSN,
		Segments:          make([]ManifestSegment, len(m.Segments)),
		NextCatalogGen:    m.NextCatalogGen,
		CatalogGeneration: m.CatalogGeneration,
		CatalogDirty:      m.CatalogDirty,
	}
	copy(out.Segments, m.Segments)
	if len(m.PendingColdDeletes) > 0 {
		out.PendingColdDeletes = append([]string(nil), m.PendingColdDeletes...)
	}
	return out
}

func normalizePendingColdDeletes(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	out := keys[:0]
	for _, k := range keys {
		if k == "" {
			continue
		}
		if len(out) == 0 || out[len(out)-1] != k {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func manifestSegmentFromReader(sr *SegmentReader, level int) ManifestSegment {
	meta := sr.Meta()
	return ManifestSegment{
		ID:          meta.ID,
		Level:       level,
		MinLSN:      meta.MinLSN,
		MaxLSN:      meta.MaxLSN,
		MinTime:     meta.MinTime,
		MaxTime:     meta.MaxTime,
		SpanCount:   meta.SpanCount,
		LogCount:    meta.LogCount,
		MetricCount: meta.MetricCount,
		SizeBytes:   sr.SizeBytes(),
		FooterLen:   sr.footerLen,
		Tier:        TierLocal,
	}
}

func loadManifest(dir string) (*Manifest, bool, error) {
	tmpPath := filepath.Join(dir, manifestTmpName)
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, false, err
	}

	path := filepath.Join(dir, manifestFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(raw) < manifestHeaderSize {
		return nil, false, fmt.Errorf("%w: file too small (%d bytes)", ErrCorruptManifest, len(raw))
	}
	if string(raw[:8]) != manifestMagic {
		return nil, false, fmt.Errorf("%w: bad magic", ErrCorruptManifest)
	}
	wantCRC := binary.LittleEndian.Uint32(raw[8:12])
	payloadLen := binary.LittleEndian.Uint32(raw[12:16])
	if int(payloadLen) != len(raw)-manifestHeaderSize {
		return nil, false, fmt.Errorf("%w: length mismatch", ErrCorruptManifest)
	}
	payload := raw[manifestHeaderSize:]
	if crc32.Checksum(payload, segCastagnoli) != wantCRC {
		return nil, false, fmt.Errorf("%w: checksum mismatch", ErrCorruptManifest)
	}

	var m Manifest
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, false, fmt.Errorf("%w: invalid json: %v", ErrCorruptManifest, err)
	}
	if m.Version != manifestVersion {
		return nil, false, fmt.Errorf("%w: unsupported version %d", ErrCorruptManifest, m.Version)
	}
	for i := range m.Segments {
		if m.Segments[i].Tier == "" {
			m.Segments[i].Tier = TierLocal
		}
	}
	sort.Slice(m.Segments, func(i, j int) bool {
		return m.Segments[i].ID < m.Segments[j].ID
	})
	m.PendingColdDeletes = normalizePendingColdDeletes(m.PendingColdDeletes)
	return &m, true, nil
}

func saveManifest(dir string, m *Manifest) error {
	sort.Slice(m.Segments, func(i, j int) bool {
		return m.Segments[i].ID < m.Segments[j].ID
	})
	m.PendingColdDeletes = normalizePendingColdDeletes(m.PendingColdDeletes)
	payload, err := json.Marshal(m)
	if err != nil {
		return err
	}

	buf := make([]byte, manifestHeaderSize+len(payload))
	copy(buf[0:8], manifestMagic)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.Checksum(payload, segCastagnoli))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(payload)))
	copy(buf[manifestHeaderSize:], payload)

	tmpPath := filepath.Join(dir, manifestTmpName)
	finalPath := filepath.Join(dir, manifestFileName)

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	cleanup = false
	if err := syncManifestDir(dir); err != nil {
		return &manifestSyncError{err: err}
	}
	return nil
}
