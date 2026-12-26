package storage

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"slices"
	"sync"
	"unsafe"

	"github.com/pranav718/sabi/internal/model"
)

const (
	traceCacheBytes      = 32 << 20
	tracePageBytes       = traceCacheBytes / 4
	tracePageHits        = 4
	traceReplacementHits = 64
)

// Trace lookups for different IDs often decode the same time-sorted granule.
// Keep only repeatedly accessed base columns. Events and links are still read
// for the selected rows, so callers never share mutable nested slices.
type traceGranuleCache struct {
	mu         sync.Mutex
	pages      []tracePage // most recently used last
	candidates [16]traceCandidate
	next       int
	bytes      int
	filling    bool
}

type tracePageKey struct {
	reader *SegmentReader
	g      int
}

type traceCandidate struct {
	tracePageKey
	hits int
}

type tracePage struct {
	tracePageKey
	bytes int
	data  *tracePageData
}

type tracePageData struct {
	spans []model.Span
	index traceRowIndex
}

func (c *traceGranuleCache) remove(sr *SegmentReader) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.candidates {
		if c.candidates[i].reader == sr {
			c.candidates[i] = traceCandidate{}
		}
	}
	c.pages = slices.DeleteFunc(c.pages, func(p tracePage) bool {
		if p.reader != sr {
			return false
		}
		c.bytes -= p.bytes
		return true
	})
}

func (c *traceGranuleCache) findLocked(key tracePageKey) *tracePageData {
	for i := len(c.pages) - 1; i >= 0; i-- {
		if p := c.pages[i]; p.tracePageKey == key {
			copy(c.pages[i:], c.pages[i+1:])
			c.pages[len(c.pages)-1] = p
			return p.data
		}
	}
	return nil
}

func (c *traceGranuleCache) lookup(sr *SegmentReader, g int) *tracePageData {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.findLocked(tracePageKey{sr, g})
}

// A scan of unrelated data can replace candidates, never resident pages.
// Only a completed fill can evict a page.
func (c *traceGranuleCache) candidateLocked(key tracePageKey) *traceCandidate {
	for i := range c.candidates {
		if c.candidates[i].tracePageKey == key {
			return &c.candidates[i]
		}
	}
	p := &c.candidates[c.next]
	c.next = (c.next + 1) % len(c.candidates)
	*p = traceCandidate{tracePageKey: key}
	return p
}

// Count only confirmed matches, after enforcing the caller's span budget.
func (c *traceGranuleCache) promote(sr *SegmentReader, g, n int, read func(string) ([]byte, error)) *tracePageData {
	if n > SpanGranuleRows {
		return nil
	}
	key := tracePageKey{sr, g}
	c.mu.Lock()
	if data := c.findLocked(key); data != nil || c.filling {
		c.mu.Unlock()
		return data
	}
	candidate := c.candidateLocked(key)
	if candidate.hits < 0 {
		// A previous attempt exceeded the size bound or failed to decode.
		c.mu.Unlock()
		return nil
	}
	// A full decode can allocate megabytes. When the largest allowed page
	// could displace a resident, require sustained reuse before doing it.
	need := tracePageHits
	if len(c.pages) == len(c.candidates) || c.bytes+tracePageBytes > traceCacheBytes {
		need = traceReplacementHits
	}
	candidate.hits++
	if candidate.hits < need {
		c.mu.Unlock()
		return nil
	}
	// One speculative decode per engine. Other readers keep using the
	// selective decoder rather than blocking behind a large granule.
	c.filling = true
	c.mu.Unlock()
	data, size := sr.decodeTracePage(g, n, read)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.filling = false
	if data == nil {
		candidate.hits = -1
		return nil
	}
	*candidate = traceCandidate{}
	for c.bytes+size > traceCacheBytes || len(c.pages) >= len(c.candidates) {
		c.bytes -= c.pages[0].bytes
		c.pages = slices.Delete(c.pages, 0, 1)
	}
	c.pages = append(c.pages, tracePage{tracePageKey: key, bytes: size, data: data})
	c.bytes += size
	return data
}

var errLargeTracePage = errors.New("trace granule exceeds cache budget")

// Dictionary strings are copied once per dictionary entry. Charging the
// uncompressed columns bounds their payload in addition to the two arrays.
// Check the flattened attribute count before the full decoder allocates it.
func (sr *SegmentReader) decodeTracePage(g, n int, read func(string) ([]byte, error)) (*tracePageData, int) {
	size := int(unsafe.Sizeof(tracePageData{})) + n*int(unsafe.Sizeof(model.Span{})+unsafe.Sizeof(int(0)))
	boundedRead := func(col string) ([]byte, error) {
		if sr.meta.Blocks[sr.spanColBlockName(col, g)].UncompressedLen > uint64(tracePageBytes-size) {
			return nil, errLargeTracePage
		}
		raw, err := read(col)
		if err != nil {
			return nil, err
		}
		switch col {
		case colSpanService, colSpanName, colSpanStatusMsg:
			if !dictFits(raw, n) {
				return nil, ErrCorruptSegment
			}
		case colSpanStartTS, colSpanDuration:
			if !columnFits(raw, n) {
				return nil, ErrCorruptSegment
			}
		}
		size += len(raw)
		if col == colSpanAttrs && len(raw) >= 4*(n+2) {
			count := binary.LittleEndian.Uint32(raw[4*(n+1):])
			const attrSize = int(unsafe.Sizeof(model.Attribute{}))
			if count > uint32(tracePageBytes/attrSize) {
				return nil, errLargeTracePage
			}
			size += int(count) * attrSize
		}
		if size > tracePageBytes {
			return nil, errLargeTracePage
		}
		return raw, nil
	}
	spans := make([]model.Span, n)
	if err := decodeSpanColumns(boundedRead, spans); err != nil {
		// A full decode may touch data outside the requested rows. Leave
		// error reporting to the original selective read in that case.
		return nil, 0
	}
	data := &tracePageData{spans: spans, index: traceRowIndex{seed: maphash.MakeSeed(), prev: make([]int, 0, n)}}
	data.index.extend(spans)
	return data, size
}

func (sr *SegmentReader) selectCachedTraceRows(cached []model.Span, rows []uint32, suffix string, read func(string) ([]byte, error)) ([]model.Span, error) {
	// The trace ID block was checked when selecting rows. Recheck all the
	// other mapped blocks used by this lookup, even after a cache hit.
	for _, col := range [...]string{colSpanStartTS, colSpanDuration, colSpanService, colSpanName, colSpanStatusMsg, colSpanAttrs, colSpanSpanID, colSpanParentID, colSpanKindStatus} {
		if _, _, err := sr.checkedBlock(col + suffix); err != nil {
			return nil, err
		}
	}
	out := make([]model.Span, len(rows))
	for i, r := range rows {
		out[i] = cached[r]
		out[i].Attributes = slices.Clone(out[i].Attributes)
	}
	if err := readSpanExtras(&sr.meta, suffix, read, out, len(cached), rows); err != nil {
		return nil, err
	}
	return out, nil
}
