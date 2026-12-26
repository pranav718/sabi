package storage

import (
	"context"
	"fmt"
	"slices"

	"github.com/pranav718/sabi/internal/encoding"
	"github.com/pranav718/sabi/internal/model"
)

// Legacy columns form a single granule without a block name suffix.
type granuleLayout struct {
	total, count, rows int
	legacy             bool
}

func newGranuleLayout(total, count, rows uint32) granuleLayout {
	if total > 0 && count == 0 {
		return granuleLayout{total: int(total), count: 1, rows: int(total), legacy: true}
	}
	return granuleLayout{total: int(total), count: int(count), rows: int(rows)}
}

func (l granuleLayout) size(g int) int {
	if g < 0 || g >= l.count {
		return 0
	}
	return min(l.rows, l.total-g*l.rows)
}

func (l granuleLayout) suffix(g int) string {
	if l.legacy {
		return ""
	}
	return granuleBlockName("", g)
}

type granuleDecoder[T any] func(func(string) ([]byte, error), []T, int) ([]T, error)

type granuleReader[T any] struct {
	granuleLayout
	meta    *SegmentMeta
	open    columnReader
	workers int
	cols    []string
	decode  granuleDecoder[T]
}

func logReader(m *SegmentMeta, open columnReader, workers int) granuleReader[model.LogRecord] {
	return granuleReader[model.LogRecord]{
		newGranuleLayout(m.LogCount, m.LogGranules, m.LogGranuleRows), m, open, workers, logAllCols,
		func(read func(string) ([]byte, error), dst []model.LogRecord, n int) ([]model.LogRecord, error) {
			dst = granuleBuffer(dst, n)
			return dst, decodeLogRecords(read, dst)
		},
	}
}

var allMetrics = metricDecoder("")

var metricAllCols = []string{colMetricTS, colMetricVal, colMetricName, colMetricService, colMetricType, colMetricAttrs}

func metricReader(m *SegmentMeta, open columnReader, workers int) granuleReader[model.MetricPoint] {
	return granuleReader[model.MetricPoint]{
		newGranuleLayout(m.MetricCount, m.MetricGranules, m.MetricGranuleRows), m, open, workers, metricAllCols, allMetrics,
	}
}

func granuleBuffer[T any](dst []T, n int) []T {
	if cap(dst) < n {
		return make([]T, n)
	}
	return dst[:n]
}

// Check names before allocating points or decoding values and attributes.
// Cold readers still fetch contiguous columns in one range on both hits and misses.
func metricDecoder(name string) granuleDecoder[model.MetricPoint] {
	return func(read func(string) ([]byte, error), dst []model.MetricPoint, n int) ([]model.MetricPoint, error) {
		raw, err := read(colMetricName)
		if err != nil {
			return nil, err
		}
		names, err := encoding.DecodeDict(raw)
		if err != nil || len(names) != n {
			return nil, fmt.Errorf("%w: bad metric names", ErrCorruptSegment)
		}
		if name != "" && !slices.Contains(names, name) {
			return nil, nil
		}
		dst = granuleBuffer(dst, n)
		return dst, decodeMetricPoints(read, dst, names)
	}
}

func (r granuleReader[T]) read(ctx context.Context, g int, dst []T) ([]T, error) {
	n := r.size(g)
	if n == 0 {
		return dst[:0], nil
	}
	scratch := encoding.GetScratchBuf(4096)
	defer encoding.PutScratchBuf(scratch)
	read, err := r.open(ctx, r.meta, scratch, r.suffix(g), r.cols...)
	if err != nil {
		return nil, err
	}
	out, err := r.decode(read, dst, n)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Decode directly into disjoint output slices, stopping at the last
// requested granule. Only the final granule can extend past the limit.
func (r granuleReader[T]) prefix(ctx context.Context, limit int) ([]T, error) {
	if r.total == 0 || limit == 0 {
		return nil, nil
	}
	if limit < 0 || limit > r.total {
		limit = r.total
	}
	last := (limit - 1) / r.rows
	out := make([]T, last*r.rows+r.size(last))
	err := parallelDo(ctx, r.workers, last+1, func(ctx context.Context, g int) error {
		base := g * r.rows
		_, err := r.read(ctx, g, out[base:base:base+r.size(g)])
		return err
	})
	if err != nil {
		return nil, err
	}
	clear(out[limit:])
	return out[:limit], nil
}

func (sr *SegmentReader) ReadLogs() ([]model.LogRecord, error) {
	r := logReader(&sr.meta, sr.columnReader, 1)
	return r.prefix(context.Background(), -1)
}

func (sr *SegmentReader) ReadLogGranule(g int, dst []model.LogRecord) ([]model.LogRecord, error) {
	r := logReader(&sr.meta, sr.columnReader, 1)
	return r.read(context.Background(), g, dst)
}

func (cr *ColdSegmentReader) ReadLogs(ctx context.Context) ([]model.LogRecord, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.LogCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	r := logReader(meta, cr.columnReader, maxColdReadWorkers)
	return r.prefix(ctx, -1)
}

func (cr *ColdSegmentReader) ReadLogGranule(ctx context.Context, g int, dst []model.LogRecord) ([]model.LogRecord, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.LogCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	r := logReader(meta, cr.columnReader, maxColdReadWorkers)
	return r.read(ctx, g, dst)
}

func (sr *SegmentReader) ReadMetrics() ([]model.MetricPoint, error) {
	r := metricReader(&sr.meta, sr.columnReader, 1)
	return r.prefix(context.Background(), -1)
}

func (sr *SegmentReader) ReadMetricGranule(g int, dst []model.MetricPoint) ([]model.MetricPoint, error) {
	r := metricReader(&sr.meta, sr.columnReader, 1)
	return r.read(context.Background(), g, dst)
}

func (cr *ColdSegmentReader) ReadMetrics(ctx context.Context) ([]model.MetricPoint, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.MetricCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	r := metricReader(meta, cr.columnReader, maxColdReadWorkers)
	return r.prefix(ctx, -1)
}

func (cr *ColdSegmentReader) ReadMetricGranule(ctx context.Context, g int, dst []model.MetricPoint) ([]model.MetricPoint, error) {
	if err := cr.checkAccess(); err != nil {
		return nil, err
	}
	if cr.manifestSeg.MetricCount == 0 {
		return nil, cr.verifyArchiveMeta(ctx)
	}
	meta, err := cr.loadMeta(ctx)
	if err != nil {
		return nil, err
	}
	r := metricReader(meta, cr.columnReader, maxColdReadWorkers)
	return r.read(ctx, g, dst)
}

// Residual predicates require an exact count even after reaching the limit.
// Process one worker batch at a time so a small limit never pins all granules.
func filterGranules[T any](ctx context.Context, r granuleReader[T], limit int, match func(*T) bool, candidates []uint32) ([]T, int, error) {
	var out []T
	matched := 0
	for start := 0; start < r.count; start += r.workers {
		n := min(r.workers, r.count-start)
		results := make([][]T, n)
		counts := make([]int, n)
		err := parallelDo(ctx, r.workers, n, func(ctx context.Context, i int) error {
			g := start + i
			if candidates != nil {
				pos, _ := slices.BinarySearch(candidates, uint32(g*r.rows))
				if pos == len(candidates) || int(candidates[pos])/r.rows != g {
					return nil
				}
			}
			batch, err := r.read(ctx, g, nil)
			if err != nil {
				return err
			}
			for j := range batch {
				if match(&batch[j]) {
					counts[i]++
					if limit < 0 || len(out)+len(results[i]) < limit {
						results[i] = append(results[i], batch[j])
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
		for i, batch := range results {
			matched += counts[i]
			if limit >= 0 {
				batch = batch[:min(len(batch), limit-len(out))]
			}
			out = append(out, batch...)
		}
	}
	return out, matched, nil
}
