package retention

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/query"
	"github.com/pranav718/sabi/internal/storage"
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// TraceClass is the retention classification assigned to a trace.
type TraceClass string

const (
	ClassError     TraceClass = "error"
	ClassSlow      TraceClass = "slow"
	ClassRare      TraceClass = "rare"
	ClassAmbiguous TraceClass = "ambiguous"
	ClassRoutine   TraceClass = "routine"
)

// SimConfig configures a non-destructive trace retention replay simulation.
type SimConfig struct {
	SourceStore       objstore.Store
	SourceDir         string
	StoreID           string
	Now               func() time.Time
	OutputDir         string
	Reference         ReferenceProfile
	ReferenceTraces   [][]model.Span
	ReferenceConfig   ReferenceConfig
	RoutineSampleRate float64
	SampleSeed        uint64
	EvalCutoff        int64
	ExpectedProtected map[model.TraceID]int
	RareRoute         RouteKey
	ProtectedErrorID  model.TraceID
}

// ArchiveSizeStats breaks down actual on-disk/object-store bytes of an archive.
type ArchiveSizeStats struct {
	Segments       int
	TotalBytes     int64
	SegmentBytes   int64
	DataBlockBytes int64
	SpanIndexBytes int64
	LogIndexBytes  int64
	FooterBytes    int64
	IndexBytes     int64
	CatalogBytes   int64
}

// ProtectedAudit reports whether all protected traces survived into the simulated archive.
type ProtectedAudit struct {
	ExpectedCount         int
	RetainedCount         int
	LostTraceIDs          []model.TraceID
	IncompleteTraceIDs    []model.TraceID
	MissingSpans          int
	CrossFileMissingSpans int
}

// QueryImpact compares a query executed against the original and simulated archives.
type QueryImpact struct {
	Name        string
	Query       string
	OrigResult  string
	SimResult   string
	LosesDetail bool
	Detail      string
}

// Report contains all retention, size, runtime, memory, audit, and query impact metrics.
type Report struct {
	StoreID string

	TotalTraces          int
	TotalSpans           int
	KeptTraces           int
	DroppedTraces        int
	KeptSpans            int
	DroppedSpans         int
	ErrorTraces          int
	SlowTraces           int
	RareTraces           int
	AmbiguousTraces      int
	RoutineTraces        int
	RoutineSampledTraces int

	LateErrorTraces           int
	LateErrorFlipsFromRoutine int
	CrossFileTraces           int
	CrossFileProtectedTraces  int

	OrigSize   ArchiveSizeStats
	SimSize    ArchiveSizeStats
	SavedBytes int64
	SavedPct   float64

	Duration             time.Duration
	PeakHeapDeltaBytes   int64
	TotalAllocDeltaBytes int64

	Audit        ProtectedAudit
	QueryImpacts []QueryImpact
}

type readOnlyStore struct {
	inner objstore.Store
}

func (r readOnlyStore) Put(context.Context, string, io.Reader, int64) error {
	return objstore.ErrReadOnly
}

func (r readOnlyStore) Delete(context.Context, string) error {
	return objstore.ErrReadOnly
}

func (r readOnlyStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return r.inner.Get(ctx, key)
}

func (r readOnlyStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return r.inner.GetRange(ctx, key, offset, length)
}

func (r readOnlyStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	return r.inner.List(ctx, prefix)
}

func (r readOnlyStore) Stat(ctx context.Context, key string) (objstore.ObjectInfo, error) {
	return r.inner.Stat(ctx, key)
}

// Simulate replays retention decisions against a read-only source archive and writes retained
// spans into a separate output archive without modifying or deleting any source objects.
func Simulate(ctx context.Context, cfg SimConfig) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.RoutineSampleRate < 0 || cfg.RoutineSampleRate > 1 || math.IsNaN(cfg.RoutineSampleRate) {
		return Report{}, fmt.Errorf("retention: RoutineSampleRate must be in [0, 1], got %v", cfg.RoutineSampleRate)
	}
	if strings.TrimSpace(cfg.OutputDir) == "" {
		return Report{}, errors.New("retention: OutputDir is required")
	}
	if err := validateOutputDir(cfg.OutputDir, cfg.SourceDir); err != nil {
		return Report{}, err
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	ref := cfg.Reference
	if ref.TotalTraces == 0 && len(cfg.ReferenceTraces) > 0 {
		ref = BuildReferenceProfile(cfg.ReferenceTraces, cfg.ReferenceConfig)
	}

	var memStart, memCur runtime.MemStats
	runtime.ReadMemStats(&memStart)
	peakHeap := memStart.HeapAlloc
	recordHeap := func() {
		runtime.ReadMemStats(&memCur)
		if memCur.HeapAlloc > peakHeap {
			peakHeap = memCur.HeapAlloc
		}
	}
	simStart := time.Now()

	srcStore := cfg.SourceStore
	if srcStore == nil {
		if cfg.SourceDir == "" {
			return Report{}, errors.New("retention: SourceStore or SourceDir is required")
		}
		localRO, err := objstore.NewReadOnlyLocalStore(cfg.SourceDir)
		if err != nil {
			return Report{}, fmt.Errorf("open read-only source store: %w", err)
		}
		srcStore = localRO
	}
	roSrc := readOnlyStore{inner: srcStore}

	origArch, err := storage.OpenArchive(ctx, roSrc, storage.ArchiveOptions{
		StoreID: cfg.StoreID,
		Now:     nowFn,
	})
	if err != nil {
		return Report{}, fmt.Errorf("open source archive: %w", err)
	}
	origClosed := false
	defer func() {
		if !origClosed {
			_ = origArch.Close()
		}
	}()

	origCat := origArch.ArchiveCatalog()
	if origCat == nil {
		return Report{}, errors.New("retention: source archive has no catalog")
	}

	type segData struct {
		seg     storage.ArchiveSegment
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}
	type traceState struct {
		firstSeg          int
		lastSeg           int
		firstSegSpanCount int
		allSpans          []model.Span
	}

	segments := make([]segData, len(origCat.Segments))
	traces := make(map[model.TraceID]*traceState)

	for i, seg := range origCat.Segments {
		cr := storage.OpenColdSegmentReader(roSrc, origCat, seg, nowFn)
		spans, err := cr.ReadSpans(ctx)
		if err != nil {
			return Report{}, fmt.Errorf("read cold segment %d spans: %w", seg.ID, err)
		}
		var logs []model.LogRecord
		if seg.LogCount > 0 {
			logs, err = cr.ReadLogs(ctx)
			if err != nil {
				return Report{}, fmt.Errorf("read cold segment %d logs: %w", seg.ID, err)
			}
		}
		var metrics []model.MetricPoint
		if seg.MetricCount > 0 {
			metrics, err = cr.ReadMetrics(ctx)
			if err != nil {
				return Report{}, fmt.Errorf("read cold segment %d metrics: %w", seg.ID, err)
			}
		}
		segments[i] = segData{seg: seg, spans: spans, logs: logs, metrics: metrics}

		for j := range spans {
			sp := spans[j]
			st := traces[sp.TraceID]
			if st == nil {
				st = &traceState{firstSeg: i, lastSeg: i}
				traces[sp.TraceID] = st
			}
			st.allSpans = append(st.allSpans, sp)
			if i == st.firstSeg {
				st.firstSegSpanCount++
			} else if i > st.lastSeg {
				st.lastSeg = i
			}
		}
	}
	recordHeap()

	report := Report{
		StoreID:     origCat.StoreID,
		TotalTraces: len(traces),
	}

	keepTrace := make(map[model.TraceID]bool, len(traces))
	derivedProtected := make(map[model.TraceID]int)
	crossFileSet := make(map[model.TraceID]bool)

	var (
		sampleProtectedErr model.TraceID = cfg.ProtectedErrorID
		sampleRareRoute    RouteKey      = cfg.RareRoute
		droppedRoutineID   model.TraceID
		anyRoutineID       model.TraceID
	)

	// Iterate in deterministic TraceID order so sample pickers and diagnostics are reproducible.
	orderedIDs := make([]model.TraceID, 0, len(traces))
	for tid := range traces {
		orderedIDs = append(orderedIDs, tid)
	}
	sort.Slice(orderedIDs, func(i, j int) bool {
		return bytes.Compare(orderedIDs[i][:], orderedIDs[j][:]) < 0
	})

	for _, tid := range orderedIDs {
		st := traces[tid]
		report.TotalSpans += len(st.allSpans)

		settledClass, settledInfo := classifyTrace(st.allSpans, ref, cfg.EvalCutoff)
		crossFile := st.lastSeg > st.firstSeg
		if crossFile {
			crossFileSet[tid] = true
			report.CrossFileTraces++
			if settledInfo.hasError {
				initClass, initInfo := classifyTrace(st.allSpans[:st.firstSegSpanCount], ref, cfg.EvalCutoff)
				if !initInfo.hasError {
					report.LateErrorTraces++
					if initClass == ClassRoutine {
						report.LateErrorFlipsFromRoutine++
					}
					if sampleProtectedErr.IsZero() {
						sampleProtectedErr = tid
					}
				}
			}
		}

		keep := false
		switch settledClass {
		case ClassError:
			report.ErrorTraces++
			keep = true
			if sampleProtectedErr.IsZero() {
				sampleProtectedErr = tid
			}
		case ClassSlow:
			report.SlowTraces++
			keep = true
		case ClassRare:
			report.RareTraces++
			keep = true
			if sampleRareRoute.Service == "" {
				sampleRareRoute = settledInfo.route
			}
		case ClassAmbiguous:
			report.AmbiguousTraces++
			keep = true
		case ClassRoutine:
			report.RoutineTraces++
			if anyRoutineID.IsZero() {
				anyRoutineID = tid
			}
			if sampleRoutine(tid, cfg.RoutineSampleRate, cfg.SampleSeed) {
				report.RoutineSampledTraces++
				keep = true
			} else if droppedRoutineID.IsZero() {
				droppedRoutineID = tid
			}
		}

		if settledClass != ClassRoutine {
			derivedProtected[tid] = len(st.allSpans)
			if crossFile {
				report.CrossFileProtectedTraces++
			}
		}
		if keep {
			keepTrace[tid] = true
			report.KeptTraces++
			report.KeptSpans += len(st.allSpans)
		} else {
			report.DroppedTraces++
			report.DroppedSpans += len(st.allSpans)
		}
	}
	recordHeap()

	// Rewrite retained spans into a separate output local store with real segments and catalog.
	outStore, err := objstore.NewLocalStore(cfg.OutputDir)
	if err != nil {
		return Report{}, fmt.Errorf("create output store: %w", err)
	}
	stagingDir, err := os.MkdirTemp("", "sabi-retention-stage-*")
	if err != nil {
		return Report{}, fmt.Errorf("create staging dir: %w", err)
	}
	defer os.RemoveAll(stagingDir)

	simSegs := make([]storage.ArchiveSegment, 0, len(segments))
	var simMinTime, simMaxTime int64
	hasSimTime := false

	for idx := range segments {
		sd := &segments[idx]
		nSpans := 0
		for i := range sd.spans {
			if keepTrace[sd.spans[i].TraceID] {
				sd.spans[nSpans] = sd.spans[i]
				nSpans++
			}
		}
		keptSpans := sd.spans[:nSpans]

		nLogs := 0
		for i := range sd.logs {
			tid := sd.logs[i].TraceID
			if tid.IsZero() || keepTrace[tid] || traces[tid] == nil {
				sd.logs[nLogs] = sd.logs[i]
				nLogs++
			}
		}
		keptLogs := sd.logs[:nLogs]
		keptMetrics := sd.metrics
		sd.spans, sd.logs, sd.metrics = nil, nil, nil
		if len(keptSpans) == 0 && len(keptLogs) == 0 && len(keptMetrics) == 0 {
			continue
		}

		segDir, meta, err := storage.WriteSegmentData(stagingDir, sd.seg.ID, keptSpans, keptLogs, keptMetrics, sd.seg.MinLSN, sd.seg.MaxLSN)
		if err != nil {
			return Report{}, fmt.Errorf("write simulated segment %d: %w", sd.seg.ID, err)
		}
		dataPath := filepath.Join(segDir, "data.col")
		f, err := os.Open(dataPath)
		if err != nil {
			return Report{}, err
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return Report{}, err
		}
		objKey := sd.seg.ObjectKey
		if err := outStore.Put(ctx, objKey, f, st.Size()); err != nil {
			_ = f.Close()
			return Report{}, fmt.Errorf("upload simulated segment %d: %w", sd.seg.ID, err)
		}
		_ = f.Close()

		simSegs = append(simSegs, storage.ArchiveSegment{
			ID:          meta.ID,
			Level:       sd.seg.Level,
			MinLSN:      meta.MinLSN,
			MaxLSN:      meta.MaxLSN,
			MinTime:     meta.MinTime,
			MaxTime:     meta.MaxTime,
			SpanCount:   meta.SpanCount,
			LogCount:    meta.LogCount,
			MetricCount: meta.MetricCount,
			SizeBytes:   st.Size(),
			ObjectKey:   objKey,
			Format:      storage.ArchiveSegmentFormat,
		})
		if meta.MinTime != 0 || meta.MaxTime != 0 {
			if !hasSimTime || meta.MinTime < simMinTime {
				simMinTime = meta.MinTime
			}
			if !hasSimTime || meta.MaxTime > simMaxTime {
				simMaxTime = meta.MaxTime
			}
			hasSimTime = true
		}
	}

	publishedAt := nowFn().UnixNano()
	simCat := &storage.ArchiveCatalog{
		Version:       storage.ArchiveCatalogVersion,
		StoreID:       origCat.StoreID,
		Generation:    1,
		PublishedAt:   publishedAt,
		SegmentFormat: storage.ArchiveSegmentFormat,
		MinTime:       simMinTime,
		MaxTime:       simMaxTime,
		Segments:      simSegs,
	}
	catBytes, err := json.Marshal(simCat)
	if err != nil {
		return Report{}, err
	}
	catKey := storage.ArchiveCatalogVersionKey(origCat.StoreID, simCat.Generation)
	if err := outStore.Put(ctx, catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
		return Report{}, fmt.Errorf("write simulated catalog: %w", err)
	}
	ptr := storage.ArchivePointer{
		Version:     storage.ArchiveCatalogVersion,
		StoreID:     origCat.StoreID,
		Generation:  simCat.Generation,
		CatalogKey:  catKey,
		PublishedAt: publishedAt,
		CRC32:       crc32.Checksum(catBytes, castagnoliTable),
	}
	ptrBytes, err := json.Marshal(&ptr)
	if err != nil {
		return Report{}, err
	}
	curKey := storage.ArchiveCatalogCurrentKey(origCat.StoreID)
	if err := outStore.Put(ctx, curKey, bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		return Report{}, fmt.Errorf("write simulated catalog pointer: %w", err)
	}

	recordHeap()

	// Measure active archive bytes (including indexes, footers, and active catalog JSON) for both archives.
	roSim, err := objstore.NewReadOnlyLocalStore(cfg.OutputDir)
	if err != nil {
		return Report{}, fmt.Errorf("open read-only simulated store: %w", err)
	}
	simArch, err := storage.OpenArchive(ctx, roSim, storage.ArchiveOptions{
		StoreID: origCat.StoreID,
		Now:     nowFn,
	})
	if err != nil {
		return Report{}, fmt.Errorf("open simulated archive: %w", err)
	}
	simClosed := false
	defer func() {
		if !simClosed {
			_ = simArch.Close()
		}
	}()

	report.OrigSize, err = measureArchiveBytes(ctx, roSrc, origCat, nowFn)
	if err != nil {
		return Report{}, fmt.Errorf("measure original archive bytes: %w", err)
	}
	report.SimSize, err = measureArchiveBytes(ctx, roSim, simArch.ArchiveCatalog(), nowFn)
	if err != nil {
		return Report{}, fmt.Errorf("measure simulated archive bytes: %w", err)
	}
	report.SavedBytes = report.OrigSize.TotalBytes - report.SimSize.TotalBytes
	if report.OrigSize.TotalBytes > 0 {
		report.SavedPct = 100.0 * float64(report.SavedBytes) / float64(report.OrigSize.TotalBytes)
	}

	// Protected-trace ID audit against the reopened read-only simulated archive.
	expectedProtected := cfg.ExpectedProtected
	if expectedProtected == nil {
		expectedProtected = derivedProtected
	}
	expectedSpanCounts := make(map[model.TraceID]map[model.SpanID]int, len(expectedProtected))
	for tid := range expectedProtected {
		if st := traces[tid]; st != nil {
			counts := make(map[model.SpanID]int, len(st.allSpans))
			for i := range st.allSpans {
				counts[st.allSpans[i].SpanID]++
			}
			expectedSpanCounts[tid] = counts
		}
	}
	traces = nil

	audit, err := auditProtectedTraces(ctx, simArch, expectedProtected, expectedSpanCounts, crossFileSet)
	if err != nil {
		return Report{}, fmt.Errorf("audit protected traces: %w", err)
	}
	report.Audit = audit

	// Real query executor comparison between original and simulated archives.
	routineLookupID := droppedRoutineID
	if routineLookupID.IsZero() {
		routineLookupID = anyRoutineID
	}
	impacts, err := runQueryImpacts(origArch, simArch, origCat.MinTime, origCat.MaxTime, sampleRareRoute, sampleProtectedErr, routineLookupID)
	if err != nil {
		return Report{}, fmt.Errorf("query impact check: %w", err)
	}
	report.QueryImpacts = impacts

	if err := simArch.Close(); err != nil {
		return Report{}, fmt.Errorf("close simulated archive: %w", err)
	}
	simClosed = true
	if err := origArch.Close(); err != nil {
		return Report{}, fmt.Errorf("close source archive: %w", err)
	}
	origClosed = true

	recordHeap()
	report.Duration = time.Since(simStart)
	if peakHeap > memStart.HeapAlloc {
		report.PeakHeapDeltaBytes = int64(peakHeap - memStart.HeapAlloc)
	}
	report.TotalAllocDeltaBytes = int64(memCur.TotalAlloc - memStart.TotalAlloc)

	return report, nil
}

func classifyTrace(spans []model.Span, ref ReferenceProfile, evalCutoff int64) (TraceClass, traceInspection) {
	info := inspectTrace(spans, evalCutoff)
	if info.hasError {
		return ClassError, info
	}
	if info.ambiguous {
		return ClassAmbiguous, info
	}
	if ref.IsRare(info.route) {
		return ClassRare, info
	}
	if ref.IsSlow(info.route, info.rootDurNS) {
		return ClassSlow, info
	}
	return ClassRoutine, info
}

func sampleRoutine(id model.TraceID, rate float64, seed uint64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	lo := binary.LittleEndian.Uint64(id[0:8])
	hi := binary.LittleEndian.Uint64(id[8:16])
	h := splitMix64(lo ^ splitMix64(hi^seed))
	const denom = float64(uint64(1) << 53)
	return float64(h>>11)/denom < rate
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func measureArchiveBytes(ctx context.Context, store objstore.Store, cat *storage.ArchiveCatalog, nowFn func() time.Time) (ArchiveSizeStats, error) {
	stats := ArchiveSizeStats{Segments: len(cat.Segments)}
	for _, seg := range cat.Segments {
		st, err := store.Stat(ctx, seg.ObjectKey)
		if err != nil {
			return ArchiveSizeStats{}, err
		}
		cr := storage.OpenColdSegmentReader(store, cat, seg, nowFn)
		meta, err := cr.Meta(ctx)
		if err != nil {
			return ArchiveSizeStats{}, err
		}
		footerBytes, err := cr.FooterBytes(ctx)
		if err != nil {
			return ArchiveSizeStats{}, err
		}
		stats.SegmentBytes += st.Size
		stats.SpanIndexBytes += int64(meta.Blocks["span.index"].Length)
		stats.LogIndexBytes += int64(meta.Blocks["log.index"].Length)
		stats.FooterBytes += footerBytes
	}
	stats.IndexBytes = stats.SpanIndexBytes + stats.LogIndexBytes + stats.FooterBytes
	stats.DataBlockBytes = stats.SegmentBytes - stats.IndexBytes

	verStat, err := store.Stat(ctx, storage.ArchiveCatalogVersionKey(cat.StoreID, cat.Generation))
	if err != nil {
		return ArchiveSizeStats{}, err
	}
	curStat, err := store.Stat(ctx, storage.ArchiveCatalogCurrentKey(cat.StoreID))
	if err != nil {
		return ArchiveSizeStats{}, err
	}
	stats.CatalogBytes = verStat.Size + curStat.Size
	if ptrVerStat, err := store.Stat(ctx, storage.ArchiveCatalogPointerVersionKey(cat.StoreID, cat.Generation)); err == nil {
		stats.CatalogBytes += ptrVerStat.Size
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return ArchiveSizeStats{}, err
	}
	stats.TotalBytes = stats.SegmentBytes + stats.CatalogBytes
	return stats, nil
}

func auditProtectedTraces(
	ctx context.Context,
	simArch *storage.Engine,
	expected map[model.TraceID]int,
	expectedSpanCounts map[model.TraceID]map[model.SpanID]int,
	crossFile map[model.TraceID]bool,
) (ProtectedAudit, error) {
	audit := ProtectedAudit{ExpectedCount: len(expected)}
	ids := make([]model.TraceID, 0, len(expected))
	for tid := range expected {
		ids = append(ids, tid)
	}
	sort.Slice(ids, func(i, j int) bool {
		return bytes.Compare(ids[i][:], ids[j][:]) < 0
	})

	for _, tid := range ids {
		wantSpans := expected[tid]
		got, err := simArch.FindTraceContext(ctx, tid)
		if err != nil {
			return ProtectedAudit{}, err
		}
		if len(got) == 0 {
			audit.LostTraceIDs = append(audit.LostTraceIDs, tid)
			audit.MissingSpans += wantSpans
			if crossFile[tid] {
				audit.CrossFileMissingSpans += wantSpans
			}
			continue
		}

		missing := 0
		exactMatch := len(got) == wantSpans
		if wantCounts := expectedSpanCounts[tid]; len(wantCounts) > 0 {
			gotCounts := make(map[model.SpanID]int, len(got))
			for i := range got {
				gotCounts[got[i].SpanID]++
			}
			for sid, wantN := range wantCounts {
				if gotCounts[sid] < wantN {
					missing += wantN - gotCounts[sid]
				}
			}
			for sid, gotN := range gotCounts {
				if gotN != wantCounts[sid] {
					exactMatch = false
				}
			}
		} else if len(got) < wantSpans {
			missing = wantSpans - len(got)
		}

		if missing > 0 || !exactMatch {
			audit.IncompleteTraceIDs = append(audit.IncompleteTraceIDs, tid)
			audit.MissingSpans += missing
			if crossFile[tid] {
				audit.CrossFileMissingSpans += missing
			}
			continue
		}
		audit.RetainedCount++
	}
	return audit, nil
}

func runQueryImpacts(
	origArch, simArch *storage.Engine,
	minTime, maxTime int64,
	rareRoute RouteKey,
	protectedErrID, routineID model.TraceID,
) ([]QueryImpact, error) {
	origExec := query.NewExecutor(origArch)
	simExec := query.NewExecutor(simArch)

	var impacts []QueryImpact

	runCount := func(name, q string) error {
		o, err := origExec.Execute(q, query.ExecOptions{})
		if err != nil {
			return fmt.Errorf("orig %s (%s): %w", name, q, err)
		}
		s, err := simExec.Execute(q, query.ExecOptions{})
		if err != nil {
			return fmt.Errorf("sim %s (%s): %w", name, q, err)
		}
		lost := o.Matched != s.Matched
		detail := "exact"
		if lost {
			detail = fmt.Sprintf("delta=%d (%.1f%% retained)", s.Matched-o.Matched, pct(s.Matched, o.Matched))
		}
		impacts = append(impacts, QueryImpact{
			Name:        name,
			Query:       q,
			OrigResult:  fmt.Sprintf("%d", o.Matched),
			SimResult:   fmt.Sprintf("%d", s.Matched),
			LosesDetail: lost,
			Detail:      detail,
		})
		return nil
	}

	if err := runCount("total_count", "| count()"); err != nil {
		return nil, err
	}
	if err := runCount("error_count", "status=error | count()"); err != nil {
		return nil, err
	}
	if err := runCount("gateway_count", "service=gateway | count()"); err != nil {
		return nil, err
	}

	// Gateway p95(duration)
	{
		const q = "service=gateway | p95(duration)"
		o, err := origExec.Execute(q, query.ExecOptions{})
		if err != nil {
			return nil, fmt.Errorf("orig gateway_p95: %w", err)
		}
		s, err := simExec.Execute(q, query.ExecOptions{})
		if err != nil {
			return nil, fmt.Errorf("sim gateway_p95: %w", err)
		}
		var oVal, sVal float64
		if len(o.Groups) > 0 {
			oVal = o.Groups[0].Value
		}
		if len(s.Groups) > 0 {
			sVal = s.Groups[0].Value
		}
		lost := math.Abs(oVal-sVal) > 1e-6 || o.Matched != s.Matched
		detail := "exact"
		if lost {
			ratio := 0.0
			if oVal > 0 {
				ratio = sVal / oVal
			}
			detail = fmt.Sprintf("p95 shifted %.2fx (n=%d->%d)", ratio, o.Matched, s.Matched)
		}
		impacts = append(impacts, QueryImpact{
			Name:        "gateway_p95_duration",
			Query:       q,
			OrigResult:  fmt.Sprintf("%.2fms", oVal/1e6),
			SimResult:   fmt.Sprintf("%.2fms", sVal/1e6),
			LosesDetail: lost,
			Detail:      detail,
		})
	}

	// Bucketed count (pick smallest supported bucket width within query maxBuckets).
	if stepLabel, ok := selectBucketStep(minTime, maxTime); ok {
		q := fmt.Sprintf("| bucket(%s) count()", stepLabel)
		opts := query.ExecOptions{MinTime: minTime, MaxTime: maxTime + 1}
		o, err := origExec.Execute(q, opts)
		if err != nil {
			return nil, fmt.Errorf("orig bucket_count: %w", err)
		}
		s, err := simExec.Execute(q, opts)
		if err != nil {
			return nil, fmt.Errorf("sim bucket_count: %w", err)
		}
		lost := o.Matched != s.Matched || !bucketSeriesEqual(o.Series, s.Series)
		detail := "exact"
		if lost {
			detail = fmt.Sprintf("total=%d->%d across %d buckets (%s)", o.Matched, s.Matched, o.BucketCount, stepLabel)
		}
		impacts = append(impacts, QueryImpact{
			Name:        "bucket_count",
			Query:       q,
			OrigResult:  fmt.Sprintf("%d spans/%d buckets", o.Matched, o.BucketCount),
			SimResult:   fmt.Sprintf("%d spans/%d buckets", s.Matched, s.BucketCount),
			LosesDetail: lost,
			Detail:      detail,
		})
	}

	// Rare-route lookup
	if rareRoute.Service != "" {
		q := fmt.Sprintf("service=%q name=%q", rareRoute.Service, rareRoute.Name)
		if err := runSpanSetCheck(&impacts, origExec, simExec, "rare_route_lookup", q); err != nil {
			return nil, err
		}
	}

	// Protected-error trace lookup
	if !protectedErrID.IsZero() {
		q := "trace_id=" + protectedErrID.String()
		if err := runSpanSetCheck(&impacts, origExec, simExec, "protected_error_trace", q); err != nil {
			return nil, err
		}
	}

	// Dropped-routine trace lookup
	if !routineID.IsZero() {
		q := "trace_id=" + routineID.String()
		if err := runSpanSetCheck(&impacts, origExec, simExec, "dropped_routine_trace", q); err != nil {
			return nil, err
		}
	}

	return impacts, nil
}

func runSpanSetCheck(impacts *[]QueryImpact, origExec, simExec *query.Executor, name, q string) error {
	o, err := origExec.Execute(q, query.ExecOptions{})
	if err != nil {
		return fmt.Errorf("orig %s (%s): %w", name, q, err)
	}
	s, err := simExec.Execute(q, query.ExecOptions{})
	if err != nil {
		return fmt.Errorf("sim %s (%s): %w", name, q, err)
	}
	lost := !sameSpanSet(o.Spans, s.Spans)
	detail := "exact"
	if lost {
		detail = fmt.Sprintf("spans %d->%d", len(o.Spans), len(s.Spans))
	}
	*impacts = append(*impacts, QueryImpact{
		Name:        name,
		Query:       q,
		OrigResult:  fmt.Sprintf("%d spans", len(o.Spans)),
		SimResult:   fmt.Sprintf("%d spans", len(s.Spans)),
		LosesDetail: lost,
		Detail:      detail,
	})
	return nil
}

func sameSpanSet(a, b []model.Span) bool {
	if len(a) != len(b) {
		return false
	}
	type key struct {
		tid model.TraceID
		sid model.SpanID
	}
	counts := make(map[key]int, len(a))
	for i := range a {
		counts[key{a[i].TraceID, a[i].SpanID}]++
	}
	for i := range b {
		k := key{b[i].TraceID, b[i].SpanID}
		if counts[k] == 0 {
			return false
		}
		counts[k]--
	}
	return true
}

func bucketSeriesEqual(a, b []query.Series) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Group != b[i].Group || len(a[i].Points) != len(b[i].Points) {
			return false
		}
		for j := range a[i].Points {
			if a[i].Points[j] != b[i].Points[j] {
				return false
			}
		}
	}
	return true
}

func pct(part, total int) float64 {
	if total == 0 {
		return 100
	}
	return 100.0 * float64(part) / float64(total)
}

func selectBucketStep(minTime, maxTime int64) (string, bool) {
	if maxTime <= minTime {
		return "", false
	}
	const maxBuckets = 2048
	widths := [...]struct {
		label string
		step  int64
	}{
		{"1m", int64(time.Minute)},
		{"5m", int64(5 * time.Minute)},
		{"15m", int64(15 * time.Minute)},
		{"1h", int64(time.Hour)},
		{"6h", int64(6 * time.Hour)},
		{"24h", int64(24 * time.Hour)},
	}
	for _, w := range widths {
		if maxTime/w.step-minTime/w.step < maxBuckets {
			return w.label, true
		}
	}
	return "", false
}

func validateOutputDir(outDir, srcDir string) error {
	resolvedOut, err := evalSymlinksExisting(outDir)
	if err != nil {
		return fmt.Errorf("resolve OutputDir: %w", err)
	}
	if srcDir != "" {
		resolvedSrc, err := evalSymlinksExisting(srcDir)
		if err != nil {
			return fmt.Errorf("resolve SourceDir: %w", err)
		}
		if resolvedOut == resolvedSrc {
			return errors.New("retention: OutputDir must be distinct from SourceDir")
		}
	}
	entries, err := os.ReadDir(outDir)
	if err == nil {
		if len(entries) > 0 {
			return errors.New("retention: OutputDir must be empty")
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return fmt.Errorf("inspect OutputDir: %w", err)
	}
	return nil
}

func evalSymlinksExisting(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var tail []string
	cur := abs
	for {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}
