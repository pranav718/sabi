package storage

import (
	"bytes"
	"cmp"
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
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pranav718/sabi/internal/index"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
)

const (
	ArchiveSummaryVersion      uint32 = 1
	DefaultSummaryRelError            = model.DefaultSummaryRelError
	MinSummaryRelError                = model.MinSummaryRelError
	DefaultSlowPercentile             = 95.0
	DefaultSlowMultiplier             = 2.0
	DefaultMinRefCount                = 5
	DefaultRareShare                  = 0.01
	DefaultMinSlowThresholdNS         = int64(50 * time.Millisecond)
	DefaultMaxExamplesPerClass        = 5

	maxExactOmittedTraceIDs = 65536
	maxSummaryBytes         = 64 << 20
)

var (
	ErrSummaryTargetOverlap    = errors.New("storage: summary target store must be distinct from source store")
	ErrAlreadySummarized       = errors.New("storage: source archive is already summarized")
	ErrTraceUncertainInSummary = errors.New("storage: trace absent from retained archive; omitted trace set capped")
	ErrSummaryQueryUnsupported = errors.New("storage: exact query unsupported over summarized archive window")
)

type StoreUnwrapper interface {
	Unwrap() objstore.Store
}

type (
	SummaryData   = model.SummaryData
	SummaryBucket = model.SummaryBucket
	HistBin       = model.HistBin
)

type SummaryExample struct {
	Class     string        `json:"class"`
	Service   string        `json:"service"`
	Name      string        `json:"name"`
	TraceID   model.TraceID `json:"trace_id"`
	SpanCount int           `json:"span_count"`
}

type ArchiveSummary struct {
	Version           uint32           `json:"version"`
	StoreID           string           `json:"store_id,omitempty"`
	Generation        uint64           `json:"generation"`
	SourceGeneration  uint64           `json:"source_generation,omitempty"`
	SourceCatalogKey  string           `json:"source_catalog_key,omitempty"`
	WindowStart       int64            `json:"window_start"`
	WindowEnd         int64            `json:"window_end"`
	RelError          float64          `json:"rel_error"`
	TotalTraces       int              `json:"total_traces"`
	ProtectedTraces   int              `json:"protected_traces"`
	DroppedTraces     int              `json:"dropped_traces"`
	TotalSpans        int              `json:"total_spans"`
	RetainedSpans     int              `json:"retained_spans"`
	ProtectedTraceIDs []model.TraceID  `json:"protected_trace_ids,omitempty"`
	Examples          []SummaryExample `json:"examples,omitempty"`
	OmittedTraceIDs   []model.TraceID  `json:"omitted_trace_ids,omitempty"`
	OmittedCapped     bool             `json:"omitted_capped,omitempty"`
	HasDroppedLogs    bool             `json:"has_dropped_logs,omitempty"`
	Buckets           []SummaryBucket  `json:"buckets"`
}

func (s *ArchiveSummary) TraceStatus(id model.TraceID) (omitted bool, uncertain bool) {
	if s == nil || id.IsZero() {
		return false, false
	}
	if len(s.OmittedTraceIDs) > 0 {
		_, found := slices.BinarySearchFunc(s.OmittedTraceIDs, id, func(a, b model.TraceID) int {
			return bytes.Compare(a[:], b[:])
		})
		if found {
			return true, false
		}
	}
	if s.OmittedCapped {
		return false, true
	}
	return false, false
}

func (s *ArchiveSummary) ContainsDroppedTrace(id model.TraceID) bool {
	omitted, _ := s.TraceStatus(id)
	return omitted
}

var (
	targetBuildLocksMu sync.Mutex
	targetBuildLocks   = make(map[string]chan struct{})
)

func acquireTargetBuildLock(ctx context.Context, store objstore.Store, storeID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, isRO := store.(readOnlyStore); isRO {
		return nil, objstore.ErrReadOnly
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	kind, id, ok := canonicalStoreIdentity(store)
	key := fmt.Sprintf("%s|%s|%s", kind, id, storeID)
	if !ok {
		key = fmt.Sprintf("ptr:%p|%s", store, storeID)
	}
	targetBuildLocksMu.Lock()
	sem := targetBuildLocks[key]
	if sem == nil {
		sem = make(chan struct{}, 1)
		targetBuildLocks[key] = sem
	}
	targetBuildLocksMu.Unlock()

	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	var unlockFile func()
	if ls, okLocal := unwrapStore(store).(*objstore.LocalStore); okLocal {
		relLockKey := pathLockKeyForCatalog(storeID)
		u, err := ls.LockFileContext(ctx, relLockKey)
		if err != nil {
			<-sem
			return nil, err
		}
		unlockFile = u
	}

	return func() {
		if unlockFile != nil {
			unlockFile()
		}
		<-sem
	}, nil
}

func pathLockKeyForCatalog(storeID string) string {
	if storeID == "" {
		return "catalog/.archive.lock"
	}
	return fmt.Sprintf("stores/%s/catalog/.archive.lock", storeID)
}

func summarySplitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func sampleRoutineTrace(id model.TraceID, rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	h1 := summarySplitMix64(binary.LittleEndian.Uint64(id[0:8]) ^ binary.LittleEndian.Uint64(id[8:16]))
	const denom = float64(uint64(1) << 53)
	return float64(h1>>11)/denom < rate
}

type ReferenceConfig struct {
	Start            int64
	End              int64
	MinRefCount      int
	RareShare        float64
	RareMaxCount     int
	SlowPercentile   float64
	SlowMultiplier   float64
	MinSlowThreshold int64
}

type ReferenceProfile struct {
	Start           int64
	End             int64
	TotalTraces     int
	SlowThresholdNS map[string]int64
	RouteCounts     map[string]int
	RouteRare       map[string]bool
	ShapeCounts     map[string]int
	RareMaxCount    int
	MinRefCount     int
	RareShare       float64
}

type SummaryArchiveConfig struct {
	SourceStore       objstore.Store
	SourceStoreID     string
	TargetStore       objstore.Store
	TargetStoreID     string
	WindowStart       int64
	WindowEnd         int64
	Reference         *ReferenceProfile
	ReferenceConfig   ReferenceConfig
	RelError          float64
	RoutineSampleRate float64
	MaxExamplesPerKey int
	CatalogTTL        time.Duration
	Now               func() time.Time
}

type ArchiveSummaryResult struct {
	Catalog *ArchiveCatalog
	Summary *ArchiveSummary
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

func (r readOnlyStore) Unwrap() objstore.Store {
	return r.inner
}

func unwrapStore(s objstore.Store) objstore.Store {
	for range 8 {
		u, ok := s.(StoreUnwrapper)
		if !ok || u.Unwrap() == nil {
			break
		}
		s = u.Unwrap()
	}
	return s
}

func canonicalStoreIdentity(s objstore.Store) (kind string, id string, ok bool) {
	s = unwrapStore(s)
	switch v := s.(type) {
	case *objstore.LocalStore:
		resolved, err := evalSymlinksExistingPath(v.Root())
		if err != nil {
			resolved = filepath.Clean(v.Root())
		}
		if dev, ino, rel, okStat := localInodeIdentity(resolved); okStat {
			return "local", fmt.Sprintf("dev:%d:%d:%s", dev, ino, rel), true
		}
		return "local", resolved, true
	case *objstore.S3Store:
		ep, bkt, pfx := v.Identity()
		return "s3", ep + "\x00" + bkt + "\x00" + pfx, true
	default:
		return "", "", false
	}
}

func storesOverlap(a, b objstore.Store) bool {
	if a == nil || b == nil {
		return false
	}
	ua, ub := unwrapStore(a), unwrapStore(b)
	la, okA := ua.(*objstore.LocalStore)
	lb, okB := ub.(*objstore.LocalStore)
	if okA && okB {
		return localPathsOverlap(la.Root(), lb.Root())
	}
	sa, sOkA := ua.(*objstore.S3Store)
	sb, sOkB := ub.(*objstore.S3Store)
	if sOkA && sOkB {
		epA, bktA, pfxA := sa.Identity()
		epB, bktB, pfxB := sb.Identity()
		if epA == epB && bktA == bktB {
			return prefixesOverlap(pfxA, pfxB)
		}
		return false
	}
	// If either side is not a verified LocalStore/S3Store (or crosses local vs S3 unexpectedly), reject unverified custom stores unless both are cleanly identified distinct types.
	_, _, idOkA := canonicalStoreIdentity(a)
	_, _, idOkB := canonicalStoreIdentity(b)
	return !idOkA || !idOkB
}

func localPathsOverlap(a, b string) bool {
	ra, err := evalSymlinksExistingPath(a)
	if err != nil {
		ra = filepath.Clean(a)
	}
	rb, err := evalSymlinksExistingPath(b)
	if err != nil {
		rb = filepath.Clean(b)
	}
	if pathsContainmentOverlap(ra, rb) {
		return true
	}
	// Check os.SameFile along the paths & ancestors (handles case-insensitive filesystems like APFS).
	if sameFilePathOrAncestor(ra, rb) || sameFilePathOrAncestor(rb, ra) {
		return true
	}
	return false
}

func sameFilePathOrAncestor(target, ancestor string) bool {
	fiAnc, err := os.Stat(ancestor)
	if err != nil {
		return false
	}
	cur := target
	for {
		if fiCur, err := os.Stat(cur); err == nil && os.SameFile(fiCur, fiAnc) {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}

func localInodeIdentity(path string) (dev uint64, ino uint64, rel string, ok bool) {
	var tail []string
	cur := path
	for {
		if fi, err := os.Stat(cur); err == nil {
			if st, okStat := fi.Sys().(*syscall.Stat_t); okStat {
				slices.Reverse(tail)
				return uint64(st.Dev), uint64(st.Ino), filepath.Join(tail...), true
			}
			return 0, 0, "", false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return 0, 0, "", false
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func evalSymlinksExistingPath(path string) (string, error) {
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

func pathsContainmentOverlap(a, b string) bool {
	a, b = filepath.Clean(a), filepath.Clean(b)
	if a == b {
		return true
	}
	if rel, err := filepath.Rel(a, b); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return true
	}
	if rel, err := filepath.Rel(b, a); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return true
	}
	return false
}

func prefixesOverlap(a, b string) bool {
	a, b = strings.Trim(a, "/"), strings.Trim(b, "/")
	if a == "" || b == "" || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

type stitchedTrace struct {
	id         model.TraceID
	spans      []model.Span
	minStart   int64
	maxEnd     int64
	durationNS int64
	hasError   bool
	ambiguous  bool
	rootSvc    string
	rootName   string
	rootKey    string
	shape      string
}

func analyzeStitchedTrace(id model.TraceID, spans []model.Span) stitchedTrace {
	st := stitchedTrace{
		id:    id,
		spans: spans,
	}
	if len(spans) == 0 {
		st.ambiguous = true
		return st
	}
	st.minStart = spans[0].StartTime
	st.maxEnd = spans[0].EndTime

	byID := make(map[model.SpanID]int, len(spans))
	children := make(map[model.SpanID][]int, len(spans))
	var roots []int
	anyZeroDur := false
	for i := range spans {
		sp := &spans[i]
		if sp.StartTime < st.minStart {
			st.minStart = sp.StartTime
		}
		if sp.EndTime > st.maxEnd {
			st.maxEnd = sp.EndTime
		}
		if sp.Status == model.StatusError {
			st.hasError = true
		}
		if sp.DurationNanos() <= 0 {
			anyZeroDur = true
		}
		if sp.SpanID.IsZero() {
			st.ambiguous = true
		} else if _, dup := byID[sp.SpanID]; dup {
			st.ambiguous = true
		} else {
			byID[sp.SpanID] = i
		}
	}
	if st.maxEnd > st.minStart {
		st.durationNS = st.maxEnd - st.minStart
	}
	if id.IsZero() || anyZeroDur || st.durationNS <= 0 {
		st.ambiguous = true
	}

	for i := range spans {
		sp := &spans[i]
		if sp.ParentSpanID.IsZero() {
			roots = append(roots, i)
			continue
		}
		if sp.ParentSpanID == sp.SpanID {
			st.ambiguous = true
			continue
		}
		if _, ok := byID[sp.ParentSpanID]; !ok {
			st.ambiguous = true
			continue
		}
		children[sp.ParentSpanID] = append(children[sp.ParentSpanID], i)
	}

	if len(roots) != 1 {
		st.ambiguous = true
	}

	if len(roots) > 0 {
		r := &spans[roots[0]]
		st.rootSvc = r.ServiceName
		st.rootName = r.Name
	} else {
		st.rootSvc = spans[0].ServiceName
		st.rootName = spans[0].Name
	}
	st.rootKey = st.rootSvc + "\x00" + st.rootName

	if !st.ambiguous {
		visited := 0
		var buildShape func(idx int) string
		buildShape = func(idx int) string {
			visited++
			sp := &spans[idx]
			kids := children[sp.SpanID]
			if len(kids) == 0 {
				return sp.ServiceName + "/" + sp.Name
			}
			kidSigs := make([]string, len(kids))
			for i, k := range kids {
				kidSigs[i] = buildShape(k)
			}
			slices.Sort(kidSigs)
			return sp.ServiceName + "/" + sp.Name + "(" + strings.Join(kidSigs, ",") + ")"
		}
		st.shape = buildShape(roots[0])
		if visited != len(spans) {
			st.ambiguous = true
		}
	}
	return st
}

func buildReferenceProfileFromTraces(traces []stitchedTrace, cfg ReferenceConfig) *ReferenceProfile {
	slowPct := cfg.SlowPercentile
	if slowPct <= 0 || slowPct > 100 || math.IsNaN(slowPct) {
		slowPct = DefaultSlowPercentile
	}
	slowMult := cfg.SlowMultiplier
	if slowMult <= 0 || math.IsNaN(slowMult) || math.IsInf(slowMult, 0) {
		slowMult = DefaultSlowMultiplier
	}
	minRefCount := cfg.MinRefCount
	if minRefCount <= 0 {
		minRefCount = DefaultMinRefCount
	}
	rareShare := cfg.RareShare
	if rareShare <= 0 || rareShare > 1 || math.IsNaN(rareShare) {
		rareShare = DefaultRareShare
	}
	minSlow := cfg.MinSlowThreshold
	if minSlow <= 0 {
		minSlow = DefaultMinSlowThresholdNS
	}

	rareMax := cfg.RareMaxCount
	if rareMax <= 0 {
		rareMax = DefaultMaxExamplesPerClass
		if rareMax > 2 {
			rareMax = 2
		}
	}
	prof := &ReferenceProfile{
		Start:           cfg.Start,
		End:             cfg.End,
		SlowThresholdNS: make(map[string]int64),
		RouteCounts:     make(map[string]int),
		RouteRare:       make(map[string]bool),
		ShapeCounts:     make(map[string]int),
		RareMaxCount:    rareMax,
		MinRefCount:     minRefCount,
		RareShare:       rareShare,
	}

	healthyByRoot := make(map[string][]int64)
	allByRoot := make(map[string][]int64)
	for i := range traces {
		tr := &traces[i]
		if cfg.Start != 0 && tr.minStart < cfg.Start {
			continue
		}
		if cfg.End != 0 && tr.minStart > cfg.End {
			continue
		}
		if tr.ambiguous {
			continue
		}
		prof.TotalTraces++
		prof.RouteCounts[tr.rootKey]++
		if tr.shape != "" {
			prof.ShapeCounts[tr.shape]++
		}
		allByRoot[tr.rootKey] = append(allByRoot[tr.rootKey], tr.durationNS)
		if !tr.hasError {
			healthyByRoot[tr.rootKey] = append(healthyByRoot[tr.rootKey], tr.durationNS)
		}
	}
	for key, count := range prof.RouteCounts {
		share := float64(count) / float64(max(prof.TotalTraces, 1))
		prof.RouteRare[key] = count < minRefCount || share < rareShare
		durs := healthyByRoot[key]
		if len(durs) == 0 {
			durs = allByRoot[key]
		}
		if len(durs) > 0 {
			p95 := percentileInt64(durs, slowPct)
			med := percentileInt64(durs, 50)
			thresh := int64(math.Round(max(p95, med*slowMult)))
			if thresh < minSlow {
				thresh = minSlow
			}
			prof.SlowThresholdNS[key] = thresh
		}
	}
	return prof
}

func percentileInt64(vals []int64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	if len(sorted) == 1 {
		return float64(sorted[0])
	}
	p = min(max(p, 0), 100)
	rank := (p / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	if lo == hi {
		return float64(sorted[lo])
	}
	frac := rank - float64(lo)
	return float64(sorted[lo])*(1-frac) + float64(sorted[hi])*frac
}

func BuildReferenceProfile(ctx context.Context, src *Engine, cfg ReferenceConfig) (*ReferenceProfile, error) {
	if src == nil {
		return nil, errors.New("storage: source engine is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	byTrace := make(map[model.TraceID][]model.Span)
	if err := src.ScanSpans(func(s model.Span) bool {
		if ctx.Err() != nil {
			return false
		}
		byTrace[s.TraceID] = append(byTrace[s.TraceID], s)
		return true
	}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	traces := make([]stitchedTrace, 0, len(byTrace))
	for tid, spans := range byTrace {
		if tid.IsZero() {
			continue
		}
		traces = append(traces, analyzeStitchedTrace(tid, spans))
	}
	return buildReferenceProfileFromTraces(traces, cfg), nil
}

func BuildSummarizedArchive(ctx context.Context, cfg SummaryArchiveConfig) (ArchiveSummaryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.SourceStore == nil || cfg.TargetStore == nil {
		return ArchiveSummaryResult{}, errObjStoreNotConfigured
	}
	if storesOverlap(cfg.SourceStore, cfg.TargetStore) {
		return ArchiveSummaryResult{}, ErrSummaryTargetOverlap
	}
	relError := cfg.RelError
	if relError == 0 {
		relError = DefaultSummaryRelError
	}
	if relError < MinSummaryRelError || relError >= 1 || math.IsNaN(relError) || math.IsInf(relError, 0) {
		return ArchiveSummaryResult{}, fmt.Errorf("storage: invalid summary rel_error %v", relError)
	}
	if cfg.RoutineSampleRate < 0 || cfg.RoutineSampleRate > 1 || math.IsNaN(cfg.RoutineSampleRate) {
		return ArchiveSummaryResult{}, fmt.Errorf("storage: invalid routine_sample_rate %v", cfg.RoutineSampleRate)
	}
	if cfg.WindowStart > 0 && cfg.WindowEnd > 0 && cfg.WindowStart > cfg.WindowEnd {
		return ArchiveSummaryResult{}, fmt.Errorf("storage: invalid summary window [%d, %d]", cfg.WindowStart, cfg.WindowEnd)
	}
	maxExamples := cfg.MaxExamplesPerKey
	if maxExamples <= 0 {
		maxExamples = DefaultMaxExamplesPerClass
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	roSrc := readOnlyStore{inner: cfg.SourceStore}
	srcArch, err := OpenArchive(ctx, roSrc, ArchiveOptions{
		StoreID: cfg.SourceStoreID,
		Now:     nowFn,
	})
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	defer srcArch.Close()

	srcCat := srcArch.ArchiveCatalog()
	if srcCat.Summary != nil {
		return ArchiveSummaryResult{}, ErrAlreadySummarized
	}
	targetStoreID := cfg.TargetStoreID
	if targetStoreID == "" {
		targetStoreID = srcCat.StoreID
	}
	unlockTarget, err := acquireTargetBuildLock(ctx, cfg.TargetStore, targetStoreID)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	defer unlockTarget()

	type sourceSegmentData struct {
		meta    ArchiveSegment
		spans   []model.Span
		logs    []model.LogRecord
		metrics []model.MetricPoint
	}

	srcSegs := make([]sourceSegmentData, len(srcArch.coldSegments))
	byTrace := make(map[model.TraceID][]model.Span)
	var zeroTraceSpans []model.Span
	var minSpanStart, maxSpanEnd int64
	hasSpans := false

	for i, cr := range srcArch.coldSegments {
		if err := ctx.Err(); err != nil {
			return ArchiveSummaryResult{}, err
		}
		spans, err := cr.ReadSpans(ctx)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		logs, err := cr.ReadLogs(ctx)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		metrics, err := cr.ReadMetrics(ctx)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		srcSegs[i] = sourceSegmentData{
			meta:    srcCat.Segments[i],
			spans:   spans,
			logs:    logs,
			metrics: metrics,
		}
		for j := range spans {
			sp := spans[j]
			endTS := sp.EndTime
			if endTS < sp.StartTime {
				endTS = sp.StartTime
			}
			if !hasSpans {
				minSpanStart, maxSpanEnd, hasSpans = sp.StartTime, endTS, true
			} else {
				if sp.StartTime < minSpanStart {
					minSpanStart = sp.StartTime
				}
				if endTS > maxSpanEnd {
					maxSpanEnd = endTS
				}
			}
			if sp.TraceID.IsZero() {
				zeroTraceSpans = append(zeroTraceSpans, sp)
			} else {
				byTrace[sp.TraceID] = append(byTrace[sp.TraceID], sp)
			}
		}
	}

	windowStart, windowEnd := cfg.WindowStart, cfg.WindowEnd
	if windowStart == 0 && hasSpans {
		windowStart = minSpanStart
	}
	if windowEnd == 0 && hasSpans {
		windowEnd = maxSpanEnd
	}
	if !hasSpans && windowStart == 0 && windowEnd == 0 {
		windowStart, windowEnd = srcCat.MinTime, srcCat.MaxTime
	}
	if windowStart > windowEnd {
		return ArchiveSummaryResult{}, fmt.Errorf("storage: invalid summary window [%d, %d]", windowStart, windowEnd)
	}

	traceIDs := make([]model.TraceID, 0, len(byTrace))
	for tid := range byTrace {
		traceIDs = append(traceIDs, tid)
	}
	slices.SortFunc(traceIDs, func(a, b model.TraceID) int {
		return bytes.Compare(a[:], b[:])
	})

	traces := make([]stitchedTrace, len(traceIDs))
	for i, tid := range traceIDs {
		traces[i] = analyzeStitchedTrace(tid, byTrace[tid])
	}

	ref := cfg.Reference
	if ref == nil {
		ref = buildReferenceProfileFromTraces(traces, cfg.ReferenceConfig)
	}

	inWindow := func(ts int64) bool {
		return ts >= windowStart && ts <= windowEnd
	}
	spanCrossesWindowOrMinute := func(sp *model.Span) bool {
		if sp.StartTime < windowStart || sp.EndTime > windowEnd || sp.StartTime > windowEnd || sp.EndTime < windowStart {
			return true
		}
		if sp.EndTime > sp.StartTime && minuteFloorNS(sp.StartTime) != minuteFloorNS(sp.EndTime) {
			return true
		}
		return false
	}

	droppedSet := make(map[model.TraceID]struct{})
	var droppedIDs []model.TraceID
	var protectedIDs []model.TraceID
	var examples []SummaryExample
	exampleCounts := make(map[string]int)

	totalTraces := 0
	protectedTraces := 0
	droppedTraces := 0

	for i := range traces {
		tr := &traces[i]
		touchesWindow := tr.maxEnd >= windowStart && tr.minStart <= windowEnd
		if !touchesWindow {
			continue
		}
		totalTraces++
		straddles := false
		for j := range tr.spans {
			if spanCrossesWindowOrMinute(&tr.spans[j]) {
				straddles = true
				break
			}
		}

		class := "routine"
		switch {
		case tr.hasError:
			class = "error"
		case tr.ambiguous || straddles:
			class = "ambiguous"
		case isRareTrace(tr, ref):
			class = "rare"
		case isSlowTrace(tr, ref):
			class = "slow"
		}

		if class != "routine" {
			protectedTraces++
			protectedIDs = append(protectedIDs, tr.id)
			exKey := class + "\x00" + tr.rootSvc + "\x00" + tr.rootName
			if exampleCounts[exKey] < maxExamples {
				exampleCounts[exKey]++
				examples = append(examples, SummaryExample{
					Class:     class,
					Service:   tr.rootSvc,
					Name:      tr.rootName,
					TraceID:   tr.id,
					SpanCount: len(tr.spans),
				})
			}
			continue
		}

		if sampleRoutineTrace(tr.id, cfg.RoutineSampleRate) {
			continue
		}
		droppedTraces++
		droppedIDs = append(droppedIDs, tr.id)
		droppedSet[tr.id] = struct{}{}
	}

	// Count zero-TraceID spans in the window as protected ambiguous data (never dropped).
	zeroInWindow := 0
	for i := range zeroTraceSpans {
		if inWindow(zeroTraceSpans[i].StartTime) {
			zeroInWindow++
		}
	}
	if zeroInWindow > 0 {
		totalTraces++
		protectedTraces++
	}

	type bucketKey struct {
		minuteNS int64
		service  string
		name     string
		routeKey string
		status   model.StatusCode
	}
	type bucketAccum struct {
		bucket SummaryBucket
		bins   map[int32]int
	}
	bucketMap := make(map[bucketKey]*bucketAccum)
	totalSpans := 0
	retainedSpans := 0

	// SummaryBuckets store strictly omitted routine spans inside [windowStart, windowEnd]
	// (none of which cross window edges or minute boundaries), so cold segments and
	// SummaryBuckets partition the full archive disjointly.
	for i := range srcSegs {
		for j := range srcSegs[i].spans {
			sp := &srcSegs[i].spans[j]
			_, isDropped := droppedSet[sp.TraceID]
			if !inWindow(sp.StartTime) && !isDropped {
				continue
			}
			totalSpans++
			if !isDropped {
				retainedSpans++
				continue
			}

			routes := spanRouteAttrs(sp)
			dur := sp.DurationNanos()
			key := bucketKey{
				minuteNS: minuteFloorNS(sp.StartTime),
				service:  sp.ServiceName,
				name:     sp.Name,
				routeKey: strings.Join(routes, "\x00"),
				status:   sp.Status,
			}
			acc := bucketMap[key]
			if acc == nil {
				acc = &bucketAccum{
					bucket: SummaryBucket{
						MinuteNS:      key.minuteNS,
						Service:       key.service,
						Name:          key.name,
						Routes:        routes,
						Status:        key.status,
						DurationMinNS: dur,
						DurationMaxNS: dur,
					},
					bins: make(map[int32]int),
				}
				bucketMap[key] = acc
			} else {
				if dur < acc.bucket.DurationMinNS {
					acc.bucket.DurationMinNS = dur
				}
				if dur > acc.bucket.DurationMaxNS {
					acc.bucket.DurationMaxNS = dur
				}
			}
			acc.bucket.SpanCount++
			acc.bucket.DurationSumNS += float64(dur)
			acc.bins[model.HistBinIndex(dur, relError)]++
		}
	}

	buckets := make([]SummaryBucket, 0, len(bucketMap))
	for _, acc := range bucketMap {
		bins := make([]HistBin, 0, len(acc.bins))
		for b, c := range acc.bins {
			bins = append(bins, HistBin{Bucket: b, Count: c})
		}
		slices.SortFunc(bins, func(a, b HistBin) int {
			return cmp.Compare(a.Bucket, b.Bucket)
		})
		acc.bucket.HistBins = bins
		buckets = append(buckets, acc.bucket)
	}
	slices.SortFunc(buckets, func(a, b SummaryBucket) int {
		return cmp.Or(
			cmp.Compare(a.MinuteNS, b.MinuteNS),
			cmp.Compare(a.Service, b.Service),
			cmp.Compare(a.Name, b.Name),
			slices.Compare(a.Routes, b.Routes),
			cmp.Compare(a.Status, b.Status),
		)
	})
	slices.SortFunc(protectedIDs, func(a, b model.TraceID) int {
		return bytes.Compare(a[:], b[:])
	})
	slices.SortFunc(droppedIDs, func(a, b model.TraceID) int {
		return bytes.Compare(a[:], b[:])
	})
	slices.SortFunc(examples, func(a, b SummaryExample) int {
		return cmp.Or(
			cmp.Compare(a.Class, b.Class),
			cmp.Compare(a.Service, b.Service),
			cmp.Compare(a.Name, b.Name),
			bytes.Compare(a.TraceID[:], b.TraceID[:]),
		)
	})

	var omittedIDs []model.TraceID
	omittedCapped := false
	if len(droppedIDs) > maxExactOmittedTraceIDs {
		omittedCapped = true
		omittedIDs = droppedIDs[:maxExactOmittedTraceIDs]
	} else if len(droppedIDs) > 0 {
		omittedIDs = droppedIDs
	}

	nextGen, err := nextTargetGeneration(ctx, cfg.TargetStore, targetStoreID)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	catKey := ArchiveCatalogVersionKey(targetStoreID, nextGen)
	if _, statErr := cfg.TargetStore.Stat(ctx, catKey); statErr == nil {
		return ArchiveSummaryResult{}, fmt.Errorf("%w: catalog version %s already exists", ErrArchiveCorrupt, catKey)
	} else if !errors.Is(statErr, objstore.ErrNotFound) {
		return ArchiveSummaryResult{}, statErr
	}
	nextSegID, err := nextTargetSegmentID(ctx, cfg.TargetStore, targetStoreID)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}

	tmpDir, err := os.MkdirTemp("", "sabi-summary-*")
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	targetSegs := make([]ArchiveSegment, 0, len(srcSegs))
	var catMinTime, catMaxTime int64
	hasCatTime := false
	hasDroppedLogs := false

	for i := range srcSegs {
		if err := ctx.Err(); err != nil {
			return ArchiveSummaryResult{}, err
		}
		seg := &srcSegs[i]
		keptSpans := make([]model.Span, 0, len(seg.spans))
		for j := range seg.spans {
			tid := seg.spans[j].TraceID
			if !tid.IsZero() {
				if _, dropped := droppedSet[tid]; dropped {
					continue
				}
			}
			keptSpans = append(keptSpans, seg.spans[j])
		}
		keptLogs := make([]model.LogRecord, 0, len(seg.logs))
		for j := range seg.logs {
			lg := seg.logs[j]
			tid := lg.TraceID
			if !tid.IsZero() && inWindow(lg.Timestamp) {
				if _, dropped := droppedSet[tid]; dropped {
					hasDroppedLogs = true
					continue
				}
			}
			keptLogs = append(keptLogs, lg)
		}
		keptMetrics := seg.metrics
		if len(keptSpans) == 0 && len(keptLogs) == 0 && len(keptMetrics) == 0 {
			continue
		}

		segID := nextSegID
		nextSegID++
		segDir, meta, err := WriteSegmentData(tmpDir, segID, keptSpans, keptLogs, keptMetrics, seg.meta.MinLSN, seg.meta.MaxLSN)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		dataPath := filepath.Join(segDir, segmentDataFile)
		st, err := os.Stat(dataPath)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		objKey := summaryColdObjectKey(targetStoreID, nextGen, segID)
		f, err := os.Open(dataPath)
		if err != nil {
			return ArchiveSummaryResult{}, err
		}
		putErr := cfg.TargetStore.Put(ctx, objKey, f, st.Size())
		_ = f.Close()
		if putErr != nil {
			return ArchiveSummaryResult{}, putErr
		}

		targetSegs = append(targetSegs, ArchiveSegment{
			ID:          segID,
			Level:       seg.meta.Level,
			MinLSN:      meta.MinLSN,
			MaxLSN:      meta.MaxLSN,
			MinTime:     meta.MinTime,
			MaxTime:     meta.MaxTime,
			SpanCount:   meta.SpanCount,
			LogCount:    meta.LogCount,
			MetricCount: meta.MetricCount,
			SizeBytes:   st.Size(),
			ObjectKey:   objKey,
			Format:      ArchiveSegmentFormat,
		})
		if meta.MinTime != 0 || meta.MaxTime != 0 {
			if !hasCatTime || meta.MinTime < catMinTime {
				catMinTime = meta.MinTime
			}
			if !hasCatTime || meta.MaxTime > catMaxTime {
				catMaxTime = meta.MaxTime
			}
			hasCatTime = true
		}
	}

	if windowStart != 0 || windowEnd != 0 {
		if !hasCatTime || windowStart < catMinTime {
			catMinTime = windowStart
		}
		if !hasCatTime || windowEnd > catMaxTime {
			catMaxTime = windowEnd
		}
	}

	srcCatKey := ArchiveCatalogVersionKey(srcCat.StoreID, srcCat.Generation)
	summary := &ArchiveSummary{
		Version:           ArchiveSummaryVersion,
		StoreID:           targetStoreID,
		Generation:        nextGen,
		SourceGeneration:  srcCat.Generation,
		SourceCatalogKey:  srcCatKey,
		WindowStart:       windowStart,
		WindowEnd:         windowEnd,
		RelError:          relError,
		TotalTraces:       totalTraces,
		ProtectedTraces:   protectedTraces,
		DroppedTraces:     droppedTraces,
		TotalSpans:        totalSpans,
		RetainedSpans:     retainedSpans,
		ProtectedTraceIDs: protectedIDs,
		Examples:          examples,
		OmittedTraceIDs:   omittedIDs,
		OmittedCapped:     omittedCapped,
		HasDroppedLogs:    hasDroppedLogs,
		Buckets:           buckets,
	}
	summaryBytes, err := json.Marshal(summary)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	if int64(len(summaryBytes)) > maxSummaryBytes {
		return ArchiveSummaryResult{}, fmt.Errorf("%w: summary exceeds %d byte limit", ErrArchiveCorrupt, maxSummaryBytes)
	}
	summaryKey := ArchiveSummaryVersionKey(targetStoreID, nextGen)
	if err := cfg.TargetStore.Put(ctx, summaryKey, bytes.NewReader(summaryBytes), int64(len(summaryBytes))); err != nil {
		return ArchiveSummaryResult{}, err
	}

	now := nowFn()
	publishedAt := now.UnixNano()
	var expiresAt int64
	if cfg.CatalogTTL > 0 {
		expiresAt = now.Add(cfg.CatalogTTL).UnixNano()
	}

	cat := &ArchiveCatalog{
		Version:       ArchiveCatalogSummaryVersion,
		StoreID:       targetStoreID,
		Generation:    nextGen,
		PublishedAt:   publishedAt,
		ExpiresAt:     expiresAt,
		SegmentFormat: ArchiveSegmentFormat,
		MinTime:       catMinTime,
		MaxTime:       catMaxTime,
		Segments:      targetSegs,
		Summary: &ArchiveSummaryRef{
			SummaryKey:       summaryKey,
			SummaryCRC32:     crc32.Checksum(summaryBytes, segCastagnoli),
			SourceCatalogKey: srcCatKey,
			SourceGeneration: srcCat.Generation,
			WindowStart:      windowStart,
			WindowEnd:        windowEnd,
		},
	}
	catBytes, err := json.Marshal(cat)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	if int64(len(catBytes)) > maxCatalogUploadBytes {
		return ArchiveSummaryResult{}, fmt.Errorf("%w: catalog exceeds %d byte limit", ErrArchiveCorrupt, maxCatalogUploadBytes)
	}
	if err := cfg.TargetStore.Put(ctx, catKey, bytes.NewReader(catBytes), int64(len(catBytes))); err != nil {
		return ArchiveSummaryResult{}, err
	}

	ptr := ArchivePointer{
		Version:     ArchiveCatalogSummaryVersion,
		StoreID:     targetStoreID,
		Generation:  nextGen,
		CatalogKey:  catKey,
		PublishedAt: publishedAt,
		ExpiresAt:   expiresAt,
		CRC32:       crc32.Checksum(catBytes, segCastagnoli),
	}
	ptrBytes, err := json.Marshal(ptr)
	if err != nil {
		return ArchiveSummaryResult{}, err
	}
	if int64(len(ptrBytes)) > maxPointerUploadBytes {
		return ArchiveSummaryResult{}, fmt.Errorf("%w: pointer exceeds %d byte limit", ErrArchiveCorrupt, maxPointerUploadBytes)
	}
	ptrVerKey := ArchiveCatalogPointerVersionKey(targetStoreID, nextGen)
	if err := cfg.TargetStore.Put(ctx, ptrVerKey, bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		return ArchiveSummaryResult{}, err
	}
	if err := preserveCurrentArchivePointer(ctx, cfg.TargetStore, targetStoreID, true); err != nil {
		return ArchiveSummaryResult{}, err
	}
	if err := cfg.TargetStore.Put(ctx, ArchiveCatalogCurrentKey(targetStoreID), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		return ArchiveSummaryResult{}, err
	}

	return ArchiveSummaryResult{Catalog: cat, Summary: summary}, nil
}

// preserveCurrentArchivePointer persists the existing CURRENT pointer as a
// versioned .ptr.json file before CURRENT is replaced so pre-P19 catalogs that
// only wrote v-<gen>.json and CURRENT remain verifiable for rollback.
// Callers must hold acquireTargetBuildLock(store, storeID).
func preserveCurrentArchivePointer(ctx context.Context, store objstore.Store, storeID string, requireValid bool) error {
	prevPtrBytes, err := readObjectBytes(ctx, store, ArchiveCatalogCurrentKey(storeID), maxArchivePointerBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil
		}
		return err
	}
	var prevPtr ArchivePointer
	if err := json.Unmarshal(prevPtrBytes, &prevPtr); err != nil {
		if requireValid {
			return fmt.Errorf("%w: invalid existing CURRENT pointer json: %v", ErrArchiveCorrupt, err)
		}
		return nil
	}
	if (prevPtr.Version != ArchiveCatalogVersion && prevPtr.Version != ArchiveCatalogSummaryVersion) ||
		prevPtr.StoreID != storeID || prevPtr.Generation == 0 ||
		prevPtr.CatalogKey != ArchiveCatalogVersionKey(storeID, prevPtr.Generation) {
		if requireValid {
			return fmt.Errorf("%w: existing CURRENT pointer metadata mismatch", ErrArchiveCorrupt)
		}
		return nil
	}
	ptrVerKey := ArchiveCatalogPointerVersionKey(storeID, prevPtr.Generation)
	if _, statErr := store.Stat(ctx, ptrVerKey); statErr == nil {
		return nil
	} else if !errors.Is(statErr, objstore.ErrNotFound) {
		return statErr
	}
	prevCatBytes, err := readObjectBytes(ctx, store, prevPtr.CatalogKey, maxArchiveCatalogBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			if requireValid {
				return fmt.Errorf("%w: existing catalog %s missing", ErrArchiveIncomplete, prevPtr.CatalogKey)
			}
			return nil
		}
		return err
	}
	if crc32.Checksum(prevCatBytes, segCastagnoli) != prevPtr.CRC32 {
		if requireValid {
			return fmt.Errorf("%w: existing catalog %s checksum mismatch", ErrArchiveCorrupt, prevPtr.CatalogKey)
		}
		return nil
	}
	var prevCat ArchiveCatalog
	if err := json.Unmarshal(prevCatBytes, &prevCat); err != nil {
		if requireValid {
			return fmt.Errorf("%w: existing catalog %s json invalid: %v", ErrArchiveCorrupt, prevPtr.CatalogKey, err)
		}
		return nil
	}
	if err := validateArchiveCatalog(&prevCat, storeID, prevPtr.Generation); err != nil {
		if requireValid {
			return err
		}
		return nil
	}
	if prevCat.Version != prevPtr.Version || prevCat.PublishedAt != prevPtr.PublishedAt || prevCat.ExpiresAt != prevPtr.ExpiresAt {
		if requireValid {
			return fmt.Errorf("%w: existing catalog %s metadata mismatches CURRENT pointer", ErrArchiveCorrupt, prevPtr.CatalogKey)
		}
		return nil
	}
	return store.Put(ctx, ptrVerKey, bytes.NewReader(prevPtrBytes), int64(len(prevPtrBytes)))
}

// activeCatalogObjectKeys returns the set of cold segment object keys
// referenced by CURRENT. Callers must hold acquireTargetBuildLock(store, storeID).
func activeCatalogObjectKeys(ctx context.Context, store objstore.Store, storeID string) (map[string]struct{}, error) {
	ptr, err := readArchivePointer(ctx, store, storeID)
	if err != nil {
		if errors.Is(err, ErrArchiveNotFound) {
			return nil, nil
		}
		return nil, err
	}
	catBytes, err := readObjectBytes(ctx, store, ptr.CatalogKey, maxArchiveCatalogBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: catalog version %s missing", ErrArchiveIncomplete, ptr.CatalogKey)
		}
		return nil, err
	}
	if crc32.Checksum(catBytes, segCastagnoli) != ptr.CRC32 {
		return nil, fmt.Errorf("%w: catalog checksum mismatch", ErrArchiveCorrupt)
	}
	var cat ArchiveCatalog
	if err := json.Unmarshal(catBytes, &cat); err != nil {
		return nil, fmt.Errorf("%w: invalid catalog json: %v", ErrArchiveCorrupt, err)
	}
	if err := validateArchiveCatalog(&cat, storeID, ptr.Generation); err != nil {
		return nil, err
	}
	refs := make(map[string]struct{}, len(cat.Segments))
	for _, seg := range cat.Segments {
		if seg.ObjectKey != "" {
			refs[seg.ObjectKey] = struct{}{}
		}
	}
	return refs, nil
}

func RollbackArchiveCatalog(ctx context.Context, store objstore.Store, storeID string, targetGen uint64) (*ArchiveCatalog, error) {
	return RollbackArchiveCatalogAt(ctx, store, storeID, targetGen, time.Now)
}

func RollbackArchiveCatalogAt(ctx context.Context, store objstore.Store, storeID string, targetGen uint64, nowFn func() time.Time) (*ArchiveCatalog, error) {
	if store == nil {
		return nil, errObjStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	if targetGen == 0 {
		return nil, fmt.Errorf("%w: invalid target generation 0", ErrArchiveCorrupt)
	}

	unlock, err := acquireTargetBuildLock(ctx, store, storeID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	catKey := ArchiveCatalogVersionKey(storeID, targetGen)
	catBytes, err := readObjectBytes(ctx, store, catKey, maxArchiveCatalogBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: catalog version %s missing", ErrArchiveNotFound, catKey)
		}
		return nil, err
	}

	ptrVerKey := ArchiveCatalogPointerVersionKey(storeID, targetGen)
	histPtrBytes, err := readObjectBytes(ctx, store, ptrVerKey, maxArchivePointerBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: catalog pointer checksum %s missing", ErrArchiveIncomplete, ptrVerKey)
		}
		return nil, err
	}
	var histPtr ArchivePointer
	if err := json.Unmarshal(histPtrBytes, &histPtr); err != nil {
		return nil, fmt.Errorf("%w: invalid historical pointer json: %v", ErrArchiveCorrupt, err)
	}
	if (histPtr.Version != ArchiveCatalogVersion && histPtr.Version != ArchiveCatalogSummaryVersion) ||
		histPtr.StoreID != storeID || histPtr.Generation != targetGen || histPtr.CatalogKey != catKey {
		return nil, fmt.Errorf("%w: historical pointer metadata mismatch", ErrArchiveCorrupt)
	}
	if crc32.Checksum(catBytes, segCastagnoli) != histPtr.CRC32 {
		return nil, fmt.Errorf("%w: historical catalog checksum mismatch", ErrArchiveCorrupt)
	}

	var cat ArchiveCatalog
	if err := json.Unmarshal(catBytes, &cat); err != nil {
		return nil, fmt.Errorf("%w: invalid catalog json: %v", ErrArchiveCorrupt, err)
	}
	if err := validateArchiveCatalog(&cat, storeID, targetGen); err != nil {
		return nil, err
	}
	if cat.Version != histPtr.Version {
		return nil, fmt.Errorf("%w: historical catalog version %d != pointer version %d", ErrArchiveCorrupt, cat.Version, histPtr.Version)
	}
	if cat.ExpiresAt > 0 && nowFn().UnixNano() >= cat.ExpiresAt {
		return nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, targetGen)
	}

	for _, seg := range cat.Segments {
		st, err := store.Stat(ctx, seg.ObjectKey)
		if err != nil {
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, fmt.Errorf("%w: segment object %s missing", ErrArchiveIncomplete, seg.ObjectKey)
			}
			return nil, err
		}
		if seg.SizeBytes > 0 && st.Size != seg.SizeBytes {
			return nil, fmt.Errorf("%w: segment %d size %d != %d", ErrArchiveCorrupt, seg.ID, st.Size, seg.SizeBytes)
		}
		verifyCat := cat
		verifyCat.ExpiresAt = 0
		cr := OpenColdSegmentReader(store, &verifyCat, seg, nil)
		_, metaErr := cr.Meta(ctx)
		if metaErr == nil && seg.SpanCount > 0 {
			if _, idxErr := cr.SpanIndex(ctx); idxErr != nil {
				metaErr = idxErr
			}
		}
		if metaErr == nil && seg.SpanCount > 0 {
			_, metaErr = cr.ReadSpans(ctx)
		}
		if metaErr == nil && seg.LogCount > 0 {
			if _, idxErr := cr.LogIndex(ctx); idxErr != nil {
				metaErr = idxErr
			}
		}
		if metaErr == nil && seg.LogCount > 0 {
			_, metaErr = cr.ReadLogs(ctx)
		}
		if metaErr == nil && seg.MetricCount > 0 {
			_, metaErr = cr.ReadMetrics(ctx)
		}
		cr.DecRef()
		if metaErr != nil {
			return nil, metaErr
		}
	}

	if cat.Summary != nil {
		if _, err := loadArchiveSummary(ctx, store, &cat); err != nil {
			return nil, err
		}
	}
	if cat.ExpiresAt > 0 && nowFn().UnixNano() >= cat.ExpiresAt {
		return nil, fmt.Errorf("%w: generation %d expired", ErrArchiveExpired, targetGen)
	}

	ptr := ArchivePointer{
		Version:     cat.Version,
		StoreID:     storeID,
		Generation:  targetGen,
		CatalogKey:  catKey,
		PublishedAt: cat.PublishedAt,
		ExpiresAt:   cat.ExpiresAt,
		CRC32:       crc32.Checksum(catBytes, segCastagnoli),
	}
	ptrBytes, err := json.Marshal(ptr)
	if err != nil {
		return nil, err
	}
	if int64(len(ptrBytes)) > maxPointerUploadBytes {
		return nil, fmt.Errorf("%w: pointer exceeds %d byte limit", ErrArchiveCorrupt, maxPointerUploadBytes)
	}
	if err := store.Put(ctx, ArchiveCatalogCurrentKey(storeID), bytes.NewReader(ptrBytes), int64(len(ptrBytes))); err != nil {
		return nil, err
	}
	return &cat, nil
}

func loadArchiveSummary(ctx context.Context, store objstore.Store, cat *ArchiveCatalog) (*ArchiveSummary, error) {
	if cat == nil || cat.Summary == nil {
		return nil, nil
	}
	ref := cat.Summary
	wantKey := ArchiveSummaryVersionKey(cat.StoreID, cat.Generation)
	if ref.SummaryKey != wantKey {
		return nil, fmt.Errorf("%w: summary key %q != %q", ErrArchiveCorrupt, ref.SummaryKey, wantKey)
	}
	raw, err := readObjectBytes(ctx, store, ref.SummaryKey, maxSummaryBytes)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: summary object %s missing", ErrArchiveIncomplete, ref.SummaryKey)
		}
		return nil, err
	}
	if crc32.Checksum(raw, segCastagnoli) != ref.SummaryCRC32 {
		return nil, fmt.Errorf("%w: summary checksum mismatch", ErrArchiveCorrupt)
	}
	var sum ArchiveSummary
	if err := json.Unmarshal(raw, &sum); err != nil {
		return nil, fmt.Errorf("%w: invalid summary json: %v", ErrArchiveCorrupt, err)
	}
	if sum.Version != ArchiveSummaryVersion {
		return nil, fmt.Errorf("%w: unsupported summary version %d", ErrArchiveCorrupt, sum.Version)
	}
	if sum.StoreID != cat.StoreID {
		return nil, fmt.Errorf("%w: summary store_id %q != %q", ErrArchiveCorrupt, sum.StoreID, cat.StoreID)
	}
	if sum.Generation != cat.Generation {
		return nil, fmt.Errorf("%w: summary generation %d != %d", ErrArchiveCorrupt, sum.Generation, cat.Generation)
	}
	if sum.WindowStart != ref.WindowStart || sum.WindowEnd != ref.WindowEnd || sum.WindowStart > sum.WindowEnd {
		return nil, fmt.Errorf("%w: summary window mismatch", ErrArchiveCorrupt)
	}
	if sum.RelError < MinSummaryRelError || sum.RelError >= 1 || math.IsNaN(sum.RelError) || math.IsInf(sum.RelError, 0) {
		return nil, fmt.Errorf("%w: invalid summary rel_error %v", ErrArchiveCorrupt, sum.RelError)
	}
	if sum.OmittedCapped && len(sum.OmittedTraceIDs) == 0 {
		return nil, fmt.Errorf("%w: invalid empty omitted trace set", ErrArchiveCorrupt)
	}
	return &sum, nil
}

func isSlowTrace(tr *stitchedTrace, ref *ReferenceProfile) bool {
	if ref == nil {
		return false
	}
	thresh, ok := ref.SlowThresholdNS[tr.rootKey]
	return ok && tr.durationNS >= thresh
}

func isRareTrace(tr *stitchedTrace, ref *ReferenceProfile) bool {
	if ref == nil {
		return false
	}
	rare, ok := ref.RouteRare[tr.rootKey]
	if !ok || rare {
		return true
	}
	if tr.shape != "" && ref.RareMaxCount > 0 {
		shapeCnt := ref.ShapeCounts[tr.shape]
		if shapeCnt <= ref.RareMaxCount {
			return true
		}
	}
	return false
}

func spanRouteAttrs(sp *model.Span) []string {
	var routes []string
	var seen []string
	for i := range sp.Attributes {
		if index.NormalizeTerm(sp.Attributes[i].Key) == "route" {
			raw := index.AttrValueString(sp.Attributes[i])
			norm := index.NormalizeTerm(raw)
			if !slices.Contains(seen, norm) {
				seen = append(seen, norm)
				routes = append(routes, raw)
			}
		}
	}
	return routes
}

func minuteFloorNS(ts int64) int64 {
	const minuteNS = int64(time.Minute)
	if ts >= 0 {
		return (ts / minuteNS) * minuteNS
	}
	return ((ts - minuteNS + 1) / minuteNS) * minuteNS
}

func nextTargetGeneration(ctx context.Context, store objstore.Store, storeID string) (uint64, error) {
	var maxGen uint64
	ptr, err := readArchivePointer(ctx, store, storeID)
	if err != nil {
		if !errors.Is(err, ErrArchiveNotFound) {
			return 0, err
		}
	} else {
		maxGen = ptr.Generation
	}
	prefix := archiveCatalogVersionsPrefix(storeID)
	objs, err := store.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	for _, obj := range objs {
		if gen, ok := parseArchiveCatalogVersionKey(prefix, obj.Key); ok && gen > maxGen {
			maxGen = gen
		}
	}
	return maxGen + 1, nil
}

func nextTargetSegmentID(ctx context.Context, store objstore.Store, storeID string) (uint64, error) {
	prefix := "segments/"
	if storeID != "" {
		prefix = fmt.Sprintf("stores/%s/segments/", storeID)
	}
	objs, err := store.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	var maxID uint64
	for _, obj := range objs {
		rest, ok := strings.CutPrefix(obj.Key, prefix+segmentDirPrefix)
		if !ok {
			continue
		}
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 {
			continue
		}
		id, err := strconv.ParseUint(rest[:slash], 10, 64)
		if err != nil {
			continue
		}
		if id > maxID {
			maxID = id
		}
	}
	verPrefix := archiveCatalogVersionsPrefix(storeID)
	verObjs, err := store.List(ctx, verPrefix)
	if err != nil {
		return 0, err
	}
	for _, obj := range verObjs {
		if _, ok := parseArchiveCatalogVersionKey(verPrefix, obj.Key); !ok {
			continue
		}
		raw, err := readObjectBytes(ctx, store, obj.Key, maxArchiveCatalogBytes)
		if err != nil {
			continue
		}
		var cat ArchiveCatalog
		if err := json.Unmarshal(raw, &cat); err != nil {
			continue
		}
		for _, seg := range cat.Segments {
			if seg.ID > maxID {
				maxID = seg.ID
			}
		}
	}
	return maxID + 1, nil
}
