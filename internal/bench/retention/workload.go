package retention

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

// WorkloadConfig configures deterministic generation of a multi-segment replay archive.
type WorkloadConfig struct {
	Segments            int
	RoutineTraces       int
	SlowTraces          int
	InlineErrorTraces   int
	LateErrorTraces     int
	SlowLateErrorTraces int
	RareCrossFileCount  int
	AmbiguousTraces     int
	ReferenceRoutine    int
	ReferenceRareCount  int
	Seed                uint64
}

func (c WorkloadConfig) withDefaults() WorkloadConfig {
	if c.Segments < 2 {
		c.Segments = 4
	}
	if c.RoutineTraces == 0 {
		c.RoutineTraces = 900
	}
	if c.SlowTraces == 0 {
		c.SlowTraces = 20
	}
	if c.InlineErrorTraces == 0 {
		c.InlineErrorTraces = 25
	}
	if c.LateErrorTraces == 0 {
		c.LateErrorTraces = 15
	}
	if c.RareCrossFileCount == 0 {
		c.RareCrossFileCount = 10
	}
	if c.AmbiguousTraces == 0 {
		c.AmbiguousTraces = 10
	}
	if c.ReferenceRoutine == 0 {
		c.ReferenceRoutine = 200
	}
	if c.ReferenceRareCount == 0 {
		c.ReferenceRareCount = 2
	}
	if c.Seed == 0 {
		c.Seed = 42
	}
	return c
}

// ReplayFixture describes a built cold archive plus its reference window and ground-truth labels.
type ReplayFixture struct {
	StoreDir        string
	StoreID         string
	Now             time.Time
	MinTime         int64
	MaxTime         int64
	ReferenceTraces [][]model.Span
	Reference       ReferenceProfile

	TotalTraces       int
	TotalSpans        int
	ProtectedTraceIDs map[model.TraceID]int
	RoutineTraceIDs   []model.TraceID
	SlowTraceIDs      []model.TraceID
	InlineErrorIDs    []model.TraceID
	LateErrorIDs      []model.TraceID
	RareTraceIDs      []model.TraceID
	AmbiguousTraceIDs []model.TraceID
	CrossFileTraceIDs []model.TraceID

	SampleProtectedErrorID model.TraceID
	SampleRareRoute        RouteKey
}

type checkoutStep struct {
	service, route     string
	parent, start, end int
}

var checkoutSteps = [...]checkoutStep{
	{"gateway", "/checkout", -1, 0, 160},
	{"checkout", "/orders", 0, 2, 158},
	{"auth", "/verify", 1, 4, 14},
	{"cart", "/items", 1, 16, 47},
	{"catalog", "/products", 3, 18, 33},
	{"pricing", "/quote", 3, 34, 44},
	{"profile", "/address", 1, 17, 36},
	{"inventory", "/reserve", 1, 49, 70},
	{"shipping", "/rates", 1, 51, 72},
	{"tax", "/estimate", 1, 74, 84},
	{"payments", "/charge", 1, 86, 132},
	{"fraud", "/score", 10, 88, 103},
	{"ledger", "/debit", 10, 105, 128},
	{"orders", "/confirm", 1, 134, 154},
	{"cart", "/clear", 13, 136, 143},
	{"notifications", "/receipt", 13, 145, 152},
}

var rareSteps = [...]checkoutStep{
	{"", "", -1, 0, 40},
	{"ledger-audit", "/reconcile", 0, 2, 22},
	{"tax-reconcile", "/adjust", 0, 12, 34},
	{"archive-notify", "/emit", 2, 24, 38},
}

// BuildReplayArchive writes a deterministic multi-segment cold archive with storage.Engine,
// tiers all segments, publishes the archive catalog, and returns the fixture with ground truth.
func BuildReplayArchive(ctx context.Context, rootDir string, cfg WorkloadConfig) (ReplayFixture, error) {
	cfg = cfg.withDefaults()
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))

	baseTime := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)
	now := baseTime.Add(3 * time.Hour)
	segSpan := 3 * time.Minute

	// 1. Build fixed reference window strictly before target segments.
	refBase := baseTime.Add(-2 * time.Hour)
	refBudget := 115 * time.Minute
	refTraces := make([][]model.Span, 0, cfg.ReferenceRoutine+cfg.ReferenceRareCount)
	routineStep := refBudget / time.Duration(max(cfg.ReferenceRoutine, 1))
	for i := range cfg.ReferenceRoutine {
		start := refBase.Add(time.Duration(i) * routineStep).UnixNano()
		tick := int64(200*time.Microsecond) + rng.Int64N(int64(150*time.Microsecond))
		refTraces = append(refTraces, buildCheckoutTrace(rng, i, start, tick, -1))
	}
	rareStep := refBudget / time.Duration(max(cfg.ReferenceRareCount+1, 1))
	for i := range cfg.ReferenceRareCount {
		start := refBase.Add(time.Duration(i+1) * rareStep).UnixNano()
		refTraces = append(refTraces, buildRareTrace(rng, i, start, "billing-admin", "/backfill"))
	}
	refProfile := BuildReferenceProfile(refTraces, ReferenceConfig{})

	// 2. Generate target segments and ground truth.
	segBatches := make([][]model.Span, cfg.Segments)
	fixture := ReplayFixture{
		StoreDir:          filepath.Join(rootDir, "source-objstore"),
		Now:               now,
		ReferenceTraces:   refTraces,
		Reference:         refProfile,
		ProtectedTraceIDs: make(map[model.TraceID]int),
		SampleRareRoute:   RouteKey{Service: "billing-admin", Name: "POST /backfill"},
	}

	seq := 1000
	segTime := func(segIdx, idx, total int) int64 {
		segStart := baseTime.Add(time.Duration(segIdx) * segSpan)
		step := (segSpan - 5*time.Second) / time.Duration(max(total, 1))
		return segStart.Add(time.Duration(idx) * step).UnixNano()
	}

	// Routine checkout traces (32ms-56ms, well below SlowThresholdNS).
	for i := range cfg.RoutineTraces {
		segIdx := i % cfg.Segments
		start := segTime(segIdx, i/cfg.Segments, (cfg.RoutineTraces+cfg.Segments-1)/cfg.Segments)
		tick := int64(200*time.Microsecond) + rng.Int64N(int64(150*time.Microsecond))
		spans := buildCheckoutTrace(rng, seq, start, tick, -1)
		seq++
		segBatches[segIdx] = append(segBatches[segIdx], spans...)
		fixture.RoutineTraceIDs = append(fixture.RoutineTraceIDs, spans[0].TraceID)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Slow checkout traces (144ms-192ms, well above SlowThresholdNS).
	for i := range cfg.SlowTraces {
		segIdx := i % cfg.Segments
		start := baseTime.Add(time.Duration(segIdx)*segSpan + time.Duration(i+1)*2*time.Second).UnixNano()
		tick := int64(900*time.Microsecond) + rng.Int64N(int64(300*time.Microsecond))
		spans := buildCheckoutTrace(rng, seq, start, tick, -1)
		seq++
		segBatches[segIdx] = append(segBatches[segIdx], spans...)
		tid := spans[0].TraceID
		fixture.SlowTraceIDs = append(fixture.SlowTraceIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Inline error traces (error span in same segment as root).
	for i := range cfg.InlineErrorTraces {
		segIdx := i % cfg.Segments
		start := baseTime.Add(time.Duration(segIdx)*segSpan + time.Duration(i+1)*3*time.Second).UnixNano()
		tick := int64(200*time.Microsecond) + rng.Int64N(int64(150*time.Microsecond))
		spans := buildCheckoutTrace(rng, seq, start, tick, 10) // payments /charge errors
		seq++
		segBatches[segIdx] = append(segBatches[segIdx], spans...)
		tid := spans[0].TraceID
		fixture.InlineErrorIDs = append(fixture.InlineErrorIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Late-error cross-file traces: complete healthy routine prefix in seg s, late error child in seg s+1.
	for i := range cfg.LateErrorTraces {
		segIdx := i % (cfg.Segments - 1)
		boundary := baseTime.Add(time.Duration(segIdx+1) * segSpan)
		start := boundary.Add(-80*time.Millisecond - time.Duration(i)*time.Millisecond).UnixNano()
		tick := int64(200*time.Microsecond) + rng.Int64N(int64(150*time.Microsecond))
		spans := buildCheckoutTrace(rng, seq, start, tick, len(checkoutSteps)-1) // notifications /receipt errors
		seq++
		// First 15 spans (healthy, complete tree) flush in seg s; final error span arrives in seg s+1.
		segBatches[segIdx] = append(segBatches[segIdx], spans[:len(spans)-1]...)
		segBatches[segIdx+1] = append(segBatches[segIdx+1], spans[len(spans)-1])
		tid := spans[0].TraceID
		fixture.LateErrorIDs = append(fixture.LateErrorIDs, tid)
		fixture.CrossFileTraceIDs = append(fixture.CrossFileTraceIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		if fixture.SampleProtectedErrorID.IsZero() {
			fixture.SampleProtectedErrorID = tid
		}
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Late-error traces whose initial prefix is already slow (protected before seeing the late error).
	for i := range cfg.SlowLateErrorTraces {
		segIdx := i % (cfg.Segments - 1)
		boundary := baseTime.Add(time.Duration(segIdx+1) * segSpan)
		start := boundary.Add(-250*time.Millisecond - time.Duration(i)*time.Millisecond).UnixNano()
		tick := int64(900*time.Microsecond) + rng.Int64N(int64(200*time.Microsecond))
		spans := buildCheckoutTrace(rng, seq, start, tick, len(checkoutSteps)-1)
		seq++
		segBatches[segIdx] = append(segBatches[segIdx], spans[:len(spans)-1]...)
		segBatches[segIdx+1] = append(segBatches[segIdx+1], spans[len(spans)-1])
		tid := spans[0].TraceID
		fixture.LateErrorIDs = append(fixture.LateErrorIDs, tid)
		fixture.CrossFileTraceIDs = append(fixture.CrossFileTraceIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Rare cross-file traces: half low-count rare route, half unseen route; half root-first, half child-first.
	for i := range cfg.RareCrossFileCount {
		segIdx := i % (cfg.Segments - 1)
		boundary := baseTime.Add(time.Duration(segIdx+1) * segSpan)
		start := boundary.Add(-120*time.Millisecond - time.Duration(i)*time.Millisecond).UnixNano()
		svc, route := "billing-admin", "/backfill"
		if i%2 == 1 {
			svc, route = "compliance-audit", "/snapshot"
		}
		spans := buildRareTrace(rng, seq, start, svc, route)
		seq++
		if i%2 == 0 {
			// Root-first: root + child1 in seg s, child2 + child3 in seg s+1.
			segBatches[segIdx] = append(segBatches[segIdx], spans[:2]...)
			segBatches[segIdx+1] = append(segBatches[segIdx+1], spans[2:]...)
		} else {
			// Child-first: child2 + child3 in seg s, root + child1 in seg s+1.
			segBatches[segIdx] = append(segBatches[segIdx], spans[2:]...)
			segBatches[segIdx+1] = append(segBatches[segIdx+1], spans[:2]...)
		}
		tid := spans[0].TraceID
		fixture.RareTraceIDs = append(fixture.RareTraceIDs, tid)
		fixture.CrossFileTraceIDs = append(fixture.CrossFileTraceIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// Ambiguous orphan traces (missing root): half single-segment, half cross-segment.
	for i := range cfg.AmbiguousTraces {
		segIdx := i % (cfg.Segments - 1)
		start := baseTime.Add(time.Duration(segIdx)*segSpan + time.Duration(i+1)*4*time.Second).UnixNano()
		spans := buildOrphanTrace(rng, seq, start)
		seq++
		tid := spans[0].TraceID
		if i%2 == 0 {
			segBatches[segIdx] = append(segBatches[segIdx], spans...)
		} else {
			segBatches[segIdx] = append(segBatches[segIdx], spans[0])
			segBatches[segIdx+1] = append(segBatches[segIdx+1], spans[1])
			fixture.CrossFileTraceIDs = append(fixture.CrossFileTraceIDs, tid)
		}
		fixture.AmbiguousTraceIDs = append(fixture.AmbiguousTraceIDs, tid)
		fixture.ProtectedTraceIDs[tid] = len(spans)
		fixture.TotalTraces++
		fixture.TotalSpans += len(spans)
	}

	// 3. Write real segments via storage.Engine, tier to cold store, and publish archive catalog.
	store, err := objstore.NewLocalStore(fixture.StoreDir)
	if err != nil {
		return ReplayFixture{}, fmt.Errorf("create source store: %w", err)
	}
	eng, err := storage.Open(filepath.Join(rootDir, "writer-engine"), storage.Options{
		SyncMode:                    wal.SyncOff,
		FlushBytes:                  64 << 20,
		FlushInterval:               time.Hour,
		ColdTierAfter:               time.Hour,
		ObjStore:                    store,
		Now:                         func() time.Time { return now },
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		return ReplayFixture{}, fmt.Errorf("open writer engine: %w", err)
	}
	defer eng.Close()

	for _, batch := range segBatches {
		slices.SortStableFunc(batch, func(a, b model.Span) int {
			return cmp.Compare(a.StartTime, b.StartTime)
		})
		for i := range batch {
			if fixture.MinTime == 0 || batch[i].StartTime < fixture.MinTime {
				fixture.MinTime = batch[i].StartTime
			}
			if batch[i].EndTime > fixture.MaxTime {
				fixture.MaxTime = batch[i].EndTime
			}
		}
		if err := eng.WriteSpans(ctx, batch); err != nil {
			return ReplayFixture{}, fmt.Errorf("write spans: %w", err)
		}
		if err := eng.Flush(); err != nil {
			return ReplayFixture{}, fmt.Errorf("flush segment: %w", err)
		}
	}

	tiered, err := eng.TierColdSegments(ctx, now)
	if err != nil {
		return ReplayFixture{}, fmt.Errorf("tier cold segments: %w", err)
	}
	if tiered != cfg.Segments {
		return ReplayFixture{}, fmt.Errorf("tiered %d segments, want %d", tiered, cfg.Segments)
	}
	if _, err := eng.PublishArchiveCatalog(ctx); err != nil {
		return ReplayFixture{}, fmt.Errorf("publish archive catalog: %w", err)
	}
	fixture.StoreID = eng.StoreID()
	if err := eng.Close(); err != nil {
		return ReplayFixture{}, fmt.Errorf("close writer engine: %w", err)
	}
	return fixture, nil
}

func buildCheckoutTrace(rng *rand.Rand, seq int, base, tick int64, errStep int) []model.Span {
	return buildStepTrace(rng, seq, base, tick, checkoutSteps[:], errStep)
}

func buildRareTrace(rng *rand.Rand, seq int, base int64, rootService, rootRoute string) []model.Span {
	steps := rareSteps
	steps[0].service = rootService
	steps[0].route = rootRoute
	return buildStepTrace(rng, seq, base, int64(time.Millisecond), steps[:], -1)
}

func buildStepTrace(rng *rand.Rand, seq int, base, tick int64, steps []checkoutStep, errStep int) []model.Span {
	var tid model.TraceID
	fillRandNonZero(rng, tid[:])
	req := tid.String()
	spans := make([]model.Span, 0, len(steps))

	for i, step := range steps {
		var sid, pid model.SpanID
		fillRandNonZero(rng, sid[:])
		if step.parent >= 0 {
			pid = spans[step.parent].SpanID
		}
		status, code, msg := model.StatusOk, int64(200), ""
		if i == errStep {
			status, code, msg = model.StatusError, 503, "upstream timeout"
		}
		spans = append(spans, model.Span{
			TraceID: tid, SpanID: sid, ParentSpanID: pid,
			ServiceName: step.service, Name: "POST " + step.route,
			Kind: model.SpanKindServer, Status: status, StatusMsg: msg,
			StartTime:  base + int64(step.start)*tick,
			EndTime:    base + int64(step.end)*tick,
			Attributes: spanAttrs(rng, step.service, step.route, code, req, seq),
		})
	}
	return spans
}

func buildOrphanTrace(rng *rand.Rand, seq int, base int64) []model.Span {
	var tid model.TraceID
	var missingRoot, sid1, sid2 model.SpanID
	fillRandNonZero(rng, tid[:])
	fillRandNonZero(rng, missingRoot[:])
	fillRandNonZero(rng, sid1[:])
	fillRandNonZero(rng, sid2[:])
	req := tid.String()
	return []model.Span{
		{
			TraceID: tid, SpanID: sid1, ParentSpanID: missingRoot,
			ServiceName: "inventory", Name: "POST /reserve",
			Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime:  base,
			EndTime:    base + int64(18*time.Millisecond),
			Attributes: spanAttrs(rng, "inventory", "/reserve", 200, req, seq),
		},
		{
			TraceID: tid, SpanID: sid2, ParentSpanID: sid1,
			ServiceName: "shipping", Name: "POST /rates",
			Kind: model.SpanKindServer, Status: model.StatusOk,
			StartTime:  base + int64(3*time.Millisecond),
			EndTime:    base + int64(15*time.Millisecond),
			Attributes: spanAttrs(rng, "shipping", "/rates", 200, req, seq),
		},
	}
}

func spanAttrs(rng *rand.Rand, service, route string, code int64, req string, seq int) []model.Attribute {
	return []model.Attribute{
		model.StringAttr("http.request.method", "POST"),
		model.StringAttr("http.route", route),
		model.IntAttr("http.response.status_code", code),
		model.IntAttr("http.request.body.size", rng.Int64N(4096)),
		model.IntAttr("http.response.body.size", rng.Int64N(8192)),
		model.StringAttr("server.address", service+".shop.svc"),
		model.IntAttr("server.port", 8080),
		model.StringAttr("network.protocol.version", "2"),
		model.StringAttr("url.scheme", "https"),
		model.StringAttr("service.version", "1.3.2"),
		model.StringAttr("deployment.environment.name", "production"),
		model.StringAttr("cloud.region", "us-east-1"),
		model.StringAttr("k8s.namespace.name", "shop"),
		model.StringAttr("k8s.pod.name", service+"-"+strconv.Itoa(rng.IntN(32))),
		model.StringAttr("telemetry.sdk.language", "go"),
		model.StringAttr("request.id", req),
		model.IntAttr("tenant.id", int64(seq%64)),
		model.IntAttr("cart.items", int64(1+seq%12)),
		model.StringAttr("currency", "USD"),
		model.BoolAttr("user.guest", seq%5 == 0),
	}
}

func fillRandNonZero(rng *rand.Rand, b []byte) {
	for i := 0; i < len(b); i += 8 {
		v := rng.Uint64()
		for j := 0; j < 8 && i+j < len(b); j++ {
			b[i+j] = byte(v >> (8 * j))
		}
	}
	b[0] |= 1
}
