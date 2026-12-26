package cold

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
)

const (
	BackendLocal        = "local"
	BackendLocalLatency = "local-latency"
	BackendS3           = "s3"

	DefaultSimulatedLatency = 5 * time.Millisecond

	EnvS3Bucket    = "SABI_BENCH_COLD_S3_BUCKET"
	EnvS3Region    = "SABI_BENCH_COLD_S3_REGION"
	EnvS3Endpoint  = "SABI_BENCH_COLD_S3_ENDPOINT"
	EnvS3Prefix    = "SABI_BENCH_COLD_S3_PREFIX"
	EnvS3AccessKey = "SABI_BENCH_COLD_S3_ACCESS_KEY"
	EnvS3SecretKey = "SABI_BENCH_COLD_S3_SECRET_KEY"
	EnvS3PathStyle = "SABI_BENCH_COLD_S3_PATH_STYLE"
)

const (
	fixtureGranules    = 4
	fixtureTargetStart = storage.SpanGranuleRows + 128
	fixtureTargetSpans = 8
	fixtureBaseTimeNs  = int64(1735689600_000_000_000)
	s3CleanupTimeout   = 10 * time.Second
)

// ReadMetrics captures a single cold trace lookup through ColdSegmentReader.
type ReadMetrics struct {
	Requests          int64         `json:"requests"`
	Bytes             int64         `json:"bytes"`
	HTTPAttempts      int64         `json:"http_attempts,omitempty"`
	ResponseBodyBytes int64         `json:"response_body_bytes,omitempty"`
	FullResponses     int64         `json:"full_responses,omitempty"`
	Duration          time.Duration `json:"duration_ns"`
	Spans             int           `json:"spans"`
	ExpectedSpans     int           `json:"expected_spans"`
	Correct           bool          `json:"correct"`
}

// Result holds fresh and warm index trace read measurements for one backend.
type Result struct {
	Backend          string        `json:"backend"`
	Skipped          bool          `json:"skipped"`
	SkipReason       string        `json:"skip_reason,omitempty"`
	SimulatedLatency time.Duration `json:"simulated_latency_ns,omitempty"`
	SegmentBytes     int64         `json:"segment_bytes,omitempty"`
	TraceID          string        `json:"trace_id,omitempty"`
	Fresh            ReadMetrics   `json:"fresh,omitzero"`
	Warm             ReadMetrics   `json:"warm,omitzero"`
}

var removeTempDir = os.RemoveAll

// Run benchmarks fresh and warm index cold trace reads across local,
// local simulated-latency, and optional opt-in S3 backends.
func Run(ctx context.Context) (results []Result, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s3Cfg, s3Enabled, err := loadS3Config(os.LookupEnv)
	if err != nil {
		return nil, err
	}

	tmpDir, err := os.MkdirTemp("", "sabi-bench-cold-*")
	if err != nil {
		return nil, fmt.Errorf("cold bench: create temp dir: %w", err)
	}
	defer func() {
		if rmErr := removeTempDir(tmpDir); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("cold bench: remove temp dir: %w", rmErr))
		}
	}()

	fx, err := buildFixture(tmpDir)
	if err != nil {
		return nil, fmt.Errorf("cold bench: build fixture: %w", err)
	}

	localStore, err := objstore.NewReadOnlyLocalStore(tmpDir)
	if err != nil {
		return nil, fmt.Errorf("cold bench: open local store: %w", err)
	}

	localRes, err := measureBackend(ctx, localStore, fx.manifestSegment(fx.localKey), fx, BackendLocal, 0)
	if err != nil {
		return nil, fmt.Errorf("cold bench: %s: %w", BackendLocal, err)
	}

	latRes, err := measureBackend(ctx, localStore, fx.manifestSegment(fx.localKey), fx, BackendLocalLatency, DefaultSimulatedLatency)
	if err != nil {
		return nil, fmt.Errorf("cold bench: %s: %w", BackendLocalLatency, err)
	}

	results = []Result{localRes, latRes}
	if !s3Enabled {
		results = append(results, Result{
			Backend:    BackendS3,
			Skipped:    true,
			SkipReason: "S3 backend not configured (" + EnvS3Bucket + " unset)",
		})
		return results, nil
	}

	s3Res, err := runS3(ctx, s3Cfg, fx)
	if err != nil {
		return results, fmt.Errorf("cold bench: s3: %s", strings.NewReplacer(
			s3Cfg.AccessKey, "[redacted]", s3Cfg.SecretKey, "[redacted]",
		).Replace(err.Error()))
	}
	results = append(results, s3Res)
	return results, nil
}

type fixture struct {
	dataPath    string
	localKey    string
	sizeBytes   int64
	meta        storage.SegmentMeta
	traceID     model.TraceID
	targetSpans []model.Span
}

func (f *fixture) manifestSegment(objectKey string) storage.ManifestSegment {
	return storage.ManifestSegment{
		ID:          f.meta.ID,
		MinLSN:      f.meta.MinLSN,
		MaxLSN:      f.meta.MaxLSN,
		MinTime:     f.meta.MinTime,
		MaxTime:     f.meta.MaxTime,
		SpanCount:   f.meta.SpanCount,
		LogCount:    f.meta.LogCount,
		MetricCount: f.meta.MetricCount,
		SizeBytes:   f.sizeBytes,
		Tier:        storage.TierCold,
		ObjectKey:   objectKey,
	}
}

func buildFixture(dir string) (*fixture, error) {
	total := fixtureGranules * storage.SpanGranuleRows
	spans := make([]model.Span, total)
	services := []string{"gateway", "checkout", "payments", "inventory", "auth", "cart", "pricing", "notify"}
	ops := []string{"POST /checkout", "POST /verify", "GET /cart", "SELECT stock", "POST /price", "POST /charge", "INSERT ledger", "POST /notify"}

	for i := range total {
		var tid model.TraceID
		var sid model.SpanID
		binary.BigEndian.PutUint64(tid[0:8], 0x5ab1000000000001)
		binary.BigEndian.PutUint64(tid[8:16], uint64(i+1))
		binary.BigEndian.PutUint64(sid[:], uint64(i+1))

		start := fixtureBaseTimeNs + int64(i)*1_000_000
		spans[i] = model.Span{
			TraceID:     tid,
			SpanID:      sid,
			ServiceName: services[i%len(services)],
			Name:        ops[i%len(ops)],
			StartTime:   start,
			EndTime:     start + int64(2_000_000+(i%20)*250_000),
			Kind:        model.SpanKindServer,
			Status:      model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("http.method", "POST"),
				model.IntAttr("http.status_code", 200),
				model.IntAttr("seq", int64(i)),
			},
		}
	}

	var targetID model.TraceID
	binary.BigEndian.PutUint64(targetID[0:8], 0x5ab1c01d00000000)
	binary.BigEndian.PutUint64(targetID[8:16], 0x42)

	target := make([]model.Span, fixtureTargetSpans)
	var rootSpanID model.SpanID
	binary.BigEndian.PutUint64(rootSpanID[:], 0x0001_0000_0000_0001)

	for i := range fixtureTargetSpans {
		var sid, pid model.SpanID
		binary.BigEndian.PutUint64(sid[:], 0x0001_0000_0000_0001+uint64(i))
		kind := model.SpanKindClient
		if i == 0 {
			kind = model.SpanKindServer
		} else {
			pid = rootSpanID
		}
		status := model.StatusOk
		statusMsg := ""
		httpCode := int64(200)
		if i == 5 {
			status = model.StatusError
			statusMsg = "upstream timeout"
			httpCode = 504
		}
		start := fixtureBaseTimeNs + int64(fixtureTargetStart+i)*1_000_000
		s := model.Span{
			TraceID:      targetID,
			SpanID:       sid,
			ParentSpanID: pid,
			ServiceName:  services[i],
			Name:         ops[i],
			StartTime:    start,
			EndTime:      start + int64(8_000_000+i*1_000_000),
			Kind:         kind,
			Status:       status,
			StatusMsg:    statusMsg,
			Attributes: []model.Attribute{
				model.StringAttr("http.method", "POST"),
				model.IntAttr("http.status_code", httpCode),
				model.BoolAttr("bench.target", true),
				model.IntAttr("bench.hop", int64(i)),
			},
		}
		spans[fixtureTargetStart+i] = s
		target[i] = s
	}

	segDir, meta, err := storage.WriteSegmentData(dir, 1, spans, nil, nil, 1, uint64(total))
	if err != nil {
		return nil, err
	}
	dataPath := filepath.Join(segDir, "data.col")
	st, err := os.Stat(dataPath)
	if err != nil {
		return nil, err
	}
	return &fixture{
		dataPath:    dataPath,
		localKey:    filepath.ToSlash(filepath.Join(filepath.Base(segDir), "data.col")),
		sizeBytes:   st.Size(),
		meta:        meta,
		traceID:     targetID,
		targetSpans: target,
	}, nil
}

func measureBackend(ctx context.Context, inner objstore.Store, ms storage.ManifestSegment, fx *fixture, backend string, simLatency time.Duration) (Result, error) {
	counted := &countingStore{Store: inner, delay: simLatency}
	reader := storage.NewColdSegmentReader(counted, ms)
	defer reader.DecRef()

	fresh, err := measureRead(ctx, reader, counted, fx)
	if err != nil {
		return Result{}, fmt.Errorf("fresh read: %w", err)
	}
	warm, err := measureRead(ctx, reader, counted, fx)
	if err != nil {
		return Result{}, fmt.Errorf("warm read: %w", err)
	}
	return Result{
		Backend:          backend,
		SimulatedLatency: simLatency,
		SegmentBytes:     fx.sizeBytes,
		TraceID:          fx.traceID.String(),
		Fresh:            fresh,
		Warm:             warm,
	}, nil
}

func measureRead(ctx context.Context, reader *storage.ColdSegmentReader, counted *countingStore, fx *fixture) (ReadMetrics, error) {
	reqBefore, bytesBefore, s3Before := counted.snapshot()
	start := time.Now()
	got, err := reader.FindSpansByTraceID(ctx, fx.traceID)
	dur := time.Since(start)
	reqAfter, bytesAfter, s3After := counted.snapshot()
	if err != nil {
		return ReadMetrics{}, err
	}
	return ReadMetrics{
		Requests:          reqAfter - reqBefore,
		Bytes:             bytesAfter - bytesBefore,
		HTTPAttempts:      s3After.Attempts - s3Before.Attempts,
		ResponseBodyBytes: s3After.BodyBytes - s3Before.BodyBytes,
		FullResponses:     s3After.FullResponses - s3Before.FullResponses,
		Duration:          dur,
		Spans:             len(got),
		ExpectedSpans:     len(fx.targetSpans),
		Correct:           reflect.DeepEqual(got, fx.targetSpans),
	}, nil
}

func runS3(ctx context.Context, cfg objstore.S3Config, fx *fixture) (res Result, retErr error) {
	store, err := objstore.NewS3Store(cfg)
	if err != nil {
		return Result{}, err
	}
	objKey, err := randomS3ObjectKey(fx.localKey)
	if err != nil {
		return Result{}, err
	}

	if _, err := store.Stat(ctx, objKey); err == nil {
		return Result{}, errors.New("temporary object key already exists; refusing to overwrite")
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return Result{}, fmt.Errorf("pre-upload stat: %w", err)
	}

	f, err := os.Open(fx.dataPath)
	if err != nil {
		return Result{}, err
	}
	defer f.Close()

	if err := store.Put(ctx, objKey, f, fx.sizeBytes); err != nil {
		return Result{}, fmt.Errorf("upload fixture: %w", err)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s3CleanupTimeout)
		defer cancel()
		if delErr := store.Delete(cleanCtx, objKey); delErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("cleanup temporary object: %w", delErr))
		}
	}()

	return measureBackend(ctx, store, fx.manifestSegment(objKey), fx, BackendS3, 0)
}

func randomS3ObjectKey(suffix string) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "sabi-bench-cold/" + hex.EncodeToString(b[:]) + "/" + suffix, nil
}

func loadS3Config(lookup func(string) (string, bool)) (objstore.S3Config, bool, error) {
	get := func(k string) string {
		v, _ := lookup(k)
		return strings.TrimSpace(v)
	}

	bucket := get(EnvS3Bucket)
	region := get(EnvS3Region)
	endpoint := get(EnvS3Endpoint)
	prefix := get(EnvS3Prefix)
	accessKey := get(EnvS3AccessKey)
	secretKey := get(EnvS3SecretKey)
	pathStyleRaw := get(EnvS3PathStyle)

	if bucket == "" {
		if region != "" || endpoint != "" || prefix != "" || accessKey != "" || secretKey != "" || pathStyleRaw != "" {
			return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s is required when other SABI_BENCH_COLD_S3_* variables are set", EnvS3Bucket)
		}
		return objstore.S3Config{}, false, nil
	}

	for i := 0; i < len(bucket); i++ {
		if c := bucket[i]; c <= ' ' || c == 0x7f || strings.ContainsRune("/\\?#:", rune(c)) {
			return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s contains invalid characters", EnvS3Bucket)
		}
	}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s must be an http or https URL with a host", EnvS3Endpoint)
		}
		if u.User != nil {
			return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s must not contain user credentials", EnvS3Endpoint)
		}
	} else if region == "" {
		return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s is required when %s is not set", EnvS3Region, EnvS3Endpoint)
	}

	if accessKey == "" || secretKey == "" {
		return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: both %s and %s are required", EnvS3AccessKey, EnvS3SecretKey)
	}

	trimmedPrefix := strings.Trim(prefix, "/")
	if strings.ContainsRune(prefix, '\\') || strings.ContainsRune(prefix, 0) {
		return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s is invalid", EnvS3Prefix)
	}
	if trimmedPrefix != "" {
		for _, seg := range strings.Split(trimmedPrefix, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s must not contain '.', '..' or empty path segments", EnvS3Prefix)
			}
		}
	}

	var pathStyle bool
	if pathStyleRaw != "" {
		var err error
		pathStyle, err = strconv.ParseBool(pathStyleRaw)
		if err != nil {
			return objstore.S3Config{}, false, fmt.Errorf("cold bench s3 config: %s must be a boolean", EnvS3PathStyle)
		}
	}

	return objstore.S3Config{
		Endpoint:  endpoint,
		Region:    region,
		Bucket:    bucket,
		Prefix:    trimmedPrefix,
		AccessKey: accessKey,
		SecretKey: secretKey,
		PathStyle: pathStyle,
	}, true, nil
}

type countingStore struct {
	objstore.Store
	delay    time.Duration
	requests atomic.Int64
	bytes    atomic.Int64
}

func (c *countingStore) snapshot() (int64, int64, objstore.RangeStats) {
	var stats objstore.RangeStats
	if s3, ok := c.Store.(*objstore.S3Store); ok {
		stats = s3.RangeStats()
	}
	return c.requests.Load(), c.bytes.Load(), stats
}

func (c *countingStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if c.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(c.delay):
		}
	}
	c.requests.Add(1)
	b, err := c.Store.GetRange(ctx, key, offset, length)
	c.bytes.Add(int64(len(b)))
	return b, err
}
