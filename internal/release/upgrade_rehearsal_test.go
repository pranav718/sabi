package release_test

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
)

func copyFile(t *testing.T, src, dst string) int64 {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(out, in)
	if err != nil {
		_ = out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return n
}

type legacyManifestSeg struct {
	ID          uint64 `json:"id"`
	Level       int    `json:"level"`
	MinLSN      uint64 `json:"min_lsn"`
	MaxLSN      uint64 `json:"max_lsn"`
	MinTime     int64  `json:"min_time"`
	MaxTime     int64  `json:"max_time"`
	SpanCount   uint32 `json:"span_count"`
	LogCount    uint32 `json:"log_count"`
	MetricCount uint32 `json:"metric_count"`
	SizeBytes   int64  `json:"size_bytes"`
}

func writeLegacyManifest(t *testing.T, dir string, seg legacyManifestSeg) {
	t.Helper()
	// Omit store_id, catalog fields, and tier to mimic an older v1 manifest.
	type legacyManifest struct {
		Version   uint32              `json:"version"`
		NextSegID uint64              `json:"next_seg_id"`
		MaxLSN    uint64              `json:"max_lsn"`
		Segments  []legacyManifestSeg `json:"segments"`
	}
	payload, err := json.Marshal(legacyManifest{
		Version:   1,
		NextSegID: seg.ID + 1,
		MaxLSN:    100,
		Segments:  []legacyManifestSeg{seg},
	})
	if err != nil {
		t.Fatal(err)
	}
	const magic = "SABIMNF\x01"
	table := crc32.MakeTable(crc32.Castagnoli)
	buf := make([]byte, 16+len(payload))
	copy(buf[0:8], magic)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.Checksum(payload, table))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(payload)))
	copy(buf[16:], payload)
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), buf, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestUpgradeLegacyDataAndRestart(t *testing.T) {
	bin := sabiBinary(t)
	root := repoRoot(t)

	legacyTID1 := model.TraceID{1}
	legacyTID2 := model.TraceID{2}
	newTID := model.TraceID{0x55, 0x66, 0x77, 0x88, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c}

	cases := []struct {
		name    string
		fixture string
		seg     legacyManifestSeg
		check   func(t *testing.T, client *http.Client, srv *runningServer, label string)
	}{
		{
			name:    "legacy-spans-7c53ef9",
			fixture: "segment-7c53ef9",
			seg:     legacyManifestSeg{ID: 1, Level: 0, MinLSN: 1, MaxLSN: 3, MinTime: 100, MaxTime: 112, SpanCount: 3},
			check: func(t *testing.T, client *http.Client, srv *runningServer, label string) {
				code, body, _ := doAuthGET(t, client, srv.apiURL(false)+"/api/traces/"+legacyTID1.String(), "")
				if code != http.StatusOK || !strings.Contains(string(body), "checkout") || !strings.Contains(string(body), "select") {
					t.Fatalf("%s legacy trace 1: status=%d body=%s", label, code, body)
				}
				code, body, _ = doAuthGET(t, client, srv.apiURL(false)+"/api/traces/"+legacyTID2.String(), "")
				if code != http.StatusOK || !strings.Contains(string(body), "list") {
					t.Fatalf("%s legacy trace 2: status=%d body=%s", label, code, body)
				}
			},
		},
		{
			name:    "legacy-logs-metrics-db1b740",
			fixture: "logs-metrics-db1b740",
			seg:     legacyManifestSeg{ID: 1, Level: 0, MinLSN: 1, MaxLSN: 4, MinTime: 10, MaxTime: 30, LogCount: 2, MetricCount: 2},
			check: func(t *testing.T, client *http.Client, srv *runningServer, label string) {
				code, body, _ := doAuthGET(t, client, srv.apiURL(false)+"/api/logs?start=0&end=100", "")
				if code != http.StatusOK || !strings.Contains(string(body), "legacy") || !strings.Contains(string(body), "other") {
					t.Fatalf("%s legacy logs: status=%d body=%s", label, code, body)
				}
				code, body, _ = doAuthGET(t, client, srv.apiURL(false)+"/api/metrics?start=0&end=100", "")
				if code != http.StatusOK || !strings.Contains(string(body), "latency") || !strings.Contains(string(body), "calls") {
					t.Fatalf("%s legacy metrics: status=%d body=%s", label, code, body)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			segSize := copyFile(t,
				filepath.Join(root, "internal", "storage", "testdata", tc.fixture, "data.col"),
				filepath.Join(dataDir, "segments", "seg-000001", "data.col"),
			)
			seg := tc.seg
			seg.SizeBytes = segSize
			writeLegacyManifest(t, dataDir, seg)

			client := &http.Client{Timeout: 5 * time.Second}
			defer client.CloseIdleConnections()

			// Open legacy data dir with the current binary and verify readback.
			srv1 := startSabiServe(t, bin, dataDir, nil)
			waitHealthz(t, client, srv1.apiURL(false))
			tc.check(t, client, srv1, "initial-upgrade")

			// Write new data alongside the legacy segment, then shut down cleanly.
			req := buildCheckoutTraceRequest(newTID, 2, time.Now().UTC().Add(-time.Second))
			if code := sendOTLPTracesHTTP(t, client, srv1.otlpHTTPURL(false), "", req); code != http.StatusOK {
				t.Fatalf("ingest new trace: got %d, want 200", code)
			}
			srv1.stopGraceful(t)

			// Run Flush and Compaction across legacy + new segments to rehearse post-upgrade maintenance.
			eng, err := storage.Open(dataDir, storage.Options{
				SyncMode:                    wal.SyncAlways,
				DisableBackgroundCompaction: true,
				CompactionMinSegments:       2,
				CompactionMaxBatch:          10,
			})
			if err != nil {
				t.Fatalf("storage.Open after upgrade: %v", err)
			}
			if eng.StoreID() == "" {
				t.Fatal("expected upgraded engine to assign a non-empty StoreID")
			}
			if err := eng.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if err := eng.CompactAll(); err != nil {
				t.Fatalf("CompactAll: %v", err)
			}
			if err := eng.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen via the compiled binary and confirm both legacy and newly written data survive.
			srv2 := startSabiServe(t, bin, dataDir, nil)
			waitHealthz(t, client, srv2.apiURL(false))
			tc.check(t, client, srv2, "post-compact-restart")

			code, body, _ := doAuthGET(t, client, srv2.apiURL(false)+"/api/traces/"+newTID.String(), "")
			if code != http.StatusOK || !strings.Contains(string(body), "POST /checkout") {
				t.Fatalf("post-compact new trace: status=%d body=%s", code, body)
			}
			srv2.stopGraceful(t)
		})
	}

	// Verify mismatched segment header ID is rejected both with a MANIFEST and
	// during MANIFEST-less directory reconstruction.
	mismatchDir := t.TempDir()
	mismatchSize := copyFile(t,
		filepath.Join(root, "internal", "storage", "testdata", "segment-7c53ef9", "data.col"),
		filepath.Join(mismatchDir, "segments", "seg-000002", "data.col"),
	)
	writeLegacyManifest(t, mismatchDir, legacyManifestSeg{
		ID: 2, Level: 0, MinLSN: 1, MaxLSN: 3, MinTime: 100, MaxTime: 112, SpanCount: 3, SizeBytes: mismatchSize,
	})
	if eng, err := storage.Open(mismatchDir, storage.Options{SyncMode: wal.SyncAlways, DisableBackgroundCompaction: true}); err == nil {
		_ = eng.Close()
		t.Fatal("expected storage.Open to reject mismatched segment header ID with manifest")
	}
	if err := os.Remove(filepath.Join(mismatchDir, "MANIFEST")); err != nil {
		t.Fatal(err)
	}
	if eng, err := storage.Open(mismatchDir, storage.Options{SyncMode: wal.SyncAlways, DisableBackgroundCompaction: true}); err == nil {
		_ = eng.Close()
		t.Fatal("expected storage.Open to reject mismatched segment header ID without manifest")
	}
}

func TestSummarizedArchiveCompatibilityAndRollback(t *testing.T) {
	bin := sabiBinary(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Minute)
	base := now.Add(-2 * time.Hour)

	parent := t.TempDir()
	srcDir := filepath.Join(parent, "source-archive")
	mixedDir := filepath.Join(parent, "mixed-archive")
	srcStore, err := objstore.NewLocalStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	mixedStore, err := objstore.NewLocalStore(mixedDir)
	if err != nil {
		t.Fatal(err)
	}

	// Helper to populate an identical full archive with 60 routine traces, 1 error trace, and 1 slow trace.
	var routineIDs []model.TraceID
	for i := range 60 {
		var tid model.TraceID
		tid[0] = 0x31
		tid[14] = byte(i >> 8)
		tid[15] = byte(i + 1)
		routineIDs = append(routineIDs, tid)
	}
	errTID := model.TraceID{0x32, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	slowTID := model.TraceID{0x33, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	makeSpans := func() []model.Span {
		spans := make([]model.Span, 0, 62)
		for i, tid := range routineIDs {
			ts := base.Add(time.Duration(i) * time.Second).UnixNano()
			spans = append(spans, model.Span{
				TraceID: tid, SpanID: model.SpanID{1},
				ServiceName: "checkout", Name: "POST /orders",
				StartTime: ts, EndTime: ts + int64(10*time.Millisecond),
				Kind: model.SpanKindServer, Status: model.StatusOk,
			})
		}
		spans = append(spans,
			model.Span{
				TraceID: errTID, SpanID: model.SpanID{1},
				ServiceName: "checkout", Name: "POST /orders",
				StartTime: base.Add(30 * time.Second).UnixNano(),
				EndTime:   base.Add(30*time.Second + 15*time.Millisecond).UnixNano(),
				Kind:      model.SpanKindServer, Status: model.StatusError, StatusMsg: "card declined",
			},
			model.Span{
				TraceID: slowTID, SpanID: model.SpanID{1},
				ServiceName: "checkout", Name: "POST /orders",
				StartTime: base.Add(35 * time.Second).UnixNano(),
				EndTime:   base.Add(35*time.Second + 300*time.Millisecond).UnixNano(),
				Kind:      model.SpanKindServer, Status: model.StatusOk,
			},
		)
		return spans
	}
	spans := makeSpans()

	publishFull := func(dataDir string, store objstore.Store) string {
		t.Helper()
		eng, err := storage.Open(dataDir, storage.Options{
			SyncMode:                    wal.SyncOff,
			FlushBytes:                  1 << 20,
			FlushInterval:               time.Hour,
			ColdTierAfter:               time.Hour,
			ObjStore:                    store,
			PublishCatalog:              true,
			DisableBackgroundCompaction: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := eng.WriteSpans(ctx, spans); err != nil {
			t.Fatal(err)
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
		if tiered, err := eng.TierColdSegments(ctx, now); err != nil || tiered != 1 {
			t.Fatalf("TierColdSegments: tiered=%d err=%v", tiered, err)
		}
		cat, err := eng.PublishArchiveCatalog(ctx)
		if err != nil || cat.Generation != 1 {
			t.Fatalf("PublishArchiveCatalog: cat=%+v err=%v", cat, err)
		}
		id := eng.StoreID()
		if err := eng.Close(); err != nil {
			t.Fatal(err)
		}
		return id
	}

	srcStoreID := publishFull(t.TempDir(), srcStore)
	mixedStoreID := publishFull(t.TempDir(), mixedStore)

	// Rehearse a pre-P19 legacy catalog layout where only v-1.json and CURRENT
	// exist (no v-1.ptr.json). BuildSummarizedArchive must verify and preserve
	// the legacy CURRENT pointer into v-1.ptr.json before writing generation 2.
	legacyPtrVerKey := storage.ArchiveCatalogPointerVersionKey(mixedStoreID, 1)
	if err := mixedStore.Delete(ctx, legacyPtrVerKey); err != nil {
		t.Fatalf("simulate pre-P19 layout deleting %s: %v", legacyPtrVerKey, err)
	}
	if _, err := mixedStore.Stat(ctx, legacyPtrVerKey); err == nil {
		t.Fatalf("expected %s absent before BuildSummarizedArchive", legacyPtrVerKey)
	}

	// Build P15 summarized archive as generation 2 in mixedStore while keeping srcStore untouched.
	res, err := storage.BuildSummarizedArchive(ctx, storage.SummaryArchiveConfig{
		SourceStore:   srcStore,
		SourceStoreID: srcStoreID,
		TargetStore:   mixedStore,
		TargetStoreID: mixedStoreID,
		WindowStart:   base.UnixNano(),
		WindowEnd:     base.Add(2 * time.Minute).UnixNano(),
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("BuildSummarizedArchive: %v", err)
	}
	if _, err := mixedStore.Stat(ctx, legacyPtrVerKey); err != nil {
		t.Fatalf("expected BuildSummarizedArchive to preserve legacy pointer %s: %v", legacyPtrVerKey, err)
	}
	if res.Catalog.Generation != 2 || res.Catalog.Version != storage.ArchiveCatalogSummaryVersion {
		t.Fatalf("expected summarized gen 2, got gen=%d version=%d", res.Catalog.Generation, res.Catalog.Version)
	}
	if res.Summary.DroppedTraces == 0 || len(res.Summary.OmittedTraceIDs) == 0 {
		t.Fatalf("expected routine traces dropped in summary, got dropped=%d omitted=%d", res.Summary.DroppedTraces, len(res.Summary.OmittedTraceIDs))
	}
	droppedID := res.Summary.OmittedTraceIDs[0]

	// Query summarized archive via compiled sabi binary.
	cntOut, err := runSabiCLI(t, bin, nil, "query", "--archive", mixedDir, "--json", "| count() by service", "--since", "4h")
	if err != nil {
		t.Fatalf("sabi query count on summarized archive: %v\n%s", err, cntOut)
	}
	var cntResp struct {
		Summarized bool `json:"summarized"`
		Matched    int  `json:"matched"`
	}
	if err := json.Unmarshal([]byte(cntOut), &cntResp); err != nil {
		t.Fatalf("parse count json: %v\n%s", err, cntOut)
	}
	if !cntResp.Summarized || cntResp.Matched != len(spans) {
		t.Fatalf("summarized count = %+v, want summarized=true matched=%d", cntResp, len(spans))
	}

	p95Out, err := runSabiCLI(t, bin, nil, "query", "--archive", mixedDir, "--json", "| p95(duration)", "--since", "4h")
	if err != nil {
		t.Fatalf("sabi query p95 on summarized archive: %v\n%s", err, p95Out)
	}
	var p95Resp struct {
		Summarized    bool      `json:"summarized"`
		Approximate   bool      `json:"approximate"`
		SummaryWindow *[2]int64 `json:"summary_window"`
	}
	if err := json.Unmarshal([]byte(p95Out), &p95Resp); err != nil {
		t.Fatalf("parse p95 json: %v\n%s", err, p95Out)
	}
	if !p95Resp.Summarized || !p95Resp.Approximate || p95Resp.SummaryWindow == nil {
		t.Fatalf("expected summarized approximate p95 with window bounds, got %+v", p95Resp)
	}

	// Protected error and slow traces remain readable.
	for _, tid := range []model.TraceID{errTID, slowTID} {
		out, err := runSabiCLI(t, bin, nil, "trace", "--archive", mixedDir, tid.String())
		if err != nil {
			t.Fatalf("protected trace %s failed on summarized archive: %v\n%s", tid, err, out)
		}
		if !strings.Contains(out, "POST /orders") {
			t.Fatalf("protected trace %s missing span:\n%s", tid, out)
		}
	}

	// Dropped routine trace lookup must fail cleanly with guarded summarized status.
	droppedOut, err := runSabiCLI(t, bin, nil, "trace", "--archive", mixedDir, droppedID.String())
	if err == nil {
		t.Fatalf("expected error looking up dropped routine trace %s on summarized archive, got:\n%s", droppedID, droppedOut)
	}
	if !strings.Contains(strings.ToLower(droppedOut), "summarized") && !strings.Contains(droppedOut, "410") {
		t.Fatalf("expected guarded summarized error for dropped trace %s, got:\n%s", droppedID, droppedOut)
	}

	// Source full archive must remain untouched and readable.
	srcOut, err := runSabiCLI(t, bin, nil, "trace", "--archive", srcDir, droppedID.String())
	if err != nil || !strings.Contains(srcOut, "POST /orders") {
		t.Fatalf("source archive trace %s missing or mutated: err=%v\n%s", droppedID, err, srcOut)
	}

	// Rehearse rollback of mixedStore CURRENT pointer back to unsummarized generation 1.
	rolled, err := storage.RollbackArchiveCatalog(ctx, mixedStore, mixedStoreID, 1)
	if err != nil {
		t.Fatalf("RollbackArchiveCatalog: %v", err)
	}
	if rolled.Generation != 1 || rolled.Summary != nil {
		t.Fatalf("expected rolled-back unsummarized gen 1, got gen=%d summary=%+v", rolled.Generation, rolled.Summary)
	}

	// After rollback, the compiled binary reads the full routine trace again with summarized unset.
	restoredOut, err := runSabiCLI(t, bin, nil, "trace", "--archive", mixedDir, droppedID.String())
	if err != nil || !strings.Contains(restoredOut, "POST /orders") {
		t.Fatalf("rolled-back archive trace %s failed: err=%v\n%s", droppedID, err, restoredOut)
	}
	rbCntOut, err := runSabiCLI(t, bin, nil, "query", "--archive", mixedDir, "--json", "| count() by service", "--since", "4h")
	if err != nil {
		t.Fatalf("rolled-back count query: %v\n%s", err, rbCntOut)
	}
	var rbCntResp struct {
		Summarized bool `json:"summarized"`
		Matched    int  `json:"matched"`
	}
	if err := json.Unmarshal([]byte(rbCntOut), &rbCntResp); err != nil {
		t.Fatalf("parse rolled-back count json: %v\n%s", err, rbCntOut)
	}
	if rbCntResp.Summarized || rbCntResp.Matched != len(spans) {
		t.Fatalf("rolled-back count = %+v, want summarized=false matched=%d", rbCntResp, len(spans))
	}
}
