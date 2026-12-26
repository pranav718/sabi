# Crash recovery and sustained mixed-load soak

Sabi separates fast PR verification from full crash-recovery and sustained-load
profiles:

- **PR checks (`.github/workflows/ci.yml` / `make test-short`)**: runs
  `go vet ./...`, `go test -race -short -count=1 ./...`, the oversized metric
  attribute compaction regression (`TestCompactionSplitsOversizedMetricAttributes`),
  and static builds of `cmd/sabi`, `cmd/bench-replay`, and `cmd/bench-compare`.
- **Scheduled / manual full runs (`.github/workflows/soak-recovery.yml`)**:
  runs the full 200-kill recovery profile (`make test-recovery-full`) and the
  one-hour mixed-load soak (`make test-soak-1h`) and uploads machine-readable
  JSON reports as workflow artifacts (including partial reports on failure).

## Running locally

```sh
# Fast PR check (includes short recovery & soak profiles)
make test-short

# Full repeatable 200-kill recovery profile across all 4 phases and 3 signals
make test-recovery-full RECOVERY_REPORT=/tmp/sabi-recovery-200.json

# Full 1-hour mixed-load soak (or shorter override such as SOAK_DURATION=5m)
make test-soak-1h SOAK_DURATION=1h SOAK_REPORT=/tmp/sabi-soak-1h.json
```

## Recovery profile (`TestRecoveryProfile`)

- **Always-sync (`SABI_RECOVERY_PROFILE=full` => 200 kills)**: spawns a real
  child process per iteration, writes unique deterministic sequences across all
  three signals (**spans**, **logs**, and **metrics**) with per-signal ACK
  lines immediately after each individual `Write*` returns, waits for phase
  readiness, and sends an actual `SIGKILL` (verified via Unix wait status).
  Iterations rotate evenly across four lifecycle phases (50 kills each at 200):
  1. `write` — active WAL writes and WAL segment rotation
  2. `flush` — active memtable flushes to local segments
  3. `compaction` — active background compaction
  4. `tiering` — active compaction, cold object-store tiering, and archive catalog publication
- **Verification**: reopens storage after every `SIGKILL`, asserts zero
  leftover engine `.tmp` manifest or segment artifacts, checks that any
  mid-`Put` cold-store `.put-*.tmp` files are never exposed by `objstore.List`
  (recording `cold_put_tmp_observed` in the report), verifies every individually
  acknowledged sequence (`1..maxAcked`) is present **exactly once** across
  spans, logs, and metrics with full payload verification, validates pre-crash
  and post-crash archive catalogs via `OpenArchive`, and confirms post-crash
  writes + flush + close succeed across all three signals.
- **Batch-sync loss window**: runs a separate `wal.SyncBatch` (`25ms` sync
  interval, 64 KiB WAL segment size, 20 kills in `full` profile) series and
  reports per-signal acknowledged, recovered, and observed lost row counts plus
  `max_observed_loss_window_ns` separately alongside `unsynced_exposure_note`,
  while still requiring zero duplicates and zero reopen corruption.

## Fault injection & graceful shutdown (`recovery_faults_test.go`)

- Slow cold `GetRange` reads with all four concurrent signal readers synchronized
  before retention expiration and catalog publication
  (`TestSlowColdReadsWithRetentionAndCatalog`)
- Repeated failed cold object deletes persisting `PendingColdDeletes` in
  `MANIFEST` across `Close()` and draining after restart
  (`TestFailedColdDeletesRetryAcrossShutdownAndReopen`)
- Graceful `Engine.Close()` overlapping a blocked cold tiering `Put` and a
  failed deferred cold delete after slow-read cancellation, asserting zero
  leaked segment refcounts, persisted `PendingColdDeletes`, and zero leaked
  goroutines (`TestGracefulShutdownUnderActiveSlowReadsTieringAndFailedDeletes`)

## Sustained mixed-load soak (`TestMixedLoadSoakProfile`)

Runs concurrent three-signal writers, multi-signal readers against rotating
sentinels (so retention expiration runs continuously without expiring active
reader targets), background compaction, cold tiering, bounded catalog
publication (`CatalogRetainVersions: 4`, `CatalogTTL: 1h`), and retention for
`SABI_SOAK_DURATION` (`1h` in the scheduled gate). Records periodic samples of
Go heap memory (`heap_alloc_bytes`, `heap_inuse_bytes`, `heap_objects`),
goroutines, memtable size, cold-delete queue length, pending cold deletes,
segment counts, and cumulative compaction, tiering and expiration counts.
The soak uses the same elapsed clock for timestamps, retention and rotation.
Compare `wall_duration_ns` with `actual_duration_ns` to spot clock changes or
host sleep on systems whose monotonic clock pauses during suspend.

Each local and cold segment contributes one manager reference to
`active_segment_refs`. Read views pin segments across tiers, and maintenance
can pin additional local segments. `maintenance_segments` counts the local
segments reserved by compaction, tiering or retention. The test checks for
zero references after close and uses `goleak` to check goroutine cleanup.

Latency percentiles (`p50`, `p95`, `p99`) cover the latest 8,192 samples per
operation. Counts and maxima cover the full run. Load failures include the
operation and elapsed time in the log and in `load_errors`. Both profiles
fail if they cannot save a requested report.

## Caveats and scope

These are proposed release gates. Killing a process with `SIGKILL` tests
process-crash recovery against `fsync` / WAL / manifest boundaries in the
operating system, while the OS page cache still preserves `write()` buffers
under `SIGKILL`; **a killed process does not simulate a kernel panic or storage
power failure**.
