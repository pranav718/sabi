# Benchmarks and limits

All measurements on this page were recorded on an Apple M2 (8 logical CPUs) running macOS (`darwin/arm64`) with `Go 1.27.4` unless noted otherwise. Every suite records explicit workload shape, durability mode, and measurement boundaries.

Detailed harness specifications and extended tables live in:

- [Cold trace reads and layout experiments](../internal/storage/BENCHMARKS.md)
- [OTLP replay benchmark guide](../internal/bench/REPLAY.md)
- [Cross-stack OTLP trace comparison guide](../internal/bench/COMPARE.md)
- [Crash recovery and sustained soak guide](../internal/storage/RECOVERY_SOAK.md)

## 1. OTLP replay and warm queries (`make bench-replay`)

Command (run from repository root, writing JSON outside the checkout):

```sh
make bench-replay PROFILE=small > /tmp/sabi-small.json
```

Scope: in-process loopback sender + `sabi` storage engine (`100,000` spans per configuration, `1,000` spans per batch, `4` spans per trace, `1%` error roots, `FlushBytes=16 MiB`, `SyncInterval=10 ms`, `MaintenanceInterval=100 ms`). Storage is reopened after clean close and every accepted span is read back and verified before reporting numbers.

| Protocol | WAL sync | Startup | Ingest spans/s | Ingest time | Flush time | WAL syncs | Indexed segment bytes | Compression (vs OTLP protobuf) | Total disk (incl. WAL) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `http` | `off` | 8.01 ms | 1,048,180 | 95.40 ms | 86.38 ms | 0 | 1,243,230 B | 6.18x | 13,471,232 B |
| `http` | `batch` | 4.71 ms | 865,507 | 115.54 ms | 67.36 ms | 12 | 1,243,230 B | 6.18x | 13,471,232 B |
| `http` | `always` | 12.44 ms | 200,448 | 498.88 ms | 39.53 ms | 100 | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `off` | 10.15 ms | 976,263 | 102.43 ms | 82.98 ms | 0 | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `batch` | 6.90 ms | 429,870 | 232.63 ms | 66.88 ms | 21 | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `always` | 5.29 ms | 245,412 | 407.48 ms | 39.18 ms | 100 | 1,243,230 B | 6.18x | 13,471,232 B |

Warm query latency after reopen (`grpc/batch` run, maintenance disabled, 3 samples per query):

| Query | Sample 1 | Sample 2 | Sample 3 | Allocs (sample 3) |
| --- | ---: | ---: | ---: | ---: |
| `\| count()` | 50.33 us | 2.13 us | 3.54 us | 14 / 896 B |
| `status=error \| count()` | 740.17 us | 5.92 us | 4.71 us | 33 / 2,048 B |
| `trace_id=d43eea387a7d849500000000000030d5` | 288.63 us | 194.13 us | 212.04 us | 49 / 4,328 B |

Cold read check inside `bench-replay` (`16,384`-span segment, 8-span trace in 1 granule):

| Backend | Fresh (uncached footer/index) | Warm (reusing footer/index) |
| --- | --- | --- |
| `local` | 5 requests, 121,367 B, 465.88 us | 2 requests, 38,178 B, 221.71 us |
| `local-latency` (5 ms/request) | 5 requests, 121,367 B, 31.31 ms | 2 requests, 38,178 B, 12.76 ms |
| `s3` | Skipped unless `SABI_BENCH_COLD_S3_BUCKET` is set | Skipped unless `SABI_BENCH_COLD_S3_BUCKET` is set |

Caveats for `PROFILE=small`: `compactions_during_ingest` was `0` in all 6 runs (the `100,000` spans flushed into two local segments of `70,000` and `30,000` spans, totaling `1,243,230` B, below the 4-segment compaction trigger), sequential trace IDs and repeated operations inflate compression relative to high-cardinality production traffic, and the sender shares the process with the engine. Use `make bench-replay PROFILE=10m PROTOCOL=grpc SYNC=batch > /tmp/sabi-10m.json` for 10M-span sustained runs with active compaction.

## 2. Cold object-store reads and parallel granule fetches

Commands (from [internal/storage/BENCHMARKS.md](../internal/storage/BENCHMARKS.md)):

```sh
make bench-cold
go test ./internal/storage -run '^$' -bench '^BenchmarkColdObjectLatency$' -benchmem -benchtime=200ms -count=3
go test ./internal/storage -run '^$' -bench '^BenchmarkSpanLayout$' -benchmem -count=3
```

Single-span or single-granule lookups are fundamentally different from multi-granule scatter lookups and must not be conflated:

| Benchmark (`2 ms` simulated RTT) | Spans / granules | Sequential baseline | Parallel cold reads (max 16 workers) | Requests | Bytes read |
| --- | --- | ---: | ---: | ---: | ---: |
| `BenchmarkColdObjectLatency/trace/granules=1` | 16 spans in 1 granule (131,072-span seg) | 5.07 ms (`max-inflight=1`) | 5.57 ms (`max-inflight=1`) | 2 | 38,449 B |
| `BenchmarkColdObjectLatency/trace/granules=4` | 16 spans across 4 granules | 20.23 ms (`max-inflight=1`) | 5.89 ms (`max-inflight=4`) | 8 | 163,135 B |
| `BenchmarkColdObjectLatency/trace/granules=16` | 16 spans across 16 granules | 82.15 ms (`max-inflight=1`) | 7.02 ms (`max-inflight=16`) | 32 | 652,116 B |
| `BenchmarkColdObjectLatency/trace/interleaved` | 16 spans across 4 granules (20 attrs/span) | 25.06 ms (`max-inflight=1`) | 7.17 ms (`max-inflight=4`) | 8 | 895,918 B |
| `BenchmarkColdObjectLatency/projected/count` | Cached span-index bitmap cardinality (`service=payments`, index preloaded) | 568.3 ns (`max-inflight=0`) | 600.4 ns (`max-inflight=0`) | 0 | 0 B |
| `BenchmarkColdObjectLatency/projected/p99` | Duration column projection | 8.27 ms (`max-inflight=1`) | 2.85 ms (`max-inflight=3`) | 3 | 59,151 B |
| `BenchmarkColdObjectLatency/projected/services` | Service dictionary projection | 10.97 ms (`max-inflight=1`) | 2.89 ms (`max-inflight=4`) | 4 | 7,624 B |
| `BenchmarkColdObjectLatency/projected/topology` | Projected topology columns | 15.29 ms (`max-inflight=1`) | 6.07 ms (`max-inflight=4`) | 4 | 452,224 B |

Why single-granule stayed ~5 ms while 16-granule dropped `11.7x`: a 1-granule lookup makes 2 sequential round-trips (first reading the granule's trace IDs, then batching the matching columns), so worker parallelism only helps when a trace or projected query spans multiple granules or segments.

Compaction ordering experiment (`BenchmarkSpanLayout`, 73,728 spans across 18 granules):

- Default `time` order compacted fastest (`255,043` median spans/s, `11.76x` compression, `4,428,329` B) and fetched the fewest ranges (`12` ranges / `2,483,860` B) for recent error searches.
- `trace` order reduced single-checkout fetches (`2` ranges / `167,636` B vs `4` ranges / `415,096` B) and compacted smaller (`3,605,320` B, `14.44x`), at the cost of reading all `18` granules (`3,016,656` B) for recent-error scans and slower compaction (`219,722` median spans/s).

## 3. Trace retention replay (P14) vs summarized archives (P15)

Command:

```sh
go test ./internal/bench/retention -run '^$' -bench BenchmarkTraceRetentionReplay -benchmem -count=3
```

The P14 replay benchmark evaluated drop-only retention over a synthetic 4-segment cold archive (`1,928` traces / `30,488` spans, ~93% routine checkout traffic, `252`-trace reference window). Do not confuse P14 drop-only synthetic byte savings with P15 summarized archive behavior:

| Metric | P14 Routine Drop (`0%` sample) | P14 Routine `10%` sample |
| --- | ---: | ---: |
| Median replay runtime | 120.51 ms | 148.11 ms |
| Original -> simulated active bytes | 1,619,247 B -> 141,275 B | 1,619,247 B -> 309,402 B |
| Active bytes saved (synthetic mix) | 91.28% | 80.89% |
| Protected traces retained (`128` expected) | 128 / 128 (`0` lost IDs) | 128 / 128 (`0` lost IDs) |
| Late-error cross-file flips caught | 20 / 20 | 20 / 20 |
| `service=gateway \| p95(duration)` distortion | 55.28 ms -> 183.25 ms (`3.32x`) | 55.28 ms -> 172.55 ms (`3.12x`) |
| `\| count()` distortion | 30,488 -> 1,688 (`5.5%`) | 30,488 -> 4,520 (`14.8%`) |

P14 showed that cross-file stitching kept 100% of error, slow, rare, and ambiguous traces, **but dropping routine traces alone caused 5 of 8 test queries to lose accuracy (counts undercounted, dropped routine lookup returned 0 spans, and `p95(duration)` inflated by 3.12x to 3.32x)**. That finding drove P15 (`storage.BuildSummarizedArchive`), which writes pre-retention minute histogram summaries alongside retained protected traces so counts stay exact and percentiles remain bounded (`summary_window`, `[low, high]`, `max_rel_error`) while omitted trace lookups return HTTP `410`.

## 4. Cross-stack comparison (`make bench-compare`)

Command (with Docker absent in this environment, running Sabi offline across 5 runs):

```sh
make bench-compare COMPARE_PROFILE=small COMPARE_PROTOCOL=http COMPARE_RUNS=5 COMPARE_TARGETS=sabi,otel-lgtm,signoz COMPARE_OFFLINE=true > /tmp/sabi-compare.json
```

Live comparisons against Grafana `otel-lgtm` and `signoz` require Docker and Docker Compose (full rules and pinned digests in [internal/bench/COMPARE.md](../internal/bench/COMPARE.md)). When Docker is unavailable, container targets are marked `skipped` and `comparison.ranking_eligible` is `false`.

Measured Sabi-only baseline from that 5-run `http/batch` execution (`100,000` spans/run, external `bin/sabi` process):

- `spans_per_second` (`otlp_acknowledgement_throughput`): median `689,059` (min `508,169`, max `742,976`, `rel_spread=0.341`)
- `rss_bytes_max`: median `25,149,440` B (`23.98 MiB`), `process_count_max`: `1`
- `disk_bytes`: `13,097,498` B (`12.49 MiB`)
- `readiness_ns`: median `15.14 ms` (min `14.31 ms`, max `402.95 ms`)
- `readback_ns`: median `6.23 ms`
- Harness warnings emitted on this run: `colocated_generator`, `noisy_results` (`rel_spread=0.341 > 0.20`), and `generator_limited` (generator overhead median `0.276 > 0.10`). Exclusions recorded `fewer_than_two_tools` along with the skipped Docker targets (`otel-lgtm`, `signoz`).

## 5. Handler and storage pipeline microbenchmarks (`cmd/sabi/pipeline_bench_test.go`)

These microbenchmarks write to real temporary-directory storage (`t.TempDir()`, `FlushInterval=1h`, `DisableBackgroundCompaction=true`). The ingest benchmarks use `wal.SyncBatch` with a `5 ms` sync interval (HTTP over loopback TCP via `httptest.Server`, gRPC over an in-memory `bufconn` listener), while the HTTP search/trace benchmarks use `wal.SyncOff` and explicitly flush persisted segments before timing. They are synthetic single-client benchmarks and do not measure sustained multi-client network or compaction behavior under load.

Command (`-count=3` on Apple M2, Go `1.27.4`):

```sh
go test -run '^$' -bench . -benchmem -count=3 ./cmd/sabi
```

| Benchmark | Run 1 | Run 2 | Run 3 | Bytes/op (median) | Allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| `BenchmarkOTLPHTTPTraceIngest-8` (`100` spans/req) | 145,282 spans/s | 173,545 spans/s | 125,217 spans/s | 254,006 B | 1,714 |
| `BenchmarkOTLPGRPCTraceIngest-8` (`100` spans/req) | 88,659 spans/s | 180,113 spans/s | 28,530 spans/s | 215,769 B | 1,760 |
| `BenchmarkHTTPSearchAndTrace/search_errors-8` | 148.70 us/op | 142.65 us/op | 141.30 us/op | 72,621 B | 254 |
| `BenchmarkHTTPSearchAndTrace/agg_p99-8` | 207.44 us/op | 213.88 us/op | 249.91 us/op | 605,764 B | 215 |
| `BenchmarkHTTPSearchAndTrace/trace_with_logs-8` | 129.98 us/op | 128.27 us/op | 123.22 us/op | 27,482 B | 217 |

## 6. Release artifact sizes (`make release`)

Command (reproducible static builds via `CGO_ENABLED=0`, `-trimpath`, `-ldflags="-s -w ..."`):

```sh
make release OUT_DIR=/tmp/sabi-release
```

Measured at commit `1973a28` with `Go 1.27.4` (`release-sizes.json`):

| Target | Archive bytes | Archive MiB | Binary installed bytes | Binary installed MiB |
| --- | ---: | ---: | ---: | ---: |
| `linux/arm64` | 7,327,015 B | 6.99 MiB | 20,119,712 B | 19.19 MiB |
| `linux/amd64` | 8,174,301 B | 7.80 MiB | 21,745,824 B | 20.74 MiB |
| `darwin/arm64` | 7,668,162 B | 7.31 MiB | 20,847,330 B | 19.88 MiB |
| `darwin/amd64` | 8,354,941 B | 7.97 MiB | 22,341,008 B | 21.31 MiB |

## 7. Crash recovery and soak profiles

Commands (details in [internal/storage/RECOVERY_SOAK.md](../internal/storage/RECOVERY_SOAK.md)):

```sh
make test-short
make test-recovery-full RECOVERY_REPORT=/tmp/sabi-recovery-200.json
make test-soak-1h SOAK_DURATION=1h SOAK_REPORT=/tmp/sabi-soak-1h.json
```

`make test-recovery-full` executes `200` `SIGKILL` restarts across `write`, `flush`, `compaction`, and `tiering` with `wal.SyncAlways` (verifying 100% of individually acknowledged spans, logs, and metrics with zero duplicates and valid pre/post-crash `OpenArchive` catalogs), plus `20` `wal.SyncBatch` (`25 ms` sync interval) kills measuring the actual observed loss window. `make test-soak-1h` runs a 1-hour concurrent three-signal read/write/compaction/tiering/retention soak checking bounded heap, goroutine cleanup (`goleak`), and zero leaked segment refcounts.

## Limits: what these numbers do not prove

- **Single host and colocated load**: `bench-replay`, `bench-compare`, and `pipeline_bench_test.go` generate traffic over loopback (or in-memory `bufconn` for `BenchmarkOTLPGRPCTraceIngest`) on the same Apple M2 machine running the server. Peak multi-client network saturation is not measured here.
- **Synthetic traffic shape**: replay and retention benchmarks use uniform checkout structures, sequential IDs, and low-cardinality operation names. High-cardinality dynamic attributes and large log payloads will compress less and scan slower.
- **Short runs miss compaction**: `bench-replay PROFILE=small` (`100,000` spans) completed ingest with `compactions_during_ingest=0`. Sustained compaction overhead must be evaluated with `PROFILE=10m` or `make test-soak-1h`.
- **`SIGKILL` is not power loss**: killing a process with `SIGKILL` tests WAL, `fsync`, and manifest recovery boundaries inside the OS kernel, where OS page-cache buffers survive process termination. It does not simulate a kernel panic, filesystem corruption, or battery-less storage write-cache loss.
- **Simulated object-store latency**: `BenchmarkColdObjectLatency` sleeps a fixed 2 ms per request against local disk; configuring `SABI_BENCH_COLD_S3_BUCKET` in `bench-replay` times only one fresh and one warm cold trace lookup against real S3, which does not establish S3 p99 tail latency or rate-limit behavior under concurrency.
- **Cross-stack throughput comparability**: `bench-compare` compares OTLP HTTP/gRPC acknowledgement throughput, where collector-buffered targets (`otel-lgtm`, `signoz`) acknowledge into memory before durable Tempo/ClickHouse writes complete, and requires Docker for non-Sabi targets.
- **No distributed mode**: Sabi is a single-node engine using an exclusive `flock` on `--data-dir`; none of these suites test replication, consensus, or multi-node query fan-out.
