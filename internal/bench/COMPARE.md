# Cross-stack OTLP trace comparison

Run one reproducible traces-only comparison across Sabi, Grafana `otel-lgtm`,
and SigNoz using identical deterministic OTLP protobuf batches. Write the JSON
report outside the checkout so the build is not marked dirty:

```sh
make bench-compare > /tmp/sabi-compare.json
make bench-compare COMPARE_PROFILE=small COMPARE_PROTOCOL=http COMPARE_RUNS=5 > /tmp/sabi-compare.json
make bench-compare COMPARE_TARGETS=sabi,otel-lgtm,signoz COMPARE_OFFLINE=true > /tmp/sabi-compare.json
```

## Pinned environments & durability classes

Every report records `signal_scope` (`traces-only`), separate acknowledgement
durability (`ack_durability`) and storage durability (`storage_durability`),
Sabi binary SHA-256, container image tags with multi-arch SHA-256 digests, and
embedded config file SHA-256 hashes under `environments`:

- **`sabi`**: single static binary (`bin/sabi`) launched with a fresh data
  directory per run, ephemeral loopback OTLP HTTP/gRPC and API ports, and
  configurable WAL sync mode (`COMPARE_SYNC=always|batch|off`, default `batch`):
  - `always`: `ack_durability=wal-fsync-per-batch`, `storage_durability=local-wal-and-segments`
  - `batch`: `ack_durability=wal-write-periodic-fsync`, `storage_durability=local-wal-and-segments`
  - `off`: `ack_durability=wal-write-no-fsync`, `storage_durability=local-wal-and-segments`
- **`otel-lgtm`**: `grafana/otel-lgtm:0.44.0@sha256:9fe7517699e00adb1573b52f5c6217813b1360090629e1f115e2d9f5721a53a2`
  with embedded `otelcol-config.yaml` and `tempo-config.yaml` (setting
  `overrides.defaults.ingestion.max_traces_per_user: 0` so Tempo does not drop
  traces past its 10,000-trace default cap) mounted read-only.
  - `ack_durability=collector-memory-batch-enqueue`
  - `storage_durability=tempo-local-wal-and-blocks`
- **`signoz`**: pinned multi-container Compose stack (`signoz/signoz:v0.129.0`,
  `signoz/signoz-otel-collector:v0.144.5`, `clickhouse/clickhouse-server:25.5.6`,
  `signoz/zookeeper:3.7.1`, all with immutable SHA-256 digests) with embedded
  collector and ClickHouse configs (including the executable `histogramQuantile`
  UDF stub required by ClickHouse startup). Because the SigNoz collector uses
  asynchronous batching (`timeout: 10s`), OTLP requests are acknowledged when
  enqueued into the collector batch before ClickHouse insert completes:
  - `ack_durability=collector-memory-batch-enqueue`
  - `storage_durability=clickhouse-single-node-insert`

When Docker or Docker Compose is unavailable (or when `COMPARE_OFFLINE=true` and
a pinned image is missing locally), container targets are marked `skipped` with
an explicit `skip_reason` and an entry in `exclusions` rather than silently
omitted. Sabi still runs and reports its own measurements.

## Workload, scheduling and verification

- **Identical batches**: before any target runs, the harness builds and hashes
  the exact sequence of deterministic OTLP `ExportTraceServiceRequest` protobuf
  batches (`reference.reference_sha256`, 1,000 spans/batch, 4 spans per trace,
  1% error roots). Every target receives the exact verified protobuf bytes over
  HTTP or gRPC without double-marshaling and checks the running batch hash
  against `reference_sha256`.
- **Alternating runs**: `-runs` must be at least `5`. Configurations run in
  alternating order (strict `A, B, A, B` for two targets; rotating target order
  for three targets) across every selected protocol so no target runs
  back-to-back across iterations.
- **Readback verification (`verification_scope: "counts_and_sample_traces"`)**:
  after ingest, each target is queried back via its own API (Sabi `/api/search`
  and `/api/traces`, Tempo Search/TraceQL + trace lookup, ClickHouse
  `signoz_traces.distributed_signoz_index_v3`) to verify exact total span count,
  exact error span count, canonical spans for deterministic sample traces
  (first, middle, last), no truncation or response overflow, and an identical
  `observed_digest`. Note that cross-stack readback certifies matching verified
  outputs (counts + sample traces), not full row-by-row identity across every
  unsampled trace; use `make bench-replay` for full per-span readback audits.
- **Process, memory and disk accounting**:
  - **Sabi**: samples the full OS process tree (`ps -axo pid=,ppid=,rss=`),
    exact process CPU time at graceful exit, and data directory bytes.
  - **Container stacks**: validates every required runtime container is running
    (accounting for startup-only exited containers such as
    `signoz-telemetrystore-migrator` separately in `startup_containers`),
    collects actual OS process count and RSS via `docker top <id> -eo pid,rss`,
    and separately records cgroup thread/task count (`container_threads_max`),
    cgroup memory usage (`container_mem_bytes_max`), and CPU% via
    `docker stats`. All config files are bind-mounted read-only (`:ro`) while
    writable storage lives in Compose named volumes (`lgtm-data`; `zookeeper-data`,
    `clickhouse-data`, `signoz-data`) so container UID/ownership changes (such
    as ClickHouse on rootful Linux Docker) never block measurement or cleanup.
    Before teardown, containers are stopped (`docker compose stop`) so
    writable-layer sizes (`docker ps -a --size`) and Compose volume bytes
    (measured read-only with the already-pinned target image and `--pull=never --network=none`)
    are both recorded (`disk_writable_layer_bytes`, `disk_volume_bytes`, and
    total `disk_bytes`). Teardown retries once on error, verifies zero project
    containers and volumes remain, preserves recovery files (`compose.yaml`)
    and `work_dir` on teardown failure, and surfaces any cleanup error as a run
    failure.

## Ranking gate, caveats and exclusions

The report publishes every raw run (`runs`), per-configuration medians, mins,
maxes and relative spreads (`summaries`), `warnings`, `exclusions`, and a
`comparison` object. Ranked `spans_per_second` measures **OTLP acknowledgement
throughput** (`ranking_scope: "otlp_acknowledgement_throughput"`), which can
exceed durable storage throughput on collector-buffered stacks.

`comparison.ranking_eligible` is `true` only when:

1. Zero `failures` occurred.
2. At least two non-skipped targets completed at least 5 valid runs per
   selected protocol.
3. Every valid run sent the exact reference workload (`reference_matched`,
   attempted/accepted counts, batch count) and passed readback verification
   with matching `observed_digest`.

If any check fails or any workload's verified outputs differ,
`ranking_eligible` is `false`, `comparison.ranking` is omitted, and every
blocking cause is listed under `exclusions`.

Caveats and warnings are surfaced automatically when applicable:

- `colocated_generator`: always present because the sequential OTLP sender runs
  over loopback on the same host as the targets.
- `unequal_durability`: flagged whenever compared targets use different
  durability classes.
- `noisy_results`: flagged when relative spread `(max - min) / |median|` exceeds
  `0.20` on `spans_per_second` or `ingest_ns`.
- `generator_limited`: flagged when median generator overhead exceeds `0.10` of
  ingest time.

## Signal scope

This suite measures **traces only** (`signal_scope: "traces-only"`). Do not mix
these results with mixed-signal (traces + logs + metrics) benchmarks. A future
Jaeger + ClickHouse profile can join the traces-only comparison using the same
`Driver` interface and verification contract.
