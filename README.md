# Sabi

A single-binary, zero-external-dependency OpenTelemetry observability database and storage engine written in Go.

Sabi ingests OTLP traces, logs, and metrics over gRPC and HTTP, persists writes in a WAL, flushes into compressed columnar segments with inverted/bloom indexes, merges segments via granule-streaming compaction, tiers cold segments to S3-compatible object storage, and serves a query engine, alerting evaluator, HTTP/WebSocket API, CLI tooling, and an embedded web UI from one binary.

## Quick start

```sh
make build
./bin/sabi serve --data-dir .sabi
```

Default endpoints when running `sabi serve`:

| Endpoint | Default address | Protocol |
| --- | --- | --- |
| Web UI, HTTP API, WebSocket tail | `127.0.0.1:8080` | HTTP / WS |
| OTLP gRPC ingest | `127.0.0.1:4317` | gRPC (`TraceService`, `LogsService`, `MetricsService`) |
| OTLP HTTP ingest | `127.0.0.1:4318` | HTTP (`POST /v1/traces`, `/v1/logs`, `/v1/metrics`, protobuf or JSON, optional gzip) |

Open `http://127.0.0.1:8080` for the embedded web UI (Search/SabiQL explorer, trace waterfall with span events, links, and correlated logs, trace diff, SVG service dependency graph, indexed Logs & Metrics explorers, alert rule monitor, and live tail).

## CLI tooling

| Command | Purpose | Example |
| --- | --- | --- |
| `sabi serve` | Start OTLP ingestion, storage engine, alerts, API, and UI | `sabi serve --data-dir .sabi --alerts-config deploy/alerts.example.json` |
| `sabi query` | Run SabiQL search or aggregation queries | `sabi query "status = error \| p99(duration) by service"` |
| `sabi trace` | Print an ASCII trace waterfall (events, links, correlated logs) | `sabi trace <32-hex-trace-id> --logs` |
| `sabi logs` | Query indexed logs by service, severity, body, or trace ID | `sabi logs --service billing --severity error --since 15m` |
| `sabi metrics` | Query stored metrics by name or service | `sabi metrics --name http.requests --since 15m` |
| `sabi diff` | Compare two traces and display span/latency deltas | `sabi diff <base-trace-id> <target-trace-id>` |
| `sabi tail` | Stream live filtered spans over `/ws/tail` | `sabi tail -q "service = checkout and status = error"` |
| `sabi topology` | Inspect service dependency nodes, error rates, and p50/p95/p99 | `sabi topology --since 15m` |
| `sabi services` | List distinct services observed in storage | `sabi services --since 15m` |
| `sabi alerts` | List configured alert rules and firing state | `sabi alerts` |
| `sabi status` | Show server `/healthz` and `/api/stats` summary | `sabi status` |
| `sabi version` | Print build version, commit, and timestamp | `sabi version` |

Pass `--addr` (`http://127.0.0.1:8080` by default) and `--json` on `query`, `trace`, `logs`, `metrics`, `diff`, `tail`, `topology`, `services`, `alerts`, or `status` for machine-readable output.

## SabiQL

SabiQL combines boolean span filters with an optional pipe aggregation or row limit:

```text
status = error and (service = checkout or duration >= 250ms) | p99(duration) by service
service ~ "pay" and trace_id = 0102030405060708090a0b0c0d0e0f10
| count() by service
```

- **Operators**: `=`, `!=`, `~` (substring contains), `>`, `>=`, `<`, `<=`, boolean `and`, `or`, `not`, parentheses `(...)`.
- **Aggregations**: `count()`, `sum(field)`, `avg(field)`, `min(field)`, `max(field)`, `p50(field)`, `p90(field)`, `p95(field)`, `p99(field)` with optional `by <field>`.
- **Pipe limit**: `| limit <n>`.

## Storage engine

- **Write path**: Dual active/flushing memtables paired with segmented WAL (`--wal-sync batch|always|off`).
- **Columnar segments**: Compressed blocks per column (`span.trace_id` ordered first within 4,096-span granules, followed by delta-of-delta timestamps/durations, dictionary strings, packed attributes, optional `span.events`/`span.links`, plus bloom + roaring bitmap indexes).
- **Streaming compaction**: Multi-level `k`-way merge deduplicating `(trace_id, span_id)` and streaming output granules with reference-counted reader reclamation.
- **Cold tier & S3**: Background age-based tiering (`--cold-tier-after`) to local filesystem or S3-compatible object stores (`--s3-bucket`, `--s3-region`, `--s3-endpoint`, `--s3-prefix`, `--s3-path-style`) using bounded-parallel byte-range reads (`max 16` workers), contiguous range batching (up to 4 MiB), and column projection for counts, percentile latencies, service lists, and topology graphs.

## Alerting

Pass `--alerts-config <path.json>` to `sabi serve` (see [deploy/alerts.example.json](deploy/alerts.example.json)):

- Supports SabiQL rules with `window`, `interval`, optional pending `for` duration, operators (`gt`, `gte`, `lt`, `lte`, `eq`, `neq`), and webhook notifications on `firing` / `resolved` transitions.
- Inspect live rule states at `GET /api/alerts`.

## HTTP & WebSocket API

- `GET /healthz` — returns `200 {"status":"ok"}` or `503 {"status":"degraded","error":...}`
- `GET /metrics` — Prometheus exposition format (`sabi_up`, ingest totals, storage segment/byte/compaction/tiering/WAL counters, tail hub, alert rule states, and Go runtime stats)
- `GET /api/stats` — segment counts, byte totals, ingest/compaction/tiering/WAL counters, tail subscribers
- `GET /api/search?q=...&start=...&end=...&limit=...` — SabiQL search & aggregations
- `GET /api/traces/{id}` — reconstructed trace tree (`?logs=1` or `?include_logs=1` attaches correlated logs)
- `GET /api/traces/{id}/logs` — trace-correlated logs across memtable, local, and cold tiers
- `GET /api/logs?service=...&severity=...&q=...&trace_id=...&start=...&end=...&limit=...` — indexed log search across memtable, local, and cold tiers
- `GET /api/metrics?name=...&service=...&start=...&end=...&limit=...` — metric point search across memtable, local, and cold tiers
- `GET /api/diff?base=...&target=...` — structural trace comparison
- `GET /api/topology?start=...&end=...` — service dependency graph with error rates and p50/p95/p99 latencies
- `GET /api/services` — distinct service names (column-projected)
- `GET /api/alerts` — rule evaluation statuses
- `GET /ws/tail?q=...` — real-time filtered span stream

## Deployment

- **Docker / Compose**: Build with [Dockerfile](Dockerfile) (`distroless/nonroot`, ports `8080`, `4317`, `4318`) or run `docker compose -f deploy/docker-compose.yml up`.
- **Kubernetes Helm**: Chart under [deploy/helm/sabi](deploy/helm/sabi/Chart.yaml) with single-writer `Recreate` deployment, persistent volume claim, `/healthz` probes, Prometheus `/metrics` scrape annotations and optional `ServiceMonitor`, S3 secret wiring (`SABI_S3_ACCESS_KEY` / `SABI_S3_SECRET_KEY`), and optional alerts ConfigMap.

## Verification & benchmarks

```sh
make vet
make test
make bench-cold
```

Benchmark methodologies, cold read-amplification results, span layout compaction experiments, and simulated object-store latency baselines are documented in [internal/storage/BENCHMARKS.md](internal/storage/BENCHMARKS.md).
