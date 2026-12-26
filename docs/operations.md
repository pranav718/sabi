# Operations: deployment, security, retention, upgrades, and recovery

## 1. Installation and packaging

### Build from source

Build a static `sabi` binary (`CGO_ENABLED=0`) into `bin/sabi`:

```sh
make build
```

Verify build metadata:

```sh
./bin/sabi version
```

### Reproducible release archives (`make release`)

Build stripped static tarballs for `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64` via [scripts/release.sh](../scripts/release.sh):

```sh
make release
```

Outputs are written atomically to `dist/` (override with `OUT_DIR=...`, `TARGETS=...`, `VERSION=...`, `COMMIT=...`, `DATE=...`, `SOURCE_DATE_EPOCH=...`):

- `sabi_<version>_<os>_<arch>.tar.gz`
- `SHA256SUMS`
- `release-sizes.json`

Verify checksums before extracting:

```sh
cd dist && sha256sum -c SHA256SUMS
# On macOS:
cd dist && shasum -a 256 -c SHA256SUMS
```

### Container image (`Dockerfile`)

[Dockerfile](../Dockerfile) builds `sabi` in `golang:1.27-alpine` with `-trimpath` and copies only the static binary into `gcr.io/distroless/static-debian12:nonroot`:

- Runs as UID/GID `65532:65532` (non-root, no shell).
- Declares volume `/var/lib/sabi` and ports `8080` (HTTP API/WS/metrics), `4317` (OTLP/gRPC), `4318` (OTLP/HTTP).
- Default command: `serve --data-dir=/var/lib/sabi --api-addr=0.0.0.0:8080 --otlp-grpc-addr=0.0.0.0:4317 --otlp-http-addr=0.0.0.0:4318`.

### Docker Compose

[deploy/docker-compose.yml](../deploy/docker-compose.yml) runs a persistent single-node `sabi` container with named volume `sabi-data:/var/lib/sabi` and mounts [deploy/alerts.example.json](../deploy/alerts.example.json) read-only at `/etc/sabi/alerts.json`:

```sh
docker compose -f deploy/docker-compose.yml up -d --build
```

Alert rule fields supported in `--alerts-config` JSON (`{"rules": [...]}`):

- Query threshold rule: `name`, `query` (SabiQL without `bucket()` or `join logs`), `condition` (`gt`, `gte`, `lt`, `lte`, `eq`, `neq`), `threshold` (finite float), optional `window` (default `5m`), `interval` (default `30s`), `for`, `webhook_url`, `labels`.
- Change detection rule: `name`, `change` (`slower`, `more_calls`, `new_call`, `new_error`), `window` (`1m` to `24h`, default `15m`), optional `interval`, `for`, `webhook_url`, `labels` (must omit `query`, `condition`, and `threshold`).

### Helm chart (`deploy/helm/sabi`)

[deploy/helm/sabi/values.yaml](../deploy/helm/sabi/values.yaml) configures a Kubernetes `Deployment` with:

- Single replica and `strategy.type: Recreate` (required because `sabi` holds an exclusive lock on `--data-dir`).
- Hardened security context (`runAsNonRoot: true`, `runAsUser: 65532`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`).
- Persistence enabled by default (`PersistentVolumeClaim`, `10Gi`); set `persistence.enabled=false` for `emptyDir`.
- `auth.existingSecret` (`SABI_AUTH_TOKEN`) and `tls.existingSecret` (`tls.crt` and `tls.key` mounted at `/etc/sabi-tls`, switching liveness/readiness probes and `ServiceMonitor` to `HTTPS`).
- Optional `alerts.enabled=true` ConfigMap and `metrics.serviceMonitor.enabled=true` (`monitoring.coreos.com/v1` `ServiceMonitor` scraping `/metrics` with Bearer token auth when configured).

To check persistence before a release, run the [Helm persistence smoke test](../.github/workflows/helm-smoke.yml) from GitHub Actions or use `gh workflow run helm-smoke.yml --ref main`. The workflow installs the chart in a temporary kind cluster, sends a checkout trace over OTLP/HTTP, and deletes the pod. It checks that the replacement pod becomes healthy, mounts the same volume, and returns the same 13 spans.

## 2. Security

### Authentication

Configure a shared bearer token with `SABI_AUTH_TOKEN` or `--auth-token`:

```sh
export SABI_AUTH_TOKEN="replace-with-random-secret"
sabi serve --data-dir /var/lib/sabi
```

- `--auth-token` takes precedence over `SABI_AUTH_TOKEN`. Pass `--auth-token=""` to disable authentication even if `SABI_AUTH_TOKEN` is set in the environment.
- Tokens are verified via constant-time SHA-256 digest comparison (`internal/auth/bearer.go`) and are never printed in startup logs or error responses.
- `GET /healthz` is intentionally **unauthenticated** so load-balancer and Kubernetes probes work without credentials. It returns HTTP `200` (`{"status":"ok"}`) or HTTP `503` (`{"status":"degraded","error":"..."}`).
- When authentication is enabled, every other endpoint enforces `Authorization: Bearer <token>`:
  - HTTP API (`/api/*`), Prometheus exposition (`GET /metrics`), and live tail (`GET /ws/tail`) reject missing/invalid tokens with HTTP `401` and `WWW-Authenticate: Bearer`.
  - OTLP/HTTP (`/v1/traces`, `/v1/logs`, `/v1/metrics`) rejects missing/invalid tokens with HTTP `401`.
  - OTLP/gRPC (`TraceService`, `LogsService`, `MetricsService`) rejects missing/invalid metadata with gRPC `Unauthenticated`.

### TLS

Pass both `--tls-cert` and `--tls-key` (PEM files) to enable TLS (minimum version TLS 1.2) across all three listeners (`--api-addr`, `--otlp-grpc-addr`, `--otlp-http-addr`):

```sh
sabi serve --data-dir /var/lib/sabi --tls-cert /etc/sabi-tls/tls.crt --tls-key /etc/sabi-tls/tls.key
```

Sabi validates both files before opening `--data-dir` and exits immediately if either file is missing or invalid.

## 3. Storage, durability, and retention

Sabi writes data into `--data-dir` (default `.sabi`), locked with a non-blocking exclusive `flock`. Only one writer process may open a given `--data-dir` at a time. Inside `--data-dir`, Sabi maintains:

- `wal/`: append-only WAL segments (`--wal-segment-size`, default `33554432` = `32 MiB`)
- `segments/`: Zstd-compressed columnar segments (`sabicol/v1`, `4,096`-row granules) and inverted indexes
- `MANIFEST`: CRC32-protected engine metadata, segment list, `store_id`, catalog generation, and `pending_cold_deletes`

### WAL durability modes (`--wal-sync`)

| Mode | Behavior | Crash tradeoff |
| --- | --- | --- |
| `batch` (default) | Buffers writes and schedules periodic `fsync` every `--wal-sync-interval` (default `10ms`), plus explicit `fsync` on WAL segment rotation and close | Acknowledged writes since the last completed `fsync` can be lost on crash; the interval is a scheduling target, not a hard upper bound under slow disk syncs |
| `always` | Calls `fsync` before acknowledging every OTLP write batch | Zero acknowledged loss on process crash; lower throughput |
| `off` | Skips per-write and periodic `fsync` (WAL segment rotation and graceful close still call `fsync`) | No crash durability guarantee for writes buffered before rotation or close |

### Flush and compaction

- Memtable flushes trigger at `--flush-bytes` (default `16777216` = `16 MiB`) or `--flush-interval` (default `30s`).
- Background maintenance runs every `--maintenance-interval` (default `30s`) unless `--disable-compaction` is set.
- Compaction merges `--compaction-min-segments` (`4`) to `--compaction-max-batch` (`8`) segments up to `--compaction-max-level` (`3`), subject to a bounded `128 MiB` / `4 Mi` row input budget per batch, and splits oversized metric attribute blocks across output segments.

### Retention (`--retention` and `--max-disk-bytes`)

- `--retention <duration>` (e.g. `168h`): expires both local and cold segments whose `MaxTime` is older than `now - retention`. `0` disables time-based expiration.
- `--max-disk-bytes <bytes>`: deletes the oldest non-compacting local segments (sorted by `MaxTime`, then segment ID) when total local segment bytes exceed the threshold. It applies only to local segments (`segments/`); it does not delete WAL files or cold object-store segments. `0` disables the cap.

## 4. Cold tiering and serverless archives

### Tiering to local or S3 object storage

Enable cold tiering by setting `--cold-tier-after` (`> 0`) and one object-store destination:

- Local directory (must not overlap `--data-dir`):

  ```sh
  sabi serve --data-dir /var/lib/sabi --cold-tier-after 1h --cold-store-dir /var/lib/sabi-cold
  ```

- S3 or S3-compatible object store:

  ```sh
  export SABI_S3_ACCESS_KEY="..."
  export SABI_S3_SECRET_KEY="..."
  sabi serve \
    --data-dir /var/lib/sabi \
    --cold-tier-after 1h \
    --s3-bucket my-observability-bucket \
    --s3-region us-east-1 \
    --s3-prefix prod/sabi
  ```

  For custom S3-compatible endpoints (such as MinIO or R2), pass `--s3-endpoint https://...` and `--s3-path-style` if needed. Sabi checks `SABI_S3_ACCESS_KEY` / `SABI_S3_SECRET_KEY` first, then falls back to `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (both keys of the chosen pair must be set).

When cold tiering is enabled (`--cold-tier-after > 0`), `sabi serve` automatically enables versioned catalog publishing (`PublishCatalog: true`, retaining up to `16` catalog generations). Each publication writes an immutable catalog (`stores/<store_id>/catalog/versions/v-<gen>.json`), a checksummed version pointer (`v-<gen>.ptr.json`), and updates `stores/<store_id>/catalog/CURRENT`.

### Serverless queries with `--archive`

`sabi query`, `sabi trace`, `sabi logs`, and `sabi metrics` support `--archive` to query cold storage directly without a running `sabi serve` process:

```sh
# Local cold store
sabi query 'status=error | count() by service' --archive /var/lib/sabi-cold
sabi trace <trace-id> --archive /var/lib/sabi-cold --logs

# S3 cold store
export SABI_S3_ACCESS_KEY="..."
export SABI_S3_SECRET_KEY="..."
sabi query 'service=web | bucket(1m) p95(duration)' --since 24h \
  --archive s3://my-observability-bucket/prod/sabi \
  --s3-region us-east-1
```

Notes for `--archive`:

- Pass `--store-id <id>` if multiple Sabi instances share the same bucket/prefix (`--archive` auto-discovers when exactly one store is present).
- `--archive` cannot be combined with `--addr` or `--auth-token`.
- Commands that require a live server (`explain`, `diff`, `changes`, `services`, `topology`, `alerts`, `status`, `tail`, `mcp`) do not accept `--archive`.

## 5. Opt-in summarized archives and rollback

Sabi supports opt-in summarized cold archives and generation rollback through the Go `internal/storage` package API (`storage.BuildSummarizedArchive`, `storage.RollbackArchiveCatalog`, `storage.RollbackArchiveCatalogAt`). There is no `sabi` CLI subcommand to build or roll back summaries today.

How summarized archives work:

1. `storage.BuildSummarizedArchive` reads an unsummarized cold catalog, stitches traces across segments, classifies traces against a reference window (`ReferenceProfile`), and retains 100% of protected traces (errors, slow traces, rare routes/shapes, and orphan/ambiguous traces) plus optional sampled routine traces (`RoutineSampleRate`).
2. Before dropping routine traces inside `[WindowStart, WindowEnd]`, it writes exact per-minute counts/sums/min/max and log-scale duration histogram bins (`ArchiveSummary`, default `RelError = 0.05`) into a distinct target store/generation (`ArchiveCatalogSummaryVersion = 2`) without mutating the source archive.
3. Queries over summarized archives behave as follows:
   - Non-aggregate span searches (including attribute filters such as `tenant.id=1`) return HTTP `200` over the retained spans with `"summarized": true` and `summary_window`.
   - Aggregations over `service`, `name`, `route`, and `status` (`count`, `sum`, `avg`, `min`, `max`, `p50`/`p90`/`p95`/`p99`, and `bucket(...)` at `1m` multiples aligned with summarized minute boundaries) combine summary buckets with retained spans, marking responses with `"summarized": true` and `summary_window`. Percentile queries set `"approximate": true`, `[low, high]` bounds, and `max_rel_error` whenever summary histogram bins contribute (a percentile matching only retained spans remains exact without approximate bounds).
4. Guarded lookups and unsupported summarized queries fail cleanly instead of returning silent miscounts:
   - Known omitted trace IDs (exact set up to `65,536` IDs) return HTTP `410 Gone` (`storage.ErrTraceSummarized`).
   - When omitted IDs exceed `65,536` (`OmittedCapped: true`), missing traces return HTTP `404` (`storage.ErrTraceUncertainInSummary`).
   - Unsupported summarized aggregations (such as arbitrary attribute filters like `tenant.id=1 | count()`, or partial-minute windows that split a summarized minute), blocked log joins, `/api/logs` (when overlapping summary windows dropped logs), or `/api/topology` and `/api/changes` over summarized windows return HTTP `422` (`storage.ErrSummaryQueryUnsupported`).
5. `storage.RollbackArchiveCatalog(ctx, store, storeID, targetGen)` (or `RollbackArchiveCatalogAt`) validates the historical catalog, its `.ptr.json` CRC32 checksum, expiration, summary object (if present), and all referenced cold segments before atomically switching `CURRENT` back to `targetGen`.

## 6. Upgrades and crash recovery

### On-disk and catalog upgrades

- **Pre-granule segments**: `SegmentReader` and `ColdSegmentReader` read older v1 segments (`granules == 0`) alongside `4,096`-row granuled segments until background compaction rewrites them. Segment ID mismatches between `MANIFEST` (or directory layout) and segment headers are rejected on open.
- **Pre-P19 catalogs**: before overwriting `CURRENT`, Sabi's `preserveCurrentArchivePointer` backfills a versioned `.ptr.json` object for any legacy catalog that only wrote `v-<gen>.json` and `CURRENT`, keeping older generations rollback-verifiable.
- **Restart sequence**: because `--data-dir` holds an exclusive `flock`, stop the running `sabi serve` process (`SIGTERM`, graceful shutdown waits up to 10s for listeners and closes storage) before launching the upgraded binary against the same directory.

### Crash recovery and verification

On startup, `storage.Open` loads `MANIFEST` (reconstructing a manifest from existing segment directories only when `MANIFEST` is absent; a corrupt `MANIFEST` fails startup with `ErrCorruptManifest`), replays WAL records past `MANIFEST.MaxLSN` into the memtable, cleans leftover `.tmp` files, and marks dirty catalog state so background maintenance (or explicit `PublishArchiveCatalog` and `EnforceRetention` calls) reconciles the catalog and drains `pending_cold_deletes` safely (skipping any object still referenced by `CURRENT`).

Verify recovery and shutdown behavior locally:

```sh
# Short PR suite (includes short recovery & soak profiles)
make test-short

# Full 200-kill recovery profile across write, flush, compaction, and tiering
make test-recovery-full RECOVERY_REPORT=/tmp/sabi-recovery-200.json
```

See [internal/storage/RECOVERY_SOAK.md](../internal/storage/RECOVERY_SOAK.md) for report schemas and fault-injection tests. Note that `SIGKILL` tests process crash recovery across `fsync` / WAL / manifest boundaries; it does not simulate kernel panics or hardware power loss across un-flushed disk write caches.
