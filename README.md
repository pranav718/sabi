# Sabi

Single-binary, zero-config OpenTelemetry observability and columnar storage engine in Go.

[Getting started](#getting-started) · [Checkout demo](#checkout-demo) · [Architecture](#architecture) · [Commands](#commands) · [Benchmarks](#benchmarks) · [Operations](#operations) · [Limits](#limits)

Sabi compiles into one static binary (`CGO_ENABLED=0`) with zero external runtime dependencies. It ingests OpenTelemetry traces, logs, and metrics over OTLP/gRPC (`:4317`) and OTLP/HTTP (`:4318`, protobuf and JSON), writes to a write-ahead log and Zstd-compressed columnar segments (`sabicol/v1`) with Roaring bitmap / Bloom / inverted indexes, and optionally tiers older segments to S3 or local object storage with versioned catalogs.

Sabi has no built-in web UI. You inspect telemetry from the terminal (`sabi tail -i`, `sabi trace`, `sabi explain`, `sabi diff`, `sabi query`, `sabi changes`), over the HTTP/JSON API and `/metrics`, in CI (`sabi run` / `sabi check`), or through a read-only stdio MCP server (`sabi mcp`).

## Getting started

Build `sabi` and the stdlib-only checkout demo from source, then run in an empty directory:

```sh
DEMO_DIR=$(mktemp -d /tmp/sabi-demo.XXXXXX)
echo "DEMO_DIR=$DEMO_DIR"
CGO_ENABLED=0 go build -o "$DEMO_DIR/sabi" ./cmd/sabi
CGO_ENABLED=0 go build -o "$DEMO_DIR/checkout-demo" ./examples/checkout-demo
cd "$DEMO_DIR"
export PATH="$DEMO_DIR:$PATH"

sabi serve --data-dir .sabi
```

In a second terminal (export the printed `DEMO_DIR` and add it to `PATH`), send the checkout workload:

```sh
export PATH="<DEMO_DIR>:$PATH"
checkout-demo
```

`checkout-demo` generates random trace IDs on each run and prints ready-to-run commands. Sample output from one run:

```text
Sent checkout demo telemetry to http://127.0.0.1:4318:
  baseline (7 traces, 1 db call each): 30803d087259aa6bf4410747357c822d .. ee7cecbf5b0aa273b5a0c6af3c135190
  unchanged (1 db call):               fc370565b3a24cf95f6bc3706f73d3fd
  n+1 regression (12 db calls + log):  51a46459be9a6036364fb2ff2d240666
  slow db call (230ms + retry event):  1e755fdeb2a486dd36820da4685fa97c

Run these commands:
  sabi explain 51a46459be9a6036364fb2ff2d240666
  sabi explain 1e755fdeb2a486dd36820da4685fa97c
  sabi explain 51a46459be9a6036364fb2ff2d240666 --against fc370565b3a24cf95f6bc3706f73d3fd
  sabi trace 51a46459be9a6036364fb2ff2d240666 --logs
  sabi trace 1e755fdeb2a486dd36820da4685fa97c
  sabi query 'service=web | bucket(1m) count()' --since 15m
  sabi changes --window 15m
```

Run the first printed `sabi explain` command with your generated N+1 trace ID to compare it against its automatic 15-minute healthy baseline:

```sh
sabi explain <nplus1-trace-id>
```

Sample output:

```text
trace=51a46459be9a6036364fb2ff2d240666 elapsed=128.00ms against=fc370565b3a24cf95f6bc3706f73d3fd reference=29.00ms
baseline: 8 healthy, 0 excluded, window=15m0s median=29.00ms
OPERATION             CALLS        SUM                CHILDREN  UNCOVERED  SPAN
web / POST /checkout  1            29.00ms->128.00ms  108.00ms  20.00ms    27ad47c84b05f2a6
  db / SELECT order   1->12 (+11)  9.00ms->108.00ms   0ns       108.00ms   f5da43c41b74b40a (+11)
```

Gate N+1 call-count regressions without running `sabi serve` using `sabi run` and `sabi check` (`sabi check` exits with status `2` when `--fail-on extra-calls` triggers):

```sh
sabi run --out before.json --workload checkout --protocol http/json -- checkout-demo --mode=baseline
sabi run --out after.json  --workload checkout --protocol http/json -- checkout-demo --mode=nplus1
sabi check before.json after.json --fail-on extra-calls
```

```text
workload=checkout roots=1 spans=2->13
11 extra calls, 0 new errors, 0 missing operations
40e1bb41d381384e7732ff6d487370e1 calls=1->12 (+11) errors=0->0 total=9.00ms->108.00ms
failed: extra-calls
```

## Checkout demo

See [docs/checkout-demo.md](docs/checkout-demo.md) for the full walkthrough covering `sabi explain`, `sabi trace --logs`, `sabi query`, `sabi changes`, `sabi tail -i`, `sabi run`/`check`, `sabi mcp` (the 4 read-only MCP tools), and troubleshooting.

Source: [examples/checkout-demo/main.go](examples/checkout-demo/main.go) and [examples/checkout-demo/main_test.go](examples/checkout-demo/main_test.go).

## Architecture

```text
  OTLP/gRPC (:4317) ----+
  OTLP/HTTP (:4318) ----+--> Normalize + Bearer Auth + TLS
                             |
                             +--> Live PubSub Hub (/ws/tail, sabi tail -i)
                             |
                             v
                        WAL (always | batch | off)
                             |
                             v
                        Memtable (flush on bytes / interval)
                             |
                             v
                Local Columnar Segments (sabicol/v1, 4,096-row granules)
                + Inverted Indexes (Roaring bitmaps, Bloom, tokenizers)
                             |
                             +--> Bounded Compaction + Local Retention
                             |
                             v
                Cold Tier (S3 or local dir) + Versioned Catalogs
                (v-<gen>.json, v-<gen>.ptr.json, CURRENT)
                             |
          +------------------+------------------+
          |                                     |
          v                                     v
  sabi serve HTTP API (:8080)          Serverless CLI (--archive)
  /api/*, /metrics, /healthz           query, trace, logs, metrics
          |
          +--> CLI (explain, trace, diff, query, changes, topology, alerts)
          +--> Read-only MCP over stdio (sabi mcp)

  Standalone CI path (no sabi serve):
    sabi run --out <file> -- <cmd>  -->  ephemeral OTLP listener  -->  sabi check
```

## Commands

| Command | Mode | Purpose |
| --- | --- | --- |
| `sabi serve` | Daemon | Run OTLP/gRPC, OTLP/HTTP, HTTP API, WebSocket tail, alert rules, and storage |
| `sabi trace <trace-id>` | Live / `--archive` | Print ASCII span waterfall, span events/links, and optional `--logs` |
| `sabi explain <trace-id>` | Live | Compare span counts/timings against automatic 15m healthy baseline or `--against` |
| `sabi diff <base> <target>` | Live | Compare two traces structurally and show operation latency deltas |
| `sabi query [SabiQL]` | Live / `--archive` | Filter spans, compute `bucket()`/percentiles/aggregations, or `join logs on trace_id` |
| `sabi changes` | Live | Compare two completed windows for `slower`, `more_calls`, `new_call`, `new_error` |
| `sabi tail` | Live | Stream live spans (`-i` interactive TUI, `--json`, `-q` SabiQL filter) |
| `sabi run` | Standalone | Wrap a command with an ephemeral OTLP receiver and write anonymized run summary |
| `sabi check <before> <after>` | Standalone | Compare two `sabi run` captures (`--fail-on extra-calls\|new-errors\|missing-coverage`) |
| `sabi logs` | Live / `--archive` | Query logs by `--service`, `--severity`, `-q` body substring, or `--trace` |
| `sabi metrics` | Live / `--archive` | Query metrics by `--name`, `--service`, and `--since` |
| `sabi services` | Live | List distinct services seen in `--since` window |
| `sabi topology` | Live | Compute service nodes, edges, RPS, error rates, and p50/p95/p99 |
| `sabi alerts` | Live | Show configured alert rule states (`ok`, `pending`, `firing`) |
| `sabi status` | Live | Inspect `/healthz` and `/api/stats` (segment counts, bytes, compactions, WAL syncs) |
| `sabi mcp` | Live | Serve 4 read-only MCP tools (`search_spans`, `get_trace`, `explain_trace`, `recent_changes`) over stdio |
| `sabi version` | Local | Print version, git commit, and build timestamp |

## Benchmarks

Measured on Apple M2 (8 CPUs, `darwin/arm64`) with `Go 1.27.4` using `make bench-replay PROFILE=small > /tmp/sabi-small.json` (`100,000` spans/config, `1,000` spans/batch, `4` spans/trace, `1%` error roots, reopened and verified per span):

| Protocol | WAL sync | Ingest throughput | Indexed segment bytes | Compression (vs OTLP protobuf) | Total disk (incl. WAL) |
| --- | --- | ---: | ---: | ---: | ---: |
| `http` | `off` | 1,048,180 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |
| `http` | `batch` | 865,507 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |
| `http` | `always` | 200,448 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `off` | 976,263 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `batch` | 429,870 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |
| `grpc` | `always` | 245,412 spans/s | 1,243,230 B | 6.18x | 13,471,232 B |

Caveats: the small replay finishes before triggering background compaction (`compactions_during_ingest=0`), runs sender and engine in one process over loopback, and uses repeating checkout IDs/names. See [docs/benchmarks.md](docs/benchmarks.md) for cold parallel read latencies, P14/P15 retention numbers, cross-stack `bench-compare` details, release sizes, and measurement limits.

## Operations

- [docs/checkout-demo.md](docs/checkout-demo.md): end-to-end checkout walkthrough, MCP setup, and troubleshooting
- [docs/benchmarks.md](docs/benchmarks.md): verified benchmarks, release binary sizes, and measurement boundaries
- [docs/operations.md](docs/operations.md): installation, `make release`, Docker/Compose, Helm, auth/TLS, retention, cold tiering, summarized archives, upgrades, and crash recovery
- [internal/storage/BENCHMARKS.md](internal/storage/BENCHMARKS.md): cold trace layouts and parallel object-store reads
- [internal/bench/REPLAY.md](internal/bench/REPLAY.md): OTLP replay methodology and S3 opt-in
- [internal/bench/COMPARE.md](internal/bench/COMPARE.md): pinned Sabi vs Grafana `otel-lgtm` vs SigNoz comparison harness
- [internal/storage/RECOVERY_SOAK.md](internal/storage/RECOVERY_SOAK.md): 200-kill recovery profile and 1-hour mixed-load soak
- [deploy/docker-compose.yml](deploy/docker-compose.yml) and [deploy/helm/sabi/values.yaml](deploy/helm/sabi/values.yaml): container and Kubernetes deployments

## Limits

- **Single-node only**: `sabi serve` takes a non-blocking exclusive `flock` on `--data-dir`. There is no replication, consensus, or multi-node query fan-out.
- **No built-in web UI**: inspection uses the CLI, `sabi tail -i`, JSON HTTP endpoints, Prometheus `/metrics`, or `sabi mcp`.
- **Ingest and model caps**: OTLP/HTTP request bodies and OTLP/gRPC messages are capped at `16 MiB`; individual spans/logs/metrics cap strings at `1 MiB`, attributes at `1,024`, span events at `4,096`, and span links at `1,024`.
- **Query and analysis caps**: `/api/search` returns up to `10,000` rows (`100` by default); `join logs on trace_id` covers up to `100` distinct traces from the first `1,000` selected spans and `1,000` logs; `sabi explain` handles up to `4,096` spans and requires at least `3` earlier healthy samples in the preceding 15 minutes for automatic baselines; `sabi changes` scans up to `65,536` spans and requires `10` complete requests per route in each window.
- **Durability boundaries**: default `--wal-sync=batch` targets a `10ms` background `fsync` interval (not a hard upper bound under slow disk syncs), so acknowledged writes since the last completed `fsync` can be lost on crash; `SIGKILL` tests verify WAL/manifest recovery against the OS page cache rather than kernel panics or un-flushed disk write caches.
- **Summarized archives are a Go package API today**: `storage.BuildSummarizedArchive` and `RollbackArchiveCatalog` do not yet have CLI subcommands; exact trace lookups for dropped routine traces return HTTP `410` (or `404` once omitted IDs exceed the `65,536`-entry exact set).
