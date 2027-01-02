# Sabi

Sabi is an OpenTelemetry backend you can run on your laptop or a single server. It stores traces, logs, and metrics on disk. The server, CLI, and columnar storage engine ship in one Go binary.

**Why did checkout go from 29 ms to 128 ms?** In the demo, `sabi explain` shows that the app ran the same 9 ms database query 12 times instead of once. Those 11 extra calls cost 99 ms. Run `sabi check` in CI to catch that regression.

## Contents

- [Quickstart](#quickstart) · [Live tail](#live-tail) · [CI checks](#ci-checks)
- [Connect an app](#connect-your-app) · [Queries](#queries) · [HTTP API](#http-api) · [MCP](#mcp)
- [Architecture](#architecture) · [Durability](#durability) · [Archives](#retention-and-archives)
- [Deploy](#deployment) · [Auth and TLS](#authentication-and-tls) · [Alerts](#alerts) · [Recovery](#upgrades-and-recovery)
- [Benchmarks](#benchmarks) · [Limits](#limits) · [Troubleshooting](#troubleshooting)

## Quickstart

**1. Install Sabi** (macOS or Linux, prebuilt binary with SHA-256 verification):

```sh
curl -fsSL https://raw.githubusercontent.com/pranav718/sabi/main/install.sh | sh
```

Or build from source (requires Go 1.27.4+):

```sh
git clone https://github.com/pranav718/sabi.git
cd sabi
CGO_ENABLED=0 go build -o ./bin/ ./cmd/sabi ./examples/checkout-demo
```

**2. Run the instant checkout demo** (one command, one terminal, zero setup):

```sh
sabi demo
```

`sabi demo` runs ten synthetic checkouts in an ephemeral local store and explains why `POST /checkout` jumped from `29 ms` to `128 ms` (`1->12 (+11)` calls on `db / SELECT order`). Add `--serve` to keep the demo API running on `127.0.0.1:8080` so you can run `sabi explain`, `sabi query`, or `sabi tail -i` against it.

<details>
<summary>Two-terminal walkthrough with the standalone checkout-demo generator</summary>

**Terminal 1** · Start the server (writes to `.sabi/`, API on `:8080`, OTLP on `:4318` / `:4317`):

```sh
./bin/sabi serve
```

**Terminal 2** · Send ten checkouts from the standalone [checkout demo](examples/checkout-demo/main.go):

```sh
export PATH="$PWD/bin:$PATH"
checkout-demo --otlp-http http://127.0.0.1:4318
```

The demo prints commands with fresh trace IDs. Run `sabi explain` (with no trace ID to inspect the slowest recent request, or pass an explicit ID). Compare the call count and total time on the `db / SELECT order` row.

</details>

| Checkout | Total | DB calls | DB time |
| --- | ---: | ---: | ---: |
| Typical | 29 ms | 1 | 9 ms |
| Repeated queries | 128 ms | 12 | 108 ms |
| Slow query | 250 ms | 1 | 230 ms |

Run the two `sabi trace` commands next. The one with `--logs` shows a warning from the app about the 12 queries. The other shows a `retry` event halfway through the 230 ms call.

<details>
<summary>Where does the 29 ms baseline come from?</summary>

`sabi explain` looks back 15 minutes for complete, error-free requests with the same root service and operation. With at least three matches, it picks a trace near the median duration. In a fresh demo, eight checkouts qualify for the first comparison.

Use the printed `--against` command to pick your own reference. For a side-by-side comparison, run `sabi diff <unchanged-id> <n+1-id>` with the IDs from the demo.

```text
OPERATION             COUNT  AVG                DELTA     ERRORS
web / POST /checkout  1->1   29.00ms->128.00ms  +99.00ms  0->0
  db / SELECT order   1->12  9.00ms->9.00ms     +99.00ms  0->0
```

The average query still takes 9 ms. The 11 extra queries account for the entire 99 ms increase.

</details>

## Live tail

Open a third terminal in the repo and run `./bin/sabi tail -i`. When you see `Waiting for spans`, run the demo again in terminal 2.

Press `/`, type `checkout`, and press `Enter`. Use the arrow keys to select the 128 ms request.

![Sabi live tail filtered to ten checkout requests. The cursor points to the 128 ms request.](docs/images/tail.png)

Press `Enter` again to open the trace. Each bar shows when a span ran. The 12 short bars step across the screen because the database calls ran one after another.

![Trace waterfall with twelve successive 9 ms SELECT order spans. The explanation below reports 11 extra calls.](docs/images/trace.png)

Press `Esc` to go back, `Space` to resume, or `q` to quit. For a script, use `sabi tail --json -q 'service=web' -n 10` to print the next ten matching spans.

## CI checks

`sabi run` starts a temporary OpenTelemetry receiver, points the child process at it, and saves a summary. It works without `sabi serve`. The command you wrap must already export telemetry.

Run this example in terminal 2. The last command **should fail** with exit code `2` and report `11 extra calls`.

```sh
sabi run --out bin/before.json --workload checkout \
  --protocol http/json -- \
  checkout-demo --mode=baseline

sabi run --out bin/after.json --workload checkout \
  --protocol http/json -- \
  checkout-demo --mode=nplus1

sabi check bin/before.json bin/after.json \
  --fail-on extra-calls
```

In CI, capture the same test on the base and proposed revisions. Use the same `--workload` label and the same number of root spans. Repeat `--fail-on` to check for `new-errors` or `missing-coverage` as well. Timing changes alone never fail a check.

## Connect your app

The fastest way locally is `sabi dev`: it starts Sabi, wires the [OTLP environment variables](https://opentelemetry.io/docs/languages/sdk-configuration/otlp-exporter/) into your app automatically, and leaves the query API on `http://127.0.0.1:8080`.

```sh
sabi dev -- npm run dev
# In another terminal, explain the slowest recent request (no trace ID needed):
sabi explain
```

Or run `sabi serve` separately and set these variables in your app's environment:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
```

Send a request to your app, then run `sabi services --since 15m` to see which services sent spans.

| Protocol | Default address | Use |
| --- | --- | --- |
| OTLP over HTTP | `127.0.0.1:4318` | Protobuf or JSON |
| OTLP over gRPC | `127.0.0.1:4317` | Protobuf |
| HTTP API | `127.0.0.1:8080` | Queries and live tail |

If your exporter needs a separate HTTP URL for each signal, append `/v1/traces`, `/v1/logs`, or `/v1/metrics` to the base URL.

**Sending from a hosted app (Vercel, Railway, staging) or sharing a trace:**

```sh
sabi serve --tunnel          # opens a bearer-protected HTTPS OTLP ingest URL to your local Sabi
sabi share                   # redacts secrets locally and publishes a 14-day waterfall link (--dry-run to preview)
```

Both use a dedicated, self-hostable `sabi-relay` companion ([deploy/relay/README.md](deploy/relay/README.md)); all live telemetry storage stays on your machine.

## Queries

`sabi query` takes a SabiQL expression. Start with a span filter. Add `|` inside the quotes to group the matches, count them over time, or find their logs.

```sh
sabi query 'service=web duration>100ms' --since 15m
sabi query 'service=db | count() by name' --since 15m
sabi query 'service=web | bucket(1m) count()' --since 15m
sabi query 'service=web | join logs on trace_id' --since 15m
```

The first query finds both slow checkouts. The last one finds the warning even if you don't know the trace ID.

| What do you want to know? | Command |
| --- | --- |
| Which services call each other? | `sabi topology --since 15m` |
| Which routes slowed down or made new calls? | `sabi changes --window 15m` |
| What warnings did the app log? | `sabi logs --severity warn --since 15m` |
| Which metric points did the app export? | `sabi metrics --since 15m` |
| Is the server healthy? How much data is on disk? | `sabi status` |

`sabi changes` compares two completed windows. Each route needs ten complete requests in **each** window. Expect `changes=0` after the demo. The demo only sends traces and a log, so the metrics list will be empty.

### HTTP API

Count the stored `web` spans from a script. A single demo run on an empty server gives `"matched":10`.

```sh
curl -fsSG http://127.0.0.1:8080/api/search \
  --data-urlencode 'q=service=web | count()'
```

Pass `start` and `end` in Unix nanoseconds to narrow the search. The [API routes](internal/api/server.go) also let you retrieve a whole trace by ID.

| GET endpoint | Result |
| --- | --- |
| `/api/traces/{id}` | Span tree |
| `/api/traces/{id}/explain` | Timing and call counts |
| `/api/traces/{id}/logs` | Logs for that trace |
| `/api/metrics` | Metric points your app sent |
| `/metrics` | Sabi's own Prometheus metrics |
| `/healthz` | HTTP 200 if healthy, 503 if degraded |

### MCP

Configure Sabi's read-only MCP server automatically for Claude Code, Cursor, or Codex:

```sh
sabi mcp install --client claude   # or: cursor, codex, generic
```

Or paste the snippet into any stdio MCP client using the absolute path to your binary:

```json
{
  "mcpServers": {
    "sabi": {
      "command": "/absolute/path/to/sabi/bin/sabi",
      "args": ["mcp", "--addr", "http://127.0.0.1:8080"]
    }
  }
}
```

The four tools are read-only. Try asking the agent to find checkouts over 100 ms with `search_spans`, inspect one with `get_trace`, and compare it with `explain_trace`. Use `recent_changes` to compare traffic across windows.

## Architecture

![Sabi writes incoming telemetry to a write-ahead log and memory, then flushes it to local segments. Queries read memory, local segments, and an optional archive. Live spans stream over WebSocket.](docs/images/architecture.png)

1. **Receive a batch.** Sabi [decodes OTLP](internal/ingest), appends the records to the write-ahead log (WAL), and adds them to an in-memory table. After a successful write, Sabi sends new spans to live tail subscribers.
2. **Write a segment.** By default, Sabi flushes the table at 16 MiB or every 30 seconds. The [segment writer](internal/storage/segment_writer.go) groups up to 4,096 rows at a time and compresses the columns with Zstandard. Background compaction merges smaller segments.
3. **Answer a query.** Recent writes are searchable before the next flush. On disk, a [bitmap index](internal/index/segment_index.go) can identify rows that match `service=web`. A query for the 95th percentile can then [read durations](internal/storage/projection.go) without loading every span attribute.

### Durability

Choose when Sabi asks the operating system to sync the WAL to disk.

| `--wal-sync` | When Sabi calls `fsync` | What a successful export means |
| --- | --- | --- |
| `batch` (default) | Targets a 10 ms interval | A crash can lose writes since the last completed sync. Slow disks can extend this window. |
| `always` | Before acknowledging a batch | The sync completed before the sender got a response. |
| `off` | On WAL rotation and clean shutdown | The write can still be buffered. |

### Retention and archives

By default, Sabi keeps data on local disk without an age or size limit. With archiving enabled, Sabi moves a whole segment once its **newest** record passes the age threshold. A recent span can keep older spans in the same segment on local disk.

To try this with fresh data, stop the demo server with `Ctrl+C`. In terminal 1, start a separate store with short intervals for the demo.

```sh
./bin/sabi serve --data-dir ./data/live \
  --cold-store-dir ./data/archive \
  --cold-tier-after 5s \
  --flush-interval 1s --maintenance-interval 1s
```

In terminal 2, run `checkout-demo` again. Check `sabi status` until `cold` is at least 1. Stop the server and count the archived checkouts. A single demo run gives ten.

```sh
sabi query 'service=web | count()' --archive ./data/archive
```

While running, the server searches both local and archived data. Use `--archive` with `query`, `trace`, `logs`, or `metrics` to read only the archive. If several stores share a location, select one with `--store-id`.

Enable these options only if you want Sabi to delete older records.

- `--retention 168h` deletes whole segments once their newest record is over seven days old. This includes archived segments.
- `--max-disk-bytes` removes the oldest local segments first. WAL files and archived objects fall outside this cap.

<details>
<summary>Use S3 instead of a local archive</summary>

Set `SABI_S3_ACCESS_KEY` and `SABI_S3_SECRET_KEY` in the environment. Substitute your bucket, prefix, and region in both commands.

```sh
sabi serve --data-dir ./data/server --cold-tier-after 1h \
  --s3-bucket my-bucket --s3-prefix prod/sabi --s3-region us-east-1
```

```sh
sabi query 'service=web | count()' --archive s3://my-bucket/prod/sabi \
  --s3-region us-east-1
```

For S3-compatible stores, set `--s3-endpoint` and, if needed, `--s3-path-style`. Keep the same store configuration when you restart the server.

</details>

<details>
<summary>What changes in a summarized archive?</summary>

The [Go storage package](internal/storage/archive_summary.go) can build a separate archive that keeps individual traces for errors, slow requests, and rare operations. It records minute-by-minute totals and duration histograms before dropping routine traces. Regular tiering keeps the original traces.

Supported counts stay exact. Percentile estimates include lower and upper bounds. Looking up a known omitted trace returns HTTP 410. After the list of omitted IDs reaches its 65,536-entry limit, some missing IDs can return 404 instead. Summary creation and catalog rollback are only available through Go.

</details>

## Deployment

Only one server can use a data directory at a time. Stop any server using the same ports before trying another deployment.

**Local binary** · Build Sabi from the repo root and choose where to keep its data.

```sh
make build
./bin/sabi version
./bin/sabi serve --data-dir ./data/server
```

To package binaries for Linux and macOS on amd64 and arm64, run `make release`. It writes archives and `SHA256SUMS` to `dist/`.

**Docker Compose** · The [Compose file](deploy/docker-compose.yml) publishes three ports on [all host interfaces by default](https://docs.docker.com/engine/network/port-publishing/#setting-the-default-bind-address-for-containers) without authentication. For local access, prefix each port mapping with `127.0.0.1:` before starting the container, as in `"127.0.0.1:8080:8080"`.

```sh
docker compose -f deploy/docker-compose.yml up -d --build
curl -fsS --retry 5 --retry-connrefused http://127.0.0.1:8080/healthz
```

Run `docker compose -f deploy/docker-compose.yml down` to stop the container and keep the `sabi-data` volume.

**Kubernetes** · Build an image with the [Dockerfile](Dockerfile) and push it to a registry your cluster can reach. Set `IMAGE_REPOSITORY` and `IMAGE_TAG` to that image's repository and tag.

```sh
helm upgrade --install sabi ./deploy/helm/sabi \
  --set-string image.repository="$IMAGE_REPOSITORY" \
  --set-string image.tag="$IMAGE_TAG"
```

The chart runs one replica with a 10 GiB persistent volume by default. It stops the previous pod before starting a new one. Set `auth.existingSecret` and `tls.existingSecret` in the [chart values](deploy/helm/sabi/values.yaml) to use existing Kubernetes Secrets.

### Authentication and TLS

For remote access, set `SABI_AUTH_TOKEN` on the server and CLI. Give your exporter the same token in its `Authorization: Bearer <token>` header. Only `/healthz` stays public.

Pass both `--tls-cert` and `--tls-key` to enable TLS on all three listeners. Choose the bind addresses with `--api-addr`, `--otlp-grpc-addr`, and `--otlp-http-addr`. Point CLI commands at the HTTPS endpoint with `--addr`.

### Alerts

Start Sabi with the [example rules](deploy/alerts.example.json). In another shell, run `sabi alerts` to see which rules are pending or firing.

```sh
sabi serve --alerts-config deploy/alerts.example.json
```

The first rule counts errors by service over five minutes. It fires when the count stays at five or more for a minute. Add `webhook_url` to a rule to send notifications.

### Upgrades and recovery

1. Stop the running server. Wait for it to exit and release the lock on `--data-dir`.
2. Back up the directory. Start the new binary with the same directory and archive settings.
3. Run `sabi status` and look up a trace you recorded before the upgrade.

After a crash, Sabi reads `MANIFEST` to find the saved segments and replays newer WAL records. If the manifest is corrupt, startup stops. Preserve the directory for diagnosis before attempting recovery.

## Benchmarks

This local replay sent 100,000 synthetic spans per configuration in batches of 1,000 on an Apple M2 with Go 1.27.4. The benchmark reopened the store and verified every span.

| WAL sync | OTLP over HTTP, spans/s | OTLP over gRPC, spans/s |
| --- | ---: | ---: |
| `batch` | 865,507 | 429,870 |
| `always` | 200,448 | 245,412 |
| `off` | 1,048,180 | 976,263 |

The sender and receiver shared a process and used loopback. The run finished before compaction started. The indexed segments took 1,243,230 bytes. Total disk use including the WAL was 13,471,232 bytes.

Run the small replay or choose the 10 million span profile for a longer test.

```sh
make bench-replay PROFILE=small > /tmp/sabi-small.json
make bench-replay PROFILE=10m PROTOCOL=grpc SYNC=batch > /tmp/sabi-10m.json
```

The [benchmark notes](docs/benchmarks.md) include disk usage, query timings, and the limits of the measurements.

## Limits

- Sabi runs on one node. It locks its data directory and has no replication or distributed queries.
- Each OTLP request can carry up to 16 MiB. Individual strings are limited to 1 MiB, attribute lists to 1,024 entries, and each span to 4,096 events and 1,024 links.
- Sabi stores gauges, sums, histograms, and exponential histograms. It reports unsupported OTLP Summary points in `partialSuccess.rejectedDataPoints` and stores the supported points in the same batch.
- Search returns 100 rows by default and at most 10,000. A log join covers up to 1,000 spans, 100 traces, and 1,000 logs.
- `sabi explain` accepts up to 4,096 spans per trace. `sabi changes` scans up to 65,536 spans across both windows.
- A slow live tail client can miss spans when its queue fills. Use `sabi query` to search stored spans.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| `address already in use` | Check for a running server or Compose container. Use `--api-addr` and the OTLP address flags to change ports. |
| `401` or `Unauthenticated` | Check that the client and exporter send the server's token. A successful health check alone doesn't verify authentication. |
| The tail stays empty | Start the tail first, then send a new request. To see earlier requests, run `sabi query 'service=web' --since 15m`. |
| No baseline for a trace | Supply a known healthy trace with `sabi explain <target-id> --against <reference-id>`. |
| `sabi run` receives no telemetry | Check the export protocol and make sure the child flushes its telemetry before it exits. |

[Back to contents](#contents)
