# Checkout demo walkthrough

This walkthrough runs the pure-Go OpenTelemetry checkout demo in [examples/checkout-demo/main.go](../examples/checkout-demo/main.go) against a compiled `sabi` binary from an empty working directory.

The demo sends OTLP/HTTP JSON traces (`web` `POST /checkout` calling `db` `SELECT order`) and a correlated log record, then exercises `sabi explain`, `sabi trace`, `sabi query`, `sabi changes`, `sabi tail`, `sabi run`, `sabi check`, and `sabi mcp`.

## 1. Build binaries and start from an empty directory

From a checkout of this repository:

```sh
DEMO_DIR=$(mktemp -d /tmp/sabi-demo.XXXXXX)
echo "DEMO_DIR=$DEMO_DIR"
CGO_ENABLED=0 go build -o "$DEMO_DIR/sabi" ./cmd/sabi
CGO_ENABLED=0 go build -o "$DEMO_DIR/checkout-demo" ./examples/checkout-demo
cd "$DEMO_DIR"
export PATH="$DEMO_DIR:$PATH"
```

Start `sabi serve` writing storage files into `.sabi` inside the empty directory:

```sh
sabi serve --data-dir .sabi
```

On startup, `sabi` prints the active listener addresses to stderr:

```text
sabi api=127.0.0.1:8080 otlp-grpc=127.0.0.1:4317 otlp-http=127.0.0.1:4318
```

## 2. Send the checkout demo workload

In a second terminal (export the printed `DEMO_DIR` onto `PATH`), run `checkout-demo`:

```sh
export PATH="<DEMO_DIR>:$PATH"
checkout-demo
```

In its default `--mode=demo`, the binary generates random trace IDs on each run and sends:

- 7 baseline checkouts (1 `SELECT order` call each, 27ms to 31ms total, spaced across the last 70s to 40s)
- 1 unchanged healthy checkout (1 `SELECT order` call, 29ms total, at -30s)
- 1 N+1 regression checkout (12 sequential `SELECT order` calls, 128ms total, at -20s) plus 1 correlated `WARN` log on `/v1/logs`
- 1 slow checkout (1 `SELECT order` call taking 230ms with a `retry` span event, 250ms total, at -10s)

Sample output from one run (use the trace IDs printed by your own run in the commands below):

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

## 3. Explain the N+1 and slow regressions

Run `sabi explain` with your generated N+1 trace ID. Without `--against`, Sabi searches the 15-minute window before the trace's start time for healthy traces with the same root service and operation (`web` / `POST /checkout`), requires at least 3 samples, and picks the median trace as the reference:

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

Compare explicitly against your unchanged trace ID with `--against`:

```sh
sabi explain <nplus1-trace-id> --against <unchanged-trace-id>
```

Run `sabi explain` with your generated slow trace ID:

```sh
sabi explain <slow-trace-id>
```

Sample output:

```text
trace=1e755fdeb2a486dd36820da4685fa97c elapsed=250.00ms against=fc370565b3a24cf95f6bc3706f73d3fd reference=29.00ms
baseline: 9 healthy, 0 excluded, window=15m0s median=29.00ms
OPERATION             CALLS  SUM                CHILDREN  UNCOVERED  SPAN
web / POST /checkout  1      29.00ms->250.00ms  230.00ms  20.00ms    6b6001deca7acd81
  db / SELECT order   1      9.00ms->230.00ms   0ns       230.00ms   e75c14d88e979877
```

Pass `--json` to `sabi explain` to include the `events` array (showing `retry`). To also include `log_refs` (`span_id` and `time_ns` for correlated logs), query the HTTP endpoint with `?logs=1` (for example `curl http://127.0.0.1:8080/api/traces/<nplus1-trace-id>/explain?logs=1`) or call the `explain_trace` MCP tool.

## 4. Inspect trace waterfalls, events, and correlated logs

Render the N+1 trace waterfall alongside its correlated log record:

```sh
sabi trace <nplus1-trace-id> --logs
```

Sample output:

```text
trace=51a46459be9a6036364fb2ff2d240666 spans=13 duration=128.00ms orphans=0 cycles=0 skews=0
[########################] web / POST /checkout (ok, 128.00ms)
[.##.....................]   db / SELECT order (ok, 9.00ms)
[...##...................]   db / SELECT order (ok, 9.00ms)
[.....#..................]   db / SELECT order (ok, 9.00ms)
[......##................]   db / SELECT order (ok, 9.00ms)
[........##..............]   db / SELECT order (ok, 9.00ms)
[..........##............]   db / SELECT order (ok, 9.00ms)
[............#...........]   db / SELECT order (ok, 9.00ms)
[.............##.........]   db / SELECT order (ok, 9.00ms)
[...............##.......]   db / SELECT order (ok, 9.00ms)
[.................#......]   db / SELECT order (ok, 9.00ms)
[..................##....]   db / SELECT order (ok, 9.00ms)
[....................##..]   db / SELECT order (ok, 9.00ms)

logs=1
SEVERITY  SERVICE  SPAN_ID           BODY
WARN      web      27ad47c84b05f2a6  checkout executed 12 SELECT order queries (possible N+1)
```

Render the slow trace waterfall to see the `retry` span event on `db / SELECT order`:

```sh
sabi trace <slow-trace-id>
```

Sample output:

```text
trace=1e755fdeb2a486dd36820da4685fa97c spans=2 duration=250.00ms orphans=0 cycles=0 skews=0
[########################] web / POST /checkout (ok, 250.00ms)
[#######################.]   db / SELECT order (ok, 230.00ms)
    * +115.00ms retry
```

## 5. Run SabiQL queries, topology, and window change checks

Run a time-bucketed count query, a log join, topology inspection, and window change detection:

```sh
sabi query 'service=web | bucket(1m) count()' --since 15m
sabi query 'service=web | join logs on trace_id' --since 15m
sabi topology --since 15m
sabi changes --window 15m
```

Captured `sabi query 'service=web | bucket(1m) count()' --since 15m` output (the 10 root spans landed across a UTC minute boundary):

```text
matched=10 series=1 interval=1m0s truncated=false
BUCKET_START_UTC      SPANS  COUNT
2026-12-25T12:34:00Z  0      -
...
2026-12-25T12:48:00Z  5      5  ████████████████████████
2026-12-25T12:49:00Z  5      5  ████████████████████████
```

Captured `sabi topology --since 15m` output:

```text
nodes=2 edges=1
SERVICE  COUNT  ERRORS  ERR_RATE  P50      P95       P99       RPS
db       21     0       0.0%      9.00ms   11.00ms   186.20ms  0.02
web      10     0       0.0%      29.00ms  195.10ms  239.02ms  0.01

SOURCE  TARGET  COUNT  ERRORS  ERR_RATE  P50     P95
web     db      21     0       0.0%      9.00ms  11.00ms
```

Captured `sabi changes --window 15m` output:

```text
previous 2026-12-25T12:18:00.000Z to 2026-12-25T12:33:00.000Z
recent   2026-12-25T12:33:00.000Z to 2026-12-25T12:48:00.000Z
changes=0 showing=0 requests=0 excluded=0
No changes detected. A route needs 10 complete requests in each window.
```

`sabi changes` compares two consecutive completed windows ending before the current minute (`end = now.Add(-1m).Truncate(1m)`), and requires at least 10 complete traces per route in each window. Because `--mode=demo` spans the preceding 70 seconds, `requests` in the recent completed window may be `0` or a small count below `10`, and `changes=0` is expected here.

## 6. Gate regressions in CI with `sabi run` and `sabi check`

`sabi run` starts an ephemeral loopback OTLP receiver (HTTP + gRPC) protected by a generated per-run bearer token, injects `OTEL_EXPORTER_OTLP_*` environment variables into the child command, and writes an anonymized operation summary to `--out`. No `sabi serve` process is needed.

Because `checkout-demo --mode=baseline` and `checkout-demo --mode=nplus1` have different command-line arguments, pass the same `--workload` label to both `sabi run` calls so `sabi check` knows they represent the same workload:

```sh
sabi run --out before.json --workload checkout --protocol http/json -- checkout-demo --mode=baseline
sabi run --out after.json  --workload checkout --protocol http/json -- checkout-demo --mode=nplus1
sabi check before.json after.json --fail-on extra-calls
```

Captured output (`sabi check` exits with code `2`):

```text
workload=checkout roots=1 spans=2->13
11 extra calls, 0 new errors, 0 missing operations
40e1bb41d381384e7732ff6d487370e1 calls=1->12 (+11) errors=0->0 total=9.00ms->108.00ms
failed: extra-calls
```

Available `--fail-on` rules (repeatable): `extra-calls`, `new-errors`, `missing-coverage`. Duration changes alone are shown on changed operations and never fail a check.

## 7. Live terminal inspection with `sabi tail -i`

Stream live spans interactively from a running `sabi serve` instance in a terminal:

```sh
sabi tail -i
```

Controls inside `sabi tail -i`:

- `/`: enter substring filter (`Enter` applies, `Esc` clears)
- `Space`: pause or resume live updates
- `Up`/`Down` or `j`/`k`: move selection (pauses live stream)
- `Enter`: fetch full waterfall (`sabi trace`) and `sabi explain` for the selected trace (`Esc` or `Backspace` goes back, `Left`/`Right` pans, `PgUp`/`PgDn` scrolls)
- `q` or `Ctrl+C`: exit

For non-interactive line output, use `sabi tail -n 10` or `sabi tail --json -q 'service=web'`.

## 8. Read-only MCP server (`sabi mcp`)

`sabi mcp` exposes four read-only tools over standard input and output backed by the Sabi HTTP API:

| Tool | Purpose | Exposed fields / limits |
| --- | --- | --- |
| `search_spans` | Filter recent spans (`service`, `name`, `kind`, `status`, `duration`, IDs) | Max `since` `168h`, max `limit` `100`; rejects attribute filters, aggregations, and log joins |
| `get_trace` | Inspect spans in tree order (`trace_id`, optional `max_spans` up to `250`) | Omits attributes, status messages, and log bodies |
| `explain_trace` | Compare call counts and timings against healthy baseline or `against_trace_id` | Includes evidence events (`retry`, `retry.scheduled`, `exception`) and `log_refs` (`span_id`, `time_ns`); omits log bodies |
| `recent_changes` | Compare two completed windows (`window` `1m` to `24h`, `limit` up to `100`) | Includes example trace IDs and sample counts; omits error text and versions |

Example stdio MCP client configuration:

```json
{
  "mcpServers": {
    "sabi": {
      "command": "/path/to/sabi",
      "args": ["mcp", "--addr", "http://127.0.0.1:8080"],
      "env": {
        "SABI_AUTH_TOKEN": "optional-bearer-token"
      }
    }
  }
}
```

## 9. Troubleshooting

### Port conflicts (`address already in use`)

`sabi serve` binds `127.0.0.1:8080`, `127.0.0.1:4317`, and `127.0.0.1:4318` by default. Override ports on both the server and clients:

```sh
sabi serve --data-dir .sabi --api-addr 127.0.0.1:18080 --otlp-grpc-addr 127.0.0.1:14317 --otlp-http-addr 127.0.0.1:14318
checkout-demo --otlp-http http://127.0.0.1:14318
sabi explain --addr http://127.0.0.1:18080 <trace-id>
```

### HTTP `401 Unauthorized` or gRPC `Unauthenticated`

When `SABI_AUTH_TOKEN` or `--auth-token` is set on `sabi serve`, all OTLP listeners and `/api/*`, `/metrics`, and `/ws/tail` endpoints require `Authorization: Bearer <token>` (only `/healthz` is unauthenticated). Export `SABI_AUTH_TOKEN` or pass `--auth-token` to `checkout-demo` and `sabi` CLI subcommands.

### The demo reports a redirect or an invalid OTLP response

Point `--otlp-http` at the receiver's base URL, for example `http://127.0.0.1:4318`. Check that a proxy forwards the POST body. The demo follows `307` and `308` redirects and rejects redirects that would discard the payload. It expects HTTP `200` and a JSON object such as `{}`. It reports any rejected spans or log records before printing the trace IDs.

### `sabi explain` prints `need at least three earlier healthy requests for comparison`

Automatic baseline selection scans up to 15 minutes before the target trace's `StartTime` for completed, non-error traces with the same root `service.name` and span `name`, and requires at least 3 healthy samples. This warning appears when:

- You ingested fewer than 3 healthy baseline traces before the target trace (`checkout-demo --mode=baseline` sends only 1 trace).
- Baseline traces have timestamps overlapping or later than the target trace.
- You are querying a summarized archive where routine traces were omitted (`baseline comparison skipped on summarized archive: routine requests omitted`).

Pass `--against <reference-trace-id>` to compare against a specific trace directly, or run `checkout-demo --mode=demo` which seeds 7 earlier baseline traces.

### Empty `sabi run` captures (`sabi: no telemetry received`)

If `sabi run` writes `incomplete: true` and `spans: 0`:

- Verify the child process respects `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_HEADERS` / `OTEL_EXPORTER_OTLP_HEADERS` rather than posting to a hardcoded localhost port or skipping the `authorization=Bearer%20...` header.
- Verify `--protocol` matches what the child sends (`grpc`, `http/protobuf`, or `http/json`). Passing `--protocol grpc` to an HTTP-only client omits `/v1/traces` from `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`.
- Verify the child flushes spans before exiting (a non-zero exit code also marks the capture `incomplete: true`, which `sabi check` rejects).
- When two `sabi run` invocations run different commands or flags, pass the same `--workload <name>` to both; otherwise `sabi check` exits `1` with `different workloads`.

### `sabi check` exit codes

- `0`: comparison succeeded and no `--fail-on` rule matched.
- `1`: invalid arguments, unreadable capture file, incomplete or non-zero-exit capture, mismatched `--workload` or root span count, or unknown `--fail-on` rule.
- `2`: comparison succeeded and at least one `--fail-on` rule (`extra-calls`, `new-errors`, `missing-coverage`) matched.
