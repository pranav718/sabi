# OTLP replay

From a Git checkout with Go and Make, write the JSON report outside the
checkout so the output file does not mark the build dirty.

```sh
make bench-replay > /tmp/sabi-small.json
make bench-replay PROFILE=10m PROTOCOL=grpc SYNC=batch > /tmp/sabi-10m.json
```

Each selected combination gets its own temporary database. The default runs
both loopback OTLP listeners (`grpc`, `http`) separately with `batch`, `always`
and `off` WAL sync. The small profile sends 100,000 spans per combination.
`PROFILE=10m` sends ten million **per combination**, or sixty million with
both filters set to `all`. A single sender generates 1,000 spans per request.
Each synthetic checkout has one root and three children. Every hundredth
root starting at the first has error status. IDs and timestamps repeat
across configurations, with unique span IDs within each run.

Check the exit code and `failures` before using results. A transport error,
partial rejection or unexpected answer invalidates the run and suppresses
its throughput and compression ratios. Accepted counts come from OTLP
responses. After a flush and clean close the harness reopens storage and
requires every accepted span to be present in persisted segments, so rows
that exist only through WAL replay never inflate the validation or hide a
short compression denominator. It checks total and error counts and one
complete trace, then scans every span for missing or duplicate IDs, parent
links, timing, status, service, kind, operation, attributes, status message,
events and links. A clean reopen tests persistence through shutdown. It gives
no evidence about crash recovery.

## Measurement boundaries

- Startup runs from opening storage through an empty OTLP export. Idle heap
  is the Go process heap after GC at readiness. The sender, listener and
  engine share this process. It excludes OS cache and native memory.
- Ingestion includes batch generation, serialization, transport and the last
  acknowledgement. The final flush is timed separately. Background compaction
  runs with the normal thresholds and a 100 ms maintenance interval. Inspect
  `compactions_during_ingest` before drawing conclusions about sustained load.
  Small runs may finish before a single compaction.
- Compression divides uncompressed OTLP protobuf request bytes by active
  indexed segment bytes. Total logical file size is measured from live files
  after reopening storage, so temporary or orphaned files removed by that
  reopen are excluded. It also includes the WAL and manifest. Sequential IDs
  and repeated operations affect compressibility.
- Three ordered samples per query time the in-process executor after reopen,
  with maintenance disabled. Allocation deltas are process-wide. The trace
  query can reuse indexes loaded by earlier queries.
- Cold reads use a separate 16,384-span segment with an eight-span trace
  in one granule. The first lookup loads the footer and index. The second
  reuses both. Each reports logical range calls (`requests`) and returned
  bytes (`bytes`). S3 adds `http_attempts` and `response_body_bytes`, including
  retries and discarded prefixes. These count what Sabi reads from HTTP
  bodies and exclude transport read-ahead, framing, headers and TLS overhead.
  `full_responses` counts HTTP 200 replies to Range requests when present.
  Sabi rejects ignored ranges requiring more than 1 MiB of prefix discard.
  The local filesystem cache may be warm.
  The simulation adds 5 ms per range request. All durations use nanoseconds.

Use independent repetitions and alternate configurations before comparing
performance. The sender, disk and server share resources. A single replay
cannot establish peak server throughput or rank configurations.

## Optional object storage

By default S3 is marked skipped. To opt in, supply dedicated
`SABI_BENCH_COLD_S3_BUCKET`, `SABI_BENCH_COLD_S3_ACCESS_KEY`,
`SABI_BENCH_COLD_S3_SECRET_KEY` and `SABI_BENCH_COLD_S3_REGION` through the
environment. A custom `SABI_BENCH_COLD_S3_ENDPOINT` can replace the region.
`SABI_BENCH_COLD_S3_PATH_STYLE=true` and `SABI_BENCH_COLD_S3_PREFIX` are optional.
Use a disposable prefix with permission to check for an absent key, put,
read and delete objects. Each invocation uploads one fixture under
`sabi-bench-cold/<random>/` inside the prefix and attempts to remove it after
the reads. An interrupted upload, process kill or failed cleanup can leave an
object behind. Configure expiration accordingly. Only the reads are timed.

## Local scale benchmark

`BenchmarkScale` reuses the checkout workload above. It defaults to 40,000
spans and accepts 2,000 through 10,000,000 in multiples of four. Run an
explicit iteration count so both builds visit the same traces.

```sh
SABI_SCALE_SPANS=1000000 go test -p 2 -parallel 2 -cpu=4 ./internal/bench/replay \
  -run '^$' -bench '^BenchmarkScale$' -benchtime=200x -count=1
```

Ingest runs once per benchmark in a temporary database. Throughput includes
request generation, normalization, the in-process sink, batch WAL sync,
heap sampling and explicit flushes. The benchmark disables background
compaction and flushes every 50,000 spans at scale. It checks the stored
count and engine health. Heap bytes cover the Go process. Peak is the largest
sample after a batch or flush and can miss shorter spikes. Steady is live
heap after a forced GC following the last flush. Ingest bytes per span use
the change in cumulative allocations.

Each iteration runs an error search capped at 50 rows, a trace lookup and
automatic explain for that trace in sequence. The handler timings include
response encoding and exclude transport and client validation. The first
iteration counts, and the same engine and caches serve subsequent reads.
Percentiles use nearest rank. The combined Go benchmark time also includes
request construction and checks. Use at least 100 iterations for p99.
