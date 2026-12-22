# Cold trace reads

Run `make bench-cold` from the repository root. To run just the placement
experiment with one timed lookup per layout:

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkColdTracePlacement$' -benchtime=1x
```

Each benchmark writes a segment to a local object store, loads the span index,
and verifies the result against the input spans before timing reads. The
measurements exclude setup and index loading. `ranges/op` counts calls to
`GetRange` and `read-B/op` counts bytes returned by those calls. `B/op` and
`allocs/op` describe Go allocations. `ns/op` includes local I/O and decoding.

## Trace IDs first

New segments put the trace IDs at the start of each span granule. A lookup
reads the IDs, then fetches the remaining columns in one range when they fit
the 4 MiB batch limit. Existing segments keep their original layout until
rewritten. The reader uses block offsets from the footer for both layouts.

Run the same benchmarks at `7c53ef9` to reproduce the original layout.
Both runs used Go 1.27.4 on an Apple M2 with 4,096 spans per granule.
The two layouts fetched the same number of bytes in every case below.

## Segment size

`BenchmarkColdTraceSize` looks up the trace at row 55 and scans all spans.
Each trace has one span. The extra lookup at row 4,096 in the smallest segment
reads the last 13 rows in 2 requests totaling 750 bytes, down from 3.
Full scans took one range per granule on both layouts.

| Spans | Old lookup ranges | New lookup ranges | Lookup bytes | Scan ranges | Scan bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4,109 | 3 | 2 | 39,443 | 2 | 40,193 |
| 8,192 | 3 | 2 | 39,443 | 2 | 79,143 |
| 32,768 | 3 | 2 | 39,443 | 8 | 322,835 |
| 131,072 | 3 | 2 | 39,443 | 32 | 1,340,263 |

## Span placement

`BenchmarkColdTracePlacement` moves the same 16 spans within a segment of
131,072 spans. Each run looks up the same trace ID.

| Matching granules | Spans per matching granule | Old ranges | New ranges | Bytes |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 3 | 2 | 38,449 |
| 4 | 4 | 12 | 8 | 163,135 |
| 16 | 1 | 48 | 32 | 652,116 |

`BenchmarkColdTraceInterleaved` models 1,024 overlapping checkout requests
with 16 spans each and 20 attributes per span. A fixed seed keeps the IDs
and timing reproducible. Spans are ordered by start time. The benchmark
reads the first checkout one lookup at a time. Its 16 spans crossed four
granules. Fetching them took 12 ranges on the old layout and 8 on the
new one, totaling 895,918 bytes in both cases.

## Span order during compaction

Run all three layouts with the same checkout traffic.

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkSpanLayout$' -benchmem -count=3
```

The fixture sends 12 bursts of 384 checkouts, 55 seconds apart. The first
burst starts 100 ms before a minute boundary. Only its traces cross buckets.
The segment holds 73,728 spans in 18 granules.

All three layouts use the compactor's time sort and duplicate removal.
`time` keeps that order. `trace` then groups spans by trace ID across the
whole segment. `minute-trace` groups by trace ID within each start minute.
Both extra sorts preserve time order within each trace.

The cold reads look up the first checkout in the second burst (`trace`) and
the first burst (`boundary`), find error spans overlapping the last five
minutes and fetch all spans from the payments service.
Each result is checked against the input rows in storage order.

To simulate arrivals, the fixture orders spans by end time and splits
them into four local segments. `compact` reads those segments, sorts and
deduplicates their spans, then writes one indexed segment. It includes
the extra sort where used.
Input creation, output cleanup and manifest updates are outside the timing.
`segment-B` includes the index and footer. `compression-ratio` divides the
size of the binary-encoded input spans by that file size.

### Results on an Apple M2 with Go 1.27.4

Three runs returned identical range counts and byte counts. Each cell
shows range requests / bytes fetched from the local object store.

| Query | Time | Trace ID | Minute then trace ID |
| --- | ---: | ---: | ---: |
| One checkout | 4 / 415,096 | 2 / 167,636 | 2 / 178,046 |
| Checkout crossing a minute | 4 / 412,050 | 2 / 167,963 | 4 / 358,400 |
| Errors in the last five minutes | 12 / 2,483,860 | 18 / 3,016,656 | 17 / 2,868,805 |
| Payments service | 18 / 3,649,618 | 18 / 3,016,656 | 18 / 3,048,007 |

| Order | Segment bytes | Compression | Median spans/s |
| --- | ---: | ---: | ---: |
| Time | 4,428,329 | 11.76x | 255,043 |
| Trace ID | 3,605,320 | 14.44x | 219,722 |
| Minute then trace ID | 3,659,868 | 14.22x | 223,811 |

In time order, each of the 4,608 traces spanned two granules. Grouping by
trace ID kept every trace in one granule. Grouping within each minute kept
4,246 traces in one granule and split the other 362.

Trace ID order spread error spans across all 18 granules. The reader finds rows
by status and applies the time filter after reading them, so even older
errors cost a read. Every granule held payment spans in all three layouts.

The current time order was fastest to compact and read the least data for
the error search. These results cover one synthetic workload and two
individual traces. They don't measure network latency or the cost of a
single-pass replacement for the current sort.

## Simulated object-store latency baseline

Run all cold trace lookups and projected queries through a local object
store wrapper with a fixed 2 ms per-RPC round-trip delay:

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkColdObjectLatency$' -benchmem -benchtime=200ms -count=3
```

### Results on an Apple M2 with Go 1.27.4

Three runs returned identical range counts, byte counts and in-flight
concurrency. Every cold read executes sequentially (`max-inflight` = 1),
scaling linearly with range requests.

| Benchmark | Median time/op | Max in-flight | Ranges/op | Bytes/op |
| --- | ---: | ---: | ---: | ---: |
| `trace/granules=1` | 5.07 ms | 1 | 2 | 38,449 |
| `trace/granules=4` | 20.23 ms | 1 | 8 | 163,135 |
| `trace/granules=16` | 82.15 ms | 1 | 32 | 652,116 |
| `trace/interleaved` | 25.06 ms | 1 | 8 | 895,918 |
| `projected/count` | 568.3 ns | 0 | 0 | 0 |
| `projected/p99` | 8.27 ms | 1 | 3 | 59,151 |
| `projected/services` | 10.97 ms | 1 | 4 | 7,624 |
| `projected/topology` | 15.29 ms | 1 | 4 | 452,224 |

### After bounded parallel cold reads (max 16 workers)

Running the same `BenchmarkColdObjectLatency` benchmark after parallelizing
cold segment, granule and range fetches keeps range counts and bytes
fetched identical while cutting multi-granule latency by 2.5x to 11.7x:

| Benchmark | Median time/op | Max in-flight | Ranges/op | Bytes/op |
| --- | ---: | ---: | ---: | ---: |
| `trace/granules=1` | 5.57 ms | 1 | 2 | 38,449 |
| `trace/granules=4` | 5.89 ms | 4 | 8 | 163,135 |
| `trace/granules=16` | 7.02 ms | 16 | 32 | 652,116 |
| `trace/interleaved` | 7.17 ms | 4 | 8 | 895,918 |
| `projected/count` | 600.4 ns | 0 | 0 | 0 |
| `projected/p99` | 2.85 ms | 3 | 3 | 59,151 |
| `projected/services` | 2.89 ms | 4 | 4 | 7,624 |
| `projected/topology` | 6.07 ms | 4 | 4 | 452,224 |
