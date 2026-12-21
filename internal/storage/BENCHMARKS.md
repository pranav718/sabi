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
