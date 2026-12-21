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

## Baseline

These measurements use the reader at `3392827` with 4,096 spans per granule.
The baseline used Go 1.27.4 on an Apple M2. Compression and layout changes
can affect the byte counts.

`BenchmarkColdTraceSize` looks up the trace at row 55 and scans all spans.
Each trace has one span. The extra lookup at row 4,096 in the smallest segment
reads the last 13 rows in 3 requests totaling 750 bytes.

| Spans | Lookup ranges | Lookup bytes | Scan ranges | Scan bytes |
| ---: | ---: | ---: | ---: | ---: |
| 4,109 | 3 | 39,443 | 2 | 40,193 |
| 8,192 | 3 | 39,443 | 2 | 79,143 |
| 32,768 | 3 | 39,443 | 8 | 322,835 |
| 131,072 | 3 | 39,443 | 32 | 1,340,263 |

`BenchmarkColdTracePlacement` moves the same 16 spans within a segment of
131,072 spans. Each run looks up the same trace ID.

| Granules containing the trace | Spans per matching granule | Ranges | Bytes |
| ---: | ---: | ---: | ---: |
| 1 | 16 | 3 | 38,449 |
| 4 | 4 | 12 | 163,135 |
| 16 | 1 | 48 | 652,116 |

`BenchmarkColdTraceInterleaved` models 1,024 overlapping checkout requests
with 16 spans each and 20 attributes per span. A fixed seed keeps the IDs
and timing reproducible. Spans are ordered by start time. The benchmark
reads the first checkout one lookup at a time. Its 16 spans crossed four
granules and took 12 range reads totaling 895,918 bytes on the baseline.
