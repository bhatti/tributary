# bench

Measures throughput, CPU and memory of one node on a release build. It is a measurement, not a pass/fail test: it has no `test.sh` and `make test-examples` does not run it.

## Files

- `bench.sh`: builds a release binary, starts a node (OTLP in, filter, two VRL transforms, batched file sink), drives it with `send-test`, prints results.
- `bench-steady.sh [rate] [seconds]`: fixed-rate load (default 10,000 events/s for 60 s) like the collector testbed; prints events/s, MiB/s, dropped percent, CPU and memory, and fails if any event is lost.
- `bench-transforms.sh [events]`: the cost of each kind of work (pass-through, filter, VRL, regex parse, mask, sample, suppress, CSV lookup, durable queue) with the same load for every row.
- `bench-tail.sh`: follows many log files (default 100 files of 5,000 lines of 200 bytes) and prints lines/s, MiB/s, CPU per line and memory: the edge-agent case. `examples/bench/bench-tail.sh [files] [lines per file] [bytes per line]`. It writes the files under a temporary directory and removes them.
- `bench-memory.sh [refused batches]`: a sink that never answers; checks the node's memory and queue stay within the bound computed from the in-flight window, the refusals are counted and every accepted event is accounted for. Takes about 5 s; exits 1 on any failed check.
- `bench-otelcol.sh`: the same flow and load generator through another OTLP-capable collector that you supply with `COLLECTOR=/path/to/binary` (it is not downloaded), for comparison.

## Run it

```bash
examples/bench/bench.sh [events] [concurrency] [batch]      # defaults 1000000 8 256; SHARDS=4 runs the pipeline as four copies
COLLECTOR=/path/to/otelcol-contrib examples/bench/bench-otelcol.sh [events] [concurrency] [batch]
```

## What to observe

The script reports both rates every industry benchmark uses: events per second and MiB per second, on ingest (event bytes counted by the node: `tributary_bytes_received_total`) and on egress (bytes of the delivered NDJSON file), plus bytes per event and node CPU microseconds per event (divide 1 by it for events per second per core). Run-to-run variation on a laptop is large (300k to 700k events/s seen); compare runs on the same idle machine.

The script prints the node's idle resident memory (MB), the `send-test` output, the node's CPU seconds for the run and resident memory afterwards, and the number of delivered lines (about two thirds of the events, because the route filter keeps severity 9 and above). Compare runs on the same machine only. Small requests benefit from sink `batching`; see [throughput tuning](../../docs/operations.md#throughput-tuning).

## Docs

[Performance tuning](../../docs/use-cases.md#performance-tuning), [batching](../../docs/configuration.md#batching), [operations](../../docs/operations.md).

`bench.sh` and `bench-steady.sh` run `tributary top` once while the load is running and assert it names the busiest stage (skipped with a note if the load ended first).
