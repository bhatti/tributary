# object-store

Batch events into Parquet files in an object store (here a local directory) and read them back with DuckDB, an independent Parquet implementation, to prove the rows are right.

## Files

- `test.sh`: writes the node config inline, runs it, reads the files with DuckDB.

## Run it by hand

```bash
B=target/debug/tributary
mkdir -p /tmp/lake
cat > lake.yaml <<'YAML'
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: lake
    batching: {maxEvents: 1000, maxDelay: "30s"}
    objectStore: {url: "file:///tmp/lake"}        # s3://, gs://, az:// also work (credentials from the environment)
pipelines:
  - id: main
    outputs: [{sink: lake}]
    transforms: [{vrl: {source: '.attributes.env = "prod"'}}]
routes: [{source: in, pipeline: main, filter: ".severity_number >= 9"}]
YAML
$B run --config lake.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 3000 --batch 100 --service demo
kill -TERM %1                                     # flushes open batches
duckdb -c "select count(*), min(severity_number) from read_parquet('/tmp/lake/dt=*/hour=*/*.parquet')"
```

Full walkthrough: [use cases](../../docs/use-cases.md#parquet-to-an-object-store).

## What to observe

- 2000 of the 3000 events are written: the route filter drops severities below 9.
- Files appear under `dt=YYYY-MM-DD/hour=HH/`, one to four of them (batches are coalesced).
- Minimum `severity_number` is 9, `attributes` has `env` = `prod`, `resource` has `service.name` = `demo`.

## How the test proves it

`DUCKDB=/path/to/duckdb bash examples/object-store/test.sh`. The script uses `duckdb` on PATH if `DUCKDB` is unset; with neither, it prints `SKIP object-store: duckdb not found` and exits 0, so `make test-examples` still passes without it. It stops the node with SIGTERM (flushing batches), requires 1 to 4 Parquet files, and checks that DuckDB returns exactly `2000,2,9,2000,2000` (rows, distinct severities, minimum severity, rows with `env=prod`, rows from service `demo`).

## Docs

[Sinks](../../docs/configuration.md#sinks), [batching](../../docs/configuration.md#batching), [use cases](../../docs/use-cases.md#parquet-to-an-object-store).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/object-store/test.sh`. Its logs and outputs stay in `target/examples/object-store/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
