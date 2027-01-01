# object-store-replay

Reads objects from an object store prefix (S3, GCS, Azure or a local directory) and delivers their events through a pipeline: replay an archive written by the object-store sink, or collect JSON-lines objects other tools drop in a bucket.

## Run

```bash
./examples/object-store-replay/test.sh
```

Two real nodes: one archives three events as Parquet, the other replays them together with a gzip JSON-lines object (one bad line) and an object it cannot read, then a restart delivers only a newly dropped object.

## What it shows

- Format by extension: `.parquet` (the sink's archive, round trip of time, severity, body, attributes, resource, trace and span ids; a non-text body comes back as its JSON text), `.ndjson`, `.jsonl`, `.json`, `.log` with optional `.gz` (mapped like the HTTP source; a bad line is `dropped{reason="invalid"}`). Other objects are skipped and counted in `tributary_source_objects_total{result="skipped"}`.
- Progress: delivered object versions are kept in `stateDir`, marked only when the events are final downstream; a crash re-reads at most the object in flight (at-least-once). A rewritten object (new entity tag) is delivered again.
- Limits: `maxObjectBytes` (after decompression), `maxObjectsPerPoll`; metrics: `tributary_source_objects_total{source,result}` (`ok`, `skipped`, `error`) and `tributary_source_scrapes_total` for listings.

See [configuration](../../docs/configuration.md), [use cases](../../docs/use-cases.md) and [operations](../../docs/operations.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/object-store-replay/test.sh`. Its logs and outputs stay in `target/examples/object-store-replay/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/object-store-replay/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
