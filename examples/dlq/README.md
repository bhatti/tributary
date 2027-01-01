# dlq

Events that a sink gave up on are written to a dead-letter file, summarised with `dlq summary`, and replayed unchanged with `dlq replay` once a healthy receiver exists.

## Files

- `test.sh`: writes an edge config (dead upstream, `deadLetterPath`, a VRL transform) and a center config (OTLP in, file out) inline and runs the scenario.

## Run it by hand

```bash
B=target/debug/tributary
cat > edge.yaml <<'YAML'
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    deadLetterPath: ./dead.ndjson
    retry: {initialBackoff: "0.01s", maxBackoff: "0.05s", maxAttempts: 2}
    otlpGrpc: {endpoint: "http://127.0.0.1:4999"}    # nothing listens here yet
pipelines: [{id: p, outputs: [{sink: up}], transforms: [{vrl: {source: '.attributes.checked = true'}}]}]
routes: [{source: in, pipeline: p}]
telemetry: {metricsListen: "127.0.0.1:9464"}
YAML
$B run --config edge.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 50 --batch 10 --service demo
curl -s 127.0.0.1:9464/metrics | grep dead_lettered_total     # climbs to 50
kill -TERM %1
$B dlq summary dead.ndjson                                      # "50 dead-lettered events", names sink:up
# start a receiver on 127.0.0.1:4999 (a node with an otlpGrpc source and a file sink, as in test.sh)
$B dlq replay dead.ndjson --endpoint http://127.0.0.1:4999 --batch 20     # "replayed 50 of 50 ..."
```

Full walkthrough: [use cases](../../docs/use-cases.md#dead-letters-and-replay).

## What to observe

- `tributary_events_dead_lettered_total{stage="sink:up"}` reaches 50.
- `dlq summary` prints a line starting `50 dead-lettered events` and names the stage `sink:up`.
- `dlq replay` prints `replayed 50 of 50`.
- At the receiver, 50 lines: `attributes.checked` is `true` (the edge's transform survived), `resource["service.name"]` is `demo`, lowest `severity_number` is 5.

## How the test proves it

`bash examples/dlq/test.sh` (also run by `make test-examples`) runs the steps above with real processes, waits on the dead-lettered metric, stops the edge cleanly, checks the summary, starts the receiver, replays, and verifies the delivered rows with a small Python check. No sleeps.

## Docs

[Dead letters](../../docs/configuration.md#dead-letters), [inspect and replay](../../docs/operations.md#dead-letter-files-inspect-and-replay), [retry](../../docs/configuration.md#retry), [use cases](../../docs/use-cases.md#dead-letters-and-replay).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/dlq/test.sh`. Its logs and outputs stay in `target/examples/dlq/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
