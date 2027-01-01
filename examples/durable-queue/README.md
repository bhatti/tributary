# durable-queue

An edge node forwards events to a downstream node. The edge's sink queue is a SQLite file, so events accepted while the downstream is down survive a `kill -9` of the edge and are delivered after both come back (at least once).

## Files

- `edge.yaml`: OTLP gRPC source, sink `upstream` with `queuePath`, `retry` and `deadLetterPath`, forwarding over OTLP gRPC. Placeholders `QUEUE_PATH`, `DEAD_LETTER_PATH`, `UPSTREAM`.
- `center.yaml`: the downstream node: OTLP gRPC source on `UPSTREAM`, file sink `file` (placeholder `OUT_PATH`).
- `test.sh`: the automated crash test.

## Run it by hand

```bash
cargo build -p tributary
B=target/debug/tributary
mkdir -p /tmp/dq && cd /tmp/dq
sed -e 's|QUEUE_PATH|/tmp/dq/queue.db|' -e 's|DEAD_LETTER_PATH|/tmp/dq/dead.ndjson|' -e 's|UPSTREAM|127.0.0.1:4999|' \
  examples/durable-queue/edge.yaml > edge.yaml      # run from the repo root, or use full paths
sed -e 's|UPSTREAM|127.0.0.1:4999|' -e 's|OUT_PATH|/tmp/dq/out.ndjson|' examples/durable-queue/center.yaml > center.yaml
$B run --config edge.yaml &                          # prints listening source=otlp otlp_grpc=<addr> and metrics=<addr>
$B send-test --endpoint http://<edge otlp_grpc addr> --count 2000 --batch 100 --service demo
curl -s <edge metrics addr>/metrics | grep 'tributary_events_received_total.*sink:upstream'   # 2000 queued
kill -9 %1                                           # crash the edge; /tmp/dq/queue.db remains
$B run --config center.yaml &                        # the downstream starts
$B run --config edge.yaml &                          # same queue file
curl -s <edge metrics addr>/metrics | grep tributary_events_recovered_total                   # 2000
wc -l /tmp/dq/out.ndjson                             # 2000
```

Run the `sed` lines from the repository root. Both nodes use `metricsListen: 127.0.0.1:0`, so read the real addresses from each node's startup lines. Full walkthrough: [use cases](../../docs/use-cases.md#reliable-delivery-across-a-crash).

## What to observe

- `tributary_events_received_total{stage="sink:upstream"}` on the edge reaches the number sent while the downstream is down.
- After the restart, `tributary_events_recovered_total{stage="sink:upstream"}` on the edge equals that number.
- `tributary_events_sent_total{stage="sink:file"}` on the center reaches the same number, and its output file has one line per event.
- The dead-letter file stays empty.

## How the test proves it

`bash examples/durable-queue/test.sh` (also run by `make test-examples`) sends 2000 events with the downstream down, waits on the received metric, `kill -9`s the edge, checks the queue file exists, starts the center and the edge again, waits on the center's sent metric, and checks the recovered metric, the output line count and the empty dead-letter file. It polls conditions; it never sleeps.

## Docs

[Durable queue](../../docs/configuration.md#durable-queue), [retry](../../docs/configuration.md#retry), [dead letters](../../docs/configuration.md#dead-letters), [persistent sink queue](../../docs/operations.md#persistent-sink-queue), [use cases](../../docs/use-cases.md#reliable-delivery-across-a-crash).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/durable-queue/test.sh`. Its logs and outputs stay in `target/examples/durable-queue/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
