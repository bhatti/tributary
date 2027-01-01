# actor-link

Two nodes exchange batches as actor messages instead of OTLP: an edge's `actor` sink sends to a center's `actor` source over the PlexSpaces node gRPC. The center is killed with `kill -9` and restarted on the same address; the edge keeps accepting and retrying, and every event arrives.

## Files

- `test.sh`: writes both configs and the per-host platform files inline, runs the scenario. There are no separate yaml files; copy the heredocs to experiment.

## What it demonstrates

The same `tell` works inside a process and across nodes (location transparency). The center's `actor: {}` source is an `IngestActor`; the edge's sink addresses it by `peer` and `source` and waits for an acknowledgement (`ackTimeout`). Sink retries and the circuit breaker cover the outage. This is PlexSpaces actors used as the only node-to-node transport; see [actors](../../docs/actors.md) for the actor map and supervision tree.

## Run it by hand

Each node needs a platform file (identity and listen address) next to its node config; see [two config layers](../../docs/operations.md#two-config-layers-platform-file-and-node-config). The essential parts, from `test.sh`:

```yaml
# center.yaml                      (center.release.yaml sets node.id: center, listen_addr: 127.0.0.1:9000)
capabilities: [CAPABILITY_DATA]
sources: [{id: from_edge, actor: {}}]
sinks: [{id: file, file: {path: /tmp/center.ndjson}}]
pipelines: [{id: pass, outputs: [{sink: file}]}]
routes: [{source: from_edge, pipeline: pass}]

# edge.yaml                        (edge.release.yaml sets node.id: edge, another listen_addr)
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: center, address: "http://127.0.0.1:9000"}]}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: to_center
    retry: {initialBackoff: "0.05s", maxBackoff: "0.5s", maxAttempts: 100}
    circuitBreaker: {failureThreshold: 3, openFor: "1s"}
    actor: {peer: center, source: from_edge, ackTimeout: "2s"}
pipelines: [{id: pass, outputs: [{sink: to_center}]}]
routes: [{source: in, pipeline: pass}]
```

```bash
B=target/debug/tributary
$B run --config center.yaml --release-config center.release.yaml &
$B run --config edge.yaml --release-config edge.release.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 1000 --batch 100 --service demo
kill -9 <center pid>
$B send-test --endpoint http://127.0.0.1:4317 --count 1500 --batch 100 --service demo   # the edge still accepts
$B run --config center.yaml --release-config center.release.yaml &                       # same address
wc -l /tmp/center.ndjson                                                                  # 2500
```

## What to observe

- Edge `tributary_events_sent_total{stage="sink:to_center"}` reaches 1000, then 2500 (each count is an acknowledgement from the center).
- While the center is down, edge `tributary_sink_retries_total{stage="sink:to_center"}` rises above 0.
- The center's output file ends with exactly 2500 lines.

## How the test proves it

`bash examples/actor-link/test.sh` (also run by `make test-examples`): sends 1000 events and waits for the sent metric, `kill -9`s the center, sends 1500 more (the edge must accept), waits for retries, restarts the center on the same address, waits for 2500 acknowledged, then stops both with SIGTERM and counts 2500 lines. It waits on metrics and startup lines, never on fixed delays.

## Docs

[Cluster configuration](../../docs/configuration.md#cluster-node-to-node-actors), [nodes talk as actors](../../docs/operations.md#nodes-talk-as-actors), [actors](../../docs/actors.md), [use cases](../../docs/use-cases.md#reliable-delivery-across-a-crash).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/actor-link/test.sh`. Its logs and outputs stay in `target/examples/actor-link/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
