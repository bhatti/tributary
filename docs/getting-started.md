# Getting started

Goal: build `tributary`, run one node that receives OTLP logs, filters and rewrites them, and writes them to a file (then to Parquet); watch the metrics; change the config without a restart; stop without losing an event. About ten minutes.

```mermaid
flowchart LR
    t["send-test"]:::user -- "OTLP/gRPC" --> s["source otlp"]:::data --> rf["route filter"]:::ctl --> p["pipeline: VRL"]:::act --> k["sink: file / object store"]:::data
    s -. "/metrics (Prometheus)" .-> m["metrics"]:::store
    k -. "/metrics" .-> m
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

## 0. Watch it run (optional, recommended)

Every example prints each step, the request and response, the metrics and where its logs are. To run the pieces yourself, in separate terminals, with `scripts/tributary.sh`:

```bash
scripts/tributary.sh build            # once
scripts/tributary.sh start-leader     # terminal 1: the control node; prints its admin URL, metrics URL and log path
scripts/tributary.sh apply-demo       # publishes a demo config for workers labelled role=edge
scripts/tributary.sh start-worker     # a worker that enrolls and syncs its config from the leader
scripts/tributary.sh send worker-1 1000   # send 1,000 test logs to it
scripts/tributary.sh status           # what runs, with ports and log files
scripts/tributary.sh logs worker-1    # follow a log
scripts/tributary.sh metrics worker-1 # its counters
scripts/tributary.sh stop all         # stop everything (clean removes target/run)
```

Run all examples with `examples/test_all.sh` (`QUIET=1` for one line each, `--resume` after a failure).

## 1. Build

```bash
git clone <this repository> && cd <it>
cargo build -p tributary           # the Rust toolchain in rust-toolchain.toml is selected automatically
B=target/debug/tributary
$B --help                          # run, validate, preview, dlq, send-test, fleet, supervise, gateway-token
```

Use `cargo build --release -p tributary` and `target/release/tributary` for real workloads. The binary is the whole product: data path, control plane and CLI.

## 2. Write a pipeline

Save as `node.yaml`:

```yaml
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:9464"}
sources:
  - id: otlp
    otlpGrpc: {listen: "127.0.0.1:4317"}
sinks:
  - id: file
    file: {path: ./out.ndjson}
pipelines:
  - id: main
    outputs: [{sink: file}]
    transforms:
      - vrl: {source: '.attributes.env = "prod"'}
routes:
  - {source: otlp, pipeline: main, filter: ".severity_number >= 9"}
```

Read it top to bottom: a source receives OTLP, a route sends events at INFO (severity 9) or above to the `main` pipeline, the pipeline adds an attribute with a VRL program, and the `file` sink writes one JSON object per line. Events that match no route are dropped and counted as `filtered`. Every key is explained in [configuration](configuration.md).

## 3. Validate

```bash
$B validate --config node.yaml
# OK: 1 sources, 1 sinks, 1 pipelines, 1 routes
```

Exit code 0 is valid, 2 invalid. A wrong reference or a VRL syntax error is named with its location, and nothing is half-loaded:

```bash
$B validate --config examples/otlp-to-file/bad-config.yaml
# invalid config ...: semantic: pipeline 'main' sends to unknown sink 'nowhere'
```

## 4. Run and send test data

```bash
$B run --config node.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 300
# sent 300 events to http://127.0.0.1:4317 ...
wc -l out.ndjson                       # 200: the DEBUG third was filtered out
head -1 out.ndjson                     # attributes.env is "prod"
```

`send-test` produces a DEBUG/INFO/ERROR cycle. Point any OTLP/gRPC logs exporter at `127.0.0.1:4317` instead to use real data. The node prints `listening ...` lines and `ready` on stdout.

## 5. Read the metrics

```bash
curl -s 127.0.0.1:9464/metrics | grep -E 'tributary_events_(received|sent|dropped)_total'
curl -s 127.0.0.1:9464/ready           # ready (503 while draining or before sources are bound)
curl -s 127.0.0.1:9464/live            # ok
```

Expected after step 4:

```
tributary_events_received_total{stage="source:otlp"} 300
tributary_events_dropped_total{stage="source:otlp",reason="filtered"} 100
tributary_events_received_total{stage="sink:file"} 200
```

The rule at every stage is `received = sent + dropped + dead_lettered`; nothing disappears without a reason label. Add `otlpEndpoint: "http://collector:4317"` to `telemetry` to push the same series over OTLP too ([operations](operations.md#metrics-over-otlp)).

To see where the time goes instead of raw counters, run `tributary top --endpoint 127.0.0.1:9464`: one row per stage with events/s, MiB/s, drops, queue, p50/p99 and how busy it is, the busiest marked `<-- bottleneck` ([Find the bottleneck](operations.md#find-the-bottleneck)).

## 6. Reload without a restart

Edit the route filter to `.severity_number >= 17` (errors only), then:

```bash
kill -HUP %1                           # or: kill -HUP <pid>
# reloaded generation=2 abandoned_events=0
$B send-test --endpoint http://127.0.0.1:4317 --count 300
wc -l out.ndjson                       # 300: only 100 new lines
```

The new config is built beside the running one and swapped in atomically; an invalid file is refused (`reload refused ...` on stderr) and the node keeps serving the old config. Details: [blue/green reload](use-cases.md#blue-green-config-reload).

## 7. Drain

```bash
kill -TERM %1                          # SIGINT works too
# shutting down: draining in-flight events (up to 30s)
# stopped cleanly
```

The node stops accepting, finishes in-flight events and queued batches, and exits 0. Exit 1 means the `--drain-timeout SECONDS` budget ran out; the leftover events are counted as `dropped{stage="node",reason="shutdown"}`.

## 8. Write Parquet to an object store instead

Replace the sink and route everything:

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: otlp, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: lake
    batching: {maxEvents: 1000, maxDelay: "5s"}
    objectStore: {url: "file:///tmp/lake"}      # or s3://bucket/prefix, gs://..., az://...
pipelines: [{id: main, outputs: [{sink: lake}]}]
routes: [{source: otlp, pipeline: main}]
```

```bash
mkdir -p /tmp/lake
$B run --config lake.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 2000
kill -TERM %1
find /tmp/lake -name '*.parquet'       # /tmp/lake/dt=YYYY-MM-DD/hour=HH/<ULID>.parquet
duckdb -c "select count(*) from read_parquet('/tmp/lake/dt=*/hour=*/*.parquet')"   # 2000 (any Parquet reader works)
```

Cloud credentials come from the provider's standard environment or instance role, never from the config file. See the [Parquet use case](use-cases.md#parquet-to-an-object-store).

## 9. Tour: try each capability

Every step is one command that starts real processes, checks the result and prints `PASS`. Run them in this order; each takes seconds to a minute. Details: [examples](../examples/README.md).

| Step | Command | What it shows |
|---|---|---|
| Mask sensitive data | `bash examples/redact/test.sh` | Card numbers and emails replaced before they leave the node |
| Send to several places | `bash examples/fan-out/test.sh` | One pipeline, two sinks, one only for errors |
| Other sources | `bash examples/http-source/test.sh`, `bash examples/syslog-source/test.sh` | JSON, OTLP/HTTP and syslog in |
| Survive a crash | `bash examples/durable-queue/test.sh` | `kill -9` the edge, start the center later, every event arrives |
| Dead letters | `bash examples/dlq/test.sh` | Refused events saved, then replayed |
| Change config live | `bash examples/reload/test.sh` | `SIGHUP`, new generation, a bad file refused |
| Run a fleet | `bash examples/fleet-sync/test.sh` | Enroll a worker, apply config by group, leader killed, worker keeps going |
| Safe rollout | `bash examples/canary-rollout/test.sh` | A bad release stops at the canary |
| Tokens and roles | `bash examples/api-tokens/test.sh` | Mint, use, deny by role, revoke |
| What it costs | `examples/bench/bench-steady.sh 10000 30` | Events/s, MiB/s, CPU, memory, nothing dropped |

Then pick the sinks and sources you need in [configuration](configuration.md), and see how to run a leader and workers on Docker and Kubernetes in [deployment](deployment.md).

## Where next

- Make delivery crash-safe (durable queue, retries, dead letters): [use cases](use-cases.md#reliable-delivery-across-a-crash).
- Run a fleet from one control plane: [fleet config](use-cases.md#fleet-config-by-group-and-labels).
- All the keys: [configuration](configuration.md). All the examples: [examples](examples.md).
