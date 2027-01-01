# Use cases

Each section names a problem, shows the config or commands, says what to observe, and points at the example that proves it (run it with `bash examples/<name>/test.sh`; see [examples](examples.md)). Commands assume `B=target/debug/tributary` after `cargo build -p tributary`. Keys are explained in [configuration](configuration.md); reference detail is in [operations](operations.md).

| I want to... | Section | Example |
|---|---|---|
| lose nothing when a node or its destination dies | [Reliable delivery](#reliable-delivery-across-a-crash) | `durable-queue`, `actor-link` |
| see and resend events that could not be delivered | [Dead letters](#dead-letters-and-replay) | `dlq` |
| change config with no gap | [Blue-green reload](#blue-green-config-reload) | `reload` |
| query logs with a SQL engine | [Parquet](#parquet-to-an-object-store) | `object-store` |
| give each group of nodes its own config | [Fleet config](#fleet-config-by-group-and-labels) | `fleet-preview`, `fleet-sync` |
| upgrade the binary on many nodes safely | [Software update](#signed-software-update-with-rollback) | `software-update` |
| manage agents I cannot reach inbound | [Thin agents](#agents-behind-a-firewall) | `thin-agent` |
| restart, drain, collect diagnostics, preview | [Fleet jobs](#fleet-jobs) | `software-update`, `thin-agent` |
| run it on Kubernetes | [Kubernetes](#kubernetes-deployment) | `make test-k8s` |
| cut raw streams, stack traces, JSON lines or CSV into events | [Event breakers](#event-breakers-raw-streams-to-events) | `event-breakers` |
| keep 1 in N events, drop repeats, enrich from a table | [Sample, suppress, enrich](#sample-suppress-and-enrich) | `stateful-stages` |
| send the same events to several destinations, some only for a condition | [Fan-out](#fan-out-one-stream-several-destinations) | `fan-out` |
| know how much data each source sent and each sink received | [Usage accounting](#usage-accounting) | `usage-accounting` |
| collect Prometheus metrics, StatsD or host metrics | [Prometheus](#metrics-from-prometheus-targets), [StatsD](#statsd-metrics), [host metrics](#host-metrics-from-every-machine) | `prometheus-scrape`, `statsd`, `host-metrics` |
| accept Prometheus remote write and forward it | [Remote write](#prometheus-remote-write) | `remote-write` |
| mask card numbers, emails, secrets | [Masking](#mask-sensitive-data) | `vrl` (`replace`, `del`) |
| roll events up into metrics | [Rollups](#logs-and-metrics-into-rollups) | `aggregate` |
| collect Kubernetes pod logs, events and node metrics | [Pod logs](#kubernetes-pod-logs), [events and metrics](#kubernetes-events-and-resource-metrics) | `k8s-logs` |
| ship to Splunk, Elasticsearch, Loki, ClickHouse, Prometheus or syslog | [Existing backends](#deliver-to-existing-backends) | `http-sink`, `syslog-sink` |
| replay an archive or collect objects from a bucket | [Replay](#replay-an-archive-or-collect-objects-from-a-bucket) | `object-store-replay` |
| go faster | [Performance tuning](#performance-tuning) | `bench` |

## Sources and destinations at a glance

| Kind | Source (`sources[].`) | Sink (`sinks[].`) |
|---|---|---|
| OTLP logs | `otlpGrpc` | `otlpGrpc`, `http` (`FORMAT_OTLP_HTTP`) |
| JSON, text, syslog | `http`, `syslog`, `tcp`, `udp` (with [event breakers](#event-breakers-raw-streams-to-events)), `fileTail` | `file`, `http` (NDJSON, Splunk HEC, Elasticsearch bulk, Loki, ClickHouse), `syslog` |
| Metrics | `prometheusScrape`, `prometheusRemoteWrite`, `statsd`, `hostMetrics`, `kubernetesMetrics` | `http` (`FORMAT_PROMETHEUS_REMOTE_WRITE`, NDJSON), `file` |
| Kubernetes | `kubernetesLogs`, `kubernetesEvents`, `kubernetesMetrics` | (any of the above) |
| Archives | `objectStore` (replay) | `objectStore` (Parquet on S3, GCS, Azure, disk) |
| Another node | `actor` | `actor` |

Between them: [VRL, sample, suppress, lookup, aggregate](#sample-suppress-and-enrich), [fan-out](#fan-out-one-stream-several-destinations), durable queues and [dead letters](#dead-letters-and-replay). Metric events can only go to sinks that carry metrics; log-only sinks dead-letter them with a reason (route with a filter such as `.metric == null`).

## Reliable delivery across a crash

**Problem.** An edge node forwards logs to a center. The center goes down, or the edge is killed. You want every event to arrive afterwards.

**Config.** Give the sink a durable queue (SQLite file), generous retries and a dead-letter file (`examples/durable-queue/edge.yaml`):

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: otlp, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: upstream
    queuePath: /var/lib/tributary/upstream.queue.db
    maxQueuedBatches: 1000
    retry: {initialBackoff: "0.05s", maxBackoff: "0.5s", maxAttempts: 100}
    deadLetterPath: /var/lib/tributary/upstream.dead.ndjson
    otlpGrpc: {endpoint: "http://center:4317"}
pipelines: [{id: pass, outputs: [{sink: upstream}]}]
routes: [{source: otlp, pipeline: pass}]
telemetry: {metricsListen: "127.0.0.1:9464"}
```

**Try it.** Run the edge with the center down, send events, `kill -9` the edge, start the center, restart the edge on the same queue file:

```bash
$B send-test --endpoint http://127.0.0.1:4317 --count 2000
curl -s 127.0.0.1:9464/metrics | grep 'received_total{stage="sink:upstream"}'   # 2000 queued
kill -9 <edge pid>
# start the center, then restart the edge with the same config
curl -s 127.0.0.1:9464/metrics | grep tributary_events_recovered_total          # 2000 recovered, then delivered
```

**Observe.** `tributary_events_recovered_total{stage="sink:upstream"}` equals the events queued before the crash; the center receives all of them; the dead-letter file stays empty. If the destination stays down, `tributary_sink_retries_total` and `tributary_sink_circuit_open` rise and batches wait in the queue instead of being dropped. When the queue is full the source answers `RESOURCE_EXHAUSTED` and OTLP clients retry.

**Between nodes as actors.** `examples/actor-link` sends batches from an edge's `actor` sink to a center's `actor` source (see [cluster](configuration.md#cluster-node-to-node-actors)); the center is killed and restarted on the same address and every event arrives, because the sink keeps retrying until the center acknowledges.

**Limits.** At least once, so a crash can redeliver; durability starts at the sink queue, so events inside the source or pipeline stage at a crash are lost; `batching` merges before the queue, so batched events are not durable until flushed.

**Proof.** `bash examples/durable-queue/test.sh`, `bash examples/actor-link/test.sh`.

## Dead letters and replay

**Problem.** A destination refused events for longer than the retry budget. You want to know what was lost and send it later, unchanged.

**Config.** Set `deadLetterPath` on the sink; a short retry and breaker make the demo quick:

```yaml
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:9464"}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    deadLetterPath: ./dead.ndjson
    retry: {initialBackoff: "0.01s", maxBackoff: "0.05s", maxAttempts: 2}
    circuitBreaker: {failureThreshold: 3, openFor: "1s"}
    otlpGrpc: {endpoint: "http://127.0.0.1:4999"}    # nothing listens here yet
pipelines: [{id: p, outputs: [{sink: up}]}]
routes: [{source: in, pipeline: p}]
```

**Try it.**

```bash
$B run --config edge.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 50 --batch 10
curl -s 127.0.0.1:9464/metrics | grep dead_lettered_total      # climbs to 50 as batches give up
kill -TERM %1
$B dlq summary dead.ndjson                                     # "50 dead-lettered events", by sink stage and reason
# start a healthy receiver on 127.0.0.1:4999 (any OTLP gRPC receiver, or a tributary node with an otlpGrpc source)
$B dlq replay dead.ndjson --endpoint http://127.0.0.1:4999 --batch 20    # "replayed 50 of 50 events (skipped 0)"
```

**Observe.** Each dead-letter line is the whole event plus `stage`, `attempts`, `reason` and `failedAt`, so replay sends exactly what was undelivered and the edge's earlier transforms survive. If the receiver refuses a batch, replay stops and prints the `--skip N` value to resume from, so nothing is sent twice. Replay never edits the file; rotate it when done.

**Proof.** `bash examples/dlq/test.sh`.

## Blue-green config reload

**Problem.** Change a filter, a transform or a sink on a running node without dropping or duplicating events.

**Try it.** Run `examples/otlp-to-file/config.yaml`, then edit a transform and signal:

```bash
$B run --config node.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 100
# edit node.yaml
kill -HUP %1                      # prints: reloaded generation=2 abandoned_events=0
$B send-test --endpoint http://127.0.0.1:4317 --count 100     # served by the new generation
```

**Observe.** The new config is built as a whole new generation (actors, queues, listeners) beside the running one; one atomic swap sends new requests to it; the old generation drains and stops. A broken file (unknown id, VRL that does not compile, a sink that cannot open, an address that cannot bind) prints `reload refused` and changes nothing: the node keeps serving the old config. A durable queue is shared by both generations during the overlap, so queued batches are delivered once. `telemetry` is read at start and not reloaded; an agent in a fleet ignores SIGHUP because its config comes from the control plane.

**Proof.** `bash examples/reload/test.sh`: 100 events with `generation=blue`, 200 with `green` after the reload and after a refused reload, nothing lost.

## Parquet to an object store

**Problem.** Keep logs cheaply and query them with SQL.

**Config.** Batch so files are large, then write Parquet (zstd) to S3, GCS, Azure or a directory:

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: lake
    batching: {maxEvents: 1000, maxDelay: "30s"}
    objectStore: {url: "file:///tmp/lake"}        # s3://bucket/prefix, gs://..., az://...; credentials from the environment
pipelines:
  - id: main
    outputs: [{sink: lake}]
    transforms: [{vrl: {source: '.attributes.env = "prod"'}}]
routes: [{source: in, pipeline: main, filter: ".severity_number >= 9"}]
```

**Try it.**

```bash
mkdir -p /tmp/lake && $B run --config lake.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 3000 --batch 100
kill -TERM %1                                    # flushes open batches
duckdb -c "select count(*), min(severity_number) from read_parquet('/tmp/lake/dt=*/hour=*/*.parquet')"
```

**Observe.** 2000 rows with minimum severity 9 (DEBUG filtered out); `attributes` is JSON text with `env` set to `prod`; a few files under `dt=YYYY-MM-DD/hour=HH/`. Object names derive from the batch id, so a redelivered batch overwrites itself instead of duplicating. Cloud backends need credentials in the environment and are not exercised against real services by the tests.

**Proof.** `DUCKDB=/path/to/duckdb bash examples/object-store/test.sh` reads the files back with DuckDB (an independent Parquet reader); without `DUCKDB` the script prints `SKIP`.

## Fleet config by group and labels

**Problem.** Many nodes, different roles. You want shared config plus per-environment parts, composed rather than copied, with a safe rollout.

**Concepts.** A *config fragment version* is an immutable piece of config with `${param}` placeholders. A *group* selects nodes by labels (assigned at enrollment, trusted) and facts (self-reported), pins fragment versions and sets a rollout policy. A node in several groups gets the union; the same component id in two fragments is a conflict reported at preview, never an override. See [fleet files](configuration.md#fleet-files-config-fragments-and-groups).

```mermaid
flowchart LR
    op["operator"]:::user -- "fleet apply" --> cn["control node + object store<br/>composes config per node<br/>schedules the rollout, stores releases"]:::ctl
    ag["agent<br/>labels from its enrollment token"]:::data -- "Hello / Heartbeat / Task" --> cn
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

### Dry run (offline, no control plane)

```bash
$B preview --group prod.yaml --group everyone.yaml \
  --fragment ingest.yaml --fragment archive.yaml \
  --label fleet=acme --label env=prod
# stderr: matched groups; stdout: the composed config, loadable with `tributary run`
```

Exit 2 names the problem: a fragment version that does not exist, a missing required parameter, or two fragments defining the same id. A node that matches no group gets an empty config. Full file set: `examples/fleet-preview/test.sh`.

### Run a control plane and an agent

Both nodes need a platform file with a listen address ([configuration](configuration.md#platform-file-per-host)). The leader's config is `capabilities: [CAPABILITY_CONTROL]`; the agent's is `capabilities: [CAPABILITY_DATA]` plus `cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:9000"}]}`, nothing else.

```bash
# 1. the first admin token is signed with the control node's key file (its release file names it);
#    everything after goes through the admin API, served on the node's own port
export TRIBUTARY_ADMIN=http://127.0.0.1:9000
export TRIBUTARY_ADMIN_TOKEN=$($B fleet token-sign --key-file jwt.pem --role admin --ttl 1h)

# 2. control node (store is a directory here; s3://, gs://, az:// work for several replicas)
$B run --config leader.yaml --release-config leader.release.yaml \
  --control-store ./store &

# 3. publish a fragment and a group (validated, versions are immutable)
$B fleet apply --fragment fragment.yaml --group group.yaml

# 4. enrollment token that carries the labels, then start the agent
TOKEN=$($B fleet token-create --label role=edge --ttl 1h)
$B run --config agent.yaml --release-config agent.release.yaml \
  --leader leader --state-dir ./state --enroll-token "$TOKEN" &

# 5. observe
$B fleet status       # group=edge release=<ULID> state=completed members=1 on_desired=1 failed=0 pending=0
$B fleet nodes        # node=agent1 revoked=false labels=role=edge
```

The agent starts with no source, is granted its composed config, applies it through the same blue/green swap as SIGHUP, then serves OTLP (it prints `applied 1 task(s) from the leader` and `listening source=in ...`). The same API is REST: `curl -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" $TRIBUTARY_ADMIN/v1/tenants/tributary/nodes`.

### Change a group, roll out, pause, roll back

Every change to a group's fragments, software version or rollout policy creates a *release*; selectors do not. Choose the policy in the group file:

```yaml
rollout:
  canary: {cohortSelector: {matchLabels: {canary: "true"}}, bakeTime: "600s", then: {maxConcurrent: 10}}
  healthGate: {maxFailedPercent: 0, minHealthyTime: "60s"}
  autoRollback: true
# or rolling: {maxConcurrent: 5}   or   allAtOnce: {}
```

```bash
$B fleet apply --group group.yaml                       # new release: pending -> canary/rolling -> completed
$B fleet release pause --group edge --reason maintenance   # grants nothing new; nodes that hold a grant finish
$B fleet release resume --group edge
$B fleet release rollback --group edge --reason "bad path"  # previous content applied again as a new release
```

"Up to date" means the node's config digest equals the digest composed for it, so an unchanged node is never touched. Pausing and resuming are exercised by `examples/fleet-sync`; a canary with a health gate, including a release the canary rejects, by `examples/canary-rollout`; rolling by `make test-k8s`.

### What happens when the control plane dies

```bash
kill -9 <leader pid>                       # the agent logs "fleet sync: ..." and keeps ingesting
kill -TERM <agent pid>; # start the agent again with the same flags: it runs its cached last-known-good config
# start the leader again: the agent logs "leader reachable again" and proves itself with its saved secret
```

The agent keeps its running config and queues, retries with backoff up to 30 s, and on restart uses the config cached in `--state-dir` (digest-checked) when the leader is unreachable. Several control replicas can run on one object store; any serves any agent.

**Access control.** Admin tokens have roles: viewer (read), operator (change fleet state), admin (read the audit trail with `fleet audit`). The node verifies the token and role before the API runs; its TLS is the node's (`runtime.security.mtls`), and clients use `--admin-ca` for a private CA. Revoke a node with `fleet revoke NODE`.

**Proof.** `bash examples/fleet-preview/test.sh`, `bash examples/fleet-sync/test.sh`, `bash examples/admin-api/test.sh`.

## Signed software update with rollback

**Problem.** Upgrade the binary on a group of nodes, refuse anything not signed by you, and go back automatically if the new version does not come up.

```bash
# release process: sign and register (the private key never leaves it)
PUB=$($B fleet software-keygen --out release.key)      # prints the public key (hex)
$B fleet software-register --version 2.0.0 --artifact ./tributary-2.0.0 \
  --uri s3://releases/tributary-2.0.0 --key release.key --health-deadline 5m

# group file: add   desiredSoftwareVersion: "2.0.0"   then
$B fleet apply --group group.yaml          # refused if 2.0.0 is not registered

# every node: pin the public key and run under the supervisor (put THIS under systemd)
$B supervise --state-dir ./state -- run --config agent.yaml --release-config agent.release.yaml \
  --leader leader --state-dir ./state --enroll-token "$TOKEN" --software-key "$PUB"
```

**What happens.** The rollout engine moves software first, then config, with the group's rollout policy. The node downloads (limit 1 GiB), checks SHA-256 and the Ed25519 signature against its pinned key (a node without `--software-key` refuses every update), stages `<state-dir>/software/2.0.0/tributary`, points `software/current` at it, drains and exits 75; the supervisor starts the new binary, which must complete a heartbeat within `healthDeadline`. A release signed by another key is refused and the rollout halts (`state=failed` in `fleet status`) while the node keeps serving. A version that crashes or cannot start is reverted by the supervisor; one that hangs without confirming is reverted by the node at its deadline. Versions are immutable. Metric: `tributary_fleet_software_updates_total{result}`.

**Proof.** `bash examples/software-update/test.sh` covers signed 2.0.0 applied, a wrong-key 3.0.0 refused, an operator restart, and a 4.0.0 that does not start reverted by the supervisor. A container image update replaces all of this; use the orchestrator ([Kubernetes](#kubernetes-deployment)).

## Agents behind a firewall

**Problem.** Agents sit behind NAT or a firewall: no inbound port, no peer address.

**Config.** In the agent's platform file set a gateway and the thin profile; its node config names no peer:

```yaml
name: tributary
version: 1.0.0
node: {id: edge-1, listen_addr: "127.0.0.1:0"}
runtime:
  db: {connection_string: "sqlite:///var/lib/tributary/node.db", auto_migrate: true}
  security: {disable_auth: true, mtls: {enable_mtls: false}}
  services: {profile: thin_worker}
  gateway: {ws_url: "wss://leader.example.com:9000/ws", tenant_id: tributary, jwt_token_file: /run/tributary/gateway.token}
```

The agent keeps one outbound WebSocket session; enrollment, heartbeat, config grants, the cache and restarts all ride on it. With JWT authentication on at the leader (`runtime.security.jwt: {enable_jwt: true, private_key_file: cluster-key.pem}`), a worker needs an ES256 token signed by the cluster key. Mint it where the key lives:

```bash
$B gateway-token --key-file cluster-key.pem --tenant tributary --node-id edge-1 --ttl 1h        # prints the token
$B gateway-token --key-file cluster-key.pem --node-id edge-1 --out /run/tributary/gateway.token --renew-every 20m
```

The file is written atomically with mode 0600 and the worker re-reads it on every reconnect; lifetimes are 1 s to 24 h. The leader closes a session whose token expires or is revoked; a token signed by another key is refused and the worker never enrolls. Then enroll as in [fleet config](#run-a-control-plane-and-an-agent). The agent holds only its own short-lived token, never the cluster key.

**Proof.** `bash examples/thin-agent/test.sh` runs the fleet-sync flow with JWT authentication on, an agent with no peers and no listener, and a worker with a foreign token turned away.

## Fleet jobs

**Problem.** Run an operation on many nodes (or on the control plane) and know what happened, safely repeatable.

```bash
$B fleet operate diagnostics --label role=edge --max-concurrent 2   # prints tenants/<tenant>/jobs/<ULID>
$B fleet operate restart --label role=edge --max-concurrent 1       # exit 75; the supervisor starts it again
$B fleet operate drain --label role=edge --drain-timeout 30s        # flush and exit 0
$B fleet operate preview                                           # control-plane job: composes every enrolled node's config, reports problems
$B fleet jobs                       # job=<ID> kind=collect_diagnostics state=JobStateCompleted pending=0 granted=0 completed=1 failed=0
$B fleet job-results <ID>           # per node: succeeded, detail, output (diagnostics = a metrics snapshot)
$B fleet job-wait <ID> --timeout 60s    # standard long-running operation; exit 0 only on success
```

**Behaviour.**
- A job selects nodes by enrollment labels (none selects all) and gives each node one grant at a time, within `--max-concurrent`. Grants are leases: a node that returns later inside the job's `ttl` (default 24 h, at most 7 d) still gets it.
- *Persistent*: jobs and per-node state live in the control store; any replica continues them after a restart.
- *Idempotent*: `--request-id <ULID>` makes a repeated create return the same job; a node's result is accepted once per grant.
- *Retriable*: lapsed or failed grants retry up to `--max-attempts` (default 3) with backoff, then the node is marked failed; `fleet job-retry <ID>` gives failed nodes a fresh set and leaves completed ones alone.
- *Cancelable*: `fleet job-cancel <ID>` stops new grants and retries; a node already acting finishes.
- *Asynchronous API calls*: a control-plane job such as `preview` takes no selector, is claimed by a control replica under an expiring lease, returns at once, and is polled. Every job is also readable through the standard `google.longrunning.Operations` service (`GetOperation`, `ListOperations`, `CancelOperation`), which `job-wait` uses. REST paths are in the proto annotations of `proto/tributary/v1/fleet/job.proto` and `admin.proto`.

**Proof.** `bash examples/software-update/test.sh` (restart, diagnostics results, cancel) and `bash examples/thin-agent/test.sh` (preview job, wait, cancel, retry refusal, idempotent create).

## Kubernetes deployment

**Problem.** Run the control plane and agents on Kubernetes with one image and one config schema.

Manifests are in `deploy/k8s` (Kustomize `base` and an overlay per environment; `overlays/kind` is a throwaway cluster with an S3-compatible store). The control plane is a Deployment of identical replicas on a shared bucket (`ConfigMap tributary-control-store`); agents are a StatefulSet with a stable node id and a volume for secret, cache and queue; one multi-use enrollment token enrolls every pod:

```bash
scripts/build-linux-binary.sh && docker build -t tributary:dev -f deploy/docker/Dockerfile deploy/docker
kubectl apply -k deploy/k8s/overlays/kind                  # after creating the Secrets listed in operations
kubectl port-forward svc/tributary-control 8000:8000 &     # admin API on the node port; admin token, TRIBUTARY_ADMIN=https://127.0.0.1:8000 and --admin-ca for the node CA
tributary fleet token-create --label role=edge --max-uses 2 --ttl 1h     # put the token in Secret tributary-enroll
tributary fleet apply --fragment fragment.yaml --group group.yaml
tributary fleet status
```

Probes are `/live` and `/ready` on port 9464; `/metrics` is scraped from the same port. Required Secrets (node JWT key, node PKI, admin TLS), the optional thin-worker variant (a CronJob mints one short-lived token Secret per worker so the cluster key stays in the control namespace), and rollout notes are in [operations](operations.md#kubernetes).

**Proof.** `make test-k8s` (needs docker, kind, kubectl): two control replicas on one store, two agents enrolled with one token, a release rolled out across the loss of a control pod, and a thin worker syncing over one outbound `wss` session.

## Event breakers: raw streams to events

**Problem.** A shipper sends a byte stream, not events: Java stack traces span lines, an application writes JSON lines, a device sends CSV rows. You want one event per record, with structure.

**Config.** Sockets and tailed files take a `breaker` (full table in [configuration](configuration.md#event-breakers)); `examples/event-breakers/config.yaml` runs three:

```yaml
sources:
  - id: stack   # a record starts at a dated line; the lines after it belong to it
    tcp: {listen: "127.0.0.1:5141", breaker: {multiline: {startPattern: '^\d{4}-\d{2}-\d{2}', flushAfter: "0.2s"}}}
  - id: jsonl   # one JSON object per line becomes a structured body
    tcp: {listen: "127.0.0.1:5142", breaker: {json: {}}}
  - id: rows    # each datagram holds CSV rows; fields get names
    udp: {listen: "127.0.0.1:5143", breaker: {csv: {columns: [ip, message]}}}
```

**Try it.**

```bash
$B run --config examples/event-breakers/config.yaml &
printf '2026-12-27 boom\n  at a\n  at b\n2026-12-27 next\n' | nc 127.0.0.1 5141
printf '{"user":"ann"}\nnot json\n' | nc 127.0.0.1 5142
cat /tmp/tributary-breakers.ndjson
```

**Observe.** The stack trace is one event whose body keeps its newlines; `{"user":"ann"}` is a map body; `not json` is delivered as text with `breaker.parse_error`, never dropped. The record still open when a sender goes quiet is delivered after `flushAfter`. For a tailed file, the checkpoint stays before an open record, so a restart reads it again instead of losing it.

**Limits.** No byte-order-mark or encoding detection (input is read as UTF-8, invalid bytes replaced); CSV needs the columns declared (no header row); timestamps are extracted afterwards in VRL.

**Proof.** `bash examples/event-breakers/test.sh`; the checkpoint rule is proven by `file_tail_multiline_checkpoints_before_the_open_record` in `crates/runtime/tests/e2e.rs`.

## Sample, suppress and enrich

**Problem.** Debug-level volume costs more than it is worth, the same error repeats thousands of times, and events carry a host name but not the team that owns it.

**Config** (`examples/stateful-stages/config.yaml` has all three on separate sources):

```yaml
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms:
      - lookup: {path: /etc/tributary/teams.csv, keyField: attributes.host, matchColumn: host}
      - suppress: {keyField: attributes.host, window: "600s"}   # first event per host, then quiet for 10 minutes
      - sample: {rate: 10}                                      # then keep 1 in 10
```

**Try it.** `bash examples/stateful-stages/test.sh` runs it; by hand, post newline-delimited JSON to an `http` source (see [configuration](configuration.md#stateful-stages-sample-suppress-lookup)).

**Observe.** `tributary_events_dropped_total{stage="pipeline:<id>",reason="filtered"}` counts what sample and suppress removed, so in = out + dropped still holds; matching events carry `lookup.team` and the other table columns. A keyed `sample` keeps every event of the chosen keys, which keeps one user's or one trace's events together.

**Limits.** `suppress` windows follow event time and its key table is bounded (a full table forgets keys); `lookup` tables are read when a generation is built (reload to refresh) and are held in memory (up to a million rows); volume-adaptive sampling and roll-ups into metrics are not built yet.

**Proof.** `examples/stateful-stages/test.sh`; e2e tests `sample_keeps_one_in_n_and_counts_every_dropped_event`, `suppress_passes_the_first_event_of_a_key_and_counts_the_repeats`, `lookup_enriches_from_a_csv_table_and_a_missing_table_refuses_the_start`.

## Fan-out: one stream, several destinations

**Problem.** Keep everything cheaply in an archive, and send only errors to an alerting system.

**Config** (`examples/fan-out/config.yaml`):

```yaml
sinks: [{id: archive, file: {path: /var/log/archive.ndjson}}, {id: alerts, file: {path: /var/log/alerts.ndjson}}]
pipelines:
  - id: main
    outputs:
      - {sink: archive}
      - {sink: alerts, filter: '.severity_number >= 17'}
```

**Try it.** `bash examples/fan-out/test.sh`, or run the config and post newline-delimited JSON to the `http` source.

**Observe.** The archive gets every event, alerts only errors. `tributary_events_received_total{stage="pipeline:main"}` counts the events plus the extra copies and equals `sent`, so the counting rule holds. Each sink has its own retry, breaker, queue and dead-letter file, so one failing destination does not lose data for another.

**Limits.** Copies share the node's in-flight window (a stuck sink with an in-memory queue eventually slows the source; a durable queue isolates it); each event is copied per matching output.

**Proof.** `examples/fan-out/test.sh`; e2e tests `outputs_fan_out_with_filters_and_the_counting_rule_balances`, `an_event_that_matches_no_output_is_dropped_as_filtered_and_frees_its_slot`, `outputs_are_checked_at_load`.

## Usage accounting

**Problem.** Know how much data each tenant, group, node and source sent and each destination received, per minute, day or month, for capacity, chargeback or a license, including from nodes that were offline for a while.

**Config.** Nothing on a fleet agent (it keeps a ledger and sends 60-second windows to its leader). `usage: {windowSeconds: 2}` shortens the window for a demo.

**Try it.**

```bash
bash examples/usage-accounting/test.sh                      # leader + worker, kill the leader while sending, restart it
tributary usage report --from now-1h --group-by window,stage    # against your leader (TRIBUTARY_ADMIN, TRIBUTARY_ADMIN_TOKEN)
```

```
TIME                  STAGE       KIND      EVENTS      BYTES  WINDOWS  LATE
2024-02-29T13:18:46Z  source:in   received     500   65.8 KiB        1     0
2024-02-29T13:18:48Z  source:in   received     300   39.4 KiB        1     0   <- sent while the leader was down
2024-02-29T13:18:58Z  source:in   received     200   26.2 KiB        1     0
total                                         1000  131.4 KiB        3     0
```

**Observe.** The worker's `tributary_usage_windows_closed_total` rises while the leader is dead and `..._acked_total` stays; after the restart they meet and `tributary_usage_spool_age_seconds` falls to 0. The windows closed during the outage are stored under the minute they describe, none under the restart time, and the report's totals equal the events sent and the counters of the node.

**Limits.** Bytes use the node's own encoding, not the original protocol's wire size. A `kill -9` of a worker loses the window it was counting (at most one window). A range is at most 32 days per call; hourly rollups and a Parquet export are not built. The group of a window is the node's group when the leader received it.

**Proof.** `examples/usage-accounting/test.sh`; unit and property tests in `crates/kernel/src/usage.rs`; `crates/controlplane/src/usage.rs` (duplicates, tenant check, month boundary, skew, pagination); `crates/runtime/src/usage.rs` (disconnect, lost acknowledgement, leader restart, process restart, counter reset, overflow, reconciliation with the counters); e2e test `an_agent_reports_the_usage_it_counted_to_its_leader_over_the_fleet_actor`.

## Metrics from Prometheus targets

Scrape exporters (or this node's own `/metrics`) and treat each sample as an event: filter families, add labels, fan out, write to a file or http sink.

```yaml
sources:
  - id: scrape
    prometheus_scrape: {targets: ["http://app:9100/metrics"], interval: 15s, labels: {env: prod}}
routes:
  - {source: scrape, pipeline: keep, filter: 'starts_with!(.metric.name, "http_")'}
```

Runnable: [examples/prometheus-scrape](../examples/prometheus-scrape). Details and the log-only sink caveat: [configuration](configuration.md#sources).

## Kubernetes pod logs

Run `deploy/k8s/logs-collector` (a DaemonSet): each node's collector follows `/var/log/pods` with a `kubernetesLogs` source, joins partial CRI lines, tags every event with namespace, pod, uid and container, keeps a checkpoint on the node and forwards over OTLP through a durable queue. No RBAC or API access. Runnable on files: [examples/k8s-logs](../examples/k8s-logs).

## Kubernetes events and resource metrics

A `kubernetesEvents` source turns cluster events (OOM kills, evictions, failed scheduling) into log events you can route to alerts; a `kubernetesMetrics` source reports node and pod CPU and memory through the API server. Both use the pod's service account; the events Deployment is in `deploy/k8s/logs-collector/events.yaml` and the per-node metrics DaemonSet (remote write) in `metrics.yaml`. See [configuration](configuration.md#sources).

## Host metrics from every machine

Run the same binary as a thin collector with a `hostMetrics` source: CPU, memory, disks and network arrive as OpenTelemetry-named metric events, labelled with `host.name`, ready to roll up or forward. Runnable: [examples/host-metrics](../examples/host-metrics).

## Prometheus remote write

Add a `prometheusRemoteWrite` source and point `remote_write` in Prometheus (or Grafana Agent) at `http://host:9201/api/v1/write`; each sample arrives as a metric event you can filter, roll up with `aggregate` or fan out. Runnable: [examples/remote-write](../examples/remote-write).

## StatsD metrics

Point existing StatsD or DogStatsD clients at a `statsd` source (`listen: "0.0.0.0:8125"`) and route the metric events like any other: filter, enrich, fan out. Runnable: [examples/statsd](../examples/statsd).

## Logs and metrics into rollups

Turn a stream of events or timings into a few metrics: an `aggregate` transform groups by a field and emits count, sum, min, max, avg or p50/p95/p99 per window. Typical uses: requests per service per minute from access logs, latency maxima from StatsD timers, error counts for an alert. Runnable: [examples/aggregate](../examples/aggregate); details in [configuration](configuration.md#aggregate-events-to-metrics).

## Deliver to existing backends

One `http` sink type speaks Splunk HEC, Elasticsearch bulk, Loki push, OTLP/HTTP, Prometheus remote write and plain NDJSON (which also feeds ClickHouse `JSONEachRow`); a `syslog` sink forwards RFC 5424. Fan out one stream to several with pipeline `outputs`; failures retry with backoff, permanent refusals go to the sink's dead-letter file. Runnable: [examples/http-sink](../examples/http-sink), [examples/syslog-sink](../examples/syslog-sink). Format details and caveats: [configuration](configuration.md#sinks).

## Replay an archive or collect objects from a bucket

Archive with the `objectStore` sink (Parquet, partitioned by date and hour), replay later with an `objectStore` source through any pipeline into any sink: reprocess history after a pipeline fix, backfill a new destination, or collect JSON-lines objects (plain or `.gz`) another tool drops in a bucket. Progress is kept per object, so a restart continues where it stopped. Runnable: [examples/object-store-replay](../examples/object-store-replay). Details: [configuration](configuration.md#sources).

## Performance tuning

Cost is per batch, not per event. Small requests (a few events each) benefit from sink `batching` (for example `{maxEvents: 256, maxDelay: "0.1s"}`): in a local run with 4 events per request this raised throughput from about 132k to 300k events/s and cut CPU per event by a third. Stages hand batches to each other through bounded mailboxes, so a slow sink slows the source instead of dropping. Rules of thumb, with details in [operations](operations.md#throughput-tuning):

- batch before slow or per-request-priced sinks (object stores, OTLP over a network);
- keep VRL transforms short; each runs on every event;
- size `retry` and `queuePath` for the outage you want to ride out, not for the happy path.

### What it costs

Measured with `examples/bench` on one laptop (release build, OTLP in, a route filter, two VRL programs, batched file out, 8 senders, 256 events per request). Your machine will differ; run the benchmark to get your own numbers.

| Measure | Result |
|---|---|
| Events per second (one node) | about 560,000 (3 runs: 556,000 to 562,000) |
| Data per second in | about 49 MiB/s of event bytes (92 B per event) |
| Data per second out | about 111 MiB/s of NDJSON (314 B per line) |
| CPU per event | 5.2 to 5.5 microseconds, so about 185,000 events/s per core |
| Memory | about 70 MB idle, 124 to 136 MB under load |
| Delivered | exact count, nothing dropped |

Following log files (the edge case: 100 files, 200-byte lines, catching up on a backlog, batched file out): about 790,000 lines/s, 151 MiB/s, 2.4 microseconds of CPU per line, 472 MB resident while catching up a 2 GB backlog (`examples/bench/bench-tail.sh`).

One busy pipeline can use more cores with `shards: N` (stateless chains only): in the benchmark flow 4 shards moved 637k to 704k events/s (3 runs) (`SHARDS=4 examples/bench/bench.sh`).

What each kind of work adds per event (`examples/bench/bench-transforms.sh`, same load every row; CPU is the node's total per received event, including decode and output):

| Case | Events/s | CPU per event |
|---|---|---|
| pass-through, no stages | about 590,000 | 4.2 us |
| one VRL assignment | about 394,000 | 5.7 us |
| two VRL programs | about 364,000 | 5.9 us |
| parse with a regex | about 302,000 | 6.2 us |
| mask with two regex replaces | about 417,000 | 5.2 us |
| enrich from a CSV table | about 495,000 | 5.0 us |
| durable sink queue (SQLite) | about 637,000 | 4.7 us |
| route filter, drop 1 of 3 | about 820,000 | 5.4 us per received event |
| sample 1 in 10 (drops 9 of 10) | about 1,640,000 | 3.2 us per received event |

Reading: about 4 us is the fixed cost of receiving, converting and writing an event; each stage adds 0 to 2 us. Dropping early is cheap, because dropped events skip the rest of the pipeline.

Steady load at a fixed rate (`examples/bench/bench-steady.sh RATE SECONDS`, 30 s, 3 runs, nothing dropped in any run):

| Offered load | CPU | Memory |
|---|---|---|
| 10,000 events/s (1.3 MiB/s) | 12 to 14% of one core | 104 to 110 MB |
| 100,000 events/s (13.4 MiB/s) | 74 to 76% of one core | 120 to 126 MB |

Sizing rule of thumb: a worker with one core and 128 MB carries about 100,000 events/s. Cores needed = events per second / 135,000 (peak, unpaced), then double it for headroom. Memory is about 150 MB per node plus your queue size. For comparison, the OpenTelemetry Collector's own published test at 10,000 log records/s uses about 9% of one core and 82 MiB (a plain pass-through, no processors); the two are on different machines, so read them as the same order of cost, not a ranking.

Measure with the benchmark, which builds a release binary, drives it with `send-test` and prints CPU seconds, resident memory and delivered lines:

```bash
examples/bench/bench.sh 1000000 8 256        # events, concurrency, batch
```

It is a measurement, not a pass/fail test, and is not part of `make test-examples`. `examples/bench/bench-otelcol.sh` runs the same flow through another OTLP-capable collector you supply, for comparison (`COLLECTOR=/path/to/binary`).

## Mask sensitive data

Mask before the data leaves the node: a `vrl` transform rewrites the field with `replace` and a regex per rule (card numbers, email addresses, tokens), or removes it with `del(.attributes.password)`. Because the transform runs before the sink and its durable queue, the raw value is never written or sent. Put the rules in a config fragment and every node in a group gets them in the same rollout. Runnable: [examples/redact](../examples/redact).
