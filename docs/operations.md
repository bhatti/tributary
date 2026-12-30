# Operating a node

Describes only what is built today.

## Commands
- `tributary validate --config F`: exit 0 valid, 2 invalid; the message names the field or the VRL location.
- `tributary run --config F [--drain-timeout SECONDS]`: runs until SIGINT or SIGTERM, then stops accepting, finishes in-flight events, exits 0. Exit 1 if the drain budget ran out (the leftover events are counted, see below).
- `tributary send-test --endpoint URL [--count N --batch N --concurrency N]`: synthetic OTLP logs.

## Health and metrics (when `telemetry.metricsListen` is set)
- `/live`: the process is up. `/ready`: sources are bound and the node is not draining (503 otherwise). `/metrics`: Prometheus text.

## Counting rule
For every stage, `in = out + dropped + dead_lettered`.
- `tributary_events_received_total{stage}` and `tributary_events_sent_total{stage}` (for every stage, received = sent + dropped + dead-lettered)
- `tributary_sink_write_duration_seconds{stage,result}` (histogram of sink write latency), `tributary_sink_circuit_open{stage}` (1 while the breaker refuses calls), `tributary_build_info{version}`
- `tributary_pipeline_batches_total{stage,shard}`: batches taken by each copy of a sharded pipeline (shard `0` when not sharded; at most 64 values)
- `tributary_events_dropped_total{stage,reason}` with reasons `filtered`, `invalid`, `overflow`, `sink_failed`, `shutdown`
- `tributary_events_dead_lettered_total{stage}` (events written to a sink's dead-letter file)
- `tributary_sink_retries_total{stage}`
A pipeline with several outputs counts each extra copy as an event entering the stage, so the rule still holds ([outputs](configuration.md#outputs-fan-out-and-routing-by-condition)).
Stages are named `source:<id>`, `pipeline:<id>`, `sink:<id>`, and `node` for shutdown leftovers.

## Usage accounting
How much data came in and went out is answered by standard counters, with nothing stored by tributary:

| Series | Meaning |
|---|---|
| `tributary_events_received_total{stage="source:<id>"}` | events a source accepted |
| `tributary_bytes_received_total{stage="source:<id>"}` | bytes of those events |
| `tributary_events_sent_total{stage="sink:<id>"}` / `tributary_bytes_sent_total{stage="sink:<id>"}` | events and bytes a sink delivered (a sink's dead-lettered and dropped events are counted separately) |

Bytes are the size of the batch in the node's own encoding (a protobuf `EventBatch`), the same for every protocol, so sources and sinks are comparable; they are not the wire size of the original protocol. Events removed by a route filter or a transform before reaching a pipeline add no bytes. A restart resets the counters; `increase()` handles that.

`deploy/observability/usage-rules.yaml` holds recording rules (per source and sink, daily and 30-day totals, drops by reason). For several tenants, add a `tenant` label through target relabeling and keep it in the `by (...)` lists. `tributary usage report --prometheus http://prometheus:9090 --period 7d` prints events and bytes per source and sink from any Prometheus-compatible query API. Example: `examples/usage-accounting`.

## Metrics reference
All series follow OpenTelemetry/Prometheus conventions: counters end in `_total`, durations are `_seconds` histograms, and every label value comes from a closed set (stage ids from the config, enums, gRPC codes), so cardinality is bounded by the configuration, never by traffic.
- Data path: the counting-rule series above, the usage series `tributary_bytes_received_total{stage}` and `tributary_bytes_sent_total{stage}` ([usage accounting](#usage-accounting)), plus `tributary_events_recovered_total{stage}`, `tributary_sink_circuit_rejections_total{stage}`, `tributary_sink_queued_events{stage}`.
- Admin API: `tributary_admin_requests_total{protocol,method,code}` and `tributary_admin_request_duration_seconds{protocol,method}`. gRPC calls carry their method and gRPC code; REST calls are `method="rest"` with the HTTP status. A call the node refuses for its token or role never reaches us, so it shows only in the node's own `plexspaces_grpc_auth_*` metrics. The gRPC code of a failure comes from the error class (`status_of`).
- Drop reasons: `aggregated` (absorbed by an aggregate stage; expected, not a loss), `filtered`, `invalid`, `overflow`, `sink_failed`, `shutdown`.
- Connectors: `tributary_source_scrapes_total{source,result}` (prometheus_scrape; alert on a rising `error` rate), `tributary_source_requests_total{source,code}` (http and remote write), `tributary_source_connections_total{source,result}` (syslog tcp), `tributary_source_file_truncations_total{source}` and `tributary_source_checkpoint_errors_total{source}` (file tail; alert on a growing checkpoint error count, because the checkpoint then stops advancing and a restart re-reads more), `tributary_source_objects_total{source,result}` (object store source; a rising `error` count means reads fail and are retried every poll, `skipped` means objects of an unknown kind or too large).
- Supervision: `tributary_supervisor_restarts_total{child_kind}` counts components the supervisor restarted after a failure and `tributary_supervisor_gave_up_total{child_kind}` those it stopped restarting (`child_kind`: `pipeline`, `sink`, `relay`, `job_runner`, `source`). See Supervision below.
- Fleet (agent): `tributary_fleet_heartbeats_total{result}`, `tributary_fleet_config_apply_total{status}`, `tributary_fleet_tasks_total`, `tributary_fleet_task_results_total`, `tributary_fleet_software_updates_total{result}`, `tributary_fleet_cache_rejected_total`, `tributary_fleet_cache_write_errors_total`; (control plane) `tributary_fleet_heartbeats_received_total`, `tributary_fleet_heartbeats_throttled_total`, `tributary_fleet_heartbeat_interval_seconds`, `tributary_fleet_refused_total{code}`, `tributary_jobs_created_total{kind}`, `tributary_job_attempts_total{outcome}`.
- Shipped with the repo: `deploy/observability/alerts.yaml` (Prometheus rules: drops, open breaker, dead-lettering, slow sink, queue backlog, refused agents, failing applies and jobs, admin error rate and latency) and `deploy/observability/dashboard.json` (Grafana). `make check-observability` fails when a series breaks the naming rule or when the rules or dashboard name a series the code does not emit.
- Suggested objectives: no drops other than `filtered` over 30 days (0 events lost), admin API 99% of requests non-5xx and p99 under 1 s, agents converge on a release within the rollout's bake time plus 10 minutes.

## Heartbeat pacing and backpressure

Heartbeats are the fleet's steady load, so the control plane paces them instead of letting them pile up:

- **Interval.** `control.heartbeatInterval` (default 10 s) is what an idle replica tells nodes. Nodes add up to 10% random jitter, so a fleet that restarted together drifts apart.
- **Backpressure.** The replica measures how busy deciding heartbeats keeps it (busy time over the last 10 s). Above 50% it stretches the interval it tells in proportion (twice as busy as that, twice as long), up to `control.maxHeartbeatInterval`, so offered load falls to what it can serve. The interval returns to the configured one as the load leaves the window. Gauge `tributary_fleet_heartbeat_interval_seconds` shows what it is telling now.
- **Shedding.** Past 150% busy (`control.shedUtilization`, default 1.5) stretching is not enough: the replica answers `THROTTLED` with `retry_after` at once, without deciding the heartbeat or touching the store (`tributary_fleet_heartbeats_throttled_total`, `tributary_fleet_refused_total{code="Throttled"}`). Nothing changes on the node, which keeps running its current config.
- **Agents back off.** After a failed or throttled round an agent waits with exponential backoff (1 s doubling to 5 min) and random "equal" jitter in the second half of each step, never less than the `retry_after` it was told, and returns to the told interval after one success (`tributary_fleet_heartbeats_total{result="throttled"}` counts the throttled rounds on the agent).

### Tested at fleet size

The end-to-end suite runs a fleet of real agents (each a node with its own config cache) against one leader: all enroll and apply the granted config, the leader counts each exactly once, and after the leader restarts on the same address with the same store every agent is served again. A control plane that sheds answers `THROTTLED` with `retry_after`, which agents honor. Larger fleets are exercised by the heartbeat benchmark (`cargo bench -p tributary-controlplane --bench heartbeat`, tens of thousands of nodes) and by the ignored `a_large_fleet_*` test (`SWARM_AGENTS=<n>`).

### File tail memory

Following 100 files with a 2 GB backlog (10M lines) delivered 790k lines/s (151 MiB/s) at 2.4 us of CPU per line, with 472 MB resident. Memory is bounded by the in-flight window and about 1.5 MB per followed file, not by the backlog: 50x more backlog cost 2.6x the memory. Run `examples/bench/bench-tail.sh`.

### Leader capacity

Measured with `cargo bench -p tributary-controlplane --bench heartbeat` (one replica, in-memory store, laptop; network and object-store latency are not included):

| Fleet | Memory (whole process) | Heartbeats/s when warm | Whole fleet connecting at once |
|---|---|---|---|
| 10,000 nodes | 66 MB | 825,000 | served at once |
| 50,000 nodes | 168 MB | 867,000 | 2 rounds |
| 100,000 nodes | 291 MB | 854,000 | 6 rounds (about a minute; the leader sheds and agents retry) |

About 1 KB of memory per node. A 100,000-node fleet at a 10 s interval sends 10,000 heartbeats/s, about 1% of what one replica decides. The cold start of a whole fleet is the costly moment; the leader protects itself by shedding (`control.shedUtilization`) and agents keep running from their cache while they wait.

## Control plane catalog refresh

A control-plane replica decides heartbeats from an in-memory snapshot of the groups, the fragment versions they pin, release pauses and live jobs. Every write that changes one of them appends a catalog marker, and a replica asks whether the marker moved at most once per second, so a change made through another replica takes effect within about one second (the replica that took the write also waits for its next refresh). A node that already runs the target of a completed rollout needs no store access at all for its heartbeat.

## Supervision
Long-lived components run as children of a PlexSpaces supervisor, so a failure restarts the component instead of silently ending it. Today the sink relay (the task that drains a sink's queue and calls the destination) is supervised: if a write panics, the relay is restarted with a fresh relay over the same queue, and the batch that was being delivered is given back to the queue at once and delivered again (at-least-once; for a durable queue nothing is lost; at most a duplicate). The admin API's job runner is supervised the same way (`child_kind="job_runner"`). Pipelines and sinks are not: their mailboxes hold batches, a restart would discard them, and their handlers return errors instead of panicking. A child may restart 5 times in 60 s (restarts are at least 100 ms apart); past that the supervisor gives up on it, `tributary_supervisor_gave_up_total` counts it and the `TributarySupervisorGaveUp` alert fires. The node then drains and exits with code 1, so `tributary supervise` or the orchestrator starts it again with its backoff; durable queues keep their batches across that restart. A handler that returns an error is an error reply and does not restart anything. Proof: the `a_panicking_sink_write_restarts_the_relay_and_loses_nothing` end-to-end test, with the restart counted once and no event dropped.

## Backpressure
At most `max_in_flight_batches` (default 256) batches are inside a node. When full, the OTLP source waits up to one second, then answers `RESOURCE_EXHAUSTED`; standard OTLP clients retry. Nothing is dropped silently.

## Sink failures
Per sink: `retry {initialBackoff, maxBackoff, maxAttempts}` (defaults 100 ms, 30 s, 5): exponential backoff with full jitter, transient failures only (OTLP `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED` and similar; file I/O errors). Permanent failures (`INVALID_ARGUMENT`, `UNAUTHENTICATED`, ...) are tried once. When a batch gives up: with `deadLetterPath` set it is appended there as NDJSON with the stage, attempts and reason, so it can be replayed; otherwise it is counted as `dropped{reason="sink_failed"}`. The retry holds the batch's slot in the window, so a failing sink slows the source instead of growing memory.

## Shutdown
Events still in flight when the drain budget ends are counted as `dropped{stage="node",reason="shutdown"}` and the process exits 1 with the number.

## Persistent sink queue

Every sink has a queue built on PlexSpaces' channel and `OutboxRelay` (we do not run our own retry or queue code): the sink actor enqueues each batch, the relay delivers it with backoff (a nack with delay), AIMD concurrency, and acknowledges it only after the sink accepts it, so delivery is at-least-once.

- `queuePath: /var/lib/tributary/sink.db` makes the queue a SQLite file. A batch is durable once queued; after `kill -9` or a restart on the same file, queued batches are delivered (counted in `tributary_events_recovered_total{stage}`, and in `tributary_events_received_total` for the new run). `maxQueuedBatches` (default 10000) bounds the file; when full, the sink stops accepting and the pressure reaches the source as `RESOURCE_EXHAUSTED`.
- Without `queuePath` the queue is in memory (lost on exit) and bounded by the in-flight window, as before.
- Durability starts at the sink queue. A batch still inside the source or pipeline stage when the process is killed is lost; the client got its OTLP ack before the sink queued it. (Moving the queue to the source side is a later decision.)
- Give-up policy: `retry.maxAttempts` (at most 100) bounds retries; with `maxBackoff` of 30 s that is about 50 minutes of outage before a batch is dead-lettered. Size both for the outage you want to ride out. Permanent failures are not retried.
- A graceful stop waits for the in-flight window and then for queued events, within the drain budget. Events still queued in a durable queue are kept for the next start; the log says how many.
- A delivery stuck in the sink when the node stops is abandoned after a one-second grace period; the durable queue redelivers it (it was never acknowledged).
- Crash test with real processes: `examples/durable-queue/test.sh` (run by `make test-examples`).

## Circuit breaker

Per sink, `circuitBreaker {failureThreshold (default 5), openFor (default 10 s, whole seconds)}`, using PlexSpaces' `CircuitBreaker`. After `failureThreshold` consecutive transient failures the sink is not called until `openFor` has passed; then one probe call decides. While open, queued batches wait (a durable queue keeps them) and each refusal is counted in `tributary_sink_circuit_rejections_total{stage}`; refusals do not use up a batch's `maxAttempts`. A permanent failure (the destination answered) does not count against the circuit.

The delivery loop belongs to the sink actor: it starts in the actor's `init` and stops in `terminate`.

## Reload (blue/green)

`kill -HUP <pid>` (or `RunningNode::reload` from the embedding application, which is what config sync will call) replaces the running config. Nothing needs a restart.

How: the new config is built as a new *generation* (its own pipeline and sink actors, queues, window) next to the running one. If anything fails (invalid file, VRL that does not compile, a sink that cannot open, an address that cannot be bound), nothing changes and the node says so. Otherwise one atomic swap sends new requests to the new generation; requests already inside the old one finish there; the old generation is drained (up to `--drain-timeout`) and its actors are stopped through PlexSpaces' graceful actor stop. `reloaded generation=N abandoned_events=M` is printed; `M` is non-zero only if the drain budget ran out (those events are counted as `dropped{reason="shutdown"}`).

- Sources and the metrics server are keyed by their listen address: unchanged ones keep serving without a gap; a changed address is bound before the swap, the old one is closed after it (in-flight requests finish); a removed source stops.
- A durable queue (`queuePath`) is shared by the old and new generation during the overlap. Batches the old generation could not deliver are delivered by whichever generation's relay claims them, once.
- Overlap behaviour to know: for a short time both generations may write to the same file sink path; each batch is one write, but lines from the two generations can interleave at batch granularity. Circuit-breaker state and retry attempts start fresh in the new generation.
- Both generations count into the same metrics; there is no per-generation label.
- Tested with a real process: `examples/reload/test.sh`; and in `crates/runtime/tests/e2e.rs` (reload under load loses and duplicates nothing, failed reload changes nothing, source moves address, durable queue handed over).

## Dead-letter files: inspect and replay

A sink's `deadLetterPath` holds one JSON line per event (proto3 JSON of `tributary.event.v1.DeadLetterRecord`: `stage`, `attempts`, `reason`, `failedAt`, `source`, `resource`, `event`). The record is lossless (bytes, 64-bit integers, nested values), so replay sends exactly what was undelivered.

- `tributary dlq summary FILE`: event count by sink stage and reason, and the time range.
- `tributary dlq replay FILE --endpoint http://host:4317 [--batch 500] [--skip N]`: resends the events in order as OTLP logs (a file holding metric events is refused up front, because OTLP logs cannot carry them). If the receiver refuses a batch it stops and prints how many events were replayed and the `--skip` value to resume from, so nothing is sent twice. Replay does not edit the file; remove or rotate it when you are done.
- Example with real processes: `examples/dlq/test.sh`.


## Composable fleet config (dry run)

Fleet config is never inherited. It is built from **config fragments** (versioned, immutable pieces: sources, sinks, pipelines, routes with `${param}` placeholders). A **group** selects nodes by `labels.*` (assigned by the control plane) and `facts.*` (self-reported) and pins the fragment versions it applies, with parameter values. Groups that match the same node compose by union; two fragments defining the same source, sink or pipeline id are an error, never a silent override. `$${` writes a literal `${`.

Preview what a node would receive, offline:

```sh
tributary preview --group prod.yaml --group everyone.yaml \
  --fragment ingest.yaml --fragment archive.yaml \
  --label fleet=acme --label env=prod [--fact os=linux] [--capability data]
```

It prints the matched groups on stderr and the composed, validated config (YAML, loadable with `tributary run`) on stdout; exit 2 on any error (unknown fragment version, missing required parameter, id conflict, invalid result). See `examples/fleet-preview/test.sh` for a worked set of files. Rollout (all at once, rolling, canary with a health gate and automatic rollback) is part of the group contract in `proto/tributary/v1/fleet/group.proto`; see [fleet](fleet.md).

## Renamed config keys

Pipeline `functions:` is now `transforms:`. Node-level `batching` was removed: set `batching` on each sink.

## Metrics over OTLP

`telemetry: {metricsListen: "127.0.0.1:9464", otlpEndpoint: "http://collector:4317", otlpInterval: "10s"}` serves the same series on `/metrics` (Prometheus) and pushes them over OTLP/gRPC (cumulative sums, gauges, histograms with the same names and labels, resource `service.name=tributary`). The recorder is process-wide, so `otlpEndpoint` and `otlpInterval` are read at start; a reload does not change them. PlexSpaces' own series are included.

## Two config layers: platform file and node config

`tributary run --config node.yaml [--release-config host.yaml]`.

- **Platform file** (`--release-config`): per host, static. It is a PlexSpaces release spec, used as written: `node.id`, `node.listen_addr`, `runtime.db` (for example `sqlite:///var/lib/tributary/node.db`, migrations run at start), `runtime.security` (authentication, JWT and mTLS keys), `shutdown`. Secrets come from the environment, never from the file. A file that cannot start the node ends the process with the reason; there is no silent fallback. Without the flag the node runs embedded: in memory, no authentication, an ephemeral loopback port (single-process use and tests).
- **Node config** (`--config`): the product's schema, composed from config fragments and hot-reloaded (sources, sinks, pipelines, routes, telemetry, peers). It never carries identity, keys or host paths.

## Nodes talk as actors

Between nodes the data moves as PlexSpaces actor messages, not as an ad-hoc protocol. A receiving node declares an actor source; a sending node lists its peers and declares an actor sink:

```yaml
# center: node.id and node.listen_addr (for example 0.0.0.0:9000) are in its platform file
sources: [{id: from_edge, actor: {}}]
# edge
cluster: {peers: [{nodeId: center, address: "http://center.internal:9000"}]}
sinks: [{id: to_center, actor: {peer: center, source: from_edge, ackTimeout: "5s"}}]
```

The sink asks the peer's ingest actor and waits for its acknowledgement, which is sent only after the peer's router accepted the batch. Until then the batch stays in the sink's queue (retries, circuit breaker, dead letters, optional durable `queuePath`), so delivery is at least once. A peer that is down, unknown yet or busy is a transient failure. Nodes may be started in any order; a reload may add peers. Node-to-node authentication is PlexSpaces' node tokens over TLS, set in the release file's `runtime.security` (see [security](security.md) and the Kubernetes section); without it, run peers on a trusted network. OTLP stays the protocol for third-party senders.

## Fleet sync: config rollout from a control-plane node

A node with `capabilities: [CAPABILITY_CONTROL]` started with `--control-store DIR_OR_URL` serves agents; a node started with `--leader NODE_ID --state-dir DIR` (and `--enroll-token T` the first time) is an agent. Both need `--release-config`, because peers must reach each other. The leader must be listed in the agent's `cluster.peers`.

```
tributary fleet apply --fragment f.yaml --group g.yaml   # validate + publish through the admin API
tributary fleet token-sign --key-file jwt.pem --role admin   # once: the first admin token (the node's key file)
export TRIBUTARY_ADMIN_TOKEN=...  TRIBUTARY_ADMIN=http://127.0.0.1:9000   # the control node's listen_addr
tributary run --config leader.yaml --release-config leader.release.yaml --control-store ./store
tributary fleet token-create --label role=edge --ttl 24h   # via the admin API; prints a one-time token
tributary run --config agent.yaml  --release-config agent.release.yaml --leader leader --state-dir ./state --enroll-token <token>
tributary fleet status                              # current release, its state and node counts per group
tributary fleet release pause --group edge          # or resume / rollback
tributary fleet nodes                              # enrolled nodes and their labels (admin API)
tributary fleet revoke NODE                        # refuse a node from now on (admin API)
```

- **Identity:** an operator creates a token that carries the labels; the node redeems it once and receives a random secret that it keeps in `--state-dir/node-secret` (mode 0600). The control plane stores only hashes. Every request carries the node id and secret; labels always come from the enrollment record, never from the agent. A token enrolls one node unless it was created with `--max-uses N` (pods created from one manifest): then up to N distinct node ids may redeem it before it expires, each gets its own secret, and a node id can enroll only once; every refusal (unknown, expired, used, taken id) looks the same. A revoked node is refused within 15 s. The node id is the release file's `node.id`, so it is stable.

- **Messages (one actor, `fleet-control`):** the agent sends `Hello` once (values fixed for the process: node id, boot id, version, os, arch, capabilities, labels), then a periodic `Heartbeat` with only changing values (running config digest, last apply, health, queued events). The reply sets the next interval, may ask for a new Hello (leader restart or failover), and lists task hints. A hint is small (kind, id, expiry); the agent redeems it with a `TaskRequest` and reports a `TaskResult`.
- **Rollout:** a group's rollout policy (all at once, rolling, canary with bake time, health gate) decides who gets a hint. Every control replica grants; the store serializes concurrent writers of a rollout (create-only put, retry on conflict), so no election is needed and an agent may use any replica. "Up to date" means the node's config digest equals the digest of the config composed for it, so an unchanged node is never touched.
- **State:** groups, fragment versions, rollout state are objects in the control store (create-only versioned log), so several control replicas run at once and any can serve any agent. A directory works on one host; `s3://`, `gs://`, `az://` need credentials in the environment.
- **Agent safety:** a config is applied only if its digest, schema and semantics check out; it goes through the same blue/green reload as SIGHUP. The last applied config is cached in `--state-dir` (one file, atomic replace, digest checked). On start the agent runs the cache when it is intact, else the `--config` file. A dead leader never stops the data path: the agent keeps its running config and queues, retries with backoff up to 30 s and logs `fleet sync: ...`. SIGHUP is ignored on an agent because its config belongs to the leader.
- **Metrics:** `tributary_fleet_heartbeats_total{result}`, `tributary_fleet_tasks_total{kind,result}`, `tributary_fleet_config_apply_total{status}`, `tributary_fleet_cache_rejected_total`, `tributary_fleet_cache_write_errors_total`, and on the leader `tributary_fleet_heartbeats_received_total`, `tributary_fleet_task_results_total{outcome}`, `tributary_fleet_refused_total{code}` (code `Unauthenticated` counts failed logins).
- **Groups and releases.** `fleet apply` creates a config fragment (once) and a version of it (immutable, named `<fragment>/versions/<ULID>`; a `${placeholder}` without a declared param is refused), then creates the group or updates it with its file content. A group may only pin versions and a software version that exist. Every change to a group's fragments, software version or rollout policy creates a **release** (`releases/<group>/<ULID>`, linked to the previous one); a selector change does not, because it changes who is selected, not what they run. The state shown for the current release follows its rollout: `pending`, `canary`, `rolling`, `completed`, or `failed` when the health gate halted it; an older release is `completed` or `rolled_back` (superseded before it finished). `fleet release pause` stops new grants (nodes that already hold one finish); `resume` lifts it; `rollback` applies the previous release's content again as a new release and marks the rolled-back one `rolled_back`. A `failed` release is left by a rollback or a new release, not by resume, because the failing nodes would report the same failure again. `PreviewNodeConfig` shows the config a node with given labels would get, with an optional proposed group; component ids defined by more than one fragment version come back as structured `conflicts`. The first time the leader grants a given composed config it stores it as an immutable resolved config (`GetResolvedConfig`, one record per distinct digest); a preview's resolved config is not stored. Create and update calls accept a `request_id` (a ULID): a retry with the same id returns the first response and does nothing twice; an id belongs to one method.
- **Admin API.** A control node serves gRPC and REST on its node port, behind the node's authentication: nodes (list, revoke), enrollment tokens, config fragments and their versions, groups, releases, software releases and operations. The REST paths, verbs and JSON are exactly the `google.api.http` annotations in `proto/tributary/v1/fleet/admin.proto` (OpenAPI documents under `docs/tributary`). Every call carries `Authorization: Bearer <token>`; the node checks the token and the role the proto declares for the method before the API runs (viewer reads, operator changes fleet state, admin also reads the audit trail), and every mutation writes an audit entry before it acts (no entry, no change). A tenant is one store, so a request for another tenant is "not found". Every `fleet` command except `token-sign` (the bootstrap of the first token) is a client of this API (`--admin`/`--token` or `TRIBUTARY_ADMIN`/`TRIBUTARY_ADMIN_TOKEN`), so the start order is: sign the first token with the node's key file (`fleet token-sign`), start the control node, then apply. TLS is the node's (`runtime.security.mtls` in the release file). Clients use `https://` URLs and `--admin-ca FILE` (or `TRIBUTARY_ADMIN_CA`) for a private CA. `tributary fleet audit` lists the audit trail (admin role).
- **Jobs.** `tributary fleet operate restart|drain|diagnostics --label role=edge --max-concurrent 2` creates a one-shot job for the nodes the labels select (nodes that check in within 24 hours of its creation); each node gets it once through the same slot limits as a rollout. Restart exits with code 75 (the supervisor starts the node again); drain flushes within `--drain-timeout` and exits 0 (the supervisor stops). A job stops applying after its `ttl` (default 24 h, at most 7 d); `tributary fleet job-cancel ID` stops granting it to more nodes (operator role; REST `POST /v1/tenants/{tenant}/jobs/{id}/cancel`). `tributary fleet jobs` shows the state (running, completed, expired, cancelled) with the pending, granted, completed and failed counts (`unreached` counts enrolled, unrevoked nodes whose labels match and that have not checked in for the job; selectors on self-reported facts cannot be judged for them). A node whose grants keep lapsing without a result is marked failed after `max_attempts` grants (default 3). `diagnostics` makes each node report a snapshot of its own metrics (Prometheus text, up to 64 KiB); read it with `tributary fleet job-results ID` (REST `GET /v1/tenants/{tenant}/jobs/{id}/results`). **Jobs also run on the control plane.** A spec whose action is control work (`preview`: `tributary fleet operate preview` composes the config of every enrolled node from the current groups and lists conflicts or errors per node, read with `job-results`; `prune`: `tributary fleet operate prune --retention 7d` deletes finished jobs older than the retention together with their state and results, never a running job, and reports how many it removed) is the same Job resource, takes no selector, and is claimed by a control replica as the pseudo-node `leader` with an expiring grant (the same lease, attempts and backoff a node has); it returns at once and is polled, which is how asynchronous API calls are modelled. A replica that dies mid-run lets its lease lapse and another runs the job again; the result is written once. Any job can also be read through the standard `google.longrunning.Operations` gRPC service (`GetOperation`, `ListOperations`, `CancelOperation`; the operation name is the job name, `done` means it left the running state, the response is its results, and cancelled, expired or all-failed jobs carry an error); `tributary fleet job-wait ID --timeout 60s` waits that way and exits 0 only on success. Adding a job kind is one spec message in `job.proto`, one arm in `jobs::node_task` (node work) or `leader_jobs::handle` (control work), and, for node work, one task action handler in the agent. **Metrics.** (see also Metrics reference) `tributary_jobs_created_total{kind}` counts created jobs; `tributary_job_attempts_total{outcome=ok|retry|failed}` counts node results (a `retry` is a failure that will be tried again). **Guarantees.** Persistent: a job and its per-node state live in the control store, so any replica can continue it after a restart. Idempotent: `--request-id ULID` (the id becomes the job id) makes a repeated create return the same job; a node's result is accepted once per grant (grants carry a fencing id) and results are kept per attempt. Retriable: a grant that lapses or a task that fails is retried up to `max_attempts` (default 3) with backoff (5 s, doubling, at most 5 min) and then marked failed; `tributary fleet job-retry ID` (REST `POST …/jobs/{id}/retry`, operator role) gives failed nodes a fresh set, leaves completed nodes alone, and is refused for cancelled or expired jobs. Cancelable: `job-cancel` stops new grants and retries; a node already acting finishes. A job never assumes a node is connected: grants are leases that expire, a node that returns later inside the `ttl` still gets the job, and any control replica can accept a node's result.
- **Software updates.** A group's `desiredSoftwareVersion` names a registered release; nodes on another version are updated through the same rollout (rolling, canary, health gate), software first, then config.
  - Sign and register: `tributary fleet software-keygen --out release.key` prints the public key (hex) that every node gets as `run --software-key`; `tributary fleet software-register --version 2.0.0 --artifact ./tributary --uri s3://bucket/tributary-2.0.0 --key release.key` stores the digest and signature (versions are immutable). `fleet apply` refuses a group that names an unregistered version.
  - On the node: download (object-store credentials from the environment, size limit 1 GiB), check SHA-256, check the Ed25519 signature against the pinned key (a node without a key refuses every update), stage as `<state-dir>/software/<version>/tributary`, point `software/current` at it, drain, exit with code 75.
  - Run the node under `tributary supervise --state-dir DIR -- run ...` (put that under systemd). It runs `<state-dir>/software/current/tributary`, starts it again on exit 75, restarts a crashed node with a backoff (1 s doubling to 30 s), and when a new version crashes before it confirmed it goes back to the previous version and records the failure. A container image update replaces all of this and is done by the orchestrator.
  - The new version must complete a heartbeat within `healthDeadline` (default 5 m). Otherwise, or if the old version is started again, the node points `current` back, reports the failure, and the rollout halts. A new version that crashes or cannot be executed is reverted by the supervisor; a new version that hangs without confirming is reverted by the node itself at its deadline.
  - Metrics: `tributary_fleet_software_updates_total{result}`.
- **Limits today:** the secret travels in each request, so use it over a protected transport (PlexSpaces mTLS) until per-request signing is added; re-enrolling a node id needs a new id; operator-issued restart and drain tasks are not available yet (they arrive with the admin API); a node selected by several groups is scheduled by the lowest-named group; `pause_between_batches` is not applied.

## Kubernetes

Manifests are in `deploy/k8s` (Kustomize: `base` plus an overlay per environment), the image recipe in `deploy/docker`. One image, one config schema: the control plane and the agents differ only in `capabilities` and arguments.

- **Image.** `scripts/build-linux-binary.sh` builds the release binary in a throwaway Rust container (build cache in two Docker volumes, removed by `make clean`) and `deploy/docker/Dockerfile` copies it onto a distroless non-root base.
- **Control plane** (`control.yaml`): a Deployment of identical replicas behind the Service `tributary-control` (actor port 8000, admin API 9090), a PodDisruptionBudget and a NetworkPolicy. State is only in the object store (`ConfigMap tributary-control-store`, key `url`: `s3://`, `gs://` or `az://`; credentials as environment variables from the optional Secret `tributary-store`). Every replica serves any agent, so there is no election; the Service uses client-IP affinity because a replica keeps each agent's Hello in memory (the agent sends it again when its replica changes).
- **Agents** (`agent.yaml`): a StatefulSet, so each pod has a stable node id (its name, through `PLEXSPACES_NODE_ID`) and a volume for the node secret, the last-known-good config and the durable queue. The pod carries only host bootstrap (leader address, metrics endpoint); pipelines come from the control plane. Create the enrollment token with `fleet token-create --max-uses <replicas>` and put it in the Secret `tributary-enroll` (`TRIBUTARY_ENROLL_TOKEN`).
- **Security.** Node-to-node traffic uses PlexSpaces' node tokens over TLS: the Secrets `tributary-node-jwt` (one ES256 key for every node) and `tributary-node-pki` (CA, certificate naming `plexspaces.local`, key; cert-manager is the usual source) are required, and the admin API uses the node's TLS. Pods run non-root with a read-only root filesystem and no capabilities.
- **Probes and metrics.** Liveness `/live`, readiness `/ready` and `/metrics` are on port 9464 of every pod (scrape annotations are set). The host's `telemetry` is kept when the control plane sends a config, so the probes survive the first sync.
- **Rollouts.** Config and software changes go through the fleet rollout engine (groups, releases); a Kubernetes rolling update only replaces the image. Pods get 45 s to drain.
- **Try it.** `make test-k8s` builds the image, starts a kind cluster with an S3-compatible store (rustfs), runs two control replicas and two agents enrolled with one token, rolls a release out, deletes a control pod and rolls out another. It needs docker, kind and kubectl.

## Throughput tuning

Cost is per batch, not per event. Senders that post small requests (a few events each) should enable `batching` on the sink (for example `batching: {maxEvents: 256, maxDelay: 0.1s}`): in a local run with 4 events per request this raised throughput from about 132k to 300k events/s and cut CPU per event by a third. Merged events wait in memory for up to `maxDelay`, so a hard crash loses them, even when the sink has a `queuePath` (the merge happens before the durable write); that is why batching is opt-in. Stages hand batches to each other through mailboxes that block the sender when full, so a slow sink slows the source instead of dropping or spinning.

## Agents behind a firewall (thin workers)

An agent that cannot accept inbound connections sets `runtime.gateway` (`ws_url`, `tenant_id`, optional `jwt_token_file`) and `runtime.services.profile: thin_worker` in its release file. It then keeps one outbound WebSocket session to the leader and listens on no port of its own; `cluster.peers` is not needed. Everything else (enrollment, heartbeat, config grants, cache, restart) is unchanged. See `examples/thin-agent`.

### Gateway tokens

With JWT authentication on, the leader accepts a thin worker's session only if it carries an ES256 token signed by the cluster key. Mint one where the key lives:

```bash
tributary gateway-token --key-file cluster-key.pem --tenant tributary --node-id edge-1 --ttl 1h            # prints the token
tributary gateway-token --key-file cluster-key.pem --node-id edge-1 --out /run/tributary/gateway.token --renew-every 20m   # keeps a file fresh
```

The file is written atomically with mode 0600. The worker re-reads it on every (re)connect and refreshes 60 s before expiry, so a renewal loop (a sidecar running the second form) is all a deployment needs. Lifetimes are 1 s to 24 h. The leader closes a session whose token expires or is revoked. A token signed by another key is refused.

`deploy/k8s/logs-collector` is a stand-alone log-collector DaemonSet (kustomize): one pod per node, `/var/log/pods` mounted read-only, checkpoint and durable queue on a hostPath, runs as root with no capabilities (kubelet logs are root-owned), probes and the standard `/metrics`. The logs DaemonSet needs no control plane and no RBAC; set the OTLP `endpoint` in its ConfigMap. `events.yaml` in the same directory adds one `kubernetesEvents` Deployment (replicas 1, ClusterRole `list` on events). The `kubernetesMetrics` source needs a service account with `get` on `nodes/proxy` and `NODE_NAME` from `spec.nodeName`; `metrics.yaml` runs it as a DaemonSet (ClusterRole `get` on `nodes/proxy`, `NODE_NAME` from `spec.nodeName`, non-root) and sends the gauges to a Prometheus remote-write URL through the `http` sink; set `url` in its ConfigMap.

On Kubernetes, `deploy/k8s/base/thin-agent.yaml` is an optional thin-worker variant. A CronJob (same image, plus `kubectl`) runs `tributary gateway-token --node-id <pod> --secret-manifest …` every 20 minutes and applies one Secret `gateway-token-<pod>` per worker, under a Role limited to Secrets. The cluster signing key stays in the control namespace; an agent pod mounts only its own short-lived token and the cluster CA (`SSL_CERT_FILE`) for the `wss` session. A Secret is mounted by name, so the manifest runs one worker per StatefulSet; add another StatefulSet and `--node-id` for more.
