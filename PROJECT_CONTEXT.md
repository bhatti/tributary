# Tributary: Project Context

Authoritative background for contributors and AI agents. Read at the start of a session, then `CLAUDE.md` (rules) and `docs/REVIEW-GUIDELINES.md` (review bar). Rust style: <https://google.github.io/styleguide/rustguide.html>. Until the docs are rewritten, code and proto comments are the primary documentation: keep them concise and explain context, purpose and why.

`tributary` is a placeholder product name.

## 1. Identity

| Attribute | Value |
|---|---|
| What | Telemetry pipeline and fleet platform: receive logs, metrics and traces, transform, route and deliver them reliably; manage a fleet of such nodes |
| Language | Rust 1.95, AGPL-3.0-or-later (SPDX header on every file) |
| Runtime | Native PlexSpaces actors embedded in the process (no WASM); PlexSpaces pinned to release tag `v0.3.1` (root `Cargo.toml`) |
| Motto | Proto-first, highly performant, 80-90% of the capability of a full-featured fleet platform using open standards, one unified simple design |

Design constraints that follow from the goals: one binary with one config schema; actors as the only in-process IPC; standard telemetry for self-observability; composable config instead of inheritance; one blue/green mechanism for config changes and rollouts; per-node identity and short-lived credentials.

## 2. Tenets

1. Proto-first: every data model, config key, error and API is a `.proto` first, with validation, AIP HTTP and swagger annotations.
2. Standard metrics, traces and logs internally and externally (OpenTelemetry, Prometheus).
3. Adopt open standards and components before building (OTLP, VRL, `object_store`, `tonic`, OIDC, SQLite).
4. One mechanism per problem: actors for IPC, blue/green for change, config fragments for fleet config.
5. Pure core, effects at the edge; illegal states unrepresentable; no silent drops.
6. Performance is designed in (bounded memory, batch-granular work) and measured after functional work.
7. Walking skeleton: every slice end to end, tested, then widened.
8. Standard industry terms in public names.
9. Proof over assertion: every claim, task and result is backed by a test, a benchmark (against a plain-Rust equivalent for performance) or an end-to-end run that can be rerun; no proof, no claim.

## 3. Repository layout

```
proto/tributary/v1/{common,event,config,fleet}/   public contracts (buf lint, AIP, swagger)
proto/tributary/prv/{fleet,runtime}/               internal: node sync, stored state, composition and runtime reports
crates/proto      generated types, descriptor set, convention tests
crates/kernel     pure rules: ids, capabilities, batcher, coalescer, retry, drop reasons, TransformResult, fleet composition (selector match, union compose, params)
crates/config     YAML/JSON -> NodeConfig (proto3 JSON) -> validation -> semantic checks -> VRL compile; config-fragment resolution and preview
crates/pipeline   VRL transforms over events (typed event object, restricted functions)
crates/runtime    actors (source, pipeline, sink), sinks (OTLP, file, object store/Parquet), durable queue + circuit breaker + dead letters, blue/green reload, metrics
crates/testkit    ManualClock and test helpers
apps/tributary    the one binary: run, validate, preview, dlq summary|replay, send-test
examples/         end-to-end scripts run by `make test-examples` (real processes)
docs/             operator and design docs (to be rewritten)
```

Dependency direction: `proto` <- `kernel` <- `config`, `pipeline` <- `runtime` <- `apps/tributary`. `kernel`, `config` and `pipeline` perform no I/O.

## 4. Architecture

### 4.1 Data path
Source (OTLP gRPC) -> route (VRL filter) -> pipeline actor (ordered VRL transforms, batch at a time) -> sink actor -> sink queue -> sink (OTLP gRPC, file, object store as Parquet). Work moves as `EventBatch`, not single events. A transform returns `TransformResult::{Pass, Split, Drop(reason)}`; every drop is counted by reason. Counting invariant per stage: received = sent + dropped + dead-lettered.

### 4.2 Reliable delivery (sink queue)
Optional coalescer merges small batches; the batch enters a PlexSpaces channel (in-memory, or a SQLite file when `queuePath` is set, surviving `kill -9`) drained by an `OutboxRelay` into a `Delivery` wrapper. The wrapper applies a per-sink circuit breaker, bounded retries with full-jitter backoff, and writes exhausted batches to a dead-letter file (`tributary dlq summary|replay`). Queues are bounded; when full the sink stops accepting and pressure reaches the source as `RESOURCE_EXHAUSTED`. In-memory channels are at-least-once by explicit setting.

### 4.2a Platform layer
Two config layers: the per-host platform file (a PlexSpaces release spec: node id, listen address, database, auth, shutdown) is passed through unchanged by `crates/runtime/src/platform.rs`, the only code that builds the PlexSpaces node; the node config is the product's schema, fleet-composed and hot-reloaded, and never holds identity, keys or host paths. Role comes from `capabilities` (agent: data; control-plane leader: control). Nodes exchange data as actor messages (`actor` source and sink); workers keep running from local state (durable queues, cached config) when the leader is unreachable. Agents are full PlexSpaces nodes today; running them as thin nodes (outbound WebSocket only, same actor capabilities, fewer services) is being evaluated against PlexSpaces gap P12.

### 4.3 Blue/green generations
A `Generation` is the set of pipeline and sink actors plus queues built from one config. Reload (SIGHUP) builds the new generation beside the running one, pre-binds changed listeners, swaps an `ArcSwap` router atomically, drains the old generation through its in-flight counter and stops its actors. A refused or failing reload leaves the running generation untouched. This is the only change mechanism.

### 4.4 Composable fleet config
- **Config fragment**: immutable, versioned piece of config (sources, sinks, pipelines, routes) with `${param}` placeholders. `fleet/config_fragment.proto`.
- **Group**: selector over node `labels.*` (assigned by the control plane at enrollment, trusted) and `facts.*` (self-reported, matching only), plus pinned fragment versions with parameter values, a rollout policy and a desired software version. `fleet/group.proto`. No parent group, no inheritance.
- Overlapping groups compose by union; a duplicate source, sink or pipeline id is a conflict error found at preview, never an override.
- **Release** (immutable) moves a group to a resolved config or software version by policy: all at once, rolling or canary, with a health gate and automatic rollback. Nodes apply releases through the same blue/green swap.
- Implemented: pure rules in `kernel::compose`, resolution in `config::resolve`, `tributary preview`, the control plane (`controlplane` crate: store, leader, rollout, Admin API in gRPC and REST), the agent sync (`fleet/sync.proto`), jobs, thin workers over a gateway, and Kubernetes manifests. See `docs/fleet.md`.

### 4.5 Observability
Self-metrics via the `metrics` facade with a Prometheus recorder at `/metrics`. Series: `tributary_events_received_total`, `_sent_total`, `_dropped_total{reason}`, `_dead_lettered_total`, `_recovered_total`, `tributary_sink_retries_total`, `tributary_sink_circuit_rejections_total`, `tributary_sink_write_duration_seconds` (histogram), `tributary_sink_circuit_open`, `tributary_build_info`. Conventions are enforced by an e2e test. OTLP push, per-sink queue depth and health probes are built. Remaining: process metrics, source request duration, traces.

## 5. Status and roadmap

Built (walking skeleton of the data plane): OTLP source, VRL pipeline, file/OTLP/object-store sinks, actor source and sink between nodes, durable queue, circuit breaker, dead letters with replay, hot reload, Parquet, composable config resolution and preview, Prometheus and OTLP metrics, a two-layer startup (per-host release file plus fleet config).

Planned initiatives: I3 self-observability completion, I4 identity and enrollment, I5 control plane and config store (object store with compare-and-swap), I6 fleet sync, I7 rollouts and software upgrades, I8 hardening and scale, I9 connector breadth, I10 later items.

Known open items: leader-down behaviour test and cached last-known-good config; agent footprint and thin-node transport; per-sink delivery concurrency (N relays over one channel); object-store sink as a Cargo feature (binary is about 98 MB); ClickHouse sink; cloud object-store backends untested against real services; performance pass (about 5 s CPU per million events versus a reference collector's 2.3 s); cargo-deny and coverage gates; PlexSpaces gap P11 (reliable send direct-first with circuit-breaker fallback) is with the PlexSpaces agent; P12 (thin node capabilities and docs) is written and awaiting hand-off.

## 6. PlexSpaces notes

- Actors: `init`, `handle_message`, `terminate`; stop one actor through `ActorFactory::stop_actor` (no SDK helper).
- `OutboxRelay` delivers sequentially per relay and in order; scale by running more relays over one channel (claims are exclusive).
- Channels: in-memory defaults to at-most-once (nack is a no-op); set `DeliveryGuarantee::AtLeastOnce`. Idle relays poll; bound with `with_idle_ceiling`.
- Circuit breaker: `plexspaces_common::circuit_breaker::CircuitBreaker` (open period in whole seconds).
- Embedders may own the metrics recorder (`external_recorder`).
- Never edit the PlexSpaces checkout; file a numbered gap with evidence instead.

## 7. Conventions

- IDs are ULIDs. Resource names follow AIP: `tenants/{tenant}/groups/{group}`, `.../configFragments/{id}/versions/{ULID}`.
- Config keys are camelCase in YAML (proto3 JSON); unknown fields are rejected; a config is rejected whole, never partially loaded.
- Durations are proto `Duration`; zero is rejected where a positive value is required; defaulted numeric fields use `IGNORE_IF_ZERO_VALUE`.
- Tests: no sleeps; poll a condition or use a manual clock; property tests for pure rules; examples are hard-fail scripts.
- Gates before "done": `make build`, `make test`, `make test-examples` (set `DUCKDB` to run the object-store example), `make lint-proto`, `cargo clippy --workspace --all-targets -- -D warnings`.

## 8. Asking the owner

Tenet: Owner reviews key decisions: design questions are asked directly through the question dialog (context, options with trade-offs, recommendation inside the question), never buried in text; key decisions (new crate, dependency, proto layout, public API or contract, durability or security trade-off, default behaviour change) are shown to the owner for review before they are built, and the answer is recorded in the tracker.

Design decisions go through the question dialog, each with its context, the options with trade-offs, and a recommendation (the production-grade choice first) written directly in the question. Never ask in plain text, never ask without context, and do not stop work to wait when other tasks are unblocked.
