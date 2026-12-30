# Actors: how Tributary uses PlexSpaces

Tributary is a sample application of [PlexSpaces](https://github.com/bhatti/PlexSpaces): long-lived work is done by actors, failure is handled by supervisors, and nodes talk to each other as actor messages. This page is the map from idea to code, so you can read the real thing in this order.

## What is an actor here

| Component | Actor | Code | Why an actor |
|---|---|---|---|
| Pipeline stage (VRL transforms) | `PipelineActor`, one per pipeline per generation | `crates/runtime/src/actors.rs` | Batches arrive in a bounded mailbox; backpressure is the mailbox, not a lock |
| Pipeline shard (`shards: N`) | N `PipelineActor`s per pipeline, named `pipeline-<id>-s<k>-g<generation>`, each with its own mailbox and its own copy of the transform chain; the router hands batches to them round-robin and PlexSpaces schedules them across cores | same, `adapters/runtime.rs` | More cores without locks: actors share nothing. Refused for stages that must see every event (aggregate, suppress, sample) |
| Sink front | `SinkActor`, one per sink | same | Hands batches to the sink's queue |
| Sink relay (queue to destination, retries, flush) | `RelayActor`, supervised | same, `supervision.rs` | Fails and restarts on its own; the queue is durable, so a restart loses nothing |
| Connector (HTTP, syslog, file tail) | `TaskActor`, supervised | `crates/runtime/src/connectors/` | One lifecycle for every source: start, restart on failure, stop with a reload |
| Admin job runner | `TaskActor`, supervised | `apps/tributary/src/commands.rs` | A panic restarts it; its state is in the store |
| Node-to-node transport | `IngestActor` and the actor sink | `crates/runtime/src/adapters/actor_link.rs` | Location transparency: the same message works in a process and across nodes |
| Fleet control (heartbeat, config grants, tasks) | `ControlActor` | `crates/runtime/src/adapters/fleet.rs` | One address agents ask, over gRPC or the thin-worker WebSocket |

Millions of agents do not get an actor each. A thin worker is a WebSocket session (about 73 KB of server memory, measured); actors own the shared work. The design for a relay tier and sharded node records is in [architecture](architecture.md).

## PlexSpaces features this application uses

```mermaid
flowchart LR
    A["Actors + bounded mailboxes<br/>pipeline, sink, relay, connectors"]:::act
    S["Supervisors<br/>restart intensity, give-up escalation"]:::bad
    L["Location transparency<br/>same tell/ask in process or across nodes"]:::ctl
    W["WebSocket thin sessions<br/>outbound-only workers"]:::data
    D["Durable channels + SQLite outbox<br/>sink queues, at-least-once"]:::store
    SEC["Node security<br/>ES256 JWT, mTLS, roles declared in proto"]:::user
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

| PlexSpaces feature | Where Tributary uses it |
|---|---|
| Actors and bounded mailboxes | Every pipeline stage, sink, relay and connector; the mailbox is the backpressure |
| Supervisors (`ChildSpec`, restart intensity) | Relays, connectors, the job runner; a child that keeps failing is given up on and the node exits so the orchestrator restarts it |
| Location transparency | An edge node's actor sink and a center node's actor source are the same `tell`; no second protocol |
| WebSocket thin sessions | Workers behind a firewall hold one outbound session; about 73 KB per session on the leader, no actor per worker |
| Durable channels with a SQLite outbox | The sink queue: batches survive a crash (a `kill -9` test recovered every acknowledged batch once) |
| Embedder auth declared in proto | Each Admin API method names who may call it (`plexspaces.security.v1.access`); the node enforces it before our code runs |
| Node tokens, mTLS, bootstrap admin | Node-to-node trust; `runtime.security.bootstrap_admin` plus API tokens for the first operator |
| Metrics and health endpoints | `/metrics`, `/live`, `/ready` from the node |

Virtual actors (an actor per entity, activated on demand) were measured for fleet nodes and not used: a plain record in a shard map costs about 200 bytes against 17 KB for an actor, and the leader answers a heartbeat in about 1 microsecond that way.

## The supervision tree

```mermaid
flowchart TD
  N[Node] --> S[Supervisor: one-for-one, 5 restarts in 60 s]
  S --> R1[RelayActor per sink queue]
  S --> C1[TaskActor: HTTP, syslog or file tail source]
  S --> J[TaskActor: job runner]
  N --> P[PipelineActor and SinkActor per generation]
```

- A child fails on purpose with `BehaviorError::InstancePoisoned`; the supervisor starts a fresh one behind the same reference. A plain handler error is an error reply and restarts nothing.
- A restart replaces the actor's mailbox, so only components that hold no data in their mailbox are supervised. Pipelines and sinks carry batches in their mailboxes and are not.
- A child that keeps failing is given up on and counted (`tributary_supervisor_gave_up_total`); the node then drains and exits non-zero so the process supervisor or the orchestrator restarts it.
- Proof: `crates/runtime/src/supervision.rs` tests, and the end-to-end tests `a_panicking_sink_write_restarts_the_relay_and_loses_nothing` and `a_relay_that_keeps_panicking_is_given_up_on_and_the_node_is_told` in `crates/runtime/tests/e2e.rs`.

## Behaviors and facets

A **behavior** is how an actor handles messages: a plain `handle_message`, or the OTP-style GenServer (request and reply), GenEvent (fire and forget) and state machine. A **facet** is a capability attached without changing the actor: virtual (activate on first message, passivate when idle), durable (journal every message and restore after a restart), RBAC (role check before a method), timer, logging, metrics.

Tributary's actors are plain and declare no facets: their state is already in the durable queue or checkpoint, they are always busy, and access control happens once at the node's authentication layer. Per-node fleet state is kept as a plain record in a shard map, not a virtual actor per node. Measured at 1M nodes, a record costs about 0.5 KB per node and 2 us for a first contact, while a virtual actor costs 3 to 7 KB passive (23 to 37 KB active; durable ones slightly more) and a cold activation about 100 times longer; a durable one survives a restart and journals only changed state, but is the slowest to create. Warm heartbeats are within the same order. About 99% of heartbeats change nothing, so a plain record wins; a virtual actor is the right tool for a small set of long-lived things with their own behavior, such as a node with a rollout step or job in flight.

## The PlexSpaces calls to know

- Define: `impl Actor for X { init, handle_message, terminate }` (`plexspaces_actor`).
- Spawn: `spawn_with_options` for data-path actors (`adapters/runtime.rs::spawn_actor`); a `Supervisor` with `ChildSpec::worker` for supervised ones (`supervision.rs::Tree::add`).
- Send: `ActorRef::tell` / `ask`, always with `RequestContext::new_without_auth("tributary", "data")`, so every operation carries a tenant and namespace.
- Cross-node: the same `tell` addressed to a peer's actor id; no separate protocol.

## Add a component as an actor

1. Write the data model in a proto (`proto/tributary/...`), then tests, then code.
2. If it holds no data in its mailbox and can be restarted from durable state, run it as a `TaskActor` child: `Tree::add_task(kind, name, run)` in `supervision.rs` (a new `ChildKind` goes in `supervision.proto`).
3. Count restarts for free (`tributary_supervisor_restarts_total{child_kind}`); add your own counters following the metrics rules in [operations](operations.md#metrics-reference).
4. Add an end-to-end test that makes it fail the way a bug would and shows recovery.

See also the [agent guide](agents/README.md) and its [recipes](agents/recipes.md).
