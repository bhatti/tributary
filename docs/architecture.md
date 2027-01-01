# Architecture

One binary, `tributary`, receives logs, metrics and traces, transforms and routes them, and delivers them reliably. The same binary also runs the fleet control plane and manages many such nodes. This page is the map; details are in [operations](operations.md), [fleet](fleet.md), [api](api.md) and [security](security.md).

## In one page

- **Data node** (worker): source, route, pipeline, durable queue, sink. It receives data, changes it, delivers it, and counts every event it receives, sends and drops (with a reason).
- **Control node** (leader): keeps groups, config fragments and releases; answers each worker's heartbeat ("what should I run?") with an offer only when the worker is next in the rollout (canary first, then the rest); stores the workers' usage records; serves the Admin API.
- **Thin worker**: a data node behind a firewall; one outbound connection, no listener.

*Life of an event:* source, route filter, pipeline steps (VRL, sample, suppress, lookup, aggregate), durable queue, sink. *Life of a config change:* publish a fragment version, select a group, the leader offers it to a canary worker, then to the rest in steps; each worker builds the new config next to the old one and swaps atomically; a failed canary stops the rollout. *Life of a usage record:* each worker closes a one-minute window of event and byte counts per source, sink and drop reason, spools it on disk, sends it; the leader stores it once, under the minute it describes, and acknowledges only after the write, so a worker that was offline sends its windows later and they land in their original minutes.

## One binary, three capabilities

A node's config lists `capabilities`. They are parsed once in `apps/tributary`; nothing else branches on mode.

| Capability | What the node does |
|---|---|
| `CAPABILITY_DATA` | Runs sources, pipelines and sinks (the data path). Default for `preview`. |
| `CAPABILITY_CONTROL` | Serves agents from the control-plane store and the Admin API (on the node's own port, behind its authentication). |
| `CAPABILITY_RELAY` | Declared in the schema and accepted by `preview`; no behaviour of its own yet. |

```mermaid
flowchart TB
    op["operators / CI / clients"]:::user
    ctl["control node(s)<br/>Admin API + Leader<br/>identical replicas, no election"]:::ctl
    store[("object store<br/>create-only versioned log<br/>s3, gs, az or a directory")]:::store
    agent["agent (data node)<br/>cached last-known-good config<br/>durable queues"]:::data
    pipe["OTLP in &rarr; source &rarr; router &rarr; pipeline (VRL) &rarr; sink queue &rarr; sink"]:::act
    op -- "gRPC + REST, one TLS port, bearer tokens" --> ctl
    ctl <--> store
    agent -- "hello once, heartbeat" --> ctl
    ctl -- "config grants, job grants, task hints" --> agent
    agent --- pipe
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

## Crates

```mermaid
flowchart LR
    proto["proto"]:::store --> kernel:::ctl
    kernel --> config:::ctl
    kernel --> pipeline:::ctl
    config --> runtime:::act
    pipeline --> runtime
    kernel --> controlplane:::act
    controlplane --> app["apps/tributary"]:::data
    runtime --> app
    testkit["testkit (tests only)"]:::user
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

| Crate | Role | I/O |
|---|---|---|
| `proto` | Generated types from `proto/tributary/{v1,prv}`, descriptor set, convention tests | none |
| `kernel` | Pure rules: ids, retry, coalescer, error classes, selector match, fragment composition, rollout scheduler | none |
| `config` | YAML/JSON to `NodeConfig`, validation, VRL compile, fragment resolution and preview | none |
| `pipeline` | VRL transforms over a typed event | none |
| `runtime` | Actors (source, pipeline, sink), sinks, queues, circuit breaker, dead letters, blue/green generations, metrics | yes |
| `controlplane` | Store, identity, leader, jobs, Admin API and REST (mounted on the node) | yes |
| `testkit` | `ManualClock` and helpers | tests |

`proto` is the contract: `v1` is public (config, events, fleet resources and APIs), `prv` is internal (node sync, stored state) and may change. Effects (clock, files, network) are injected at the composition root; the pure crates never perform I/O.

## Actors are the only IPC

Inside a process, work moves between PlexSpaces actors. Between nodes it moves as actor messages over gRPC (the `actor` source and sink, and the `fleet-control` actor for sync). There are no ad-hoc sockets, files or channels as IPC; `make hygiene` enforces it. OTLP stays the protocol for third-party senders.

## Supervision

The component-to-code map is in [actors](actors.md).

Long-lived components are children of a PlexSpaces supervisor (one-for-one, bounded restart intensity). A component that fails is restarted behind the same reference; one that keeps failing is given up on and counted, and an alert fires. Sink relays and the admin job runner are supervised today; the relay tier and fleet shards follow. A restart replaces the child's mailbox, so only components that hold no data in their mailbox are supervised this way (pipelines and sinks carry batches in their mailboxes and are not): batches live in durable queues. When a child is given up on, the node drains and exits non-zero, and the process supervisor starts it again. See [operations](operations.md#supervision).

## Data path

```mermaid
flowchart LR
    in["OTLP gRPC"]:::user --> src["source actor"]:::data --> router["router<br/>first match, VRL filter"]:::ctl --> pipe["pipeline actor<br/>ordered VRL transforms"]:::act
    pipe --> sinkA["sink actor"]:::act --> coal["coalescer<br/>optional"]:::store --> q[("sink queue<br/>memory or SQLite")]:::store --> del["delivery<br/>retry, circuit breaker"]:::ctl --> sink["sink"]:::data
    del -.-> dl["dead-letter file"]:::bad
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

- Work moves as `EventBatch`. A transform returns pass, split or drop(reason); every drop is counted with a reason.
- At most `max_in_flight_batches` (default 256) batches are inside a node. Mailboxes block the sender when full (BLOCK backpressure); at the edge the OTLP source waits up to one second, then answers `RESOURCE_EXHAUSTED`, which standard OTLP clients retry. Nothing is dropped silently.
- A sink queue is memory or, with `queuePath`, a SQLite file that survives `kill -9`. A relay delivers each batch and acknowledges it only after the sink accepted it (at least once). The queue is bounded by `maxQueuedBatches`.
- Group commit: sinks batch writes (`batching`, Parquet files for the object-store sink); durability starts at the sink queue.
- Circuit breaker per sink: after `failureThreshold` consecutive transient failures the sink is not called for `openFor`; queued batches wait.
- Retries use exponential backoff with full jitter and `maxAttempts`; an exhausted batch is appended to the sink's dead-letter file (`tributary dlq summary|replay`) or counted as `dropped{reason="sink_failed"}`.
- Counting rule per stage: received = sent + dropped + dead-lettered.

## Blue/green generations

A *generation* is the set of pipeline and sink actors and queues built from one config. Reload (SIGHUP, or a config granted by the control plane) builds the new generation beside the running one, pre-binds changed listeners, swaps the router atomically, drains the old generation and stops its actors. A failing reload changes nothing. Software upgrades use the same idea at process level: stage the new binary, drain, exit 75, and the supervisor starts the new version; a version that does not confirm is reverted. There is no second update mechanism. Proof: `examples/reload`, `examples/software-update`.

## Control-plane store

Control-plane state lives in an object store as a create-only versioned log per key (`<key>/<version>.pb`). A writer that read version N writes N+1; exactly one concurrent writer wins and the rest re-read. Old versions are deleted only when they are outside the newest four and older than 10 minutes (a create-only log cannot tell a deleted version from a free one, so a writer that read N and stalled while others published and trimmed past N+1 would otherwise re-create it and lose its write; the age assumes no writer holds a read for 10 minutes: every store call is cut off after 60 s and the rollout writer, which reads several objects before it creates, also gives each commit attempt a 120 s deadline; a replica's remembered newest version is trusted for a minute after a listing confirmed it and then re-listed, because the absence of the next version proves nothing once others may have trimmed past it), so a log holds the versions of the last 10 minutes plus four. Any number of active control replicas run at once, each serving any agent. Every replica holds the whole control role (it answers heartbeats, hands out grants and serves the Admin API), so no replica is elected and none is a special one; the store keeps them consistent, and there is no database. Stored: enrollment tokens and node records (hashes only), the audit trail, config fragments and versions, groups, releases, rollout state, software releases, jobs and job leases. A release's rollout state is a small header (phase, per-shard tallies, the table of nodes that hold a concurrency slot) plus shard objects holding the node records, chosen by a hash of the node id (256 to 8192 of them, sized to the fleet at about 500 nodes per shard when the rollout starts and fixed for its life; a new rollout is never sized below the group's previous one, so a replica that has just started and knows few nodes does not size it too small). A node's check-in reads the header and one shard and, when its state changed, queues to the group's one writer on that replica, which drains whatever has queued meanwhile and writes each changed shard once and the header once (group commit; nothing waits to fill a batch, so a lone check-in pays no extra latency; a batch whose write fails answers every waiter with the error, and the agents' retries repair a partial write). The work per heartbeat grows with the square root of the fleet at most, and the concurrency limit stays exact because grants are checked and recorded in the header, in arrival order, before any record is written. A shard carries the revision of the header it belongs to, so records left by an earlier run of the same config (with another rollout between) read as empty. A batch writes at most 32 objects at a time. A rollout never moves backwards: a replica whose catalog snapshot is older than the stored rollout's (the header records the version of the group it is for) answers its nodes with no change and writes nothing. The square-root cost holds up to about 4 million nodes (8192 shards of about 500); beyond that the header grows with the fleet, and the next step is a header of headers, not more shards. Job state is still one object per job. A directory works on one host; `s3://`, `gs://`, `az://` take credentials from the environment.

## Fleet sync

```mermaid
sequenceDiagram
    autonumber
    participant A as agent
    participant C as control replica
    rect rgb(21, 101, 192)
    A->>C: Hello (once: id, boot id, version, labels, capabilities)
    end
    rect rgb(46, 125, 50)
    A->>C: Heartbeat (digest, health, queued events) every N s
    C-->>A: reply: next interval, ask-for-Hello, task hints
    end
    rect rgb(106, 27, 154)
    A->>C: TaskRequest (redeem a hint)
    C-->>A: grant (a lease)
    A->>C: TaskResult (config applied, job done)
    end
```

- Hello is sent once per process; Heartbeat carries only changing values. A hint is small (kind, id, expiry); the agent redeems it, so the leader never pushes work to a node that is gone.
- Grants are leases that expire. The scheduler is a pure function of stored state, so any replica can continue a rollout or a job after another stops.
- The agent caches the last applied config in `--state-dir`; a dead leader never stops the data path.
- Thin workers (`runtime.gateway`, profile `thin_worker`) open no port and reach the leader over one outbound WebSocket; everything above is unchanged.

## Metrics

Self-observability uses OpenTelemetry semantics, exposed as Prometheus text on `/metrics` and pushed over OTLP/gRPC (`telemetry.otlpEndpoint`). Counters end in `_total`, durations are `_seconds` histograms, label values are bounded. `/live` and `/ready` serve probes. Fleet series are `tributary_fleet_*`. The list is in [operations](operations.md).

## Where to go next

[fleet](fleet.md) for the fleet model, [api](api.md) for the Admin API, [cli](cli.md) for commands, [security](security.md) for the trust model, [testing](testing.md) for how claims are proven.
