# Fleet

How a fleet of nodes is enrolled, configured, updated and operated from one control plane. Architecture context: [architecture](architecture.md). Every section ends with the commands and the example that proves it.

Set once for the CLI examples (a control node serves the Admin API, see [api](api.md)):

```sh
export TRIBUTARY_ADMIN=https://127.0.0.1:8000    # the control node's listen_addr
export TRIBUTARY_ADMIN_TOKEN=<token>             # an API token, or one from `fleet token-sign`
export TRIBUTARY_ADMIN_CA=ca.pem                # only for a private CA
```

## Start a control plane and an agent

```sh
tributary fleet token-sign --key-file jwt.pem --role admin                      # the first admin token, signed with the node's key
tributary run --config leader.yaml --release-config leader.release.yaml \
  --control-store ./store
tributary fleet token-create --label role=edge --ttl 24h                        # prints a one-time token
tributary run --config agent.yaml --release-config agent.release.yaml \
  --leader leader --state-dir ./state --enroll-token <token>
```

`leader.yaml` has `capabilities: [CAPABILITY_CONTROL]`; `agent.yaml` has `capabilities: [CAPABILITY_DATA]` and `cluster.peers` naming the leader. Both need `--release-config` (the per-host platform file: node id, listen address, keys). The tenant of a store is `tenants/tributary`.

Proof: `examples/fleet-sync/test.sh`.

## Enrollment and identity

An operator creates an enrollment token that carries labels. The node redeems it once and receives a random secret that it keeps in `--state-dir/node-secret` (mode 0600). The control plane stores only SHA-256 hashes. Every later request carries the node id and secret. A token enrolls one node, or up to `--max-uses N` distinct nodes (pods created from one manifest); a node id enrolls only once. Every refusal (unknown, expired, used, taken id) looks the same. A revoked node is refused within 15 s.

```sh
tributary fleet token-create --label role=edge --label region=eu --ttl 24h --max-uses 1
tributary fleet nodes
tributary fleet revoke NODE_ID
```

Proof: `examples/fleet-sync` (enroll, refuse), `examples/admin-api` (roles, revoke).

## Labels and facts

- **Labels** are assigned at enrollment by the control plane. They are trusted: a node cannot choose its own.
- **Facts** are reported by the node in Hello (os, arch, version, ...). Useful for selection, not trusted.

A selector uses `matchLabels` (exact match on labels) and `requirements` (`key` is `labels.<k>` or `facts.<k>`; operators `IN`, `NOT_IN`, `EXISTS`, `NOT_EXISTS`); all conditions must hold and an empty selector matches every node.

## Config fragments

A config fragment is an immutable, versioned piece of node config (sources, sinks, pipelines, routes) with `${param}` placeholders. A version is named `tenants/{tenant}/configFragments/{id}/versions/{ULID}`; a `${placeholder}` without a declared param is refused; `$${` writes a literal `${`.

```yaml
# fragment.yaml
name: tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
  sinks: [{id: file, file: {path: "${out}"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
params: [{name: out, required: true}]
```

## Groups

A group selects nodes and pins exact fragment versions with parameter values, a rollout policy and optionally a desired software version. There is no parent group and no override chain. A node selected by several groups runs the union of their fragments; two fragments defining the same source, sink or pipeline id are a conflict reported at preview, never silently resolved.

```yaml
# group.yaml
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV, params: {out: /var/log/out.ndjson}}]
rollout: {allAtOnce: {}}
```

```sh
tributary preview --group group.yaml --fragment fragment.yaml --label role=edge   # offline dry run
tributary fleet apply --fragment fragment.yaml --group group.yaml                  # publish through the Admin API
```

`preview` prints the composed config on stdout (exit 2 on any error). `fleet apply` creates the fragment (once) and its version, then creates or updates the group; a group may only pin versions and a software version that exist. A group's stored state shows `currentRelease` and convergence counts.

Proof: `examples/fleet-preview/test.sh` (offline composition, conflicts), `examples/fleet-sync/test.sh` (publish and apply).

## Releases and rollout

Every change to a group's fragments, software version or rollout policy creates an immutable **release** (`groups/{group}/releases/{ULID}`, linked to the previous). A selector change does not, because it changes who is selected, not what they run.

```mermaid
flowchart LR
    P[PENDING]:::ctl --> C[CANARY]:::act --> R[ROLLING]:::act --> D[COMPLETED]:::data
    PA["PAUSED (operator)"]:::store
    F["FAILED (health gate halted it)"]:::bad
    RB["ROLLED_BACK (superseded before it finished)"]:::store
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

Policy (`rollout`):

| Setting | Meaning |
|---|---|
| `allAtOnce` | Offer to every selected node. |
| `rolling` | `maxUnavailablePercent` (default 10) and `maxConcurrent` bound nodes updating at once. |
| `canary` | A cohort first (`cohortSelector`, else `percent` by stable hash, default 5), bake for `bakeTime` (default 10 min), then `then` rolling. |
| `healthGate` | `maxFailedPercent` (default 0) and `minHealthyTime` (default 60 s); a failing gate halts the rollout. |
| `autoRollback` | Returns moved nodes to the previous release when the gate fails. |
| `reconnectJitter` | Longest random delay before a node pulls (default 30 s). |

"Up to date" means the node's config digest equals the digest of the config composed for it, so an unchanged node is never touched. `pause_between_batches` is not applied.

```sh
tributary fleet status                                      # per group: phase, pending/granted/applied/failed
tributary fleet release pause --group edge --reason maintenance
tributary fleet release resume --group edge
tributary fleet release rollback --group edge               # applies the previous content again, as a new release
```

Pause stops new grants (nodes that already hold one finish). A `FAILED` release is left by a rollback or a new release, not by resume. The scheduler rules (canary, bake, halt, concurrency) are pure and unit-tested in `crates/kernel/src/rollout.rs`. Proof with real processes: `examples/canary-rollout/test.sh` (canary first, then the rest; a release the canary rejects stops the rollout), `examples/fleet-sync/test.sh` (grant, pause, resume), `make test-k8s` (rollout across control replicas).

## Software releases

A group's `desiredSoftwareVersion` names a registered release; nodes on another version are updated through the same rollout, software first, then config.

```sh
tributary fleet software-keygen --out release.key               # prints the public key (hex)
tributary fleet software-register --version 2.0.0 --artifact ./tributary \
  --uri s3://bucket/tributary-2.0.0 --key release.key [--health-deadline 5m]
tributary supervise --state-dir ./state -- run --config agent.yaml --leader leader --state-dir ./state \
  --release-config agent.release.yaml --software-key <public-key-hex>
```

On the node: download (size limit 1 GiB), check SHA-256, check the Ed25519 signature against the key pinned with `--software-key` (a node without one refuses every update), stage as `<state-dir>/software/<version>/tributary`, point `software/current` at it, drain, exit 75. The supervisor starts `software/current/tributary`, restarts on 75, restarts a crash with backoff (1 s to 30 s), and goes back to the previous version when a new one crashes before it confirmed. The new version must complete a heartbeat within `healthDeadline`; otherwise the node reverts and the rollout halts. Under Kubernetes the orchestrator replaces this with an image update.

Proof: `examples/software-update/test.sh` (update, confirm, then a release signed by another key is refused).

## Jobs

A **Job** is one resource for one-shot work, run on selected nodes or on the control plane. The spec is a `oneof`:

| Spec | Runs on | Effect |
|---|---|---|
| `restart` | selected nodes | exit 75; the supervisor starts the node again |
| `drain` | selected nodes | flush within `drainTimeout`, exit 0 |
| `collectDiagnostics` | selected nodes | each node reports a snapshot of its metrics (Prometheus text, up to 64 KiB) |
| `previewFleet` | control plane | compose the config of every enrolled node from the current groups; report conflicts or errors per node |
| `pruneJobs` | control plane | delete finished jobs older than `retention` (default 7 d) with their state and results; never a running job |

Node jobs go to the nodes the selector picks (enrolled nodes that checked in within 24 h of creation), each once, through the same slot limits as a rollout (`--max-concurrent`). Control-plane jobs take no selector, return at once, are claimed by a control replica as the pseudo-node `leader` with an expiring grant and are polled; this is how asynchronous API calls are modelled. A replica that dies mid-run lets the lease lapse and another runs the job again; the result is written once.

**Jobs and releases.** A release is the declarative, continuous side: the control plane creates one whenever a group's content changes, and it has its own API (pause, resume, rollback, convergence). A job is the imperative, one-shot side. They are separate resources on purpose and share one mechanism: the same pure scheduler (`check_in`), per-node rollout state, expiring grants with fencing ids, slot limits and backoff.

**Guarantees.**

- Persistent: a job and its per-node state are in the store; any replica continues it after a restart.
- Idempotent: `--request-id ULID` (the id becomes the job id) makes a repeated create return the same job; a node's result is accepted once per grant (grants carry a fencing id) and kept per attempt.
- Retried: a grant that lapses or a task that fails is retried with backoff (5 s doubling, at most 5 min) up to `max_attempts` (default 3), then marked failed. `job-retry` gives failed nodes (or a failed control run) a fresh set; completed nodes are left alone; a cancelled or expired job is refused.
- Cancelable: `job-cancel` stops new grants and retries; a node already acting finishes.
- Disconnected nodes: grants are leases that expire; a node that returns inside the `ttl` (default 24 h, at most 7 d) still gets the job; any replica can accept a result.
- `unreached` counts enrolled, unrevoked nodes matched by label that have not checked in for the job (selectors on facts cannot be judged for them); `GetJob` counts it over the first 1000 nodes so its cost does not grow with the fleet, and lists show 0.

States: `running`, `completed`, `expired`, `cancelled`, with pending, granted, completed and failed counts.

**Long-running operations.** Every job is also a `google.longrunning.Operation` (gRPC `Operations`: `GetOperation`, `ListOperations`, `CancelOperation`). The operation name is the job name; `done` means the job left `running`; `metadata` is the `Job`; `response` is its results; cancelled, expired and all-failed jobs carry an `error`. `DeleteOperation` and `WaitOperation` return `UNIMPLEMENTED`.

Adding a job kind is one spec message in `job.proto`, one arm in `jobs::node_task` (node work) or `leader_jobs::handle` (control work) and, for node work, a task handler in the agent.

```sh
tributary fleet operate restart --label role=edge --max-concurrent 2
tributary fleet operate drain --label role=edge --drain-timeout 1m
tributary fleet operate diagnostics --label role=edge
tributary fleet operate preview --request-id 01ARZ3NDEKTSV4RRFFQ69G5FAV
tributary fleet jobs
tributary fleet job-wait JOB_ID --timeout 60s        # exit 0 only on success
tributary fleet job-results JOB_ID
tributary fleet job-retry JOB_ID
tributary fleet job-cancel JOB_ID
```

Proof: `examples/software-update/test.sh` (restart, diagnostics, cancel), `examples/thin-agent/test.sh` (control-plane preview, `job-wait`, cancelled job reports an error, idempotent `request-id`, retry).

## Thin workers and gateway tokens

An agent that cannot accept inbound connections sets `runtime.gateway` (`ws_url`, `tenant_id`, `jwt_token_file`) and `runtime.services.profile: thin_worker` in its release file. It keeps one outbound WebSocket to the leader, listens on no port and needs no `cluster.peers`; enrollment, heartbeat, grants, cache and restart are unchanged.

With JWT authentication on, the leader accepts a session only with an ES256 token signed by the cluster key. Mint tokens where the key lives:

```sh
tributary gateway-token --key-file cluster-key.pem --tenant tributary --node-id edge-1 --ttl 1h
tributary gateway-token --key-file cluster-key.pem --node-id edge-1 --out /run/tributary/gateway.token --renew-every 20m
tributary gateway-token --key-file cluster-key.pem --node-id edge-1 --secret-manifest tokens.yaml
```

The file is written atomically with mode 0600; lifetimes are 1 s to 24 h; the worker re-reads the file on every connect and refreshes 60 s before expiry; the leader closes a session whose token expires. A token signed by another key is refused. On Kubernetes, `deploy/k8s/base/thin-agent.yaml` runs a CronJob that mints one Secret `gateway-token-<pod>` per worker, so the signing key never enters an agent pod.

Proof: `examples/thin-agent/test.sh` (full flow over WebSocket, token from another key refused).

## When the leader is unreachable

An agent keeps running its last applied config and its queues, retries with backoff up to 30 s and logs `fleet sync: ...`. On restart it runs the cached config (one file in `--state-dir`, atomic replace, digest checked) when intact, else `--config`. SIGHUP is ignored on an agent because its config belongs to the leader. Proof: `examples/fleet-sync/test.sh` (kill -9 the leader, keep ingesting, restart the agent from cache). Closed usage windows wait in the agent's spool and are sent, one report at a time, once the leader answers again; a leader that has not yet seen the node's Hello answers `UNAVAILABLE` and the agent retries ([usage accounting](operations.md#usage-accounting)).

## Metrics

Agent: `tributary_fleet_heartbeats_total{result}`, `tributary_fleet_tasks_total{kind,result}`, `tributary_fleet_config_apply_total{status}`, `tributary_fleet_cache_rejected_total`, `tributary_fleet_cache_write_errors_total`, `tributary_fleet_software_updates_total{result}`. Usage: see [usage accounting](operations.md#usage-accounting). Leader: `tributary_fleet_heartbeats_received_total`, `tributary_fleet_task_results_total{outcome}`, `tributary_fleet_refused_total{code}`.

## Not built yet

Per-request signing of the node secret (use a protected transport), re-enrolling an existing node id (use a new id), `pause_between_batches`, scheduling a node selected by several groups other than by the lowest-named group.
