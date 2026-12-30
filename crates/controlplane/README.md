# tributary-controlplane

Control-plane state on an object store, and the leader side of fleet sync.

- `Store`: a versioned, create-only log per key (`<key>/<version>.pb`). A writer who read version N writes N+1; exactly one concurrent writer wins, the rest re-read. Works on S3, GCS, Azure and local files, and keeps history. `Store::open` takes a directory or URL.
- `catalog`: where groups, config fragments and their versions are stored.
- `release`: a release per group content change; its state follows the rollout, with pause and rollback.
- `admin`, `rest`: the admin gRPC services (nodes, enrollment tokens, fragments, groups, releases, jobs, long-running operations, audit) and their REST mapping; every request is counted and timed (`tributary_admin_*`).
- `mount`: `extend(admin)` mounts those services and REST routes on the PlexSpaces node before it starts. The node authenticates each request and applies the access the protos declare (`plexspaces.security.v1.access`), so service code never checks a role; `access` turns the verified user id into the caller recorded in the audit trail.
- `jobs`, `leader_jobs`: one-shot jobs on nodes or on the control plane (preview, prune), with retry, backoff, cancel, idempotent create and metrics.
- `identity`: one-time enrollment tokens, per-node secrets (only hashes are stored), authentication and revocation. Labels come from the enrollment record.
- `rollouts`: a release's rollout state as a small header plus 256 shards of node records; a check-in reads the header and one shard (the rules are `tributary_kernel::decide`).
- `Leader`: answers Hello, Heartbeat and TaskRequest from the store; composes each node's config, runs the pure scheduler (`tributary_kernel::check_in`) and persists rollout state.

The leader keeps no durable state of its own, so any number of replicas can run.

Design: [fleet](../../docs/fleet.md), [operations](../../docs/operations.md). Depends on `tributary-kernel`, `tributary-config`, `tributary-proto`; used by `tributary-runtime`.
