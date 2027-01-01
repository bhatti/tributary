# Functional ADT design rules

Rules for how we model data and behaviour in Rust. Each rule is enforced by types, lints or review.

1. **Illegal states are unrepresentable.** One enum whose variants carry only their own data, never several bools or `Option`s for one lifecycle. Example: `TransformResult::{Pass, Split, Drop(reason)}`.
2. **Decide the situation once, match exhaustively.** Capabilities and flags are parsed once into a value in the composition root; nothing else asks "where am I running". Pass a strategy or capability, not a boolean.
3. **Newtypes with smart constructors (parse, don't validate).** `SourceId`, `SinkId`, `PipelineId`, not `String`. The constructor validates; the type carries the proof.
4. **Typestate for multi-step operations.** Each phase is its own type; a step consumes one phase and returns the next (`Planned -> Validated -> Applied -> Committed`; node config apply).
5. **Exhaustive `match`; no `_` arm on our own enums.** Adding a variant must break the build at every site. Wildcards are allowed only for external input that gets an explicit error.
6. **Errors are ADTs, never swallowed.** Every fallible operation returns `Result<_, E>` with an enum `E`. Ignoring an error needs a stated reason in a comment. No `let _ =` on a `Result`, no `.ok()` that discards. Control signals (retry, skip) are separate from failures (transient, permanent, validation).
7. **No invented values.** A missing value is `Option` or a named enum (`Found { value, source } | Missing { reason }`), never a default secret or sentinel. "Off" is a real no-op variant, not a missing field. (UND; ACX Pattern 12.)
8. **Pure core, effects at the edge.** Decisions are pure functions over data; I/O, clock, environment and metrics are traits injected at the composition root. The pure crates (`kernel`, `config`, `pipeline`) have no I/O.
9. **Explicit state machines.** `(State, Event) -> State` as a pure reducer. An invalid transition returns an error and is counted; it is not silently ignored. Commands carry a sequence number and an ack.
10. **Pipelines of typed functions.** `Raw -> Parsed -> Valid -> Enriched` with `?` as the railway; 1-to-1 compose, 1-to-many flat_map, many-to-1 window. Per-instance state lives in the struct, never in module globals. Registries and tables instead of type-string ladders. Compose with traits; no inheritance.
11. **Flow control.** Every queue is bounded with a declared overflow policy. Rejection carries feedback (`Capacity { retry_after }`), it is not a silent drop. Only a capacity signal shrinks a concurrency limit (AIMD); transient errors do not. Backoff is real (`send_at`), jittered, and the attempt count is persisted so poison messages reach the DLQ. Heartbeat-style state is last-write-wins; commands are retried then dead-lettered. (FLOW 2 and 5.)
12. **Tradeoffs.** Do not abstract at two cases (rule of three); no effect indirection in the per-event hot path; do not encode states before they are known.

## One mechanism per concern (composition, not inheritance)

Each concern has exactly one mechanism and one place. A second copy is a review blocker, and the old path is deleted in the same change.

| Concern | The one mechanism | Where |
|---|---|---|
| Data shapes, config keys, errors, APIs | the `.proto` files; code is generated | `proto/` |
| Config for many nodes | versioned fragments composed by a group selector (no parent group, no override chain) | `crates/kernel` compose, `crates/config` |
| A change to the fleet | one release and one rollout state machine (canary, then steps), blue/green on each node | `crates/kernel` rollout, `crates/runtime` generations |
| In-process messaging | actors; between nodes gRPC | `crates/runtime` |
| Usage accounting | closed one-minute windows with a sender-owned key | `crates/kernel`, `crates/runtime`, `crates/controlplane` |
| Overload | `THROTTLED` with `retry_after`, bounded queues with a declared policy | `crates/controlplane` pacer, `crates/runtime` queues |
| Authentication and roles | the node's authentication layer and the `access` option on each method; identity comes from the credential, never the request | `proto/`, `crates/controlplane` |
| Metrics | one telemetry module, closed label sets, counters that start at zero | `crates/runtime/src/telemetry.rs` |
| Errors at an API boundary | typed enums that name the resource and carry no payload (no secret, file content or path); one `ApiError` for the Admin API, with a request id | `crates/controlplane/src/apierr.rs`, each other crate's error enum |
| Listing a collection | one cursor engine: request-bound opaque tokens, `field = "value"` filters, name order, a bounded slice per call; a new List calls `listing::scan` and never reads a whole collection | `crates/controlplane/src/listing.rs` |
| Admin API request limits | one per-tenant token bucket and one message cap, applied where gRPC and REST enter | `crates/controlplane/src/{quota,access,mount,rest}.rs` |

Composition rules: a type holds the small types it needs and delegates; there is no base type to override. Config is data, never code. A new behaviour is a new variant in an enum, matched exhaustively, not a subclass.

## Removing or changing something shared

Before removing a flag, field or message: check every consumer (CLI, REST, agent, docs, examples); keep the field `reserved` in the proto; remove it from senders first and from receivers only after the previous release no longer sends it (`buf breaking` is a gate, and an authorized break needs an owner decision). Mixed-version nodes must keep working: an unknown field is ignored by readers of node messages and rejected on public write APIs.

## Anti-patterns we refuse
Multiple bools for one lifecycle; mode checks outside the composition root; swallowed errors; invented defaults; unbounded queues or retries; silent drop on overflow; informational backoff; global singletons and module-level mutable state; read-modify-write on shared state without compare-and-swap; multi-step apply without rollback; commands without order or ack; control plane sharing code with the data plane; a shared auth token; a `/health` that always says 200 (use `/live`, `/ready`, `/metrics`); non-atomic file writes (temp file, fsync, rename); CRUD-only fleet operations (use task endpoints such as drain, rotate).

## How this is enforced
Review checklist; `clippy::wildcard_enum_match_arm` and `clippy::let_underscore_must_use` on in core crates; `make hygiene` bans module-level `static mut` and `lazy_static` in non-adapter crates. Rule numbers here are cited in code comments where a type exists because of a rule.

## Owner review

Owner reviews key decisions: design questions are asked directly through the question dialog (context, options with trade-offs, recommendation inside the question), never buried in text; key decisions (new crate, dependency, proto layout, public API or contract, durability or security trade-off, default behaviour change) are shown to the owner for review before they are built, and the answer is recorded in the tracker.

## Complexity and duplicate gates
`make hygiene` runs `scripts/complexity-check.sh`: a file budget of 1,500 lines per `.rs` and clippy `cognitive_complexity` with the threshold in `clippy.toml` (25). Existing offenders are listed with a reason in `scripts/complexity-allowlist.txt`; a new offender fails the gate, and a stale allowlist line fails it too (remove the line when the function is fixed). When a file passes the budget, split along a natural seam; large test modules move to `x/tests.rs` (or a `tests/` file with `common/mod.rs`) rather than shrinking the code. Proof that the gate fires: `scripts/tests/complexity-selftest.sh`.

One definition per concern is also checked by grep in `scripts/hygiene-check.sh` (`only_in`): the atomic router swap, the SIGHUP handler and the retry jitter source each live in one file, and `uuid` and `RequestContext::internal()` appear nowhere. Only patterns with zero matches today are gated, and `scripts/tests/hygiene-selftest.sh` plants a violation per pattern. The exponential backoff schedule exists once (`tributary_kernel::backoff_ceiling`); the job runner, the agent and the supervisor add only their own jitter or floor. Proto-shape duplicates are not gated: they need review, not grep.

`make mutants` runs cargo-mutants on the kernel rules (rollout, usage, retry). It is slow and not part of the default gates; run it after changing those files and add a test for every surviving mutant that is not equivalent.
