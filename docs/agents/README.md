# For AI agents and new contributors

Orientation in one page. Read it, then `CLAUDE.md` (the rules) and `PROJECT_CONTEXT.md` (background and tenets).

## What this is
One Rust binary, `tributary`, with three capabilities chosen in config: `data` (receive, transform, deliver telemetry), `control` (config, rollout, jobs, Admin API) and `relay`. Built on PlexSpaces actors (the only in-process IPC; gRPC between nodes). Everything is proto first.

## Repo map
| Path | Holds | Rule |
|---|---|---|
| `proto/tributary/v1/{common,config,event,fleet}` | public contracts | every field has a `buf.validate` rule; every RPC has `google.api.http` and `openapiv2_operation` (`crates/proto/tests/conventions.rs` enforces) |
| `proto/tributary/prv/{fleet,runtime}` | internal messages (sync protocol, stored state) | may change freely |
| `crates/proto` | generated Rust (checked in, never hand-edited) | regenerate with `buf generate`, `make proto-google`, `make proto-descriptor proto-openapi` |
| `crates/kernel` | pure rules: result algebra, retry, coalescing, composition, rollout scheduler, `Classify` | no I/O, no async |
| `crates/config` | load, validate and resolve config (YAML/JSON to proto) | no I/O beyond parsing |
| `crates/pipeline` | stage model and VRL | pure |
| `crates/runtime` | actors, sinks, sources, queue, fleet agent, adapters (`src/adapters/*` is where I/O lives) | effects only here |
| `crates/controlplane` | object-store log, identity, jobs, leader, Admin API (`admin.rs`, `admin/*.rs`), REST router (`rest.rs`) | any number of replicas; the store is the only shared state |
| `crates/testkit` | `ManualClock` and helpers | tests only |
| `apps/tributary` | the CLI and the one capability `match` | nothing else branches on mode |
| `examples/<name>/test.sh` | end-to-end scenarios with real processes | each exits non-zero on any failed check |
| `deploy/k8s` | kustomize base and kind overlay; `make test-k8s` | needs docker, kind, kubectl |

## Commands
```bash
make build && make test && make test-examples        # DUCKDB=/path/to/duckdb to include object-store
make lint-proto hygiene
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p <crate> --lib                          # fast loop
bash examples/<name>/test.sh                         # one scenario
make test-k8s                                        # kind cluster, about 12 minutes
```

## Rules that bite (full list in CLAUDE.md)
- Never run git; the owner does. Never edit the PlexSpaces checkout.
- Proto first, then a failing test, then code. IDs are ULIDs. No `RequestContext::internal()`.
- No `unwrap`, wildcard arms on our enums, or `let _ =` on a `Result` in production code (clippy denies them).
- No sleeps in tests: wait on a condition (bounded polling of a metric or file) or use a manual clock.
- Every discard is counted with a reason; every queue is bounded; every retry is bounded.
- Design decisions (new crate, dependency, proto layout, public API, default change) are shown to the owner before they are built; agents do not decide them.
- Public files never name other products and never link to `internal/`.

## Recipes
See [recipes.md](recipes.md): add a sink or source, a transform, an RPC and its REST route, a job kind, an example, a metric.

## Where to look when
| Question | Read |
|---|---|
| What does config key X do? | [configuration](../configuration.md), `proto/tributary/v1/config/config.proto` |
| How does a rollout, job or thin worker behave? | [fleet](../fleet.md), `crates/kernel/src/rollout.rs`, `crates/controlplane/src/jobs.rs` |
| What does the API offer? | [api](../api.md), `proto/tributary/v1/fleet/*.proto` |
| What is the design? | [architecture](../architecture.md), [design rules](../design-rules.md) |
| How do I prove a change? | [testing](../testing.md), [examples](../examples.md) |
