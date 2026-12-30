# Recipes

Each recipe lists the files to touch in order. Proto first, then a failing test, then code, then docs. Run the gates from [README.md](README.md) at the end.

## Add a sink (or source)
1. `proto/tributary/v1/config/config.proto`: add a message with validation rules and a new arm in `Sink.kind` (or `Source.kind`) with the next field number. `buf format -w proto && make lint-proto && buf generate && make proto-descriptor proto-openapi`.
2. Test first: a unit test of the adapter (golden output) and an e2e case in `crates/runtime/tests/e2e.rs`; for durability claims add a kill-and-restart `examples/<name>/test.sh` (copy `examples/durable-queue`).
3. Implement in `crates/runtime/src/adapters/sinks.rs` (build the writer from the config arm; every failure is `Transient` or `Permanent` for retry) or, for a connector source, a module in `crates/runtime/src/connectors/` (see `http.rs`: a `Plan` entry that binds first, then a task child started with `Tree::add_task`; the pure parsing lives in its own file with unit tests). The [actors](../actors.md) page explains the supervision. Counters: use the existing stage metrics so `received = sent + dropped + dead-lettered` still holds.
4. Docs: `docs/configuration.md` (sinks), `docs/examples.md`, crate README, `docs/operations.md` if it has behaviour operators must know.

## Add a transform
Transforms are `Transform.kind` arms in `config.proto` (VRL, sample, suppress, lookup, aggregate). Add the arm (with `buf.validate` rules), convert it in `crates/pipeline/src/convert.rs` into a `Stage`, give it a `TransformResult` (pass, split, drop with a `DropReason`) and a property test that no event is lost or duplicated: in = out + dropped at the stage. A stage that holds state across events needs a flush path (see `Aggregator` and `Pipeline::flush`) and a config check in `crates/config/src/check.rs`.

## Add an HTTP sink format
`HttpSink.Format` in `config.proto` gets a value; the body is one pure function in `crates/runtime/src/adapters/http_encode.rs` (`encode`, plus `carries` for logs-only or metrics-only). Write the unit test from the destination's published API, not from the encoder, then an e2e case with the fake receiver in `crates/runtime/tests/e2e.rs` and a check of the wire body in `examples/http-sink/test.sh`. Status classes are already shared (`SinkError::Http`, queue classification).

## Add a pull connector (a source that polls)
Copy the closest of `scrape.rs`, `kube_events.rs` or `object.rs` in `crates/runtime/src/connectors/`: pure parsing in its own functions with unit tests, a `run` loop on a `tokio::time::interval`, `Out::deliver` for backpressure, `source_scrape` or a counter for each poll. Add a `Spec` variant and its arms in `connectors/mod.rs` (`plan`, `serve`), the kind in `crates/config/src/check.rs` and `listening_line` in `apps/tributary/src/commands.rs`. A source that can replay its input gates its checkpoint on `BatchSink::settled` and saves with `tail_state::replace_file`.

## Add an RPC and its REST route
1. Proto: the RPC with `google.api.http` (AIP style) and `openapiv2_operation`; request messages with validation; `buf` steps above.
2. Declare who may call it in the proto: `option (tributary.fleet.v1.access) = {required_role: OPERATOR_ROLE_OPERATOR};` on the rpc (viewer for reads, operator for changes, admin for tokens and audit). It is enforced at the API boundary for gRPC and REST; the method never checks a role and takes the caller with `caller_of(&ext)`. Implement the trait method in `crates/controlplane/src/admin.rs` or `admin/<area>.rs`: `valid` (descriptor validation), `tenant` (resource belongs to this store), `mutate` for changes (audit entry first), errors through `status_of(ErrorClass)`.
3. REST: register the handler in `handlers()` in `crates/controlplane/src/rest.rs` (`add("Service", "Method", handler!(Request, method))`); the router derives paths from the annotations. gRPC: register the server in `rest::router`.
4. Tests: admin unit tests (roles, tenant, idempotency by `request_id`), and a `curl` step in an example script. CLI: a subcommand in `apps/tributary/src/main.rs` and `commands.rs`. Docs: `docs/api.md` table and `docs/cli.md`.

## Add a job kind
A job kind is one spec message plus one handler; the scheduler does not change.
1. `proto/tributary/v1/fleet/job.proto`: a `FooSpec` message and an arm in `Job.spec` (next number after 24).
2. Node work: add the matching `Task.action` arm in `proto/tributary/prv/fleet/sync.proto` and a `TaskKind`; map it in `jobs::node_task` and `jobs::target` (`crates/controlplane/src/jobs.rs`); add the handler as one arm in the agent's task match in `crates/runtime/src/adapters/fleet.rs` (the match is exhaustive, so the compiler tells you).
3. Control-plane work: `jobs::target` returns `Leader`; add the arm in `leader_jobs::handle` (`crates/controlplane/src/leader_jobs.rs`). Return `(ok, detail, output)`; output is at most 64 KiB; failures are retried with backoff up to `max_attempts` automatically.
4. Tests: unit tests next to the handler, a leader-level test for the lifecycle (copy `a_drain_carries_its_timeout_and_is_retried_with_backoff_until_it_gives_up` in `leader.rs`), a CLI action in `fleet operate`, and a step in `examples/thin-agent/test.sh` or `examples/software-update/test.sh`.
5. Docs: `docs/fleet.md` jobs section; `jobs::kind_label` names the kind in metrics and `fleet jobs`.

## Add an example
Copy the closest `examples/<name>/`: `test.sh` (real processes, ports from port 0, `wait_for` polling, trap that kills only the pids it started, hard `exit 1` on any failed check, no `|| true` on a check), `README.md` (what it shows, how to run, link to `docs/`), and add it to `docs/examples.md`. `make test-examples` runs every `examples/*/test.sh`.

## Add a metric
Standard names only: counters end in `_total`, durations are `_seconds` histograms, label values are bounded. Use `ErrorClass` (`tributary_kernel::error_class_label`) for a `reason` label when the cause is an error. Add the series to the Metrics reference in `docs/operations.md`; if it deserves an alert or a panel, add it to `deploy/observability/` (`make check-observability` verifies the names). Assert it in an e2e test by scraping `/metrics`. Document it in `docs/operations.md`.

## Change an error type
Keep the Rust enum for context and implement `tributary_kernel::Classify` (proto `ErrorClass`). API status comes from `status_of(class)`; never match error variants at call sites to pick a status.
