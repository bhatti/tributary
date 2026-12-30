# Tributary Development Guide (CLAUDE.md)

Rules for every contributor and AI agent in this repository. Project background: `PROJECT_CONTEXT.md`. Review bar: `docs/REVIEW-GUIDELINES.md`. Design style: `docs/design-rules.md`.

**Motto:** proto-first, highly performant, 80-90% of the capability of a full-featured fleet platform using open standards, one unified simple design.

## Critical rules

### Rule 00: Ask design questions with the question dialog, never in text
Every decision that needs the owner goes through the question dialog (AskUserQuestion) when it comes up: plain-language context, options with trade-offs, a "(Recommended)" first option that is the production-grade choice (never a quick fix). Batch related questions (max 4). Status messages and summaries list only decisions already made. Agents do not ask the owner; they stop and report.

A question or open decision never appears in message text, not even at the end of a status message: call the dialog in the same turn. This includes sentences such as "I'll ask when you say continue", "want me to...?", "should I...?" and any list of open decisions in a final report: if a decision is open, the dialog call is the last action of the turn, before any summary; a summary may only list decisions already answered. Never defer a question to a later turn. Violating this is the most-repeated mistake in this repository: check every final message for question marks and open decisions before sending. Every question shows its context and a recommendation directly: the dialog text itself explains the situation in plain language, the options with trade-offs, and which one is recommended and why. No bare questions, no 'see the tracker'.

### Rule 0: Never break tests
- Before declaring work done: `make build`, `make test`, `make test-examples`, `make lint-proto`, `cargo clippy --workspace --all-targets -- -D warnings` all pass. Never say "done" or "ready" with a failing test.
- No sleeps, fixed delays or timing-dependent assertions in tests. Wait on a condition (bounded polling of a metric, a channel, a oneshot, a file) or use a manual clock (`tributary_testkit::ManualClock`, `tokio::time::pause`).
- Examples (`examples/*/test.sh`) are tests: hard `exit 1` on any failed check, no `|| true` on a check, no soft warnings.

### Rule 0a: Design changes are agreed before code
Adding or moving a type, trait, crate, dependency or proto message across crates, or choosing between two valid designs, is approved first (Rule 00). If a choice cannot be undone with one edit, stop and ask.

### Rule 0b: One definition per type
Each struct, trait and impl exists once, in the lowest crate that needs it; others `pub use` it. No orphaned `.rs` files not reachable from a `mod`.

### Rule 0c: Iterate narrowly, gate broadly
While developing use `cargo check -p <crate>`, `cargo test -p <crate> --lib`, `cargo test -p <crate> --test <name> <filter>`. Run the full gate set (above) before finishing a piece of work and before any hand-off.

### Rule 1: Proto first
Every data model, config key, error enum and API is a `.proto` before any Rust. Flow: edit proto, `buf format -w proto && make lint-proto`, `buf generate`, `make proto-descriptor proto-openapi`, then tests, then code. Every message needs `buf.validate` rules, every service method an `http` AIP annotation and swagger annotations (enforced by `crates/proto/tests/conventions.rs`). Fields with a default use `IGNORE_IF_ZERO_VALUE` for range rules; output-only fields must accept empty values. Rust holds traits, behaviour and helpers; proto holds data and contracts.

### Rule 2: Test first, 95% coverage on core
RED, GREEN, refactor. Unit tests at the bottom of the source file; integration tests in `crates/<name>/tests/`; end-to-end in `crates/runtime/tests/e2e.rs`; user-visible flows as `examples/<name>/test.sh` (real processes). Prefer property tests (`proptest`) for pure rules. Tests exercise the same code paths as production: no test-only flags or injection points. Expected values come from the spec or an independent oracle, never from the implementation. Targets: kernel/config/pipeline 98%, runtime 90%, adapters 85%.

### Rule 3: Do not reformat or touch unrelated code
Run `cargo fmt` (repo `rustfmt` settings) and `buf format`; do not reflow, rename or restyle code unrelated to the change. Do not change existing log or error messages (operators and tests depend on them) without cause.

### Rule 4: One background process at a time
Do not leave processes running. Stop only processes you started, by pid. Downloaded files are untrusted: separate directory, verify SHA-256, bind to 127.0.0.1.

### Rule 5: Never run git
The owner handles every git operation (add, commit, push, branch, status, log, diff, remote). Agents only edit files.

### Rule 6: Tenant isolation is mandatory
Every operation carries a tenant and namespace. Never `RequestContext::internal()`; use `RequestContext::new_without_auth("tributary", "data")` for data-path actors or take the context from the request. Control-plane resources are named `tenants/{tenant}/...`.

### Rule 7: IDs are ULIDs
`ulid::Ulid::new().to_string()`, never UUIDs. Resource ids chosen by clients follow `^[a-z][a-z0-9-]{0,62}$`.

### Rule 8: Track and document
Private planning material (plans, tracker, ADRs, benchmarks, spikes, scratch) is git-ignored and never referenced from public files; keep the tracker current after each meaningful piece of work. Public files never name other products or private projects. Every behaviour change updates `docs/operations.md` (or the relevant page), the crate README and the example README.

### Rule 9: Never edit PlexSpaces
PlexSpaces is a git dependency pinned to a release tag (root `Cargo.toml`); its checkout is changed only by its own agent. A suspected PlexSpaces defect is filed as a new numbered gap file (never edit hand-off files) and only with a failing test or source evidence; "prove it, do not assume".

## Architecture rules (non-negotiable)

1. **One binary, one config schema, one `match`.** Capabilities (`data`, `control`, `relay`) are parsed once in `apps/tributary`; nothing else branches on mode, environment or cloud.
2. **Actors are the only IPC.** In process: PlexSpaces actors. Between nodes: gRPC. No ad-hoc sockets, files or channels as IPC (`make hygiene` enforces).
3. **Composition over inheritance.** Config is composed from versioned config fragments by group selectors; there is no parent group or override chain. Code composes small types; no deep hierarchies.
4. **Pure core, effects at the edge.** `kernel`, `config`, `pipeline` do no I/O. Effects (clock, files, network, metrics) are injected at the composition root. No global mutable state; no `lazy_static`, no `static mut`.
5. **Illegal states are unrepresentable.** ADTs and newtypes, exhaustive `match` with no wildcard arm on our enums (`clippy::wildcard_enum_match_arm` is denied), no `let _ =` on a `Result` (`clippy::let_underscore_must_use` is denied). Errors are enums and carry context. No `unwrap`/`expect`/panic on a fallible production path.
6. **No silent drops.** Every discard is counted with a reason (`tributary_events_dropped_total{reason}`), every queue is bounded with a declared overflow policy, every retry is bounded.
7. **Standard metrics everywhere (core tenet).** OpenTelemetry semantics, exposed as Prometheus/OpenMetrics `/metrics` and OTLP. Counters end in `_total`, durations are `_seconds` histograms, bounded label values. No bespoke formats. A stage without metrics is not done.
8. **Standard terms.** Use industry vocabulary (OpenTelemetry, Kubernetes, Prometheus, OpAMP, Google AIP): config fragment, transform, group, selector, labels, release, rollout, canary. No vendor-specific terms in public names.
9. **Blue/green for every change.** Config reload and upgrade build a new generation beside the running one, swap atomically, drain the old one. Do not add a second update mechanism.
10. **Adopt before build.** Name the open-source component first (OTLP, VRL, `object_store`, `tonic`, OIDC, SQLite) and justify any new dependency (need, maintenance, license, size) in the change.
11. **Performance is a feature.** No new per-event allocation, copy, lock or serialization on the hot path without a note on why. Bounded memory by construction. Measure with `examples/bench` after structural changes; broad tuning comes after functional work.
12. **Walking skeleton first.** Every slice is end to end (proto, test, implementation, CLI or API, docs, example) before it is widened.

13. **Owner reviews key decisions.** design questions are asked directly through the question dialog (context, options with trade-offs, recommendation inside the question), never buried in text; key decisions (new crate, dependency, proto layout, public API or contract, durability or security trade-off, default behaviour change) are shown to the owner for review before they are built, and the answer is recorded in the tracker.

## Code and documentation style

- Rust: <https://google.github.io/styleguide/rustguide.html>. SPDX header `// SPDX-License-Identifier: AGPL-3.0-or-later` on every `.rs`, `.proto` and `.sh` file.
- Comments explain why, are terse, and carry no history or status notes. One-line doc per public item; a theory-of-operation comment (design, invariants, why) on every non-trivial subsystem. Examples in docs compile (`cargo test --doc`).
- Logs: structured fields, not interpolated messages; debug logs gated; never log secrets or PII.
- Deep modules: small public surface, rich internals. Remove dead code, shims and unused options rather than keeping them.
- No dead code, no legacy: when a design changes, the old path, flag, shim, doc line and test go in the same change (nothing is deployed, so there is nothing to stay compatible with). An unused item, a compatibility alias or a commented-out block is a review blocker.
- Docs: one canonical page per topic, terse, plain language, diagrams inline. Each crate has a README of at most about 60 lines referencing `docs/`.

## Pre-completion checklist

```bash
make build && make test && make test-examples   # DUCKDB=/path/to/duckdb to run the object-store example
make lint-proto
cargo clippy --workspace --all-targets -- -D warnings
```
Then: tracker updated, docs and READMEs updated, no new unexplained dependency, no secret or private reference in any file, review against `docs/REVIEW-GUIDELINES.md`.

## Common mistakes

Code before proto; code before tests; sleeping in tests; new queue without a bound; swallowing an error; a metric without `_total`/unit; a second reload or upgrade path; editing the PlexSpaces checkout; naming other products or private projects in public files; using a vendor-specific term in a public name; `unwrap` on input from the network or disk.
