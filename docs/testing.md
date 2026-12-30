# Testing strategy

Purpose: one place that says which kind of test proves which kind of claim. Every initiative plan lists its tests under these headings, written before the code (RED, GREEN, refactor).

| Layer | Proves | Where | Rules |
|---|---|---|---|
| Unit | one function or type | bottom of the source file (`#[cfg(test)]`) | no I/O, no sleeps; time through the `Clock` effect and `tributary_testkit::ManualClock` |
| Property | invariants over many inputs (no event lost or duplicated, flush rule) | same file, `proptest` | state the invariant in the test name |
| Golden | pipeline output for a fixed input | `crates/<name>/tests/golden/` | fixtures in-repo; update only with a reviewed diff |
| Integration | a crate against a real dependency (object store, gRPC, PlexSpaces node) | `crates/<name>/tests/` | start real servers on port 0; wait on readiness conditions, never `sleep` |
| Contract | proto compatibility and API shape | `buf lint`, `buf breaking`, OpenAPI diff, `crates/proto/tests/conventions.rs` (validation rule on every field, `google.api.http` + `openapiv2_operation` on every RPC, swagger block on every file) | CI gate; old node against new control plane |
| End to end | the exit demo of an initiative | `examples/<name>/test.sh` (run by `make test-examples`) | exits non-zero on any mismatch |
| Chaos and drain | zero loss on shutdown, kill, overflow | `crates/<name>/tests/chaos_*.rs` | counters must account for every event: in = out + dropped(reason) |
| Benchmark | eps per core, RSS | `examples/bench` | record machine class and corpus; compare to a reference implementation |

Gates before any change is called done: `make build`, `make test`, `make test-examples`, `make lint-proto`, `cargo clippy --workspace --all-targets -- -D warnings`, forbidden-terms and license-header checks (`make hygiene`), `cargo deny check` in CI. Coverage target: core crates 95%+ (`cargo llvm-cov`), measured per initiative.

Not allowed: `sleep` for synchronization, ordering assumptions on timing, tests that need a network outside the machine, tests that pass by being skipped.
