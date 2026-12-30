# Review guidelines

Review every change as a principal engineer who must approve it for production. Each item is a MUST. Rules for authors are in `CLAUDE.md`; design style is in `design-rules.md`.

## 1. Plan completion and verification
- MUST prove every claim, task and result with evidence anyone can rerun: a test, a benchmark or an end-to-end run. A statement without proof is not accepted, and neither is "done", "faster", "safe" or "the framework is slow/broken" without it. A performance claim is measured against a plain-Rust equivalent doing the same work, on a stated machine and load, with the command that reproduces it; a defect in a dependency is reported only with a failing measurement or test and the source lines.
- MUST implement the full plan; no piecemeal work. Not complete until verified by unit, integration and end-to-end tests.
- MUST validate with data-driven end-to-end checks (`examples/*/test.sh`, `crates/runtime/tests/e2e.rs`), never hunches.
- MUST self-review first: the author reads every line of code, tests and docs, including AI-generated output.
- MUST orient the reviewer: riskiest areas, low-risk areas (generated code, mechanical renames), open questions, what was verified.
- MUST keep each review to one motivated change; split refactors out and state why.

## 2. Architecture and design
- MUST align with existing design and conventions; read the surrounding code before changing it.
- MUST be proto-first: data models, config keys, errors and APIs are in `.proto` with validation, HTTP (AIP) and swagger annotations.
- MUST use deep modules: small interfaces, least surprise, no circular dependencies, no mode or environment branching outside the composition root.
- MUST use actors for in-process IPC and gRPC between nodes; no second mechanism.
- MUST ask: why is this needed, is there a simpler way, are we changing someone else's code, or fixing a problem higher in the stack?
- MUST remove accidental complexity (extra layers, options, helpers, defensive branches). Be strict with AI-generated code.
- MUST be comprehensible from code and comments alone. Non-trivial subsystems carry a theory-of-operation comment (design, invariants, why).
- MUST justify every new dependency (need, maintenance, license, size) and prefer existing ones and open standards.

## 3. Code quality
- MUST be DRY and concise; reuse existing abstractions before adding one. One definition per type.
- MUST remove dead code, compatibility shims, unused variables and empty tests.
- MUST handle errors explicitly: no `unwrap`/`expect`/panic on fallible production paths, no swallowed errors, errors carry context, exhaustive `match` on our enums.
- MUST review `unsafe`, locks held across `.await`, lock ordering, cancellation safety and cleanup of tasks, handles and files.
- MUST not reference issue numbers in comments; tests describe the condition they prevent.
- MUST not change log or error messages, existing comments or formatting unnecessarily, nor touch unrelated code.
- MUST gate debug logs; use structured fields, not interpolation.
- MUST keep comments terse, explaining why.
- MUST follow the Google Rust style guide: <https://google.github.io/styleguide/rustguide.html>.

## 4. Security and multi-tenancy
- MUST review all isolation, identity and authorization changes for correctness; every operation is tenant-scoped.
- MUST validate untrusted input at boundaries (size, format, authorization) and never log secrets or PII.
- MUST keep private information out of code and docs (internal projects, repositories, hosts, addresses, other products' names).
- MUST treat downloaded artifacts and config as untrusted; verify digests and signatures.

## 5. Testing
- MUST run the full regression (`make build`, `make test`, `make test-examples`, `make lint-proto`, clippy with `-D warnings`); never assume.
- MUST not break existing tests; verify assumptions before changing behaviour.
- MUST test real behaviour through public interfaces and side effects; minimize mocks; same code paths as production, no test-only flags.
- MUST be deterministic: no sleeps, no timing or concurrency dependence; wait on conditions or use a manual clock.
- MUST not use grep to validate test correctness; avoid tautological tests (expected values come from the spec or an independent oracle) and make sure each new test fails without the change.
- MUST prefer property-based and differential tests for pure rules, and review their adequacy.

## 6. Performance and scalability
- MUST evaluate at scale: millions of events per second, large batches, many nodes. No memory bloat or wasted CPU on the hot path (allocation, copy, lock, serialization).
- MUST find cliffs: accidental quadratic behaviour, unbounded queues, caches or label cardinality, inputs where performance collapses.
- MUST review partial and full failure handling (slow sink, dead peer, full disk, restart mid-batch).
- MUST simplify: could this be done more simply and scale more easily?

## 7. Risk, robustness and operability
- MUST weigh risk by domain and reversibility: blast radius, cost of change, rollback. Config and upgrade changes go through a release with a rollout policy and automatic rollback.
- MUST review aberrant inputs and states and fragile designs, not only the happy path.
- MUST make failures diagnosable: standard metrics (OpenTelemetry semantics, Prometheus naming), traces and logs; every discard counted with a reason.

## 8. Documentation and consistency
- MUST update `docs/`, READMEs and examples in every affected area, and document scripts with examples and tests.
- MUST keep code, docs, tests and examples consistent; use standard industry terms.

## 9. Review discipline
- MUST give specific code references with line numbers and explain each fix with the industry practice behind it.
- MUST confirm every finding in the code; no hallucinated or false-positive findings. Restate AI-assisted findings in your own words.
- MUST search for the same defect elsewhere and report pre-existing defects separately from ones the change introduced.
- MUST separate real defects from preferences and in-scope from out-of-scope requests; out-of-scope items are follow-ups.
- MUST rank findings by severity: defect, risk, complexity, nit.
- MUST write review replies and code comments by hand.
