# jobs

Shows the job model with real processes: a leader and one agent.

- A node job (`diagnostics`) reaches the agent through its heartbeat, runs once, and returns the agent's metrics as a result (`job-results`).
- A control-plane job (`preview`) runs on the leader, returns at once, and is polled as a standard long-running operation (`job-wait`).
- A repeated `--request-id` returns the same job; a cancelled job reports an error and refuses a retry; retrying a finished job changes nothing.
- A `prune` job deletes finished jobs and their results past a retention, and keeps itself.
- The leader's `/metrics` counts admin calls by method and code and jobs by kind and outcome.

Run: `bash examples/jobs/test.sh`. Exits non-zero on any failed check.

See [fleet](../../docs/fleet.md#jobs) and [operations](../../docs/operations.md#metrics-reference).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/jobs/test.sh`. Its logs and outputs stay in `target/examples/jobs/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
