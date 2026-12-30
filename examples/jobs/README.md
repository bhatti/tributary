# jobs

Shows the job model with real processes: a leader and one agent.

- A node job (`diagnostics`) reaches the agent through its heartbeat, runs once, and returns the agent's metrics as a result (`job-results`).
- A control-plane job (`preview`) runs on the leader, returns at once, and is polled as a standard long-running operation (`job-wait`).
- A repeated `--request-id` returns the same job; a cancelled job reports an error and refuses a retry; retrying a finished job changes nothing.
- A `prune` job deletes finished jobs and their results past a retention, and keeps itself.
- The leader's `/metrics` counts admin calls by method and code and jobs by kind and outcome.

Run: `bash examples/jobs/test.sh`. Exits non-zero on any failed check.

See [fleet](../../docs/fleet.md#jobs) and [operations](../../docs/operations.md#metrics-reference).
