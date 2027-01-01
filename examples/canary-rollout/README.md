# canary-rollout

Shows a canary rollout with a health gate. Two agents enroll with labels (`tier=canary`, `tier=stable`); a group rolls its release to the canary first, then to the rest one at a time. A second release that the canary rejects (its sink path does not exist) stops the rollout: the failure is counted and the stable agent is never offered the bad release, so it keeps serving release 1.

Run: `bash examples/canary-rollout/test.sh`. Exits non-zero on any failed check.

Features shown: groups and selectors, canary cohort by label, bake time, health gate, automatic stop on failure. See [fleet](../../docs/fleet.md) and [use cases](../../docs/use-cases.md#fleet-config-by-group-and-labels).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/canary-rollout/test.sh`. Its logs and outputs stay in `target/examples/canary-rollout/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
