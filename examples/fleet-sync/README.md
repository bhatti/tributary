# fleet-sync

A control-plane node serves a group and a config fragment from an object store (a directory). An agent that knows only its leader and a one-time enrollment token (which carries its labels) enrolls, gets its config granted, applies it and serves OTLP. The script then kills the leader (`kill -9`), shows the agent keeps ingesting, restarts the agent while the leader is down so it runs its cached config, and brings the leader back.

```
bash examples/fleet-sync/test.sh
```

Shows: `fleet apply|status|release` through the admin API, `--leader`/`--state-dir`/`--label`, granted rollout, cached last-known-good config, no data loss across a leader outage. See [operations](../../docs/operations.md#fleet-sync-config-rollout-from-a-control-plane-node).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/fleet-sync/test.sh`. Its logs and outputs stay in `target/examples/fleet-sync/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
