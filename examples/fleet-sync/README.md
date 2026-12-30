# fleet-sync

A control-plane node serves a group and a config fragment from an object store (a directory). An agent that knows only its leader and a one-time enrollment token (which carries its labels) enrolls, gets its config granted, applies it and serves OTLP. The script then kills the leader (`kill -9`), shows the agent keeps ingesting, restarts the agent while the leader is down so it runs its cached config, and brings the leader back.

```
bash examples/fleet-sync/test.sh
```

Shows: `fleet apply|status|release` through the admin API, `--leader`/`--state-dir`/`--label`, granted rollout, cached last-known-good config, no data loss across a leader outage. See [operations](../../docs/operations.md#fleet-sync-config-rollout-from-a-control-plane-node).
