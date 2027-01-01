# usage-accounting

Usage is counted per time window. A worker subtracts its own counters (events and bytes received per source and sent per sink, drops by reason, dead letters) at every window boundary, keeps the closed windows in a durable spool and sends them to its leader. The leader stores each window under the time the worker measured it and answers `tributary usage report`. A worker that cannot reach its leader keeps counting and delivers the windows later, each in its own time slot.

The script starts a leader and a worker (window length 2 s instead of 60 so it is quick), sends 500 events, kills the leader with `kill -9`, sends 300 more, restarts the leader, sends 200 more, then reads the usage back: totals equal 1000 events received and 1000 delivered, and the 800 events sent before the restart sit in windows that started before it.

```
bash examples/usage-accounting/test.sh
```

Shows: `usage.windowSeconds`, the worker's `tributary_usage_*` metrics (closed, spooled, acked, spool age), `tributary usage report --group-by window,kind`, a viewer token reading usage. Docs: [usage accounting](../../docs/operations.md#usage-accounting), [use case](../../docs/use-cases.md#usage-accounting), [API](../../docs/api.md#usage), [CLI](../../docs/cli.md).

## Run it yourself

- The whole example, narrated (each step, metrics and tables are printed): `bash examples/usage-accounting/test.sh`. Its logs and outputs stay in `target/examples/usage-accounting/` (`leader.err`, `agent.err`); `QUIET=1` prints one line.
- Leader and worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then send data (`tributary send-test --endpoint http://<otlp address in the worker log> --count 1000`). Put `usage: {windowSeconds: 5}` in the worker's bootstrap config to see windows quickly.
- Watch the worker: `curl -s http://<worker metrics address>/metrics | grep tributary_usage`. Stop the leader (`scripts/tributary.sh stop leader`), keep sending, start it again, and read the table: `TRIBUTARY_ADMIN=... TRIBUTARY_ADMIN_TOKEN=... tributary usage report --from now-10m --group-by window,kind`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
