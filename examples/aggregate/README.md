# aggregate

Rolls events or metric samples up into windowed metrics: here StatsD timings per `service` every 10 seconds, as count, sum, max, avg and p95 gauges named `request_latency_<function>`.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/aggregate/config.yaml &         # statsd on 127.0.0.1:8125
printf 'latency:10|ms|#service:api\nlatency:30|ms|#service:api\n' | nc -u -w0 127.0.0.1 8125
cat /tmp/tributary-aggregate.ndjson                       # after the window closes, or on SIGTERM
kill -TERM %1
```

Windows are aligned to the wall clock, closed by a one-second tick and flushed at shutdown and reload, so nothing is lost on a clean stop. Absorbed events count as `dropped{reason="aggregated"}`; the emitted metrics enter and leave the pipeline stage, so in = out + dropped still holds. State is bounded by `maxGroups` (default 10000; a new group beyond it counts as `overflow`). Automated version: `bash examples/aggregate/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#aggregate-events-to-metrics), [use cases](../../docs/use-cases.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/aggregate/test.sh`. Its logs and outputs stay in `target/examples/aggregate/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/aggregate/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
