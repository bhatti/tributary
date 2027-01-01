# statsd

Receives StatsD and DogStatsD metrics over UDP and delivers one metric event per line (name, kind, unit, value, tags as attributes) to a file.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/statsd/config.yaml &            # statsd on 127.0.0.1:8125, metrics on 127.0.0.1:9464
printf 'hits:3|c|@0.1|#env:prod\nlatency:320|ms\n' | nc -u -w0 127.0.0.1 8125
cat /tmp/tributary-statsd.ndjson
kill -TERM %1
```

Counters are divided by the sample rate, `ms` and `h` keep each observation as a gauge sample, and sets or relative gauges (`+5`) are counted as `dropped{reason="invalid"}`. Automated version: `bash examples/statsd/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/statsd/test.sh`. Its logs and outputs stay in `target/examples/statsd/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/statsd/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
