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
