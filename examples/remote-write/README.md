# remote-write

Receives Prometheus remote-write pushes (`POST /api/v1/write`, Snappy-compressed protobuf) and delivers one metric event per sample to a file. Point Prometheus, Grafana Agent or an OpenTelemetry collector at it.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/remote-write/config.yaml &       # remote write on 127.0.0.1:9201
# prometheus.yml:  remote_write: [{url: "http://127.0.0.1:9201/api/v1/write"}]
cat /tmp/tributary-remote-write.ndjson
kill -TERM %1
```

The request carries no metric types, so names ending in `_total`, `_count`, `_sum` or `_bucket` are counters and the rest gauges. NaN samples (including stale markers) are counted as `dropped{reason="filtered"}`; a full pipeline answers 429 with `Retry-After`, which Prometheus retries. Automated version: `bash examples/remote-write/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources).
