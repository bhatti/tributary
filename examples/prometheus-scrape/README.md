# prometheus-scrape

Pulls Prometheus exposition text from one or more targets and delivers every sample as a metric event (name, kind, value, labels, `server.address`). This demo scrapes the node's own `/metrics` and a route filter keeps one metric family.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/prometheus-scrape/config.yaml &    # metrics on 127.0.0.1:9464, scraped every second
cat /tmp/tributary-scrape.ndjson | head -3
curl -s 127.0.0.1:9464/metrics | grep tributary_source_scrapes_total
kill -TERM %1
```

Metric events can go to file and http sinks; log-only sinks (OTLP gRPC, object store) refuse them, so route with a filter. Automated version: `bash examples/prometheus-scrape/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources), [operations](../../docs/operations.md#metrics-reference).
