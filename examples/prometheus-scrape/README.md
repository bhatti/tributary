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

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/prometheus-scrape/test.sh`. Its logs and outputs stay in `target/examples/prometheus-scrape/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/prometheus-scrape/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
