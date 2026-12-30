# usage-accounting

Usage is measured with standard counters, not a ledger: each source counts events and bytes in, each sink events and bytes out. Totals over a day or month are a PromQL `increase()`.

Here one HTTP source feeds a pipeline with two sinks: `archive` (everything) and `alerts` (errors only, a quarter of the events).

Files: `config.yaml` (node), `test.sh` (automated proof). Related: `deploy/observability/usage-rules.yaml` (recording rules).

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/usage-accounting/config.yaml &       # HTTP on 127.0.0.1:8088, metrics on 9464
python3 -c 'import json
for i in range(200): print(json.dumps({"message": "event %d" % i, "level": "error" if i % 4 == 0 else "info"}))' \
  | curl -sS -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://127.0.0.1:8088/v1/events
curl -s 127.0.0.1:9464/metrics | grep -E 'tributary_(bytes|events)_(received|sent)_total'
kill -TERM %1
$B usage report --prometheus http://prometheus:9090 --period 24h    # with a Prometheus scraping the node
```

Observe: `tributary_bytes_received_total{stage="source:web"}` equals `tributary_bytes_sent_total{stage="sink:archive"}` to within a few bytes, and the alerts sink is about a quarter of it. Bytes are the node's own encoding of the events, the same for every protocol.

Automated: `bash examples/usage-accounting/test.sh` (also run by `make test-examples`). Docs: [usage accounting](../../docs/operations.md#usage-accounting), [use case](../../docs/use-cases.md#usage-accounting), [CLI](../../docs/cli.md).
