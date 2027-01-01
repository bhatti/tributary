# http-source

JSON events pushed over HTTP, through a transform, to a file. The same port also takes standard OTLP/HTTP logs (`POST /v1/logs`, protobuf body, optional gzip), so a stock OpenTelemetry exporter can send to it.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/http-source/config.yaml &            # HTTP on 127.0.0.1:8088, metrics on 127.0.0.1:9464
printf '%s\n' '{"message":"disk full","level":"error","host":"a1"}' 'not json' \
  | curl -s -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://127.0.0.1:8088/v1/events
cat /tmp/tributary-http.ndjson                                 # one event; "not json" counted as invalid
curl -s 127.0.0.1:9464/metrics | grep 'source:web'
kill -TERM %1
```

Automated version: `bash examples/http-source/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources), [getting started](../../docs/getting-started.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/http-source/test.sh`. Its logs and outputs stay in `target/examples/http-source/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/http-source/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
