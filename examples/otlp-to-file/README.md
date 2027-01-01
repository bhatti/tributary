# otlp-to-file

The walking skeleton you can run and review by hand.

```bash
cargo build -p tributary
B=target/debug/tributary
$B validate --config examples/otlp-to-file/config.yaml      # OK: 1 sources, 1 sinks, 1 pipelines, 1 routes
$B validate --config examples/otlp-to-file/bad-config.yaml  # exit 2, names the unknown sink
$B run --config examples/otlp-to-file/config.yaml &         # OTLP on 127.0.0.1:4317, metrics on 127.0.0.1:9464
$B send-test --endpoint http://127.0.0.1:4317 --count 3000  # DEBUG/INFO/ERROR cycle
curl -s 127.0.0.1:9464/metrics | grep tributary_events      # in 3000, out 2000, dropped filtered 1000
curl -s 127.0.0.1:9464/ready
kill -TERM %1                                               # drains, prints "stopped cleanly"
wc -l /tmp/tributary-demo.ndjson                            # 2000 lines, env=prod added
```

Automated version: `bash examples/otlp-to-file/test.sh` (also run by `make test-examples`). Docs: [testing](../../docs/testing.md), [design rules](../../docs/design-rules.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/otlp-to-file/test.sh`. Its logs and outputs stay in `target/examples/otlp-to-file/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/otlp-to-file/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).

Step 5 sends load in the background and runs `tributary top`, asserting it marks the busiest stage as the bottleneck.
