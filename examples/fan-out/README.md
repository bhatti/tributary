# fan-out

One pipeline delivering to several sinks, each chosen by a filter (`outputs`). Here every event goes to `archive` and only errors (severity 17 and above) also go to `alerts`.

Files: `config.yaml` (node), `test.sh` (automated proof).

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/fan-out/config.yaml &            # HTTP on 127.0.0.1:8088, metrics on 9464
printf '{"message":"disk full","level":"error"}\n{"message":"ok","level":"info"}\n' \
  | curl -sS -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://127.0.0.1:8088/v1/events
wc -l /tmp/tributary-archive.ndjson /tmp/tributary-alerts.ndjson     # 2 and 1
curl -s 127.0.0.1:9464/metrics | grep 'stage="pipeline:main"'        # received = sent = 3
kill -TERM %1
```

Observe: the archive holds both events, alerts only the error; the pipeline stage counts 3 in and 3 out because the error was copied once (each extra copy is an event at that stage, so in = out + dropped holds). An event no output wants is dropped and counted as `filtered`.

Automated: `bash examples/fan-out/test.sh` (also run by `make test-examples`). Docs: [outputs](../../docs/configuration.md#outputs-fan-out-and-routing-by-condition), [use case](../../docs/use-cases.md#fan-out-one-stream-several-destinations), [counting rule](../../docs/operations.md#counting-rule).
