# event-breakers

Turn raw bytes into events. A *breaker* finds where one record ends and the next begins (lines, multiline by start pattern, JSON array elements) and decides what the body is (raw text, parsed JSON, a CSV row with named fields). This example runs three sources:

| Source | Input | Result |
|---|---|---|
| `stack` (TCP) | text where each record starts with a date | a stack trace stays one event; the open record is delivered after 0.2 s idle |
| `jsonl` (TCP) | one JSON object per line | structured body; a line that is not JSON is delivered as text with `breaker.parse_error` |
| `rows` (UDP) | CSV rows, columns `ip,message` | body is a map `{ip, message}` |

Files: `config.yaml` (the node), `test.sh` (automated proof).

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/event-breakers/config.yaml &       # ports 5141-5143, metrics on 127.0.0.1:9464
printf '2026-12-27 boom\n  at a\n  at b\n2026-12-27 next\n' | nc 127.0.0.1 5141
printf '{"user":"ann"}\nnot json\n' | nc 127.0.0.1 5142
printf '10.0.0.1,"hello, world"\n' | nc -u -w1 127.0.0.1 5143
cat /tmp/tributary-breakers.ndjson
curl -s 127.0.0.1:9464/metrics | grep 'source:stack'
kill -TERM %1
```

Observe: the first command yields two events (the second after the idle flush), `{"user":"ann"}` a map body, `not json` a flagged text body, and received = sent for every source. The same `breaker` works on `fileTail` sources; there the checkpoint stays before an open record, so a restart never loses it.

Automated: `bash examples/event-breakers/test.sh` (also run by `make test-examples`; uses real sockets, free ports, no sleeps). Docs: [event breakers](../../docs/configuration.md#event-breakers), [use case](../../docs/use-cases.md#event-breakers-raw-streams-to-events), [getting started](../../docs/getting-started.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/event-breakers/test.sh`. Its logs and outputs stay in `target/examples/event-breakers/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/event-breakers/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
