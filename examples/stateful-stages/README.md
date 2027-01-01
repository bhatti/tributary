# stateful-stages

Three transform stages that keep state or data, each on its own source so the effect is easy to see.

| Source | Stage | Input | Result |
|---|---|---|---|
| `sampled` | `sample: {rate: 10}` | 100 events | 10 delivered, 90 counted as dropped (`filtered`) |
| `deduped` | `suppress: {keyField: attributes.host, window: "600s"}` | 50 events from 5 hosts | 5 delivered (first per host), 45 counted as dropped |
| `enriched` | `lookup` from `teams.csv` | events for web0, web1, web2 | web1 and web2 gain `lookup.team` and `lookup.pager`; web0 (not in the table) passes unchanged |

Files: `config.yaml` (node), `teams.csv` (lookup table), `test.sh` (automated proof).

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/stateful-stages/config.yaml &       # HTTP sources on 8101-8103, metrics on 9464
python3 -c 'print("\n".join("{\"message\":\"m%d\",\"host\":\"web%d\"}" % (i, i % 5) for i in range(100)))' \
  | curl -sS -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://127.0.0.1:8101/v1/events
wc -l /tmp/tributary-sampled.ndjson                          # 10
curl -s 127.0.0.1:9464/metrics | grep 'dropped_total.*pipeline:sample10'
kill -TERM %1
```

Edit `teams.csv` and send `SIGHUP` (`kill -HUP %1`) to see a new table go live through the blue/green reload; a missing or malformed table makes the reload refuse and the old table keeps serving.

Automated: `bash examples/stateful-stages/test.sh` (also run by `make test-examples`). Docs: [stateful stages](../../docs/configuration.md#stateful-stages-sample-suppress-lookup), [use case](../../docs/use-cases.md#sample-suppress-and-enrich).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/stateful-stages/test.sh`. Its logs and outputs stay in `target/examples/stateful-stages/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/stateful-stages/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
