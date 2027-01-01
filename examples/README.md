# Examples

Each folder is a small, runnable scenario with its own README and a `test.sh` that starts real processes, checks the result and exits non-zero if anything is wrong. They are also the best usage reference: configs are written out in the script.

```bash
bash examples/redact/test.sh      # run one, narrated: steps, requests, responses, metrics, log paths
examples/test_all.sh              # run all (--list, --resume; QUIET=1 for one line each)
make test-examples                # the same, quiet
```

You need `cargo`, `bash`, `curl` and `python3`. Two examples need more: `thin-agent` needs `openssl`, `object-store` uses DuckDB if you set `DUCKDB=/path/to/duckdb` (it skips without it). Full table with what each proves: [docs/examples.md](../docs/examples.md). Step-by-step walk through: [docs/getting-started.md](../docs/getting-started.md).

## Pick by what you want to try

| I want to... | Run | What you see |
|---|---|---|
| Receive logs and write them somewhere (start here) | `otlp-to-file` | OTLP in, filter, VRL transform, file out, metrics, clean stop |
| Receive from other sources | `http-source`, `syslog-source`, `statsd`, `remote-write`, `prometheus-scrape`, `host-metrics`, `file-tail`, `k8s-logs`, `event-breakers` | Each source becomes events; the counting rule holds on `/metrics` |
| Mask, drop, sample or enrich data | `redact`, `stateful-stages`, `aggregate` | Cards and emails masked; 1-in-10 sampling; lookups; metrics rolled up |
| Send to other systems | `fan-out`, `http-sink`, `syslog-sink`, `object-store` | Several sinks at once; Splunk, Elasticsearch, Loki, remote write; Parquet in a data lake |
| Survive crashes and outages | `durable-queue`, `dlq`, `actor-link`, `reload` | `kill -9` loses nothing; dead letters replayed; config reloaded live |
| Replay old data | `object-store-replay` | An archive read back into a pipeline |
| Count what flows | `usage-accounting` | Per-window events and bytes that survive a leader outage; `usage report` |
| Manage many nodes | `fleet-preview`, `fleet-sync`, `canary-rollout`, `software-update`, `jobs` | Config by group, canary rollout, signed update with rollback, jobs |
| Secure the control plane | `admin-api`, `api-tokens`, `thin-agent` | Roles allowed and denied, tokens minted and revoked, agents behind a firewall |
| Measure cost | `bench` | Events/s, MiB/s, CPU and memory: `bench.sh`, `bench-steady.sh`, `bench-tail.sh` |

Kubernetes end to end is `make test-k8s` (needs docker, kind, kubectl). Docker with one leader and two workers is `deploy/docker/compose/up.sh` ([deployment guide](../docs/deployment.md)).

## How to test a thing yourself

1. Run the example once (`bash examples/<name>/test.sh`); it prints `PASS <name>: ...`.
2. Open its `README.md` for the manual steps, or copy the config from the script.
3. Start it by hand (`tributary run --config config.yaml`), send data (`tributary send-test --endpoint http://127.0.0.1:4317 --count 1000`) and read `curl -s 127.0.0.1:9464/metrics | grep tributary_events`: `received = sent + dropped`.
4. Break it on purpose (kill the process, send garbage, stop the sink) and watch the counters.
