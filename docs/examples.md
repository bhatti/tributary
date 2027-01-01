# Examples

Every example is a real-process script under `examples/<name>/`: it builds the binary, starts nodes, sends data, checks results and exits non-zero on any mismatch. `make test-examples` runs them all. They wait on conditions (metrics, output lines), never on fixed delays, so they are also the most reliable usage reference. Each one is explained in a use case in [use-cases](use-cases.md).

```bash
examples/test_all.sh                  # all of them, narrated (QUIET=1: one line each; --resume; --list)
bash examples/<name>/test.sh          # one example
make test-examples                    # all of them
DUCKDB=/path/to/duckdb make test-examples    # also checks Parquet with DuckDB
```

Prerequisites for all: `cargo`, `bash`, `curl`, `python3` (free ports and result checks). Thin-agent also needs `openssl`.

| Example | Demonstrates | Needs | Use case |
|---|---|---|---|
| `otlp-to-file` | OTLP in, filter and VRL transform, NDJSON out, metrics, clean drain. Has a README with the manual steps and a `bad-config.yaml` for `validate` | none | [Getting started](getting-started.md) |
| `event-breakers` | Multiline stack traces kept whole (idle flush), JSON lines as structured bodies (bad lines flagged), CSV rows with named fields, from TCP and UDP sources | none | [Configuration](configuration.md#event-breakers) |
| `fan-out` | One pipeline delivering to two sinks, one only for errors (`outputs` with filters); counting rule with copies | none | [Configuration](configuration.md#outputs-fan-out-and-routing-by-condition) |
| `file-tail` | Log files followed by glob; `kill -9` mid-read loses no line (checkpoint moves only past events that are final downstream); rotation followed | none | [Configuration](configuration.md) |
| `stateful-stages` | `sample` (1 in 10), `suppress` (first event per host) and `lookup` (CSV enrichment) with drops counted as `filtered`; a missing table refuses the config | none | [Configuration](configuration.md#stateful-stages-sample-suppress-lookup) |
| `usage-accounting` | Leader and worker count usage in windows; the leader is killed while events flow and restarted; every window lands in its own time slot and the totals equal what was sent | none | [Operations](operations.md#usage-accounting) |
| `prometheus-scrape` | Scrapes Prometheus endpoints into metric events, filtered by metric family; counting rule and scrape counter on `/metrics` | none | [Configuration](configuration.md) |
| `redact` | Card numbers and emails masked in log lines before the sink; clean lines unchanged | none | [Use cases](use-cases.md#mask-sensitive-data) |
| `api-tokens` | First admin from `bootstrap_admin`, an operator API token minted, used, denied by role, revoked and refused | none | [Security](security.md#admin-api) |
| `aggregate` | StatsD timings rolled up per service (count, sum, max, avg) and flushed on shutdown; counting rule | none | [Configuration](configuration.md#aggregate-events-to-metrics) |
| `k8s-logs` | Kubernetes pod logs (CRI) with pod identity from the path, namespace filter, follow; DaemonSet and events manifests' configs validated | none | [Configuration](configuration.md), [Operations](operations.md#kubernetes) |
| `host-metrics` | CPU, memory, filesystem and network metrics of the host with OpenTelemetry names; counting rule | none | [Configuration](configuration.md) |
| `http-sink` | One sink type delivering Splunk HEC, Elasticsearch bulk, Loki push (gzip) and Prometheus remote write; wire bodies checked independently | none | [Configuration](configuration.md#sinks) |
| `syslog-sink` | Log events forwarded as RFC 5424 messages over octet-counted TCP; message checked against the RFC grammar | none | [Configuration](configuration.md#sinks) |
| `object-store-replay` | Parquet archive and gzip JSON lines replayed from an object store prefix by a second node; unreadable object and bad line counted; restart delivers only new objects | none | [Configuration](configuration.md#sources) |
| `remote-write` | Prometheus remote-write (Snappy protobuf) received as metric events; garbage refused; counting rule | none | [Configuration](configuration.md) |
| `statsd` | StatsD counters (rate-scaled), gauges and timers as metric events; invalid lines counted | none | [Configuration](configuration.md) |
| `syslog-source` | Syslog over TCP (newline and octet-counted frames) parsed into events, delivered with a transform; counting rule on `/metrics` | none | [Configuration](configuration.md) |
| `http-source` | JSON lines pushed over HTTP, delivered with a transform; a bad line counted as invalid; 400 for an unusable body; counting rule on `/metrics` | none | [Configuration](configuration.md) |
| `durable-queue` | Sink queue on a SQLite file survives `kill -9` of the edge; downstream starts later; every event arrives, none dead-lettered | none | [Reliable delivery](use-cases.md#reliable-delivery-across-a-crash) |
| `actor-link` | Edge actor sink to center actor source over PlexSpaces node gRPC; center killed and restarted, every event arrives | none | [Reliable delivery](use-cases.md#reliable-delivery-across-a-crash) |
| `dlq` | Events a dead upstream refused land in the dead-letter file; `dlq summary`; `dlq replay` delivers them intact | none | [Dead letters](use-cases.md#dead-letters-and-replay) |
| `reload` | SIGHUP blue/green reload under a real process; an invalid config is refused and the node keeps serving | none | [Reload](use-cases.md#blue-green-config-reload) |
| `object-store` | Batched Parquet files in a local object store, read back by DuckDB and checked | `DUCKDB` (or `duckdb` on PATH); without it the script prints `SKIP` and exits 0 | [Parquet](use-cases.md#parquet-to-an-object-store) |
| `fleet-preview` | `tributary preview`: label selection, parameter substitution, union composition, id conflicts, missing parameters; the output validates | none | [Fleet config](use-cases.md#fleet-config-by-group-and-labels) |
| `fleet-sync` | Control node plus agent: enrollment token with labels, `fleet apply`, granted rollout, pause/resume, REST, leader killed, agent keeps ingesting and restarts from cache. Has a README | none | [Fleet config](use-cases.md#fleet-config-by-group-and-labels) |
| `jobs` | A node job with a result, a control-plane job polled as a long-running operation, idempotent request id, cancel, retry, retention pruning and the job and admin metrics. Has a README | none | [Fleet](fleet.md) |
| `canary-rollout` | Canary then rolling release across two agents; a release the canary rejects stops the rollout and the other agent keeps the previous one. Has a README | none | [Fleet config](use-cases.md#fleet-config-by-group-and-labels) |
| `admin-api` | Admin API (gRPC and REST) on the node port with authentication on: no token, wrong role and right role, audit trail naming the caller, paged filtered ordered lists, typed errors with request ids, a throttled request with a retry hint | none | [Fleet config](use-cases.md#fleet-config-by-group-and-labels) |
| `software-update` | Signed release applied by `supervise`; wrong-key release refused and rollout halted; operator restart; diagnostics and cancel jobs; a release that does not start is reverted | none | [Software update](use-cases.md#signed-software-update-with-rollback), [Jobs](use-cases.md#fleet-jobs) |
| `thin-agent` | Outbound-only agent (no peers, no listener) with JWT authentication, gateway token, foreign-token worker refused; preview job, wait, cancel, retry, idempotent create. Has a README | `openssl` | [Agents behind a firewall](use-cases.md#agents-behind-a-firewall), [Jobs](use-cases.md#fleet-jobs) |
| `bench` | Throughput, CPU and memory of one node on a release build (`bench.sh`; `bench-steady.sh` for a fixed rate; `bench-tail.sh` for many files; `bench-otelcol.sh` for a comparison collector you provide). A measurement, not a test, so `make test-examples` skips it | none | [Performance tuning](use-cases.md#performance-tuning) |

## Not in `make test-examples`

- `make test-k8s` (`deploy/k8s/test.sh`): Kubernetes end to end on a throwaway kind cluster. Needs docker, kind, kubectl, openssl, python3. See [Kubernetes](use-cases.md#kubernetes-deployment).
- `examples/bench/bench.sh`: see above.

## Reading an example

Each `test.sh` starts with a comment saying what it proves, writes its configs inline (so you can copy them), waits for the node's startup lines (`listening source=... otlp_grpc=...`, `ready`) instead of sleeping, and ends with a `PASS` line. To keep the processes for experiments, copy the script's config heredocs and run the commands from [getting started](getting-started.md).
