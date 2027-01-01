# Tributary

Tributary moves logs and metrics from where they are produced to where you store them, and changes them on the way.

- **One program.** A single Rust binary receives data, filters and rewrites it, and delivers it. The same binary can also manage a fleet of other nodes.
- **Open standards.** It speaks OpenTelemetry (OTLP), Prometheus and Kubernetes conventions, and rewrites events with VRL, a small expression language.
- **Nothing disappears quietly.** Every event is counted: received = sent + dropped + dead-lettered, with a reason for each drop.
- **Safe changes.** New config or software is rolled out to groups of nodes (all at once, rolling or canary) and rolled back if it fails.
- **Small and fast.** About 185,000 events per second per CPU core and 70 to 136 MB of memory per node in our benchmark ([what it costs](docs/use-cases.md#what-it-costs)).

Source code: <https://github.com/bhatti/tributary>

## Quick start (60 seconds)

Needs the Rust toolchain pinned in `rust-toolchain.toml` and `curl`. Generated protobuf code is checked in, so `buf` is not needed to build.

```bash
cargo build -p tributary
B=target/debug/tributary

$B validate --config examples/otlp-to-file/config.yaml     # OK: 1 sources, 1 sinks, 1 pipelines, 1 routes
$B run --config examples/otlp-to-file/config.yaml &         # OTLP on 127.0.0.1:4317, metrics on 127.0.0.1:9464
$B send-test --endpoint http://127.0.0.1:4317 --count 3000  # 3000 synthetic logs (DEBUG/INFO/ERROR)
curl -s 127.0.0.1:9464/metrics | grep tributary_events      # received 3000, sent 2000, dropped{reason="filtered"} 1000
wc -l /tmp/tributary-demo.ndjson                            # 2000 lines, each with attributes.env = "prod"
kill -TERM %1                                               # drains in-flight events, prints "stopped cleanly"
```

The config is eight lines of meaning: an OTLP source, a filter (`severity_number >= 9`), a VRL transform, a file sink. See [Getting started](docs/getting-started.md) for the walk-through.

## Built on actors

Every long-lived component is a PlexSpaces actor and the unit of failure is the actor: pipelines and sinks are actors, nodes talk to each other as actor messages, and a supervisor restarts a component that fails (sink relays today, more as the tree grows) with bounded restart intensity and counted restarts. Millions of thin workers do not each get an actor: they are WebSocket sessions, and actors own the shared work (pipeline stages and relays today; fleet shards and scheduling next). See [actors](docs/actors.md) for the map from component to code and [architecture](docs/architecture.md#supervision).

## What you can do

- Receive OTLP/gRPC logs, filter and rewrite them with VRL, write NDJSON, forward OTLP, or write Parquet to S3, GCS, Azure or a directory: [use cases](docs/use-cases.md).
- Receive JSON events or standard OTLP/HTTP logs over HTTP (`POST /v1/events`, `POST /v1/logs`), syslog (TCP and UDP), raw TCP/UDP streams cut by event breakers (multiline, JSON, CSV), followed log files (crash-safe checkpoints), Kubernetes pod logs and events, objects replayed from a bucket, and metrics (Prometheus scrape and remote write, StatsD, host and kubelet metrics) as well as OTLP: [configuration](docs/configuration.md).
- Roll events up into metrics, sample, suppress, enrich from lookup tables, fan one stream out to several destinations: [sample, suppress, enrich](docs/use-cases.md#sample-suppress-and-enrich), [fan-out](docs/use-cases.md#fan-out-one-stream-several-destinations), [rollups](docs/use-cases.md#logs-and-metrics-into-rollups).
- Deliver to Splunk HEC, Elasticsearch, Loki, ClickHouse, Prometheus remote write, syslog or any HTTP endpoint: [existing backends](docs/use-cases.md#deliver-to-existing-backends).
- Count usage per tenant, group and stage in closed windows that survive outages and restarts: [usage accounting](docs/use-cases.md#usage-accounting).
- Survive crashes and outages: durable sink queues, retries with backoff, a circuit breaker, dead-letter files you can replay: [reliable delivery](docs/use-cases.md#reliable-delivery-across-a-crash), [dead letters](docs/use-cases.md#dead-letters-and-replay).
- Change config without dropping events (blue/green reload): [reload](docs/use-cases.md#blue-green-config-reload).
- Chain nodes (edge to center) as actors with at-least-once acknowledgement.
- Manage a fleet: groups select nodes by labels, config fragments compose by union, releases roll out all at once, rolling or canary with a health gate: [fleet config](docs/use-cases.md#fleet-config-by-group-and-labels).
- Update node software with signed releases and automatic rollback: [software update](docs/use-cases.md#signed-software-update-with-rollback).
- Run agents behind a firewall as outbound-only thin workers: [thin agents](docs/use-cases.md#agents-behind-a-firewall).
- Run restart, drain, diagnostics and preview jobs across the fleet, with retries and cancel: [jobs](docs/use-cases.md#fleet-jobs).
- Deploy on Kubernetes: [deployment](docs/use-cases.md#kubernetes-deployment).
- Watch it: Prometheus `/metrics`, OTLP metrics push, `/live` and `/ready` probes.

## Documentation

| Read this | To |
|---|---|
| [docs/getting-started.md](docs/getting-started.md) | build, run a first pipeline, reload, drain |
| [docs/configuration.md](docs/configuration.md) | every config key, one example per concept |
| [docs/use-cases.md](docs/use-cases.md) | goal-driven recipes, each backed by a runnable example |
| [docs/examples.md](docs/examples.md) | every example and how to run it |
| [examples/README.md](examples/README.md) | which example to run for what you want to try |
| [docs/deployment.md](docs/deployment.md) | run a leader and workers from the command line, Docker and Kubernetes, and connect them |
| [docs/operations.md](docs/operations.md) | reference: metrics, failure behaviour, fleet, jobs, Kubernetes, tuning |
| [docs/README.md](docs/README.md) | index for humans and AI agents |
| [docs/design-rules.md](docs/design-rules.md), [docs/testing.md](docs/testing.md) | how the code is organised and tested |
| [CLAUDE.md](CLAUDE.md), [PROJECT_CONTEXT.md](PROJECT_CONTEXT.md) | rules and background for contributors and AI agents |

## Tests

```bash
make build test test-examples      # build, unit/integration/e2e tests, then every examples/*/test.sh with real processes
make lint-proto                    # buf format + lint
cargo clippy --workspace --all-targets -- -D warnings
make hygiene                       # license headers and forbidden terms
DUCKDB=/path/to/duckdb make test-examples    # also runs the object-store example
make test-k8s                      # Kubernetes end to end (needs docker, kind, kubectl)
```

The full gate list is in [CLAUDE.md](CLAUDE.md#pre-completion-checklist). Tests never sleep: they wait on conditions or use a manual clock.

## License

AGPL-3.0-or-later. Every source file carries an SPDX header. See [LICENSE](LICENSE).
