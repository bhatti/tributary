# Documentation

Tributary receives OTLP telemetry, transforms and routes it with VRL, delivers it reliably, and manages a fleet of such nodes from one control plane. These pages describe only what is built and tested. Commands are copy-pasteable; each use case names the example that proves it.

## Start here

| If you want to... | Read |
|---|---|
| run something in ten minutes | [Getting started](getting-started.md) |
| know what a config key does | [Configuration](configuration.md) |
| solve a concrete problem (crash safety, replay, fleet rollout, signed updates, firewalled agents, Kubernetes) | [Use cases](use-cases.md) |
| find a runnable example | [Examples](examples.md) |
| look up behaviour, metrics, limits | [Operations reference](operations.md) |
| run a leader and workers (command line, Docker, Kubernetes) | [Deployment](deployment.md) |
| understand the design | [Architecture](architecture.md), [Fleet](fleet.md), [Security](security.md) |
| call the Admin API or find a CLI flag | [Admin API](api.md), [CLI reference](cli.md) |

## By task

- **Build and run a node**: [getting started](getting-started.md), [configuration](configuration.md).
- **Never lose an event**: [durable queue, retry, breaker](configuration.md#sinks), [crash recovery](use-cases.md#reliable-delivery-across-a-crash), [dead letters and replay](use-cases.md#dead-letters-and-replay).
- **Change a running node**: [blue-green reload](use-cases.md#blue-green-config-reload).
- **Collect from sources**: [pick sources and destinations](use-cases.md#sources-and-destinations-at-a-glance), [Prometheus, StatsD, host metrics](use-cases.md#metrics-from-prometheus-targets), [Kubernetes logs and events](use-cases.md#kubernetes-pod-logs), [files, syslog, TCP/UDP with event breakers](use-cases.md#event-breakers-raw-streams-to-events).
- **Ship to a backend**: [Splunk, Elasticsearch, Loki, ClickHouse, Prometheus, syslog](use-cases.md#deliver-to-existing-backends), [fan-out](use-cases.md#fan-out-one-stream-several-destinations).
- **Replay history**: [archive and replay](use-cases.md#replay-an-archive-or-collect-objects-from-a-bucket), [dead letters](use-cases.md#dead-letters-and-replay).
- **Store logs for analysis**: [Parquet on S3, GCS, Azure or disk](use-cases.md#parquet-to-an-object-store).
- **Operate a fleet**: [groups, fragments, rollout](use-cases.md#fleet-config-by-group-and-labels), [jobs](use-cases.md#fleet-jobs), [software updates](use-cases.md#signed-software-update-with-rollback), [thin agents](use-cases.md#agents-behind-a-firewall), [admin API roles and TLS](operations.md#fleet-sync-config-rollout-from-a-control-plane-node).
- **Deploy**: [Kubernetes](use-cases.md#kubernetes-deployment), [reference](operations.md#kubernetes).
- **Account for usage**: [usage windows, report and API](operations.md#usage-accounting), [use case](use-cases.md#usage-accounting).
- **Monitor**: [metrics and probes](operations.md#health-and-metrics-when-telemetrymetricslisten-is-set), [counting rule](operations.md#counting-rule), [OTLP metrics push](operations.md#metrics-over-otlp).
- **Tune**: [throughput](operations.md#throughput-tuning).

## For contributors

- [Design rules](design-rules.md) and [testing strategy](testing.md); review bar in [REVIEW-GUIDELINES.md](REVIEW-GUIDELINES.md).
- Rules and gates: [CLAUDE.md](../CLAUDE.md). Background, tenets, layout: [PROJECT_CONTEXT.md](../PROJECT_CONTEXT.md).
- Contracts are the `.proto` files under `proto/tributary/v1` (config, event, fleet); each crate has a README in `crates/*/README.md`.

## For AI agents

Start with the [agent guide](agents/README.md) and [recipes](agents/recipes.md); `llms.txt` at the repository root indexes everything.

1. Read [CLAUDE.md](../CLAUDE.md) (rules: proto first, test first, never run git, no sleeps in tests) and [PROJECT_CONTEXT.md](../PROJECT_CONTEXT.md).
2. The config schema is `proto/tributary/v1/config/config.proto`; the fleet and job API is `proto/tributary/v1/fleet/*.proto` (REST paths are the `google.api.http` annotations). `tributary <command> --help` is authoritative for flags.
3. To verify a change: `make build test test-examples`, `make lint-proto`, `cargo clippy --workspace --all-targets -- -D warnings`, `make hygiene`. Examples are real-process scripts; run one with `bash examples/<name>/test.sh`.
4. To use the product from a script: validate with `tributary validate --config F` (exit 0 or 2), start with `tributary run`, read `listening ... otlp_grpc=ADDR` and `ready` from stdout, poll `/metrics` for conditions, stop with SIGTERM (exit 0 means a clean drain). Exit 75 means "start me again" (restart job or software update).
