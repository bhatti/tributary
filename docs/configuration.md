# Configuration

A node reads one YAML (or JSON) file, the **node config**. The schema is the proto message `NodeConfig` in [`proto/tributary/v1/config/config.proto`](../proto/tributary/v1/config/config.proto), written in its proto3 JSON form: keys are camelCase, durations are strings (`"5s"`, `"0.1s"`), enums are their full names (`CAPABILITY_DATA`). Unknown keys are an error and a config is accepted whole or not at all. `tributary validate --config FILE` checks schema, ranges, references between ids and VRL compilation (exit 2 and a named location on failure).

Ids (sources, sinks, pipelines, peers) match `^[a-z][a-z0-9_-]{0,62}$`.

```mermaid
flowchart LR
    s["sources"]:::user --> r["routes<br/>first match, optional VRL filter"]:::ctl --> p["pipelines<br/>VRL transforms"]:::act --> k["sinks<br/>queue, retry, breaker, dead letters"]:::data
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

Two config layers exist. The **node config** (this page) is the product schema; in a fleet it is composed from fragments and hot-reloaded. The **platform file** (`--release-config`) is per host and static: node id, listen address, database, authentication. See [Platform file](#platform-file-per-host) at the end.

## Capabilities

What the node does. One binary, parsed once at start.

```yaml
capabilities: [CAPABILITY_DATA]       # runs sources, pipelines and sinks
# CAPABILITY_CONTROL                  # runs the control plane (groups, fragments, rollout, admin API)
```

A control-plane node is often just `capabilities: [CAPABILITY_CONTROL]`; an agent that gets everything from the control plane is just `capabilities: [CAPABILITY_DATA]` (see [fleet sync](operations.md#fleet-sync-config-rollout-from-a-control-plane-node)).

## Telemetry

The node's own metrics. Read at process start; a reload does not change it.

```yaml
capabilities: [CAPABILITY_DATA]
telemetry:
  metricsListen: "127.0.0.1:9464"          # /metrics (Prometheus), /live, /ready
  otlpEndpoint: "http://127.0.0.1:4318"    # optional: also push the same series over OTLP/gRPC
  otlpInterval: "10s"                      # push period (default 10s)
```

Use port `0` (`127.0.0.1:0`) to let the OS choose; the chosen address is printed as `listening metrics=...`. Series are listed in [operations](operations.md#counting-rule).

## Sources

Where events come from. Each has an `id` and exactly one kind.

```yaml
capabilities: [CAPABILITY_DATA]
sources:
  - id: otlp
    otlpGrpc: {listen: "127.0.0.1:4317"}   # OTLP/gRPC logs
  - id: from_edge
    actor: {}                              # batches sent by another node's actor sink
  - id: web
    http: {listen: "127.0.0.1:8088"}       # JSON events pushed over HTTP
    # fileTail: {include: ["/var/log/app/*.log"], stateDir: /var/lib/tributary/tail}   # follow log files
    # syslog: {listen: "0.0.0.0:5514", transport: TRANSPORT_TCP}   # or TRANSPORT_UDP
    # tcp: {listen: "0.0.0.0:5140", breaker: {json: {}}}           # raw stream, cut by an event breaker
    # udp: {listen: "0.0.0.0:5141"}                                # raw datagrams
sinks: [{id: out, file: {path: ./out.ndjson}}]
pipelines: [{id: main, outputs: [{sink: out}]}]
routes:
  - {source: otlp, pipeline: main}
  - {source: from_edge, pipeline: main}
```

An `actor` source needs the node to be reachable by its peers, which means a platform file with a listen address ([node-to-node](#cluster-node-to-node-actors)). When the node is full the OTLP source waits up to one second and then answers `RESOURCE_EXHAUSTED`, which standard OTLP clients retry.

## Sinks

Where events go. Each has an `id`, one kind, and optional delivery settings.

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: file                                # NDJSON, one event per line
    file: {path: /var/lib/tributary/out.ndjson}
  - id: forward                             # OTLP/gRPC to another receiver
    otlpGrpc: {endpoint: "http://collector:4317"}
  - id: lake                                # Parquet (zstd) files, see below
    objectStore: {url: "s3://my-bucket/logs", options: {region: eu-west-1}}
  - id: up                                  # actor on a peer node
    actor: {peer: center, source: from_edge, ackTimeout: "5s"}
cluster: {peers: [{nodeId: center, address: "http://center.internal:9000"}]}
pipelines: [{id: main, outputs: [{sink: file}]}]
routes: [{source: in, pipeline: main}]
```

- **http**: also `POST /v1/logs` for OTLP/HTTP logs: a protobuf body (`content-type: application/x-protobuf`, optional `content-encoding: gzip`), the reply is the protobuf response with 200; JSON bodies and other encodings get 415, a gzip body that inflates past `maxBodyBytes` gets 413, and a full pipeline gets 429 with `Retry-After`. `POST /v1/events` takes one JSON object, a JSON array, or newline-delimited JSON (`content-type: application/x-ndjson`); `maxBodyBytes` limits a request (default 1 MiB, larger gets 413). Each object is one event: its `message` string is the body (without one, the object's JSON text is), `level` or `severity` sets the severity (`trace`, `debug`, `info`, `warn`, `error`, `fatal` and common synonyms), every other field is an attribute, and the receive time is the observed time. A line that is not JSON is counted as `dropped{reason="invalid"}` and the rest is accepted. Replies: 202 accepted, 400 nothing usable, 429 with `Retry-After: 1` when the pipeline is full (retry the same request; delivery is at-least-once), 503 while the node stops. The source runs as a supervised actor child (restarted on a failure on the same socket) and is restarted by a reload only when its own settings change. Metric: `tributary_source_requests_total{source,code}` (`2xx`, `4xx`, `5xx`).

- **http** (sink): `POST`s batches to any HTTP endpoint. `format` picks the body: `FORMAT_NDJSON`, `FORMAT_JSON_ARRAY`, `FORMAT_SPLUNK_HEC`, `FORMAT_ELASTIC_BULK` (needs `index`), `FORMAT_LOKI_PUSH` (stream labels from `labels` plus the source id), `FORMAT_OTLP_HTTP`, `FORMAT_PROMETHEUS_REMOTE_WRITE` (Snappy protobuf, metrics only). `headers` carry credentials (never log or commit them), `compression: COMPRESSION_GZIP` is optional, `timeout` bounds each request. Delivery is at-least-once: no response, 408, 429 and 5xx retry with backoff (429 slows the queue like any capacity signal), other 4xx are dead-lettered without retry, and an Elasticsearch bulk reply with `errors: true` retries. Log-only formats refuse metric batches and remote write refuses logs; the refused batch is dead-lettered with its reason. Example: [`examples/http-sink`](../examples/http-sink/README.md).

- **http to ClickHouse**: use `FORMAT_NDJSON` with the INSERT in the URL, for example `url: "http://clickhouse:8123/?query=INSERT%20INTO%20logs%20FORMAT%20JSONEachRow&input_format_skip_unknown_fields=1"`. Each line is one row with the columns `time_unix_nano`, `severity_number`, `severity_text`, `body`, `attributes`, `resource`, `trace_id`, `span_id`, `source` (and `metric` for metric events); the query string reaches the server unchanged (tested), the table definition is yours. The repository's tests do not run a ClickHouse server.
- **syslog** (sink): `syslog: {endpoint: "host:514", transport: TRANSPORT_TCP|TRANSPORT_UDP, facility: 16, appName: shipper}` sends each log event as an RFC 5424 message. PRI is `facility * 8 + severity` (OTLP 1-8 debug, 9-12 and unspecified informational, 13-16 warning, 17-20 error, 21-24 critical), the host is the `host.name` attribute (or `-`), and the attributes are structured data `[attributes@32473 k="v"]` with `"`, `\` and `]` escaped. TCP octet-counts each message (RFC 6587) on one connection that reopens after a failure; the failed batch is resent whole (at-least-once). UDP sends one datagram per event. No TLS (put a local forwarder in front). Logs only: a metric batch is dead-lettered with a reason. Example: [`examples/syslog-sink`](../examples/syslog-sink/README.md).

### Event breakers

`breaker:` on `fileTail`, `tcp` and `udp` turns bytes into events in two independent steps. Unset means lines in, raw text out.

| Step | Choose one | Meaning |
|---|---|---|
| framing | `lines` (default) | a record ends at a newline (a `\r` before it is dropped; empty lines are skipped) |
| | `multiline: {startPattern, flushAfter}` | a record starts at each line matching the regex and runs to the line before the next match, so stack traces and wrapped messages stay whole; `flushAfter` (default 1 s) is how long a source waits idle before delivering the open record |
| | `jsonArray: {}` | the bytes are JSON arrays; each element is one record (an array over 16 MiB is delivered as one flagged text piece) |
| format | `raw` (default) | body = the record text |
| | `json: {}` | body = the parsed JSON value; text that is not JSON is delivered as text with attribute `breaker.parse_error: true` |
| | `csv: {columns, delimiter}` | body = a map of the row's fields named by `columns` (extra fields keep `_<index>`) |

`maxEventBytes` (default 64 KiB, up to 16 MiB) bounds one record; a longer one is delivered in pieces, so memory stays bounded. The regex is RE2 syntax (finite automata, no backtracking); a pattern that does not compile refuses the config and names the source. Extract timestamps and fields afterwards in a VRL transform (`parse_timestamp`, `parse_regex`). Example: `examples/event-breakers`.

Sink kinds: `file`, `otlpGrpc`, `objectStore`, `actor`.

The OTLP/gRPC source accepts gzip and zstd compressed requests (the default of standard exporters). The `otlpGrpc` sink sends uncompressed unless `compression: COMPRESSION_GZIP` or `COMPRESSION_ZSTD` is set; compression trades CPU for network bytes, so enable it on links, not on loopback.

- **kubernetes_logs**: container logs of the pods on this node, read from the kubelet's directory (`path`, default `/var/log/pods`, mounted read-only). It is a file tail (same checkpoint in `stateDir`, rotation and acknowledgement handling; `start`, `pollInterval`) with the `cri` breaker: partial lines are joined, the line time is the event time, `log.iostream` is stdout or stderr. The path names the pod: `k8s.namespace.name`, `k8s.pod.name`, `k8s.pod.uid`, `k8s.container.name`, `k8s.container.restart_count`. `namespaces` limits the read (default all). Pod labels and annotations are not added: that would need API access. A line that is not CRI is delivered as is with `breaker.parse_error`. The `cri` framing can also be used on its own in any breaker (`breaker: {cri: {}, json: {}}` parses JSON application logs).
- **kubernetes_events**: the cluster's events as log events. Lists `events` through the API server every `interval` (default 10 s; `namespaces` limits it) and delivers each new or updated one: message as body, `Warning` is severity 13, `Normal` 9, the event's last time as time, attributes `k8s.event.reason`, `k8s.event.name`, `k8s.namespace.name`, `k8s.object.kind`, `k8s.object.name`, `k8s.event.count`. The first list only records what exists (a restart does not repeat the past; an event that happens while the collector is down is lost). Run **one** replica. `api` sets `url` (default `https://kubernetes.default.svc`), `tokenFile` and `caFile` (defaults: the pod's service account; the token file is re-read on every request). RBAC: `list` on `events`. Failed lists count in `tributary_source_scrapes_total{result="error"}`.
- **kubernetes_metrics**: node and pod CPU and memory from the kubelet's stats summary, read through the API server (`/api/v1/nodes/<node>/proxy/stats/summary`, RBAC `get` on `nodes/proxy`) every `interval` (default 30 s). Gauges: `k8s.node.cpu.usage`, `k8s.pod.cpu.usage` (CPUs in use), `k8s.node.memory.working_set`, `k8s.pod.memory.working_set` (bytes), with `k8s.node.name` and, for pods, `k8s.namespace.name`, `k8s.pod.name`, `k8s.pod.uid`. Run it as a DaemonSet; the node name is read from the environment variable `nodeNameEnv` (default `NODE_NAME`, set from the downward API `spec.nodeName`); a missing variable refuses the config. Metric events go to file and http sinks only.
- **host_metrics**: the host's own metrics every `interval` (1 s to 1 h, default 15 s), as metric events named after the OpenTelemetry system semantic conventions: `system.cpu.utilization` and `system.cpu.load_average.1m|5m|15m` (not where the OS has no load average), `system.memory.usage` (attribute `system.memory.state` used or free) and `system.memory.utilization`, `system.filesystem.usage` and `.utilization` (attributes `system.filesystem.state`, `system.filesystem.mountpoint`, `system.device`), `system.network.io` (cumulative counter, `network.io.direction` receive or transmit, `system.device`). `collectors` selects `COLLECTOR_CPU`, `COLLECTOR_MEMORY`, `COLLECTOR_FILESYSTEM`, `COLLECTOR_NETWORK` (default all); `labels` and `host.name` are on every event. Metric events go to file and http sinks only.
- **prometheus_remote_write**: Prometheus remote-write 1.0 (`POST /api/v1/write`, Snappy-compressed protobuf) on `listen`, for Prometheus, Grafana Agent and OpenTelemetry collectors. One metric event per sample (`__name__` is the metric name, other labels are attributes, the sample time is the event time). The request carries no types, so names ending in `_total`, `_count`, `_sum` or `_bucket` are counters and the rest gauges. `maxBodyBytes` bounds the request compressed and decompressed (default 16 MiB, 413 above). Replies: 204 accepted, 400 undecodable, 429 with `Retry-After` when the pipeline is full (the sender retries, so delivery is at-least-once), 503 while shutting down. NaN samples and stale markers are counted as `dropped{reason="filtered"}`, samples of a series without a name as `invalid`. Metric events go to file and http sinks only.
- **statsd**: StatsD and DogStatsD over UDP (`name:value|type[|@rate][|#tag:value,...]`, several lines per datagram). One metric event per line: `c` is a counter (value divided by the sample rate), `g` a gauge, `ms` and `h` one gauge sample per observation (unit `ms` for timers); tags are attributes. Sets, relative gauges and malformed lines are counted as `dropped{reason="invalid"}`; a datagram refused by a full pipeline as `overflow` (UDP cannot push back). `maxPacketBytes` bounds a datagram (default 8 KiB, 64 to 65507). Metric events go to file and http sinks only (see prometheus_scrape).
- **object_store**: replays or collects objects under a prefix (`url` such as `s3://bucket/logs` or `file:///var/archive`, `options` as in the object-store sink). Every `interval` (default 30 s) it lists the prefix and delivers the events of up to `maxObjectsPerPoll` (default 100) objects not delivered yet, oldest key first. The format follows the extension: `.parquet` is the archive the object-store sink writes (time, severity, body, attributes, resource, trace and span ids come back; a non-text body comes back as its JSON text), and `.ndjson`, `.jsonl`, `.json` or `.log`, optionally `.gz`, are JSON lines mapped like the [HTTP source](#sources) (bad lines count as `dropped{reason="invalid"}`). Any other object, an object over `maxObjectBytes` (default 256 MiB, measured after decompression) and a damaged object are skipped, logged and counted. `stateDir` keeps the delivered object versions (name and entity tag, or size and time); an object is marked only when its events are final downstream, so a crash re-reads at most the object in flight (at-least-once), and a rewritten object is delivered again. The set is pruned to the listing, so it is as large as the prefix: use a narrow prefix for very large buckets (over a million objects the source warns and waits). Run one replica per prefix. Metrics: `tributary_source_objects_total{source,result}` (`ok`, `skipped`, `error`; an `error` is retried at the next poll) and `tributary_source_scrapes_total` for the listings. Example: [`examples/object-store-replay`](../examples/object-store-replay/README.md).
- **prometheus_scrape**: pulls Prometheus text exposition from `targets` (http or https URLs) every `interval` (1 s to 1 h, default 15 s; `timeout` default 10 s, `maxBodyBytes` default 16 MiB). Each sample becomes one **metric event**: `metric.name`, `metric.unit`, `metric.kind` (`counter` or `gauge`, from the `# TYPE` line; untyped is gauge), `metric.value`; the sample's labels and `server.address` (the target) are attributes, plus the configured `labels`. Histograms and summaries arrive as their flat series (`_bucket` with `le`, `_sum`, `_count`). In VRL a log has `.metric == null`. Only sinks that carry metrics accept them (file, http); the OTLP gRPC and object-store sinks are log-only and dead-letter a batch with metric events, so filter with an output `filter` such as `.metric == null` for logs. Targets are scraped one after another; a failed scrape is retried at the next interval, unparseable lines count as `dropped{reason="invalid"}`. Metric: `tributary_source_scrapes_total{source,result}` (`ok` or `error`).
- **syslog**: RFC 5424 and RFC 3164 messages. `transport` is `TRANSPORT_TCP` (default; newline-delimited or octet-counted frames, chosen per message, up to 1024 connections) or `TRANSPORT_UDP` (one message per datagram). `maxMessageBytes` bounds one message (default 64 KiB, range 64 bytes to 1 MiB); a TCP message over the limit is counted as `dropped{reason="invalid"}` and its connection is closed (the stream can no longer be framed), a longer datagram is cut at the limit. The message text is the body; syslog severity maps to the OTLP severity; `facility`, `hostname`, `appname`, `procid`, `msgid` and structured data (`sd.<id>.<name>`) are attributes; the message timestamp is the event time when present. TCP applies backpressure (the connection is read again only when the pipeline has room); UDP cannot, so a datagram arriving while the pipeline is full is counted as `dropped{reason="overflow"}`. Metric: `tributary_source_connections_total{source,result}`. Supervision and reload behave as for http.
- **tcp** and **udp**: raw sockets. Each TCP connection is a byte stream cut into events by the `breaker`; when the pipeline is full the connection is not read, so the sender's TCP window fills (backpressure), up to 1024 connections. A record still open when the connection closes, or when it has been idle for the breaker's flush time, is delivered. Each UDP datagram is cut on its own (a record never spans datagrams); UDP cannot push back, so a datagram refused by a full pipeline is counted in `tributary_events_dropped_total{reason="overflow"}`. Events carry `network.peer.address`. Metrics per source: `tributary_source_connections_total`.
- **fileTail**: follows the files matching the `include` glob patterns and delivers each record as an event (by default one per complete line; body = the line, attribute `log.file.path`). `stateDir` (required) holds the checkpoint, one file per source. The checkpoint moves only past lines that are final downstream (written, or durable in the sink's queue when it has a `queuePath`; dropped lines count as final and are counted), so a crash or `kill -9` re-reads at most one round (delivery is at-least-once) and never skips a line; without a `queuePath` a line is final once it is written to the destination. Files are tracked by device and inode: a rename (log rotation) is followed to the end of the old file even when no pattern matches its new name, then forgotten; a file shorter than its position is read again from its start and counted in `tributary_source_file_truncations_total` (copy-truncate rotation can lose lines written between the copy and the truncate, inherent to that mode). `start` (`START_POSITION_BEGINNING`, default, or `START_POSITION_END`) applies to files without a checkpoint that exist when the node starts; a file that appears later is read from its start. `breaker` (see [event breakers](#event-breakers)) decides how the bytes become events; the default is one event per line. The checkpoint stays before a record that is still open (multiline), so a restart reads it again. `pollInterval` (default 250 ms) is how often files are checked. A corrupt checkpoint refuses the config; a checkpoint that cannot be saved is logged, counted in `tributary_source_checkpoint_errors_total{source}` and retried. Unix only. Supervision and reload behave as for http.
- **usage** (top-level `usage:`, on a fleet agent): `windowSeconds` (default 60; one of 1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30, 60) is the length of a usage window. Read at start; a cached config keeps the bootstrap file's value. See [usage accounting](operations.md#usage-accounting).
- **control** (top-level `control:`, on the node that runs the control plane): `heartbeatInterval` (default 10 s, 1 s to 5 min) is how often nodes heartbeat when the replica is idle; `maxHeartbeatInterval` (default 2 min, up to 1 h) is the longest it tells them under load; `shedUtilization` (default 1.5, 0.0001 to 100) is how busy the replica may be before it sheds heartbeats; `adminRequestsPerSecond` (default 50, 1 to 100000) and `adminBurst` (default 100, 1 to 1000000) are the Admin API request quota per tenant, past which calls are refused with a retry hint ([API quotas](api.md#quotas-and-limits)); `usageReportsPerMinute` (default 4, 1 to 6000) and `usageBurst` (default 20, 1 to 10000) are how fast one node may send usage reports, past which the leader answers `THROTTLED` and the node keeps its windows spooled and retries after the hint ([usage accounting](operations.md#usage-accounting)). See [heartbeat pacing](operations.md#heartbeat-pacing-and-backpressure).
- **objectStore**: `url` is `s3://`, `gs://`, `az://` or `file:///abs/path`; objects land under `dt=YYYY-MM-DD/hour=HH/<batch-ulid>.parquet` (UTC write time). Columns: `time_unix_nano`, `severity_number`, `severity_text`, `body`, `attributes` and `resource` (JSON text), `trace_id`, `span_id`, `source`. A redelivered batch overwrites itself, so retries do not duplicate. `options` are provider settings (`region`, `endpoint`, `allow_http`); credentials come from the provider's standard chain, never from this file. Pair it with `batching` so files are large.
- **actor**: sends batches to the `actor` source `source` on peer `peer`, and waits for its acknowledgement, so delivery is at least once.

### Batching

Merges small batches into larger writes before the sink (same source and resource only). Whichever limit is reached first closes the batch.

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: out
    batching: {maxEvents: 1000, maxBytes: 4194304, maxDelay: "5s"}   # defaults 256, 1 MiB, 100ms; maxDelay at most 60s
    file: {path: ./out.ndjson}
pipelines: [{id: main, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: main}]
```

Batching is opt-in because merged events wait in memory for up to `maxDelay`; a hard crash loses them, even with a durable queue. Open batches are flushed on shutdown and reload.

### Durable queue

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    queuePath: /var/lib/tributary/up.queue.db    # SQLite file; empty means an in-memory queue
    maxQueuedBatches: 10000                      # bound of the file (default 10000)
    otlpGrpc: {endpoint: "http://center:4317"}
pipelines: [{id: main, outputs: [{sink: up}]}]
routes: [{source: in, pipeline: main}]
```

A batch is durable once it is queued; after `kill -9` or a restart on the same file it is delivered (`tributary_events_recovered_total`). When the queue is full the sink stops accepting and the pressure reaches the source as `RESOURCE_EXHAUSTED`. Delivery is at least once. Durability starts at the sink queue: a batch still in the source or pipeline stage at a crash is lost.

### Retry

Exponential backoff with full jitter, for transient failures only (unavailable, resource exhausted, deadline exceeded, file I/O errors). A permanent failure (invalid argument, unauthenticated) is tried once.

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    retry: {initialBackoff: "0.1s", maxBackoff: "30s", maxAttempts: 5}   # these are the defaults
    otlpGrpc: {endpoint: "http://center:4317"}
pipelines: [{id: main, outputs: [{sink: up}]}]
routes: [{source: in, pipeline: main}]
```

`maxAttempts` is the total number of tries (1 to 100). With the defaults a batch gives up after a few seconds; size `maxAttempts` and `maxBackoff` for the outage you want to ride out (`maxAttempts: 100` with `maxBackoff: "30s"` is about 50 minutes). The retry holds the batch's slot, so a failing sink slows the source instead of growing memory.

### Circuit breaker

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    circuitBreaker: {failureThreshold: 5, openFor: "10s"}   # defaults; openFor is whole seconds
    otlpGrpc: {endpoint: "http://center:4317"}
pipelines: [{id: main, outputs: [{sink: up}]}]
routes: [{source: in, pipeline: main}]
```

After `failureThreshold` consecutive transient failures the sink is not called until `openFor` has passed; then one probe decides. While open, batches wait in the queue (refusals are counted in `tributary_sink_circuit_rejections_total` and do not use up `maxAttempts`); `tributary_sink_circuit_open{stage}` is 1.

### Dead letters

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: up
    deadLetterPath: /var/lib/tributary/up.dead.ndjson
    otlpGrpc: {endpoint: "http://center:4317"}
pipelines: [{id: main, outputs: [{sink: up}]}]
routes: [{source: in, pipeline: main}]
```

A batch that gives up is appended as one JSON line per event with the stage, attempts and reason, losslessly. Without `deadLetterPath` it is counted as `dropped{reason="sink_failed"}`. Inspect and resend with `tributary dlq summary|replay` ([use case](use-cases.md#dead-letters-and-replay)).

## Pipelines and transforms (VRL)

**Using more than one core.** A pipeline runs on one core by default (about 185,000 events/s with a filter and two VRL programs). Set `shards: 4` on a pipeline to run four copies of its transform chain and hand batches to them in turn. It is refused at validation for a pipeline with `aggregate`, `suppress` or `sample`, which must see every event, and order across batches is not kept. Check the spread with `tributary_pipeline_batches_total{shard}`. In the benchmark flow (cheap transforms, one file sink) four shards raised throughput from 528k to 698k events/s; the gain is larger the more CPU the transforms take, because the source and the sink stay single actors.

A pipeline is an ordered chain of transforms that ends at one or more [outputs](#outputs-fan-out-and-routing-by-condition). A transform is a [VRL](https://vrl.dev) program run on each event. It sees the event as an object typed from the proto `Event`: `.time_unix_nano`, `.severity_number` (integer), `.severity_text`, `.body`, `.attributes` (object), `.trace_id` and `.span_id` (hex strings).

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks: [{id: out, file: {path: ./out.ndjson}}]
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms:
      - vrl: {source: '.attributes.env = "prod"'}                       # add a field
      - vrl: {source: '.attributes.service = del(.attributes.svc)'}     # rename
      - vrl: {source: 'if .severity_text == "DEBUG" { abort }'}         # drop (counted as filtered)
routes: [{source: in, pipeline: main}]
```

Assigning to `.` or a path changes the event; `abort` drops it; a runtime error or an event left invalid is dropped as `invalid`. Programs compile at config load, so a typo rejects the config instead of failing at run time. Functions that reach outside the event (`get_env_var`, `get_hostname`, `http_request`, secrets) are not available.

### Outputs: fan-out and routing by condition

`outputs` lists the sinks a pipeline delivers to; each entry is `{sink: <id>, filter: <VRL boolean, optional>}`. An event goes to every output whose filter matches (no filter = all), as a copy handled by that sink's own queue, retry, circuit breaker and dead-letter file. An event that matches no output is dropped and counted as `filtered`; a filter that errors on an event keeps it from that output (counted `invalid` when no output took it). Each sink may appear once per pipeline.

Counting: at the pipeline stage each extra copy counts as an event entering the stage and each delivered copy as one leaving, so `in = out + dropped` still holds (30 events with 10 also sent to a second sink: 40 in, 40 out). Copies share the node's in-flight window: a destination that stops accepting eventually slows the source. Give such a sink a durable `queuePath`, which frees the slot once the batch is on disk. Example: `examples/fan-out`.

```yaml
pipelines:
  - id: main
    outputs:
      - {sink: archive}                                  # everything
      - {sink: alerts, filter: '.severity_number >= 17'} # errors only
```

### Stateful stages: sample, suppress, lookup

Besides `vrl`, a transform can be one of three typed stages. They run in order with VRL stages in the same chain, keep bounded state, and count every drop as `filtered`.

| Stage | Config | Behaviour |
|---|---|---|
| `sample` | `rate: N`, optional `keyField` | keeps 1 event in N. Without `keyField` every Nth event passes (a counter). With it (`body`, `severityText`, `attributes.<name>`) the decision depends on the value alone, so one user or trace is kept or dropped as a whole (stable FNV-1a hash, same on every node and restart) |
| `suppress` | `keyField`, `window`, optional `maxKeys` (default 100000) | passes the first event per key and drops repeats until `window` has passed since the one that passed. Time is the event's own time, so results do not depend on when the node runs; an event without a key or a time passes. At `maxKeys` the table forgets expired keys, then all keys, and a forgotten key lets a repeat through |
| `lookup` | `path`, `keyField`, `matchColumn`, optional `outputPrefix` (default `lookup.`) | enriches from a CSV file (first row = column names): every other column of the matching row becomes attribute `<prefix><column>`; a key not in the table passes unchanged. The file is read when a generation is built, so a change goes live through a normal reload; a missing file, a missing match column, a duplicate key or over a million rows refuses the start or reload |

```yaml
transforms:
  - lookup: {path: /etc/tributary/teams.csv, keyField: attributes.host, matchColumn: host}
  - suppress: {keyField: attributes.host, window: "600s"}
  - sample: {rate: 10}
```

Example: `examples/stateful-stages`.

### Aggregate: events to metrics

`aggregate` absorbs events (logs, or metric events such as StatsD samples) and emits one gauge per group, window and function.

```yaml
transforms:
  - aggregate:
      name: request_latency        # metrics are request_latency_count, _sum, _max
      window: 10s                  # 1s to 3600s, aligned to the wall clock
      groupBy: [attributes.service] # body, severityText or attributes.<name>; kept as attributes
      valueField: metric.value     # metric.value, body or attributes.<name>; needed for all but count
      functions: [FUNCTION_COUNT, FUNCTION_SUM, FUNCTION_MAX]   # also MIN, AVG, P50, P95, P99
      maxGroups: 10000
```

- Percentiles (`FUNCTION_P50`, `_P95`, `_P99`, emitted as `<name>_p50` and so on) are approximate: a bounded sketch per group (DDSketch, 1% relative error, a few KB, kept only when a percentile is asked for) answers them, so memory does not grow with the number of events. Sketches are per node and per window; percentiles of different nodes cannot be averaged.
- It must be the **last** transform of its pipeline (the config is refused otherwise); its output goes to the pipeline's outputs, so only sinks that carry metrics accept it (file, http).
- Windows close on a one-second tick and are flushed at shutdown and reload, so a clean stop loses nothing. Events with a missing or non-numeric value add to the count only; a group with no numbers emits only `_count`.
- Counting: each absorbed event is `dropped{reason="aggregated"}`; the emitted metrics count as entering and leaving the pipeline stage; a new group beyond `maxGroups` is `dropped{reason="overflow"}`.
- Windows are processing-time (the node's clock), not event-time. State is bounded by `maxGroups` and lives in the pipeline actor; a crash loses the open window (at most `window` of data), as for any in-memory stage.

Example: `examples/aggregate`.

## Routes

A route sends events from a source to a pipeline, optionally only those for which a VRL boolean `filter` is true. The first matching route wins; an event matching no route is dropped and counted as `dropped{reason="filtered"}`.

```yaml
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - {id: errors, file: {path: ./errors.ndjson}}
  - {id: rest, file: {path: ./rest.ndjson}}
pipelines:
  - {id: errors, outputs: [{sink: errors}]}
  - {id: rest, outputs: [{sink: rest}]}
routes:
  - {source: in, pipeline: errors, filter: ".severity_number >= 17"}
  - {source: in, pipeline: rest, filter: ".severity_number >= 9"}      # DEBUG matches neither route: dropped
```

## Cluster (node to node, actors)

Nodes exchange data as actor messages. The receiver declares an `actor` source; the sender lists the receiver under `cluster.peers` and declares an `actor` sink. The sink waits for the peer's acknowledgement, which is sent only after the peer's router accepted the batch.

```yaml
# edge node config; the center runs `sources: [{id: from_edge, actor: {}}]`
capabilities: [CAPABILITY_DATA]
cluster:
  peers:
    - {nodeId: center, address: "http://center.internal:9000"}   # center's node.id and node.listen_addr
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks:
  - id: to_center
    queuePath: /var/lib/tributary/to-center.db
    actor: {peer: center, source: from_edge, ackTimeout: "5s"}
pipelines: [{id: main, outputs: [{sink: to_center}]}]
routes: [{source: in, pipeline: main}]
```

Node identity and listen addresses are in the platform file, never here. Run peers on a trusted network, or enable authentication in the platform file as the [Kubernetes section](operations.md#kubernetes) does.

## Platform file (per host)

`tributary run --config node.yaml --release-config host.yaml`. The platform file is a PlexSpaces release spec used as written. It holds identity and security, never pipelines. Without `--release-config` the node runs embedded: in memory, no authentication, an ephemeral loopback port.

```yaml
name: tributary
version: 1.0.0
node: {id: center, listen_addr: "0.0.0.0:9000"}
runtime:
  db: {connection_string: "sqlite:///var/lib/tributary/node.db", auto_migrate: true}
  security: {disable_auth: true, mtls: {enable_mtls: false}}     # development only
```

For an agent that cannot accept inbound connections, add `services: {profile: thin_worker}` and `gateway: {ws_url: ..., tenant_id: ..., jwt_token_file: ...}` under `runtime` ([thin agents](use-cases.md#agents-behind-a-firewall)). Secrets come from the environment, never from the file.

## Fleet files: config fragments and groups

In a fleet the node config is composed, not written. These two files are the contract (`proto/tributary/v1/fleet/config_fragment.proto` and `group.proto`).

A **config fragment version** is immutable and holds only components (sources, sinks, pipelines, routes) with `${param}` placeholders; `$${` writes a literal `${`:

```yaml
name: tenants/acme/configFragments/archive/versions/01H0000000000000000000000B
params: [{name: dir, required: true}, {name: file, defaultValue: out.ndjson}]
fragment:
  sources: [{id: in, otlpGrpc: {listen: "0.0.0.0:4317"}}]
  sinks: [{id: archive, file: {path: "${dir}/${file}"}}]
  pipelines: [{id: main, outputs: [{sink: archive}]}]
  routes: [{source: in, pipeline: main}]
```

A **group** selects nodes by `labels.*` (assigned by the control plane at enrollment, trusted) and `facts.*` (self-reported), pins fragment versions with parameter values, and sets a rollout policy and optional software version. Groups do not nest or inherit; a node in several groups gets the union, and two fragments defining the same component id are an error, never an override.

```yaml
name: tenants/acme/groups/prod
selector:
  matchLabels: {fleet: acme}                   # all must match
  requirements:                                # set-based: OPERATOR_IN, _NOT_IN, _EXISTS, _NOT_EXISTS
    - {key: labels.env, operator: OPERATOR_IN, values: [prod]}
fragments:
  - fragmentVersion: tenants/acme/configFragments/archive/versions/01H0000000000000000000000B
    params: {dir: /data/prod}
desiredSoftwareVersion: "2.0.0"                # optional; must be a registered release
rollout:
  canary:                                      # or allAtOnce: {} or rolling: {maxConcurrent: 5}
    cohortSelector: {matchLabels: {canary: "true"}}   # or percent: 5
    bakeTime: "600s"
    then: {maxConcurrent: 10}
  healthGate: {maxFailedPercent: 0, minHealthyTime: "60s"}
  autoRollback: true
```

Preview the result offline with `tributary preview` and publish with `tributary fleet apply` ([fleet config](use-cases.md#fleet-config-by-group-and-labels)).
