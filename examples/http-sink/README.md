# http-sink

One `http` sink type delivers to Splunk HEC, Elasticsearch bulk, Loki push, OTLP/HTTP, Prometheus remote write, or plain NDJSON/JSON array endpoints. The body is chosen by `format`.

## Run

```bash
./examples/http-sink/test.sh
```

The script starts a stand-in receiver (python stdlib), sends one log and one StatsD counter, and checks each request's path, headers and body against the destination's documented wire format (the remote-write body is decoded independently of the encoder).

## What it shows

- Fan-out: one pipeline with three `outputs` (Splunk, Elastic, Loki), a second pipeline delivering metrics.
- Loki gzip (`compression: COMPRESSION_GZIP`), Elastic `index`, Loki `labels`, header-based auth.
- Retry rules: 408/429/5xx and network errors retry with backoff; other 4xx are dead-lettered.
- Log-only formats refuse metrics and metric-only formats refuse logs (dead-lettered with a reason).

Headers can carry secrets: keep tokens out of committed files. See [configuration](../../docs/configuration.md), [use cases](../../docs/use-cases.md) and [operations](../../docs/operations.md).
