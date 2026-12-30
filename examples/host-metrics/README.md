# host-metrics

Reports the host's own CPU, memory, file system and network metrics as metric events, named after the OpenTelemetry system semantic conventions (`system.cpu.utilization`, `system.memory.usage`, `system.filesystem.usage`, `system.network.io`, ...). Run it as a thin collector on every machine.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/host-metrics/config.yaml &       # a report every second in this demo
head -3 /tmp/tributary-host.ndjson
kill -TERM %1
```

`collectors` picks groups (`COLLECTOR_CPU`, `COLLECTOR_MEMORY`, `COLLECTOR_FILESYSTEM`, `COLLECTOR_NETWORK`; default all), `labels` are added to every event, and `host.name` is always set. Network counters are cumulative (counter kind); the rest are gauges. Automated version: `bash examples/host-metrics/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources).
