# syslog-source

Syslog (RFC 5424 and RFC 3164) received over TCP or UDP, parsed into events (severity, facility, host, app, structured data), through a transform, to a file.

```bash
cargo build -p tributary
B=target/debug/tributary
$B run --config examples/syslog-source/config.yaml &           # syslog on 127.0.0.1:5514, metrics on 127.0.0.1:9464
printf '<11>1 2026-12-25T10:00:00Z web1 nginx 42 - - upstream timed out\n' | nc 127.0.0.1 5514
cat /tmp/tributary-syslog.ndjson
curl -s 127.0.0.1:9464/metrics | grep 'source:sys'
kill -TERM %1
```

TCP accepts newline-delimited and octet-counted frames; UDP takes one message per datagram. Automated version: `bash examples/syslog-source/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources), [getting started](../../docs/getting-started.md).
