# file-tail

Follow log files (glob patterns) and deliver each new line as an event, through a transform, to a file. The read position is checkpointed only past lines that are final downstream (here: durable in the sink's on-disk queue), so `kill -9` re-reads at most the last round and never skips a line.

```bash
cargo build -p tributary
B=target/debug/tributary
mkdir -p /tmp/tributary-tail && echo "hello" >> /tmp/tributary-tail/app.log
$B run --config examples/file-tail/config.yaml &              # metrics on 127.0.0.1:9464
echo "another line" >> /tmp/tributary-tail/app.log
cat /tmp/tributary-tail.ndjson
curl -s 127.0.0.1:9464/metrics | grep 'source:logs'
kill -TERM %1
```

A rename (log rotation) is followed to the end of the old file; a truncation restarts the file and is counted (`tributary_source_file_truncations_total`). Automated version, including a `kill -9` mid-stream: `bash examples/file-tail/test.sh` (also run by `make test-examples`). Docs: [configuration](../../docs/configuration.md#sources), [getting started](../../docs/getting-started.md).
