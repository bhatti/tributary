# syslog-sink

Forwards log events to a syslog receiver as RFC 5424 messages: `<PRI>1 time host app - - [attributes@32473 k="v"] body`.

## Run

```bash
./examples/syslog-sink/test.sh
```

The script starts a stand-in TCP receiver (python stdlib), posts two events and checks the received frames against the RFC 5424 grammar.

## What it shows

- Facility from config, severity from the event (OTLP 1-8 debug, 9-12 info, 13-16 warning, 17-20 error, 21-24 critical), host from the `host.name` attribute, attributes as structured data with `"`, `\` and `]` escaped.
- TCP uses octet-counting (RFC 6587) on one connection that reopens after a failure; a batch cut by a failure is resent whole (at-least-once). `TRANSPORT_UDP` sends one datagram per event.
- Plain TCP and UDP only: put a local forwarder in front for TLS.
- Log events only; a batch with metrics is dead-lettered with a reason.

See [configuration](../../docs/configuration.md), [use cases](../../docs/use-cases.md) and [operations](../../docs/operations.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/syslog-sink/test.sh`. Its logs and outputs stay in `target/examples/syslog-sink/`; `QUIET=1` prints one line.
- Start the node alone and read its log and metrics: `scripts/tributary.sh start-data examples/syslog-sink/config.yaml`, then `scripts/tributary.sh logs data-1` and `scripts/tributary.sh metrics data-1`. Send data as the script does (`tributary send-test --endpoint http://<otlp address from the log> --count 1000`). Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
