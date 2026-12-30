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
