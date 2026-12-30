# redact

Masks card numbers and email addresses in log lines before they reach a sink. A `fileTail` source reads a log file; one VRL transform rewrites `.body` with `replace` and a regex per rule; lines without sensitive data pass unchanged.

```
bash examples/redact/test.sh
```

Shows: masking happens in the pipeline, before any sink or queue sees the raw text; rules are ordinary VRL, so any pattern, field drop or hash applies; every line is delivered (3 in, 3 out, counted on `/metrics`). The test fails if a rule is removed (the raw value then appears in the output).

Docs: [use cases](../../docs/use-cases.md#mask-sensitive-data), [configuration](../../docs/configuration.md#pipelines-and-transforms-vrl), [examples](../../docs/examples.md).
