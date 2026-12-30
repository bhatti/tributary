# tributary-pipeline

Runs configured VRL stages over events and returns `TransformResult` (pass, or drop with a reason). Events appear to VRL as an object typed from the proto `Event` (`.severity_number` is an integer, `trace_id` is a hex string), and the same typing is used when the config is validated, so what loads is what runs. Functions that reach outside the event (`get_env_var`, `get_hostname`, `http_request`, secrets) are not available.

Besides VRL, a chain can hold three native stages with bounded state: `sample` (1 in N, optionally by key), `suppress` (first event per key per window, in event time) and `lookup` (CSV enrichment, file read through an injected reader so the crate does no I/O). The `breaker` module cuts raw bytes into event bodies (lines, multiline, JSON array; raw, JSON, CSV) as a pure function of the bytes. Docs: [configuration](../../docs/configuration.md#pipelines-and-transforms-vrl).
