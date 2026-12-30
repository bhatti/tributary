# tributary-kernel

Pure domain core of the data path: `Clock` effect, `TransformResult::{Pass, Split, Drop(reason)}`, the `Coalescer` (merge small batches by max events, max bytes, max delay) and retry decisions. No I/O and no async, so every behaviour is unit and property tested with a manual clock. Used by the runtime and pipeline crates. See [docs/testing.md](../../docs/testing.md).
Selector matching, fragment composition (`matches`, `compose`, `resolve_params`) for fleet config: see `compose.rs`.

Errors: every error enum implements `Classify` (proto `ErrorClass`), the one taxonomy for API status, retry decisions and metric `reason` labels.
