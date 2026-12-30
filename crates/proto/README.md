# tributary-proto

Generated Rust types for every `.proto` under `proto/tributary`: `v1/` is the public contract (common, event, config, fleet APIs and resources); `prv/` is internal (node sync protocol, stored state, composition and runtime reports) and may change without notice. Regenerate with `buf generate` (and `make proto-google` for the `google.longrunning` and `google.rpc` types the Admin API serves); never edit `src/generated`. See [docs/README.md](../../docs/README.md). Proto comes first: define the contract here, then the code.
