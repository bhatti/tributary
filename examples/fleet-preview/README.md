# fleet-preview

Fleet config is composed from versioned config fragments chosen by group selectors on node labels. `tributary preview` shows offline, with no control plane, what config a node with given labels would get.

## Files

- `test.sh`: writes two fragments (`ingest`, and `archive` with parameters `dir` and `file`) and three groups (`everyone`, `prod`, `stage`) inline, then previews different label sets.

## Run it by hand

Copy the heredocs from `test.sh` into files (fragment `ingest.yaml`, `archive.yaml`; groups `all.yaml`, `prod.yaml`, `stage.yaml`), then:

```bash
B=target/debug/tributary
$B preview --group all.yaml --group prod.yaml --group stage.yaml \
  --fragment ingest.yaml --fragment archive.yaml --label fleet=acme --label env=prod > prod-node.yaml
# stderr lists the matched groups; stdout is the composed config
$B validate --config prod-node.yaml
```

Full walkthrough: [use cases](../../docs/use-cases.md#fleet-config-by-group-and-labels), and [composable fleet config](../../docs/operations.md#composable-fleet-config-dry-run).

## What to observe

- `env=prod` matches groups `everyone` and `prod`: shared ingest plus the archive sink at `/data/prod/out.ndjson` (the parameter `file` takes its default), and nothing from `stage`.
- `env=stage` gets `/data/stage/s.ndjson` (the default overridden).
- The preview output passes `tributary validate`.
- `fleet=other` matches no group: stderr says `(none)` and the config has no components.
- Two groups that define the same ids fail with a message containing `more than one config fragment`: nothing is silently overridden (composition is union only).
- A group that omits a required parameter fails with `parameter 'dir' is required`.

## How the test proves it

`bash examples/fleet-preview/test.sh` (also run by `make test-examples`) runs the six cases above and exits non-zero on any mismatch. It starts no node.

## Docs

[Fleet files](../../docs/configuration.md#fleet-files-config-fragments-and-groups), [fleet](../../docs/fleet.md#config-fragments), [operations](../../docs/operations.md#composable-fleet-config-dry-run).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/fleet-preview/test.sh`. Its logs and outputs stay in `target/examples/fleet-preview/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
