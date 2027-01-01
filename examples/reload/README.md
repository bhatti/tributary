# reload

Change a node's config while it runs: `SIGHUP` builds a new generation beside the old one, swaps atomically and drains the old one. An invalid config is refused and the node keeps serving.

## Files

- `test.sh`: writes a config whose VRL transform sets `attributes.generation` to `blue`, later `green`, and runs the scenario.

## Run it by hand

```bash
B=target/debug/tributary
cat > node.yaml <<'YAML'
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks: [{id: out, file: {path: /tmp/reload.ndjson}}]
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms: [{vrl: {source: '.attributes.generation = "blue"'}}]
routes: [{source: in, pipeline: main}]
YAML
$B run --config node.yaml &
$B send-test --endpoint http://127.0.0.1:4317 --count 100 --batch 10 --service demo
sed -i.bak 's/blue/green/' node.yaml
kill -HUP %1                      # prints: reloaded generation=2 abandoned_events=0
$B send-test --endpoint http://127.0.0.1:4317 --count 100 --batch 10 --service demo
printf 'capabilities: [CAPABILITY_DATA]\npipelines: [{id: main, outputs: [{sink: nowhere}]}]\n' > node.yaml
kill -HUP %1                      # stderr: reload refused ...; the node keeps serving green
kill -TERM %1
```

Full walkthrough: [use cases](../../docs/use-cases.md#blue-green-config-reload).

## What to observe

- stdout line `reloaded generation=2 abandoned_events=0` after the valid change.
- A line containing `reload refused` on stderr after the invalid one; events sent afterwards are still delivered.
- Output file: 100 events `blue`, 200 `green` (100 after the reload, 100 after the refused reload), nothing lost.

## How the test proves it

`bash examples/reload/test.sh` (also run by `make test-examples`) reads the node's stdout and stderr through pipes, so it waits on the exact `reloaded generation=2 abandoned_events=0` and `reload refused` lines instead of sleeping, then counts rows per generation (300 total, 100 blue, 200 green) and checks a clean exit.

## Docs

[Reload (blue/green)](../../docs/operations.md#reload-bluegreen), [configuration](../../docs/configuration.md), [use cases](../../docs/use-cases.md#blue-green-config-reload).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/reload/test.sh`. Its logs and outputs stay in `target/examples/reload/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
