# software-update

Upgrade the node binary across a group with a signed release, refuse a release signed by the wrong key, restart nodes on demand, and go back automatically when a new version does not start.

## Files

- `test.sh`: builds two copies of the binary (the default version and one stamped `2.0.0` through `TRIBUTARY_VERSION`), starts a control node, and runs an agent under `tributary supervise`. All configs are inline.

## Run it by hand

The commands, from [use cases](../../docs/use-cases.md#signed-software-update-with-rollback):

```bash
B=target/debug/tributary
PUB=$($B fleet software-keygen --out release.key)       # prints the public key (hex); the private key stays in release.key (mode 600)
$B fleet software-register --version 2.0.0 --artifact ./tributary-2.0.0 --uri file://$PWD/tributary-2.0.0 --key release.key --health-deadline 5m
# group.yaml: add   desiredSoftwareVersion: "2.0.0"
$B fleet apply --fragment fragment.yaml --group group.yaml
$B supervise --state-dir ./state -- run --config agent.yaml --release-config agent.release.yaml \
  --leader leader --state-dir ./state --enroll-token "$TOKEN" --software-key "$PUB"
$B fleet status
$B fleet operate restart --label role=edge
$B fleet operate diagnostics --label role=edge
```

A control node (its admin API, an admin token from `fleet token-sign`, an enrollment token) must be running first; copy the setup from `test.sh`.

## What to observe

- The agent logs `restart requested`, the supervisor starts it again, and it prints `version 2.0.0`; `state/software/current` points to `2.0.0`; `fleet status` shows `state=completed members=1 on_desired=1 failed=0 pending=0`; events sent to the new process reach the sink.
- Registering the same version twice, or applying a group that names an unregistered version, fails.
- A 3.0.0 signed with another key is refused: `fleet status` shows `state=failed`, `current` stays `2.0.0`, the node is not restarted and keeps serving.
- `fleet operate restart` restarts the node (the job reads `kind=restart state=JobStateCompleted ... completed=1`); a diagnostics job returns a result with `succeeded=true` and `tributary_` metrics; a drain job on a label that matches nobody can be cancelled and reads `JobStateCancelled`.
- A correctly signed 4.0.0 that exits at once: the supervisor logs `going back`, 2.0.0 runs again, the rollout reads `state=failed`.

## How the test proves it

`bash examples/software-update/test.sh` (also run by `make test-examples`) runs the whole flow with real processes, waits on log lines and `fleet status` output (no fixed delays), counts node starts (2, then 3 after the operator restart, then 4 after the revert), and checks 700 events in the output at the end.

## Docs

[Fleet: software releases](../../docs/fleet.md#software-releases), [jobs](../../docs/fleet.md#jobs), [security: signed software](../../docs/security.md#signed-software), [use cases](../../docs/use-cases.md#signed-software-update-with-rollback).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/software-update/test.sh`. Its logs and outputs stay in `target/examples/software-update/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
