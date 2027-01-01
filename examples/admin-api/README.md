# admin-api

The control node's admin API serves gRPC and REST on the node's one port. The node checks every token and role before a request reaches the API; the audit trail names the verified caller of each change.

## Files

- `test.sh`: starts a control node with authentication on and exercises the API with the `tributary fleet` CLI and `curl`.

## Run it by hand

```bash
B=target/debug/tributary
echo 'capabilities: [CAPABILITY_CONTROL]' > leader.yaml     # plus a --release-config platform file, as in test.sh
ADMIN=$($B fleet token-sign --key-file jwt.pem --role admin --subject ada --ttl 1h)    # signed with the node's key file
VIEWER=$($B fleet token-sign --key-file jwt.pem --role viewer --subject vera --ttl 1h)
$B run --config leader.yaml --release-config leader.release.yaml --control-store ./store &
export TRIBUTARY_ADMIN=http://127.0.0.1:8000       # the node's listen_addr
TRIBUTARY_ADMIN_TOKEN=$ADMIN  $B fleet nodes
TRIBUTARY_ADMIN_TOKEN=$VIEWER $B fleet token-create --label role=edge    # refused: viewer cannot change
TRIBUTARY_ADMIN_TOKEN=$ADMIN  $B fleet audit
```

Platform file and the full flow: `test.sh`; concepts: [security](../../docs/security.md#admin-api), [API](../../docs/api.md).

## What to observe

- A bad token fails; a viewer lists nodes but cannot create enrollment tokens; an operator can. Revoking an unknown node fails.
- REST on the same port: no token gives HTTP 401, a viewer's change 403, an operator's change 200.
- `fleet audit` (admin only) lists the changes with `caller=otto`; the viewer's refused call leaves no entry because the node refuses it before the API runs.
- Five software releases are listed two at a time by following `nextPageToken`: three pages, every release once, ascending by name. `filter=sha256 = "..."` keeps one. A page token reused with another filter is refused with a typed `INVALID_ARGUMENT` that names `page_token` and carries a request id; an `x-request-id` the caller sends comes back.
- A second leader started with `control: {adminRequestsPerSecond: 1, adminBurst: 5}` serves five of 40 rapid requests and answers the rest 429 with `Retry-After` and a typed `THROTTLED` error ([API quotas](../../docs/api.md#quotas-and-limits)).

## How the test proves it

`bash examples/admin-api/test.sh` (also run by `make test-examples`) runs the steps above against a real process and checks each outcome. It waits on the node's `ready` line.

## Docs

[Security: admin API](../../docs/security.md#admin-api), [API](../../docs/api.md), [fleet](../../docs/fleet.md), [use cases](../../docs/use-cases.md#fleet-config-by-group-and-labels).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/admin-api/test.sh`. Its logs and outputs stay in `target/examples/admin-api/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
