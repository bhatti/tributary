# api-tokens

Long-lived API tokens you can list and revoke, without an identity provider.

1. The control node's release file names a first admin: `runtime.security.bootstrap_admin: {email: ops@example.com, tenant_id: tributary}`. The node creates that user at start.
2. You mint a token for that user with the node's key file:

```bash
tributary fleet api-token-create --admin https://control:9090 --key-file jwt.pem \
  --user ops@example.com --name ci --roles operator --ttl 30d      # prints the token once
export TRIBUTARY_ADMIN_TOKEN=<that token>
tributary fleet nodes                                              # works: operators may read and change fleet state
tributary fleet api-token-list   --admin ... --key-file jwt.pem --user ops@example.com
tributary fleet api-token-revoke --admin ... --key-file jwt.pem <token id>   # the token is refused from now on
```

Roles: `viewer` reads, `operator` also changes fleet state, `admin` also reads the audit trail (and needs an admin user). `fleet token-sign` still exists for short tokens in CI and tests (no account, cannot be revoked one by one).

```
bash examples/api-tokens/test.sh
```

The script checks the whole flow with real processes: an unknown user is refused, the operator token is allowed and denied by role, and after revoking it the same token is refused.

Docs: [security](../../docs/security.md), [CLI](../../docs/cli.md), [fleet](../../docs/fleet.md).

## Run it yourself

- The whole example, narrated (each step, request, response and metrics are printed): `bash examples/api-tokens/test.sh`. Its logs and outputs stay in `target/examples/api-tokens/`; `QUIET=1` prints one line.
- For the leader and a worker in separate terminals: `scripts/tributary.sh start-leader`, `scripts/tributary.sh apply-demo`, `scripts/tributary.sh start-worker`, then `scripts/tributary.sh logs` and `scripts/tributary.sh status`. Stop with `scripts/tributary.sh stop all`.
- All examples: `examples/test_all.sh` (`--list`, `--resume`). See [getting started](../../docs/getting-started.md).
