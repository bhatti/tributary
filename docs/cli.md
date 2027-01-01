# CLI reference

`tributary <COMMAND>`; every command has `--help`. Exit codes: `validate` 0 valid / 2 invalid; `preview` 2 on any error; `run` 1 when the drain budget ran out, 75 when a restart or software update asks the supervisor to start it again.

| Command | Purpose |
|---|---|
| `run` | Run a node until SIGINT or SIGTERM |
| `supervise` | Run a node under a supervisor with restart and software rollback |
| `validate` | Validate a config file |
| `preview` | Compose the config a node would get (offline) |
| `dlq summary`, `dlq replay` | Inspect and replay dead letters |
| `top` | Per-stage events/s, MiB/s, errors, drops, queue, p50/p99 and saturation of a node, the bottleneck marked; a leader's heartbeat rate and shed counts |
| `usage report` | Events and bytes per window, stage, group or node over a time range, from the control plane |
| `send-test` | Send synthetic OTLP logs |
| `gateway-token` | Sign a gateway token for a thin worker |
| `fleet ...` | Manage the fleet through the Admin API |

## Node

`tributary run --config F [options]`: runs until SIGINT or SIGTERM, then stops accepting, finishes in-flight events and exits 0.

```sh
tributary run --config node.yaml --drain-timeout 30
tributary run --config agent.yaml --release-config host.yaml --leader leader --state-dir ./state --enroll-token "$TOKEN"
tributary run --config leader.yaml --release-config host.yaml --control-store s3://bucket/fleet --software-key <public-key-hex>
```

| Option | Meaning |
|---|---|
| `--config` | YAML config (required) |
| `--drain-timeout` | Seconds to wait for in-flight events on shutdown (default 30) |
| `--release-config` | Per-host platform file (node id, listen address, database, auth and keys); without it the node runs embedded |
| `--leader` | Agent: node id of the control node (must be in `cluster.peers`); needs `--state-dir` and `--release-config` |
| `--state-dir` | Agent: where the last applied config, node secret and software live |
| `--enroll-token` | First start only; prefer `TRIBUTARY_ENROLL_TOKEN` |
| `--control-store` | Control node: directory or `file://`, `s3://`, `gs://`, `az://` URL; config needs the control capability. The node also serves the Admin API (gRPC and REST) on its `listen_addr` |
| `--software-key` | Public key (64 hex) software releases must be signed with; without it updates are refused |

`kill -HUP <pid>` reloads the config (blue/green); an agent ignores SIGHUP.

`tributary supervise --state-dir DIR -- run ...`: starts `DIR/software/current/tributary`, starts it again on exit 75, and returns to the previous version when a new one crashes before confirming. Put this under systemd.

```sh
tributary supervise --state-dir ./state -- run --config agent.yaml --state-dir ./state --leader leader --release-config host.yaml
```

`tributary validate --config F`: exit 0 valid, 2 invalid; the message names the field or VRL location.

```sh
tributary validate --config node.yaml
```

`tributary preview --group G --fragment F [--label k=v] [--fact k=v] [--capability data|control|relay]`: composed config on stdout, matched groups on stderr, offline.

```sh
tributary preview --group prod.yaml --fragment ingest.yaml --label fleet=acme --label env=prod
```

`tributary top (--endpoint HOST:PORT | --prometheus URL) [--interval 5] [--watch N]`: reads the node's `/metrics` twice, `--interval` seconds apart (or the same series from a Prometheus server at two instants) and prints one row per stage; `--watch N` prints again every N seconds. The reading guide and the matching PromQL are in [Find the bottleneck](operations.md#find-the-bottleneck). `scripts/tributary.sh top [name]` runs it against a node started by that script.

`tributary usage report [--tenant tributary] [--from now-1h] [--to now] [--group-by stage,kind] [--filter 'stage = "source:web"'] [--desc]` with `--admin`/`--token` as for `fleet`: reads `ListUsage` page by page and prints one row per group (columns `group, node, stage, kind, reason, window, hour, day`) with events, bytes, windows and late windows, then a total. Times are RFC 3339, `now`, or `now-30m|2h|7d`; the range is at most 32 days ([usage accounting](operations.md#usage-accounting)).

`tributary dlq summary FILE`: count dead-lettered events by sink and reason. `tributary dlq replay FILE --endpoint URL [--batch 500] [--skip N]`: resend in order; on refusal it prints the `--skip` value to resume.

```sh
tributary dlq summary /var/lib/tributary/sink.dlq
tributary dlq replay /var/lib/tributary/sink.dlq --endpoint http://127.0.0.1:4317
```

`tributary send-test --endpoint URL [--count 1000 --batch 100 --service send-test --concurrency 1 --rate 0]` (`--rate` caps total events per second; 0 is unpaced): synthetic OTLP logs.

```sh
tributary send-test --endpoint http://127.0.0.1:4317 --count 10000 --batch 500 --concurrency 4
```

`tributary gateway-token --key-file PEM --node-id ID [--tenant tributary] [--ttl 1h] [--out FILE | --out-dir DIR] [--secret-manifest FILE] [--renew-every 20m]`: sign an ES256 token a thin worker presents to its leader (lifetime at most 24 h). `--key-file` defaults to `PLEXSPACES_JWT_PRIVATE_KEY_FILE`, `--node-id` to `PLEXSPACES_NODE_ID`.

```sh
tributary gateway-token --key-file cluster-key.pem --node-id edge-1 --out /run/tributary/gateway.token --renew-every 20m
```

## Fleet

All `fleet` commands except `token-sign`, `api-token-*` and `software-keygen` call the Admin API and take `--admin URL` (`TRIBUTARY_ADMIN`, the control node's address), `--token <token>` (`TRIBUTARY_ADMIN_TOKEN`; prefer the variable) and `--admin-ca FILE` (`TRIBUTARY_ADMIN_CA`). The role needed is in brackets. Concepts: [fleet](fleet.md); routes: [api](api.md).

| Command | Purpose | Example |
|---|---|---|
| `fleet api-token-create` / `api-token-list` / `api-token-revoke` | Long-lived, revocable API tokens of a user (needs `--key-file` and `--admin`, not a token): `--user EMAIL --name N --roles operator --ttl 30d`; the user comes from the release file's `bootstrap_admin`; the token is printed once | `tributary fleet api-token-create --key-file jwt.pem --user ops@example.com --name ci --roles operator` |
| `fleet token-sign` | Sign a role token with the control node's JWT key file (bootstrap of the first admin); `--role viewer\|operator\|admin` (default admin), `--subject` (named in the audit trail), `--ttl` (default 1h) | `tributary fleet token-sign --key-file jwt.pem --role admin` |
| `fleet apply` | [operator] Validate and publish groups and fragment versions (versions are immutable) | `tributary fleet apply --fragment f.yaml --group g.yaml` |
| `fleet token-create` | [operator] One-time enrollment token; `--label k=v`, `--ttl` (24h), `--max-uses` (1) | `tributary fleet token-create --label role=edge --ttl 24h` |
| `fleet nodes` | [viewer] List enrolled nodes and labels | `tributary fleet nodes` |
| `fleet revoke NODE_ID` | [operator] Refuse a node from now on | `tributary fleet revoke edge-1` |
| `fleet status` | [viewer] Per group: current release, phase, node counts | `tributary fleet status` |
| `fleet release ACTION --group G` | [operator] `pause`, `resume` or `rollback` the current release; `--reason` | `tributary fleet release pause --group edge --reason maintenance` |
| `fleet software-keygen --out FILE` | Create a release signing key (private key mode 0600; prints the public key) | `tributary fleet software-keygen --out release.key` |
| `fleet software-register` | [operator] Register a signed release: `--version --artifact --uri --key [--health-deadline 5m]` | `tributary fleet software-register --version 2.0.0 --artifact ./tributary --uri s3://b/t-2.0.0 --key release.key` |
| `fleet operate ACTION` | [operator] Create a job: `restart`, `drain`, `diagnostics` (node jobs; `--label k=v`, none selects all), `preview` or `prune` (control-plane jobs, no labels; `prune --retention 7d` deletes finished jobs and their results); `--max-concurrent` (1), `--drain-timeout` (30s), `--max-attempts` (0 = 3), `--request-id ULID` | `tributary fleet operate restart --label role=edge --max-concurrent 2` |
| `fleet jobs` | [viewer] Jobs with pending, granted, completed, failed counts | `tributary fleet jobs` |
| `fleet job-wait ID` | [viewer] Wait through the long-running operations API; exit 0 on success, 1 on failure, expiry, cancel or timeout; `--timeout` (60s) | `tributary fleet job-wait 01J... --timeout 60s` |
| `fleet job-results ID` | [viewer] What each node reported, with output | `tributary fleet job-results 01J...` |
| `fleet job-retry ID` | [operator] Fresh attempts for failed nodes (or failed control run) | `tributary fleet job-retry 01J...` |
| `fleet job-cancel ID` | [operator] Stop granting a job to more nodes | `tributary fleet job-cancel 01J...` |
| `fleet audit` | [admin] The audit trail of admin calls | `tributary fleet audit` |
