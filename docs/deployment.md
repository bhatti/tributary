# Deployment: a leader and its workers

Goal: run one leader (the control plane) and some workers (the data nodes) from the command line, in Docker and on Kubernetes, and connect the workers to the leader. The same binary is both; the config says which.

```mermaid
flowchart LR
    op["you / CI<br/>tributary fleet ..."]:::user -- "Admin API<br/>bearer token" --> L
    subgraph L["leader (CAPABILITY_CONTROL)"]
      api["Admin API + fleet sync"]:::ctl
    end
    L <--> st[("store<br/>directory, s3, gs, az")]:::store
    W1["worker (CAPABILITY_DATA)<br/>node transport"]:::data -- "hello, heartbeat,<br/>config grant" --> L
    W2["thin worker<br/>one outbound WebSocket"]:::data -- "wss, gateway token" --> L
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
```

How a worker joins, in four steps (identical in all three environments):

1. **The leader runs** with authentication on, one shared signing key (ES256) and a store for its state.
2. **You create an enrollment token** with labels (`role=edge`). The token is one-time or multi-use and expires.
3. **The worker starts** knowing only its leader's address and the token. It enrolls, receives its own secret (kept on its disk), and sends heartbeats.
4. **You publish config** (`fleet apply`: a fragment and a group that selects `role=edge`). The leader grants it to the matching workers on their next heartbeat; they apply it, and report back. A worker that loses the leader keeps running its last config.

## Start and watch on one machine

`scripts/tributary.sh` starts a leader and workers in the background, each with its own log under `target/run/<name>/log`: `start-leader`, `apply-demo`, `start-worker [name]`, `start-data CONFIG`, `send`, `status`, `logs`, `metrics`, `stop all`, `clean`. It prints the admin URL, the metrics URL and the log path of every node; `eval "$(scripts/tributary.sh env)"` sets `TRIBUTARY_ADMIN` and `TRIBUTARY_ADMIN_TOKEN` for the CLI. In Docker use `docker compose logs -f` in `deploy/docker/compose`; in Kubernetes use `kubectl logs -f deploy/tributary-control` and `kubectl port-forward svc/tributary-control 8000:8000`.

## 1. Command line

One machine, three terminals. The shared key file is the root credential of the fleet: keep it private.

```bash
cargo build --release -p tributary && B=$PWD/target/release/tributary
W=$(mktemp -d)                                   # a scratch directory for this walkthrough
openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out $W/jwt.pem

cat > $W/leader.yaml <<'YAML'
capabilities: [CAPABILITY_CONTROL]
YAML
cat > $W/leader.release.yaml <<YAML
name: tributary
version: 1.0.0
node: {id: leader, listen_addr: "127.0.0.1:8000"}
runtime:
  db: {connection_string: "sqlite://$W/leader.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$W/jwt.pem"}
    allow_insecure_node_transport: true      # plain HTTP on loopback; use TLS between hosts
    bootstrap_admin: {email: ops@example.com, tenant_id: tributary}
YAML
$B run --config $W/leader.yaml --release-config $W/leader.release.yaml --control-store $W/store &   # terminal 1
```

Create the first API token, an enrollment token and the fleet config (terminal 2):

```bash
export TRIBUTARY_ADMIN=http://127.0.0.1:8000
export TRIBUTARY_ADMIN_TOKEN=$($B fleet api-token-create --key-file $W/jwt.pem --user ops@example.com --name me --roles admin --ttl 7d)
ENROLL=$($B fleet token-create --label role=edge --ttl 1h)
$B fleet apply --fragment deploy/docker/compose/fleet/fragment.yaml --group deploy/docker/compose/fleet/group.yaml
```

Start a worker (terminal 3). Its two files say where the leader is and give it the same key:

```bash
cat > $W/worker.yaml <<'YAML'
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:8000"}]}
YAML
cat > $W/worker.release.yaml <<YAML
name: tributary
version: 1.0.0
node: {id: worker-1, listen_addr: "127.0.0.1:0", cluster_seed_nodes: ["127.0.0.1:8000"]}
runtime:
  db: {connection_string: "sqlite://$W/worker.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$W/jwt.pem"}
    allow_insecure_node_transport: true
YAML
$B run --config $W/worker.yaml --release-config $W/worker.release.yaml --leader leader --state-dir $W/state --enroll-token $ENROLL
$B fleet nodes          # worker-1 is listed with its labels; it now serves OTLP as the group says
```

Runnable and verified versions of this walkthrough: [`examples/fleet-sync`](../examples/fleet-sync/README.md) (workers on the node transport) and [`examples/thin-agent`](../examples/thin-agent/README.md) (a worker with no open port: its release file has `runtime.gateway.ws_url` and a token from `tributary gateway-token`).

## 2. Docker

The image is distroless and non-root: one process, no shell. Build it once (the binary is compiled inside a Rust container, so the host needs only Docker):

```bash
scripts/build-linux-binary.sh && docker build -t tributary:dev deploy/docker
```

`deploy/docker/compose` has one leader and two workers on one network, with the files from section 1 mounted read-only:

```bash
cd deploy/docker/compose && ./up.sh          # key, leader, enrollment, fleet config, workers
docker compose run --rm cli fleet nodes      # lists worker-1 and worker-2 (after up.sh prints TRIBUTARY_ADMIN_TOKEN, export it)
docker compose down && rm -rf data           # stop and remove everything it created
```

A worker finds its leader by name (`http://leader:8000` on the compose network). Across hosts, publish the leader's port 8000 and use TLS (`mtls` in the release file) instead of `allow_insecure_node_transport`.

## 3. Kubernetes

Manifests are in `deploy/k8s` (Kustomize). The leader is a Deployment of identical replicas behind the Service `tributary-control`; workers are a StatefulSet that finds the leader through that Service.

```bash
# Secrets you provide (see deploy/k8s/base/control.yaml): the shared key and the node TLS files.
kubectl create secret generic tributary-node-jwt --from-file=jwt-es256.pem=jwt.pem
kubectl create secret generic tributary-node-pki --from-file=ca.crt --from-file=tls.crt --from-file=tls.key
kubectl apply -k deploy/k8s/overlays/kind         # leader (2 replicas), a store, workers (2)

# Enrollment token for the workers, from inside a leader pod (it holds the key) or from your laptop:
kubectl exec deploy/tributary-control -- tributary fleet token-sign --key-file /etc/tributary/jwt/jwt-es256.pem --role admin --ttl 1h
kubectl create secret generic tributary-enroll --from-literal=token="$(tributary fleet token-create --label role=edge --max-uses 2 --ttl 1h)"
```

Workers read the token from the Secret `tributary-enroll` once, keep their own secret on their volume, and the Secret can be deleted afterwards. Scale workers with `kubectl scale statefulset tributary-agent --replicas=N` (use a multi-use token with enough `--max-uses`). Workers outside the cluster, or behind a firewall, use `thin-agent.yaml`: one outbound WebSocket to the leader with a token that a CronJob renews. `make test-k8s` runs this whole flow on a throwaway kind cluster (two leaders, two workers, a rollout, a deleted leader pod, a thin worker).

## Which one to use

| You want | Use |
|---|---|
| a first look, development | the command line |
| one host, a demo, CI | Docker Compose |
| production | Kubernetes, with an object store (`s3://`, `gs://`, `az://`) as the leader's store and cert-manager for the node certificates |

See also: [fleet](fleet.md) (groups, fragments, rollouts), [security](security.md) (tokens, TLS), [operations](operations.md#kubernetes) (probes, metrics, sizing), [CLI](cli.md).
