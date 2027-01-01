#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Kubernetes end to end, on a throwaway kind cluster:
#   two control replicas share an S3-compatible store (rustfs, the server PlexSpaces' blob service embeds); two agents enroll with one multi-use
#   token from a Secret and receive a config; a control pod is deleted and a new release still
#   rolls out to every agent.
# Needs docker, kind and kubectl. Run with `make test-k8s`. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
CLUSTER=tributary-test
CTX="kind-$CLUSTER"
K() { kubectl --context "$CTX" "$@"; }
WORK="$(mktemp -d)"
PF=""
fail() { echo "FAIL: $*" >&2; K get pods -o wide >&2 2>/dev/null || true; exit 1; }
cleanup() { [ -n "$PF" ] && kill "$PF" 2>/dev/null || true; [ -n "${KEEP_CLUSTER:-}" ] || kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; rm -rf "$WORK"; }
trap cleanup EXIT
wait_for() { local desc="$1"; shift; for _ in $(seq 1 240); do "$@" && return 0; sleep 1; done; fail "timed out waiting for: $desc"; }

for tool in docker kind kubectl openssl python3; do command -v "$tool" >/dev/null || fail "$tool is required"; done

# 1. image and cluster
[ -x "$ROOT/deploy/docker/tributary" ] || "$ROOT/scripts/build-linux-binary.sh"
docker build -q -t tributary:dev -f "$ROOT/deploy/docker/Dockerfile" "$ROOT/deploy/docker" >/dev/null
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER" --wait 120s >/dev/null
kind load docker-image tributary:dev --name "$CLUSTER" >/dev/null

# 2. the secrets and the manifests
# Node-to-node: one ES256 key for node tokens, and a CA with a certificate that names plexspaces.local.
openssl ecparam -name prime256v1 -genkey -noout | openssl pkcs8 -topk8 -nocrypt -out "$WORK/jwt-es256.pem"
K create secret generic tributary-node-jwt --from-file=jwt-es256.pem="$WORK/jwt-es256.pem" >/dev/null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -keyout "$WORK/ca.key" \
  -out "$WORK/ca.crt" -subj "/CN=tributary-test-ca" 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$WORK/node.key" -out "$WORK/node.csr" \
  -subj "/CN=plexspaces.local" 2>/dev/null
printf 'subjectAltName=DNS:plexspaces.local,DNS:tributary-control,DNS:localhost,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n' > "$WORK/node.ext"
openssl x509 -req -in "$WORK/node.csr" -CA "$WORK/ca.crt" -CAkey "$WORK/ca.key" -CAcreateserial -days 1 \
  -extfile "$WORK/node.ext" -out "$WORK/node.crt" 2>/dev/null
K create secret generic tributary-node-pki --from-file=ca.crt="$WORK/ca.crt" --from-file=tls.crt="$WORK/node.crt" \
  --from-file=tls.key="$WORK/node.key" >/dev/null
K apply -k "$ROOT/deploy/k8s/overlays/kind" >/dev/null
K wait --for=condition=complete job/s3-bucket --timeout=240s >/dev/null || fail "the bucket was not created"
K rollout status deployment/tributary-control --timeout=240s >/dev/null || fail "control plane did not become ready"
[ "$(K get deployment tributary-control -o jsonpath='{.status.readyReplicas}')" = 2 ] || fail "two control replicas expected"
echo "inspect the cluster while this runs (KEEP_CLUSTER=1 keeps it afterwards):"
echo "  kubectl --context $CTX logs deploy/tributary-control --tail 50 -f"
echo "  kubectl --context $CTX port-forward deploy/tributary-control 9464:9464   # then: tributary top --endpoint 127.0.0.1:9464"

# 3. a CLI on the host talks to the admin API (the node's port, node TLS) through a port-forward
cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/debug/tributary"
PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
forward() {
  [ -n "$PF" ] && kill "$PF" 2>/dev/null || true
  K port-forward svc/tributary-control "$PORT:8000" >/dev/null 2>&1 &
  PF=$!
  reachable() { curl -s --cacert "$WORK/ca.crt" -o /dev/null "https://localhost:$PORT/v1/tenants/tributary/nodes"; }
  wait_for "the admin API through the port-forward" reachable
}
forward
# The first token is signed with the node key from inside a control pod (the bootstrap path).
TOKEN="$(K exec deploy/tributary-control -- /usr/local/bin/tributary fleet token-sign --key-file /etc/tributary/jwt/jwt-es256.pem --role admin --subject kind-test --ttl 1h)"
export TRIBUTARY_ADMIN="https://localhost:$PORT" TRIBUTARY_ADMIN_CA="$WORK/ca.crt" TRIBUTARY_ADMIN_TOKEN="$TOKEN"

# 4. one multi-use token enrolls both agents; the Secret is how it reaches the pods
ENROLL="$("$BIN" fleet token-create --label role=edge --max-uses 2 --ttl 1h)"
K create secret generic tributary-enroll --from-literal=token="$ENROLL" >/dev/null
FRAG1="tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV"
FRAG2="tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAW"
fragment() { # fragment NAME FILE
  cat > "$WORK/fragment-$2.yaml" <<YAML
name: $1
fragment:
  sources: [{id: in, otlpGrpc: {listen: "0.0.0.0:4317"}}]
  sinks: [{id: file, file: {path: "/var/lib/tributary/$2.ndjson"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
YAML
}
group() { # group FRAGMENT
  cat > "$WORK/group.yaml" <<YAML
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: $1}]
rollout: {rolling: {maxConcurrent: 1}}
YAML
}
fragment "$FRAG1" one; fragment "$FRAG2" two
group "$FRAG1"
"$BIN" fleet apply --fragment "$WORK/fragment-one.yaml" --fragment "$WORK/fragment-two.yaml" --group "$WORK/group.yaml" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
K scale statefulset/tributary-agent --replicas=2 >/dev/null
K rollout status statefulset/tributary-agent --timeout=240s >/dev/null || fail "agents did not become ready"
completed() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=completed members=2 on_desired=2 failed=0 pending=0'; }
wait_for "both agents to run the first release" completed
"$BIN" fleet nodes | grep -c 'revoked=false labels=role=edge' | grep -qx 2 || fail "two enrolled agents expected"
# The metrics endpoint survives the sync (probes depend on it).
[ "$(K get pods -l app.kubernetes.io/component=agent -o jsonpath='{.items[*].status.containerStatuses[*].ready}')" = "true true" ] || fail "agents must stay ready after the sync"

# 5. lose a control replica; the other still serves, and a new release still reaches every agent
K delete pod -l app.kubernetes.io/component=control --wait=false --field-selector "metadata.name=$(K get pods -l app.kubernetes.io/component=control -o jsonpath='{.items[0].metadata.name}')" >/dev/null
forward
group "$FRAG2"
"$BIN" fleet apply --group "$WORK/group.yaml" | grep -q "group tenants/tributary/groups/edge" || fail "apply the second release"
second() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=completed members=2 on_desired=2 failed=0 pending=0'; }
wait_for "both agents to run the second release" second
K rollout status deployment/tributary-control --timeout=240s >/dev/null || fail "the control plane did not recover"

# 6. a thin worker: one outbound wss session, a token minted by the control plane's CronJob
# (the signing key never enters an agent pod), enrolled with its own label and group.
# (the kubectl image is pulled by the cluster itself)
THIN="$("$BIN" fleet token-create --label role=thin --ttl 1h)"
K create secret generic tributary-enroll-thin --from-literal=token="$THIN" >/dev/null
K patch statefulset tributary-thin-agent --type=json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/env/2/valueFrom/secretKeyRef/name","value":"tributary-enroll-thin"}]' >/dev/null
FRAG3="tenants/tributary/configFragments/thin/versions/01ARZ3NDEKTSV4RRFFQ69G5FAX"
fragment "$FRAG3" thin
cat > "$WORK/group-thin.yaml" <<YAML
name: tenants/tributary/groups/thin
selector: {matchLabels: {role: thin}}
fragments: [{fragmentVersion: $FRAG3}]
rollout: {allAtOnce: {}}
YAML
"$BIN" fleet apply --fragment "$WORK/fragment-thin.yaml" --group "$WORK/group-thin.yaml" | grep -q "group tenants/tributary/groups/thin" || fail "apply the thin group"
K create job token-now --from=cronjob/tributary-token-renewer >/dev/null
K wait --for=condition=complete job/token-now --timeout=240s >/dev/null || { K logs job/token-now --all-containers >&2 || true; fail "the token renewer job did not complete"; }
K get secret gateway-token-tributary-thin-agent-0 >/dev/null || fail "no gateway token secret"
K scale statefulset/tributary-thin-agent --replicas=1 >/dev/null
K rollout status statefulset/tributary-thin-agent --timeout=240s >/dev/null || { K logs tributary-thin-agent-0 >&2 || true; fail "the thin agent did not become ready"; }
thin_done() { "$BIN" fleet status | grep -Eq 'group=thin release=[0-9A-Z]{26} state=completed members=1 on_desired=1 failed=0 pending=0'; }
wait_for "the thin worker to run its release" thin_done
echo "PASS kubernetes: two control replicas on a shared store, two agents enrolled with one token, a release rolled out across a control pod loss, and a thin worker synced over one outbound wss session"
