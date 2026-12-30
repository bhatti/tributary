#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Canary rollout with a health gate, real processes: a group of two agents (one labelled as the
# canary) takes a good release canary first, then the rest; a second release that the canary
# rejects stops the rollout, so the other agent never receives it and keeps serving the first
# release. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
PIDS=""
trap 'for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*" >&2; "$BIN" fleet status >&2 2>/dev/null || true; tail -5 "$WORK"/*.err >&2 2>/dev/null || true; exit 1; }
wait_for() { local desc="$1"; shift; for _ in $(seq 1 1200); do "$@" && return 0; sleep 0.05; done; fail "timed out waiting for: $desc"; }
port() { python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }

PORT="$(port)"
STORE="$WORK/store"; OUT="$WORK/out.ndjson"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"

release() { # release NODE_ID PORT [SEED_ADDRESS]
  cat > "$WORK/$1.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: $1, listen_addr: "127.0.0.1:$2"${3:+, cluster_seed_nodes: ["$3"]}}
runtime:
  db: {connection_string: "sqlite://$WORK/$1.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$WORK/jwt.pem"}
    allow_insecure_node_transport: true
YAML
}
release leader "$PORT"; release canary "$(port)" "127.0.0.1:$PORT"; release stable "$(port)" "127.0.0.1:$PORT"
echo 'capabilities: [CAPABILITY_CONTROL]' > "$WORK/leader.yaml"
cat > "$WORK/agent.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:$PORT"}]}
YAML

start_leader() {
  "$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
  PIDS="$PIDS $!"
  wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
}
start_agent() { # start_agent NAME TOKEN
  "$BIN" run --config "$WORK/agent.yaml" --release-config "$WORK/$1.release.yaml" --leader leader --state-dir "$WORK/$1.state" --enroll-token "$2" > "$WORK/$1.out" 2> "$WORK/$1.err" &
  PIDS="$PIDS $!"
}
otlp() { grep -o 'source=in otlp_grpc=.*' "$WORK/$1.out" | tail -1 | sed 's/.*otlp_grpc=//'; }
serving() { [ -n "$(otlp "$1")" ]; }
send() { "$BIN" send-test --endpoint "http://$(otlp "$1")" --count "$2" --batch 100 --service demo | grep -q "sent $2" || fail "send-test to $1"; }
lines() { [ -f "$OUT" ] && [ "$(wc -l < "$OUT" | tr -d ' ')" = "$1" ]; }

export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role admin --subject canary-rollout --ttl 1h)"
start_leader

# Release 1: a good config. The canary (tier=canary) goes first, then the rest, one at a time.
V1="tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV"
V2="tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAW"
fragment() { # fragment VERSION FILE SINK_PATH
  cat > "$WORK/$2.yaml" <<YAML
name: $1
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
  sinks: [{id: file, file: {path: "$3"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
YAML
}
group() { # group VERSION
  cat > "$WORK/group.yaml" <<YAML
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: $1}]
rollout:
  canary:
    cohortSelector: {matchLabels: {tier: canary}}
    bakeTime: 1s
    then: {maxConcurrent: 1}
  healthGate: {maxFailedPercent: 0, minHealthyTime: 1s}
  autoRollback: true
YAML
}
fragment "$V1" v1 "$OUT"
fragment "$V2" v2 "/nonexistent-tributary-dir/never.ndjson"
group "$V1"
"$BIN" fleet apply --fragment "$WORK/v1.yaml" --fragment "$WORK/v2.yaml" --group "$WORK/group.yaml" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
start_agent canary "$("$BIN" fleet token-create --label role=edge --label tier=canary --ttl 1h)"
start_agent stable "$("$BIN" fleet token-create --label role=edge --label tier=stable --ttl 1h)"
wait_for "the canary to serve" serving canary
wait_for "the stable agent to serve" serving stable
done1() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=completed members=2 on_desired=2 failed=0 pending=0'; }
wait_for "release 1 to complete on both agents" done1
send stable 100
wait_for "100 events through the stable agent" lines 100

# Release 2: the canary cannot start it (its sink path does not exist), so the rollout halts.
group "$V2"
"$BIN" fleet apply --group "$WORK/group.yaml" | grep -q "group tenants/tributary/groups/edge" || fail "apply release 2"
halted() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=failed members=2 on_desired=0 failed=1 pending=1'; }
wait_for "the rollout to stop on the canary's failure" halted
# The stable agent was never offered release 2: it still serves release 1.
send stable 50
wait_for "150 events through the stable agent" lines 150
echo "PASS canary-rollout: release 1 went canary then rest; release 2 failed on the canary, stopped, and the other agent kept release 1"
