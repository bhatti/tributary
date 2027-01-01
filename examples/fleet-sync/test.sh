#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Fleet sync, real processes:
#   a control-plane node serves groups and config fragments from an object store (a directory);
#   an agent that knows only its leader and its labels asks for its config, is granted it, applies
#   it and starts serving OTLP; the leader is killed (kill -9) and the agent keeps accepting; the
#   agent restarts while the leader is still down and runs its cached config. Waits on conditions,
#   never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin fleet-sync "Fleet sync, real processes: a control-plane node serves groups and config fragments from an object store (a directory);"
LEADER=""; AGENT=""
trap 'for p in $AGENT $LEADER; do kill -9 "$p" 2>/dev/null || true; done' EXIT

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
AGENT_PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
OUT="$WORK/out.ndjson"; STORE="$WORK/store"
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
release leader "$PORT"
release agent "$AGENT_PORT" "127.0.0.1:$PORT"

# What the operator publishes: one config fragment version and one group that selects role=edge.
FRAG="tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV"
cat > "$WORK/fragment.yaml" <<YAML
name: $FRAG
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
  sinks: [{id: file, file: {path: "\${out}"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
params: [{name: out, required: true}]
YAML
cat > "$WORK/group.yaml" <<YAML
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: $FRAG, params: {out: "$OUT"}}]
rollout: {allAtOnce: {}}
YAML

# A node knows its leader (peers) and nothing else until it syncs.
cat > "$WORK/leader.yaml" <<YAML
capabilities: [CAPABILITY_CONTROL]
YAML
cat > "$WORK/agent.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:$PORT"}]}
YAML

start_leader() {
  "$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
  LEADER=$!
  wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
}
# start_agent [ENROLL_TOKEN]: the token is needed only the first time; the node keeps its secret.
start_agent() {
  : > "$WORK/agent.out"
  "$BIN" run --config "$WORK/agent.yaml" --release-config "$WORK/agent.release.yaml" --leader leader --state-dir "$WORK/state" ${1:+--enroll-token "$1"} > "$WORK/agent.out" 2> "$WORK/agent.err" &
  AGENT=$!
}
agent_otlp() { grep -o 'source=in otlp_grpc=.*' "$WORK/agent.out" | tail -1 | sed 's/.*otlp_grpc=//'; }
agent_serving() { [ -n "$(agent_otlp)" ]; }
lines() { [ -f "$OUT" ] && [ "$(wc -l < "$OUT" | tr -d ' ')" = "$1" ]; }
send() { "$BIN" send-test --endpoint "http://$(agent_otlp)" --count "$1" --batch 100 --service demo | grep -q "sent $1" || fail "send-test $1"; }

# 1. the agent syncs: it starts with no source, is granted the config and serves OTLP.
step "the agent syncs: it starts with no source, is granted the config and serves OTLP."
# The first admin token is signed with the node's key file; everything else goes through the API.
export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role admin --subject example --ttl 1h)"
VIEWER="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role viewer --subject viewer --ttl 1h)"
start_leader
TRIBUTARY_ADMIN_TOKEN="$VIEWER" "$BIN" fleet token-create --label role=edge --ttl 1h 2>/dev/null && fail "a viewer must not create enrollment tokens"
TOKEN="$("$BIN" fleet token-create --label role=edge --ttl 1h)"

# Groups and fragments are published through the API too; a viewer may not.
TRIBUTARY_ADMIN_TOKEN="$VIEWER" "$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" 2>/dev/null && fail "a viewer must not apply"
show_cmd "tributary fleet apply --fragment fragment.yaml --group group.yaml"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" | tee "$WORK/apply.out" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
note "$(cat "$WORK/apply.out" | tr '\n' ' ')"
note "the leader log is $WORK/leader.err; watch it with: tail -f $WORK/leader.err"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" 2>/dev/null && fail "a fragment version is immutable"
"$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=pending members=0 on_desired=0 failed=0 pending=0' || fail "the new group has a pending release"
# A paused release grants nothing; resuming makes it pending again.
"$BIN" fleet release pause --group edge --reason maintenance | grep -q 'state=paused' || fail "pause"
"$BIN" fleet release pause --group edge 2>/dev/null && fail "a paused release cannot be paused again"
"$BIN" fleet release resume --group edge | grep -q 'state=pending' || fail "resume"
start_agent "$TOKEN"
wait_for "the agent to apply its granted config" agent_serving
send 500
wait_for "500 events written by the synced config" lines 500

show_cmd "tributary fleet nodes"
"$BIN" fleet nodes | tee "$WORK/nodes.out" | grep -q 'node=agent revoked=false labels=role=edge' || fail "the enrolled node and its labels are not listed"
note "$(cat "$WORK/nodes.out")"
done_rollout() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=completed members=1 on_desired=1 failed=0 pending=0'; }
wait_for "the rollout to show complete" done_rollout
show_cmd "tributary fleet status"
note "$("$BIN" fleet status)"
note "agent log: $WORK/agent.err (OTLP at $(agent_otlp)); the agent applied the config it was granted and now serves OTLP"
# The same API over REST (the router is derived from the proto annotations).
curl -fsS -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" "$TRIBUTARY_ADMIN/v1/tenants/tributary/nodes" | grep -q '"name":"tenants/tributary/nodes/agent"' || fail "REST node listing"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$TRIBUTARY_ADMIN/v1/tenants/tributary/nodes")" = 401 ] || fail "REST without a token must be 401"

# 2. the leader dies hard; the agent notices, keeps its config and keeps ingesting.
step "the leader dies hard; the agent notices, keeps its config and keeps ingesting."
kill -9 "$LEADER"; wait "$LEADER" 2>/dev/null || true; LEADER=""
unreachable() { grep -q 'fleet sync:' "$WORK/agent.err"; }
wait_for "the agent to report the leader unreachable" unreachable
send 300
wait_for "800 events written while the leader is down" lines 800

# 3. the agent restarts while the leader is still down and runs its cached config (no token needed).
step "the agent restarts while the leader is still down and runs its cached config (no token needed)."
kill -TERM "$AGENT"; wait "$AGENT" || fail "agent did not stop cleanly"; AGENT=""
start_agent
wait_for "the restarted agent to serve from its cache" agent_serving
send 200
wait_for "1000 events after restart from cache" lines 1000

# 4. the leader returns; the agent proves itself with its saved secret and takes no new task.
step "the leader returns; the agent proves itself with its saved secret and takes no new task."
start_leader
back() { grep -q 'leader reachable again' "$WORK/agent.out"; }
wait_for "the agent to reach the returned leader" back
kill -TERM "$AGENT" "$LEADER"; wait "$AGENT" "$LEADER" || fail "unclean exit"; AGENT=""; LEADER=""
[ "$(grep -c 'applied .* task' "$WORK/agent.out")" = "0" ] || fail "restarted agent applied a task it already had"
pass "granted config applied, 1000 events through the leader outage and a restart from cache"
