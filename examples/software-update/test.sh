#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Software update, real processes:
#   an operator registers a signed release (version 2.0.0); the group asks for it; the agent, run
#   by a small supervisor loop, downloads and verifies it, switches `current`, exits 75, is started
#   again as 2.0.0, confirms itself and then receives its config; events flow through the new
#   version. A second release signed with a different key is refused: the rollout halts and the
#   node keeps running 2.0.0. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
build() { local out; out="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$out" >&2; echo "FAIL: build" >&2; exit 1; }; }
. "$HERE/../lib.sh"
ex_begin software-update "Software update: an operator registers a signed release (2.0.0); the group asks for it; the agent, run by a small supervisor loop, downloads and verifies it, switches current, exits 75, restarts as 2.0.0, confirms itself, then receives its config. A wrong signature and a release that does not start are both refused and rolled back."
LEADER=""; SUPERVISOR=""
cleanup() {
  [ -n "$SUPERVISOR" ] && pkill -9 -P "$SUPERVISOR" 2>/dev/null || true
  for p in $SUPERVISOR $LEADER; do kill -9 "$p" 2>/dev/null || true; done
}
trap cleanup EXIT

step "build two binaries from the same source: the default version (1.x) and one stamped 2.0.0 (the artifact to roll out)"
# Two builds of the same source: the default version, and one stamped 2.0.0 (the artifact).
mkdir -p "$WORK/v1" "$WORK/artifacts"
build; cp "$TARGET/debug/tributary" "$WORK/v1/tributary"
TRIBUTARY_VERSION=2.0.0 build; cp "$TARGET/debug/tributary" "$WORK/artifacts/tributary-2.0.0"
build   # leave the shared target as a normal build
BIN="$WORK/v1/tributary"

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
AGENT_PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
OUT="$WORK/out.ndjson"; STORE="$WORK/store"; STATE="$WORK/state"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"

release() {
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
release leader "$PORT"; release agent "$AGENT_PORT" "127.0.0.1:$PORT"

step "sign releases: generate a signing key pair (the private key stays with the release process, mode 600; the public key goes to nodes)"
show_cmd "tributary fleet software-keygen --out release.key"
# Release signing: the private key stays with the release process, the public key goes to nodes.
PUB="$("$BIN" fleet software-keygen --out "$WORK/release.key")"
OTHER_PUB="$("$BIN" fleet software-keygen --out "$WORK/other.key")"
[ "${#PUB}" = 64 ] || fail "public key should be 64 hex characters"
[ "$(stat -f %Lp "$WORK/release.key" 2>/dev/null || stat -c %a "$WORK/release.key")" = 600 ] || fail "private key must be mode 600"
"$BIN" fleet software-keygen --out "$WORK/release.key" 2>/dev/null && fail "keygen overwrote an existing key"
note "public key $PUB (64 hex); keygen refuses to overwrite an existing key file"
export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role admin --subject software-update --ttl 1h)"
cat > "$WORK/leader.yaml" <<YAML
capabilities: [CAPABILITY_CONTROL]
YAML
step "start the leader, register release 2.0.0 (signed, sha256 recorded) and publish a group that asks for it"
show_cmd "tributary run --config leader.yaml --release-config leader.release.yaml --control-store $STORE"
"$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
LEADER=$!
wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
show_cmd "tributary fleet software-register --version 2.0.0 --artifact tributary-2.0.0 --uri file://.../tributary-2.0.0 --key release.key --health-deadline 5m"
"$BIN" fleet software-register --version 2.0.0 --artifact "$WORK/artifacts/tributary-2.0.0" \
  --uri "file://$WORK/artifacts/tributary-2.0.0" --key "$WORK/release.key" --health-deadline 5m | tee "$WORK/register.out" | grep -q '^software 2.0.0 sha256=' || fail "register 2.0.0"
note "$(cat "$WORK/register.out")"
"$BIN" fleet software-register --version 2.0.0 --artifact "$WORK/artifacts/tributary-2.0.0" \
  --uri "file://$WORK/artifacts/tributary-2.0.0" --key "$WORK/release.key" 2>/dev/null && fail "a release version must be immutable"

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
group() { # group VERSION
  cat > "$WORK/group.yaml" <<YAML
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: $FRAG, params: {out: "$OUT"}}]
desiredSoftwareVersion: "$1"
rollout: {allAtOnce: {}}
YAML
}
group 9.9.9
"$BIN" fleet apply --group "$WORK/group.yaml" 2>/dev/null && fail "a group may only name a registered version"
note "a group that names unregistered version 9.9.9 is refused"
group 2.0.0
show_cmd "tributary fleet apply --fragment fragment.yaml --group group.yaml   # desiredSoftwareVersion: 2.0.0"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" | tee "$WORK/apply.out" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
note "$(tr '\n' ' ' < "$WORK/apply.out")"

cat > "$WORK/leader.yaml" <<YAML
capabilities: [CAPABILITY_CONTROL]
YAML
cat > "$WORK/agent.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:$PORT"}]}
YAML

: > "$WORK/agent.out"; : > "$WORK/agent.err"

TOKEN="$("$BIN" fleet token-create --label role=edge --ttl 1h)"
show_cmd "tributary supervise --state-dir $STATE -- run --config agent.yaml --leader leader --enroll-token <token> --software-key <public key>"
# The node runs under `tributary supervise`, which is what a host's init system would run.
"$BIN" supervise --state-dir "$STATE" -- run --config "$WORK/agent.yaml" --release-config "$WORK/agent.release.yaml" \
  --leader leader --state-dir "$STATE" --enroll-token "$TOKEN" --software-key "$PUB" >> "$WORK/agent.out" 2>> "$WORK/agent.err" &
SUPERVISOR=$!
starts() { grep -c '^version ' "$WORK/agent.out"; }
started() { [ "$(starts)" = "$1" ]; }

agent_otlp() { grep -o 'source=in otlp_grpc=.*' "$WORK/agent.out" | tail -1 | sed 's/.*otlp_grpc=//'; }
agent_serving() { [ -n "$(agent_otlp)" ]; }
lines() { [ -f "$OUT" ] && [ "$(wc -l < "$OUT" | tr -d ' ')" = "$1" ]; }
send() { "$BIN" send-test --endpoint "http://$(agent_otlp)" --count "$1" --batch 100 --service demo | grep -q "sent $1" || fail "send-test $1"; }
status() { "$BIN" fleet status | grep -Eq "$1"; }

# 1. the agent updates itself: stage, exit 75, run again as 2.0.0, confirm, then get its config
step "the agent updates itself: stage, exit 75, run again as 2.0.0, confirm, then get its config"
#    (the new version confirms on its first heartbeat, before it takes any task, so a completed
#    rollout proves the confirmation).
wait_for "the old version to ask for a restart" grep -q 'restart requested' "$WORK/agent.out"
wait_for "the node to run version 2.0.0" grep -q '^version 2.0.0$' "$WORK/agent.out"
wait_for "the updated node to serve OTLP" agent_serving
[ "$(readlink "$STATE/software/current")" = "2.0.0" ] || fail "current should point to 2.0.0"
show_cmd "tributary send-test --endpoint http://$(agent_otlp) --count 400 --batch 100"
T0="$(now)"
send 400
wait_for "400 events through the new version" lines 400
rate_line "events through 2.0.0" 400 "$(python3 -I -c "print(max($(now)-$T0,0.001))")"
wait_for "the rollout to complete" status 'group=edge release=[0-9A-Z]{26} state=completed members=1 on_desired=1 failed=0 pending=0'
show_cmd "tributary fleet status"
note "$("$BIN" fleet status)"
note "$(grep -E '^(version|restart requested)' "$WORK/agent.out" | tr '\n' ';')   current -> $(readlink "$STATE/software/current")"
note "agent logs: $WORK/agent.out, $WORK/agent.err"
started 2 || fail "exactly one restart expected"

# 2. a release signed with another key is refused; the rollout halts; the node keeps serving.
step "a release signed with another key is refused; the rollout halts; the node keeps serving."
note "register 3.0.0 signed with a different key and roll it out"
cp "$WORK/artifacts/tributary-2.0.0" "$WORK/artifacts/tributary-3.0.0"
"$BIN" fleet software-register --version 3.0.0 --artifact "$WORK/artifacts/tributary-3.0.0" \
  --uri "file://$WORK/artifacts/tributary-3.0.0" --key "$WORK/other.key" > /dev/null || fail "register 3.0.0"
group 3.0.0
"$BIN" fleet apply --group "$WORK/group.yaml" > /dev/null || fail "apply 3.0.0"
wait_for "the rollout to halt on the refused release" status 'group=edge release=[0-9A-Z]{26} state=failed'
show_cmd "tributary fleet status"
note "$("$BIN" fleet status)"
note "the node kept running 2.0.0; agent log $WORK/agent.err"
[ "$(readlink "$STATE/software/current")" = "2.0.0" ] || fail "a refused release must not switch current"
started 2 || fail "a refused release must not restart the node"
send 100
wait_for "events still flow after the refused release" lines 500

# 3. an operator restarts the node through the admin API; the supervisor starts it again.
step "an operator restarts the node through the admin API; the supervisor starts it again."
show_cmd "tributary fleet operate restart --label role=edge"
"$BIN" fleet operate restart --label role=edge | tee "$WORK/restart.out" | grep -q '/jobs/' || fail "create the restart operation"
note "$(cat "$WORK/restart.out")"
wait_for "the node to restart" started 3
wait_for "the restarted node to serve OTLP again" agent_serving
wait_for "the job to show completed" bash -c "'$BIN' fleet jobs | grep -q 'kind=restart state=JobStateCompleted pending=0 granted=0 completed=1 failed=0'"
send 100
wait_for "events through the restarted node" lines 600
# A diagnostics job: the node reports a snapshot of its own metrics, read back through the API.
DJOB="$("$BIN" fleet operate diagnostics --label role=edge)"; DJOB="${DJOB##*/}"
wait_for "the diagnostics job to show completed" bash -c "'$BIN' fleet jobs | grep -q 'job=$DJOB kind=collect_diagnostics state=JobStateCompleted'"
show_cmd "tributary fleet operate diagnostics --label role=edge; tributary fleet job-results $DJOB"
"$BIN" fleet job-results "$DJOB" > "$WORK/diag.txt"
note "$(head -1 "$WORK/diag.txt" | cut -c1-200)"
grep -q 'succeeded=true' "$WORK/diag.txt" || fail "the diagnostics result must succeed"
grep -q '^tributary_' "$WORK/diag.txt" || fail "the diagnostics output must carry the node's metrics"
# A job that selects no node can be cancelled and reads cancelled (grants after cancel are unit tested).
JOB="$("$BIN" fleet operate drain --label role=nobody)"; JOB="${JOB##*/}"
"$BIN" fleet job-cancel "$JOB" >/dev/null || fail "cancel the drain job"
"$BIN" fleet jobs | grep -q "job=$JOB kind=drain state=JobStateCancelled pending=0 granted=0" || fail "the cancelled job must read cancelled with nothing granted"

# 4. a release that is correctly signed but does not start: the supervisor goes back to 2.0.0
step "a release that is correctly signed but does not start: the supervisor goes back to 2.0.0"
#    and the rollout halts.
note "register 4.0.0: correctly signed, but the binary is a script that exits 1"
printf '#!/bin/sh\nexit 1\n' > "$WORK/artifacts/tributary-4.0.0"
"$BIN" fleet software-register --version 4.0.0 --artifact "$WORK/artifacts/tributary-4.0.0" \
  --uri "file://$WORK/artifacts/tributary-4.0.0" --key "$WORK/release.key" > /dev/null || fail "register 4.0.0"
group 4.0.0
"$BIN" fleet apply --group "$WORK/group.yaml" > /dev/null || fail "apply 4.0.0"
wait_for "the supervisor to go back" grep -q 'going back' "$WORK/agent.err"
wait_for "the previous version to run again" started 4
wait_for "the rollout to halt on the release that did not start" status 'group=edge release=[0-9A-Z]{26} state=failed'
show_cmd "tributary fleet status"
note "$("$BIN" fleet status)"
note "supervisor: $(grep 'going back' "$WORK/agent.err" | head -1 | cut -c1-200)"
[ "$(readlink "$STATE/software/current")" = "2.0.0" ] || fail "current should be back on 2.0.0"
wait_for "the node to serve again" agent_serving
send 100
wait_for "events through the reverted node" lines 700

step "stop the leader and the supervised agent with SIGTERM"
note "total through the node across 2.0.0, the refused release, the restart and the revert: $(wc -l < "$OUT" | tr -d ' ') events, none lost"
kill -TERM "$LEADER"; wait "$LEADER" || fail "leader did not stop cleanly"; LEADER=""
kill -TERM "$SUPERVISOR"; wait "$SUPERVISOR" || fail "agent did not stop cleanly"; SUPERVISOR=""
pass "signed 2.0.0 applied; wrong signature refused; operator restart; a release that does not start reverted by the supervisor"
