#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The fleet-sync flow with the agent as a thin worker: its release file sets `runtime.gateway`
# and the `thin_worker` service profile, and its config names no peer. It reaches the leader only
# through one outbound WebSocket session; enrollment, heartbeat, config grant, the cache and the
# restart from cache all work unchanged. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin thin-agent "The fleet-sync flow with the agent as a thin worker: its release file sets runtime.gateway and the thin_worker service profile and its config names no peer. It reaches the leader only through one outbound WebSocket session; enrollment, heartbeat, config grant, the cache and the restart from cache all work unchanged."
LEADER=""; AGENT=""
trap 'for p in $AGENT $LEADER; do kill -9 "$p" 2>/dev/null || true; done' EXIT

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
AGENT_PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
OUT="$WORK/out.ndjson"; STORE="$WORK/store"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"
# The leader checks JWTs (ES256, cluster key); the agent authenticates its one session with a
# short-lived token minted from that key.
KEY="$WORK/cluster-key.pem"
openssl ecparam -genkey -name prime256v1 -noout 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -out "$KEY" || fail "key generation"
chmod 600 "$KEY"
cat > "$WORK/leader.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: leader, listen_addr: "127.0.0.1:$PORT"}
runtime:
  db: {connection_string: "sqlite://$WORK/leader.db", auto_migrate: true}
  security:
    disable_auth: false
    mtls: {enable_mtls: false}
    jwt: {enable_jwt: true, private_key_file: "$KEY"}
YAML
cat > "$WORK/agent.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: agent, listen_addr: "127.0.0.1:0"}
runtime:
  db: {connection_string: "sqlite://$WORK/agent.db", auto_migrate: true}
  security: {disable_auth: true, mtls: {enable_mtls: false}}
  services: {profile: thin_worker}
  gateway: {ws_url: "ws://127.0.0.1:$PORT/ws", tenant_id: tributary, jwt_token_file: "$WORK/gateway.token"}
YAML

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
telemetry: {metricsListen: "127.0.0.1:0"}
YAML
cat > "$WORK/agent.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
YAML

step "mint the worker's gateway token: a short-lived JWT signed with the cluster key, written mode 0600"
show_cmd "tributary gateway-token --key-file cluster-key.pem --tenant tributary --node-id agent --ttl 1h --out gateway.token"
"$BIN" gateway-token --key-file "$KEY" --tenant tributary --node-id agent --ttl 1h --out "$WORK/gateway.token" || fail "gateway-token"
note "agent.release.yaml: services.profile=thin_worker, gateway.ws_url=ws://127.0.0.1:$PORT/ws; agent.yaml names no peer"
[ "$(stat -f %Lp "$WORK/gateway.token" 2>/dev/null || stat -c %a "$WORK/gateway.token")" = 600 ] || fail "the token file must be mode 0600"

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
# The first admin token is created in the store; everything else goes through the admin API.
export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$KEY" --role admin --subject thin-agent --ttl 1h)"
show_cmd "tributary run --config leader.yaml --release-config leader.release.yaml --control-store $STORE"
start_leader
note "leader log $WORK/leader.err, admin API $TRIBUTARY_ADMIN"
VIEWER="$("$BIN" fleet token-sign --key-file "$KEY" --role viewer --subject thin-agent --ttl 1h)"
TRIBUTARY_ADMIN_TOKEN="$VIEWER" "$BIN" fleet token-create --label role=edge --ttl 1h 2>/dev/null && fail "a viewer must not create enrollment tokens"
TOKEN="$("$BIN" fleet token-create --label role=edge --ttl 1h)"

# Groups and fragments are published through the API too; a viewer may not.
TRIBUTARY_ADMIN_TOKEN="$VIEWER" "$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" 2>/dev/null && fail "a viewer must not apply"
show_cmd "tributary fleet apply --fragment fragment.yaml --group group.yaml"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" | tee "$WORK/apply.out" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
note "$(tr '\n' ' ' < "$WORK/apply.out")"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" 2>/dev/null && fail "a fragment version is immutable"
"$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=pending members=0 on_desired=0 failed=0 pending=0' || fail "the new group has a pending release"
# A paused release grants nothing; resuming makes it pending again.
"$BIN" fleet release pause --group edge --reason maintenance | grep -q 'state=paused' || fail "pause"
"$BIN" fleet release pause --group edge 2>/dev/null && fail "a paused release cannot be paused again"
"$BIN" fleet release resume --group edge | grep -q 'state=pending' || fail "resume"
note "viewer token refused for token-create and apply; fragment versions are immutable; pause and resume work"
# A worker holding a token signed by another key never gets a session, so it never enrolls.
openssl ecparam -genkey -name prime256v1 -noout 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -out "$WORK/other-key.pem" || fail "key generation"
"$BIN" gateway-token --key-file "$WORK/other-key.pem" --tenant tributary --node-id intruder --out "$WORK/intruder.token" || fail "gateway-token"
sed -e 's/id: agent/id: intruder/' -e "s#agent.db#intruder.db#" -e "s#gateway.token#intruder.token#" "$WORK/agent.release.yaml" > "$WORK/intruder.release.yaml"
"$BIN" run --config "$WORK/agent.yaml" --release-config "$WORK/intruder.release.yaml" --leader leader --state-dir "$WORK/intruder-state" --enroll-token "$TOKEN" > "$WORK/intruder.out" 2> "$WORK/intruder.err" &
INTRUDER=$!
rejected() { grep -q 'fleet sync:' "$WORK/intruder.err"; }
wait_for "the worker with a foreign token to be turned away" rejected
kill -9 "$INTRUDER" 2>/dev/null || true; wait "$INTRUDER" 2>/dev/null || true
note "a worker whose gateway token is signed by another key is turned away and never configured: $(grep -m1 'fleet sync:' "$WORK/intruder.err" | cut -c1-200)"
agent_listening() { grep -q 'source=in' "$WORK/intruder.out"; }
agent_listening && fail "a worker with a foreign token must not be configured"
show_cmd "tributary run --config agent.yaml --release-config agent.release.yaml --leader leader --enroll-token <token>"
start_agent "$TOKEN"
wait_for "the agent to apply its granted config" agent_serving
note "agent serving OTLP at $(agent_otlp), log $WORK/agent.err"
show_cmd "tributary send-test --endpoint http://$(agent_otlp) --count 500 --batch 100"
T0="$(now)"
send 500
wait_for "500 events written by the synced config" lines 500
rate_line "events through the synced config" 500 "$(python3 -I -c "print(max($T1-$T0,0.001))")"

show_cmd "tributary fleet nodes"
"$BIN" fleet nodes | tee "$WORK/nodes.out" | grep -q 'node=agent revoked=false labels=role=edge' || fail "the enrolled node and its labels are not listed"
note "$(cat "$WORK/nodes.out")"
done_rollout() { "$BIN" fleet status | grep -Eq 'group=edge release=[0-9A-Z]{26} state=completed members=1 on_desired=1 failed=0 pending=0'; }
wait_for "the rollout to show complete" done_rollout
show_cmd "tributary fleet status"
note "$("$BIN" fleet status)"
step "jobs through the thin worker's leader: a control-plane preview job, cancel, an idempotent request id, and the same API over REST"
# An asynchronous control-plane job: previews every enrolled node's config against the groups,
# returns at once, and is read back when finished (no node takes part).
show_cmd "tributary fleet operate preview"
PJOB="$("$BIN" fleet operate preview)"; note "returned at once: $PJOB"; PJOB="${PJOB##*/}"
# Waited for through the standard long-running operations API (google.longrunning.Operations).
"$BIN" fleet job-wait "$PJOB" --timeout 60s | grep -q "^done tenants/tributary/jobs/$PJOB" || fail "the preview operation must finish with a response"
"$BIN" fleet jobs | grep -q "job=$PJOB kind=preview_fleet state=JobStateCompleted pending=0 granted=0 completed=1 failed=0" || fail "the preview job must read completed"
"$BIN" fleet job-results "$PJOB" | tee "$WORK/preview.out" | grep -q 'node=agent groups=1 ok' || fail "the preview must list the agent with its group"
note "preview result: $(tr '\n' ' ' < "$WORK/preview.out" | cut -c1-200)"
"$BIN" fleet operate preview --label role=edge 2>/dev/null && fail "a control-plane job takes no selector"
CJOB="$("$BIN" fleet operate drain --label role=nobody)"; CJOB="${CJOB##*/}"
"$BIN" fleet job-cancel "$CJOB" >/dev/null || fail "cancel"
"$BIN" fleet job-wait "$CJOB" --timeout 10s 2>/dev/null && fail "a cancelled operation must report an error"
"$BIN" fleet job-retry "$CJOB" 2>/dev/null && fail "a cancelled job cannot be retried"
# A repeated create with the same request id returns the job it made, not a second one.
RID="0$(python3 -I -c 'import random;print("".join(random.choice("0123456789ABCDEFGHJKMNPQRSTVWXYZ") for _ in range(25)))')"
A="$("$BIN" fleet operate preview --request-id "$RID")"; B="$("$BIN" fleet operate preview --request-id "$RID")"
note "same request id twice: $A and $B"
[ "$A" = "$B" ] && [ "${A##*/}" = "$RID" ] || fail "the same request id must return the same job ($A vs $B)"
[ "$("$BIN" fleet jobs | grep -c "job=$RID")" = 1 ] || fail "a repeated create must not make a second job"
"$BIN" fleet job-wait "$RID" --timeout 60s | grep -q '^done' || fail "the idempotent preview must finish"
"$BIN" fleet job-retry "$RID" >/dev/null || fail "retrying a finished job is allowed and a no-op when nothing failed"
# The job calls over REST too: results (viewer) and retry (operator).
curl -fsS -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" "$TRIBUTARY_ADMIN/v1/tenants/tributary/jobs/$PJOB/results" | grep -q '1 nodes previewed, 0 with problems' || fail "REST job results"
curl -fsS -X POST -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" -H 'Content-Type: application/json' -d '{}' "$TRIBUTARY_ADMIN/v1/tenants/tributary/jobs/$PJOB/retry" | grep -q "jobs/$PJOB" || fail "REST job retry"
# The same API over REST (the router is derived from the proto annotations).
curl -fsS -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" "$TRIBUTARY_ADMIN/v1/tenants/tributary/nodes" | grep -q '"name":"tenants/tributary/nodes/agent"' || fail "REST node listing"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$TRIBUTARY_ADMIN/v1/tenants/tributary/nodes")" = 401 ] || fail "REST without a token must be 401"

LM="$(grep -o 'metrics=[0-9.:]*' "$WORK/leader.out" | head -1 | cut -d= -f2 || true)"
[ -n "$LM" ] || fail "the leader prints its metrics address"
metrics_table "http://$LM/metrics" 'jobs_created_total|job_attempts_total|fleet_(heartbeats|tasks)_total'
note "thin worker series on the leader: $(curl -fsS "http://$LM/metrics" | grep -E '^plexspaces_ws_thin' | tr '\n' ' ')"
JM="$(curl -fsS "http://$LM/metrics")"
echo "$JM" | grep -q '^tributary_jobs_created_total{kind="preview_fleet"}' || fail "job creation is counted by kind"
echo "$JM" | grep -q '^tributary_job_attempts_total{outcome="ok"}' || fail "job results are counted by outcome"
note "agent listeners (the only TCP listener is its OTLP source; no node port): $(lsof -nP -a -p "$AGENT" -iTCP -sTCP:LISTEN 2>/dev/null | awk 'NR>1{print $9}' | tr '\n' ' ')"
# 2. the leader dies hard; the agent notices, keeps its config and keeps ingesting.
step "the leader dies hard; the agent notices, keeps its config and keeps ingesting."
kill -9 "$LEADER"; wait "$LEADER" 2>/dev/null || true; LEADER=""
unreachable() { grep -q 'fleet sync:' "$WORK/agent.err"; }
wait_for "the agent to report the leader unreachable" unreachable
note "agent log: $(grep -m1 'fleet sync:' "$WORK/agent.err" | cut -c1-200)"
show_cmd "tributary send-test --endpoint http://$(agent_otlp) --count 300 --batch 100   # the leader is down"
send 300
wait_for "800 events written while the leader is down" lines 800

# 3. the agent restarts while the leader is still down and runs its cached config (no token needed).
step "the agent restarts while the leader is still down and runs its cached config (no token needed)."
kill -TERM "$AGENT"; wait "$AGENT" || fail "agent did not stop cleanly"; AGENT=""
show_cmd "tributary run --config agent.yaml --release-config agent.release.yaml --leader leader --state-dir state   # no enroll token"
start_agent
wait_for "the restarted agent to serve from its cache" agent_serving
note "serving at $(agent_otlp) from its cached config"
send 200
wait_for "1000 events after restart from cache" lines 1000

# 4. the leader returns; the agent proves itself with its saved secret and takes no new task.
step "the leader returns; the agent proves itself with its saved secret and takes no new task."
start_leader
back() { grep -q 'leader reachable again' "$WORK/agent.out"; }
wait_for "the agent to reach the returned leader" back
note "agent log: $(grep -m1 'leader reachable again' "$WORK/agent.out" | cut -c1-200); total events written: $(wc -l < "$OUT" | tr -d ' ')"
kill -TERM "$AGENT" "$LEADER"; wait "$AGENT" "$LEADER" || fail "unclean exit"; AGENT=""; LEADER=""
[ "$(grep -c 'applied .* task' "$WORK/agent.out")" = "0" ] || fail "restarted agent applied a task it already had"
pass "an outbound-only agent (no peers, no listener of its own) enrolled, synced, applied its config, ran through a leader outage and restarted from cache"
