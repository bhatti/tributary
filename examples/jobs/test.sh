#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Jobs, real processes: a node job (diagnostics) reaches the agent through its heartbeat and
# returns a result; a control-plane job (fleet preview) runs on the leader and is polled as a
# long-running operation; a repeated request id returns the same job; a cancelled job reports an
# error and cannot be retried; results are read over gRPC and REST. Waits on conditions, never
# fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin jobs "Jobs: a node job (diagnostics) reaches the agent through its heartbeat and returns a result; a control-plane job (fleet preview) runs on the leader and is polled as an operation; a repeated request id is the same job; cancel, retry and retention; the control plane counts them."
PIDS=""
trap 'for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done' EXIT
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
release leader "$PORT"; release agent "$(port)" "127.0.0.1:$PORT"
printf 'capabilities: [CAPABILITY_CONTROL]\ntelemetry: {metricsListen: "127.0.0.1:0"}\n' > "$WORK/leader.yaml"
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

export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role admin --subject jobs --ttl 1h)"
step "start the leader, publish a config group and enroll one agent"
show_cmd "tributary run --config leader.yaml --release-config leader.release.yaml --control-store $STORE"
start_leader
note "leader log $WORK/leader.err, admin API $TRIBUTARY_ADMIN"

cat > "$WORK/frag.yaml" <<YAML
name: tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
  sinks: [{id: file, file: {path: "$OUT"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
YAML
cat > "$WORK/group.yaml" <<YAML
name: tenants/tributary/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV}]
rollout: {allAtOnce: {}}
YAML
"$BIN" fleet apply --fragment "$WORK/frag.yaml" --group "$WORK/group.yaml" | grep -q "group tenants/tributary/groups/edge" || fail "fleet apply"
start_agent agent "$("$BIN" fleet token-create --label role=edge --ttl 1h)"
wait_for "the agent to serve" serving agent
note "agent serving OTLP at $(otlp agent), log $WORK/agent.err"

# 1. A node job: the agent collects its own metrics; the result is read back.
step "A node job: the agent collects its own metrics; the result is read back."
show_cmd "tributary fleet operate diagnostics --label role=edge"
DJOB="$("$BIN" fleet operate diagnostics --label role=edge)"; note "$DJOB"; DJOB="${DJOB##*/}"
show_cmd "tributary fleet job-wait $DJOB --timeout 60s"
"$BIN" fleet job-wait "$DJOB" --timeout 60s | grep -q "^done tenants/tributary/jobs/$DJOB" || fail "the diagnostics job must finish"
show_cmd "tributary fleet job-results $DJOB"
DR="$("$BIN" fleet job-results "$DJOB")"; note "$(echo "$DR" | head -1 | cut -c1-200)   (the output is the agent's metrics text, base64 over REST)"; echo "$DR" | grep -q "node=agent succeeded=true" || fail "the diagnostics result must name the agent"; echo "$DR" | grep -q "tributary_fleet_heartbeats_total" || fail "the diagnostics output carries the agent metrics"
show_cmd "tributary fleet jobs"
"$BIN" fleet jobs | tee "$WORK/jobs.out" | grep -q "kind=collect_diagnostics" || fail "the job list shows the kind"
note "$(cut -c1-200 "$WORK/jobs.out")"
show_cmd "curl -H 'Authorization: Bearer \$TRIBUTARY_ADMIN_TOKEN' $TRIBUTARY_ADMIN/v1/tenants/tributary/jobs/$DJOB/results"
curl -fsS -H "Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" "$TRIBUTARY_ADMIN/v1/tenants/tributary/jobs/$DJOB/results" | tee "$WORK/rest.out" | grep -q '"node' || fail "REST job results"
python3 -I -c 'import json,sys
d=json.load(sys.stdin)
for r in d["results"]: r["output"]="<%d chars of base64>" % len(r["output"])
print(json.dumps(d))' < "$WORK/rest.out" | show_json

# 2. A control-plane job: returns at once, polled as an operation.
step "A control-plane job: returns at once, polled as an operation."
show_cmd "tributary fleet operate preview"
PJOB="$("$BIN" fleet operate preview)"; note "returned at once: $PJOB"; PJOB="${PJOB##*/}"
"$BIN" fleet job-wait "$PJOB" --timeout 60s | grep -q '^done' || fail "the preview job must finish"
"$BIN" fleet job-results "$PJOB" | tee "$WORK/preview.out" | grep -q 'node=agent groups=1 ok' || fail "the preview lists the agent"
note "preview result: $(head -2 "$WORK/preview.out" | cut -c1-200)"
"$BIN" fleet operate preview --label role=edge 2>/dev/null && fail "a control-plane job takes no selector"
note "a control-plane job with a node selector is refused"

# 3. Idempotency: the same request id is the same job.
step "Idempotency: the same request id is the same job."
RID="0$(python3 -I -c 'import random;print("".join(random.choice("0123456789ABCDEFGHJKMNPQRSTVWXYZ") for _ in range(25)))')"
A="$("$BIN" fleet operate preview --request-id "$RID")"; B="$("$BIN" fleet operate preview --request-id "$RID")"
show_cmd "tributary fleet operate preview --request-id $RID   (twice)"
note "first: $A"
note "second: $B"
[ "$A" = "$B" ] || fail "a repeated request id must return the same job ($A vs $B)"
"$BIN" fleet job-wait "$RID" --timeout 60s | grep -q '^done' || fail "the idempotent job must finish"

# 4. Cancel and retry: a cancelled job reports an error and refuses a retry; retrying a finished job is a no-op.
step "Cancel and retry: a cancelled job reports an error and refuses a retry; retrying a finished job is a no-op."
show_cmd "tributary fleet operate drain --label role=nobody; tributary fleet job-cancel <job>; tributary fleet job-retry <job>"
CJOB="$("$BIN" fleet operate drain --label role=nobody)"; CJOB="${CJOB##*/}"
"$BIN" fleet job-cancel "$CJOB" >/dev/null || fail "cancel"
"$BIN" fleet job-wait "$CJOB" --timeout 10s 2>/dev/null && fail "a cancelled job must report an error"
"$BIN" fleet job-retry "$CJOB" 2>/dev/null && fail "a cancelled job cannot be retried"
"$BIN" fleet job-retry "$DJOB" >/dev/null || fail "retrying a finished job is a no-op"
note "cancel accepted, wait reports an error, retry of a cancelled job refused, retry of a finished job is a no-op"

# 5. Retention: a prune job deletes finished jobs (and their results), never itself while running.
step "Retention: a prune job deletes finished jobs (and their results), never itself while running."
show_cmd "tributary fleet operate prune --retention 0s"
UJOB="$("$BIN" fleet operate prune --retention 0s)"; UJOB="${UJOB##*/}"
"$BIN" fleet job-wait "$UJOB" --timeout 60s | grep -q '^done' || fail "the prune job must finish"
"$BIN" fleet job-results "$UJOB" | tee "$WORK/prune.out" | grep -q 'detail="[1-9][0-9]* jobs removed"' || fail "the prune job reports how many jobs it removed"
note "prune result: $(head -1 "$WORK/prune.out" | cut -c1-200)"
LISTED="$("$BIN" fleet jobs)"
echo "$LISTED" | grep -q "job=$DJOB " && fail "a pruned job must be gone"
echo "$LISTED" | grep -q "job=$UJOB " || fail "the prune job itself is kept"
"$BIN" fleet job-results "$DJOB" | grep -q 'node=' && fail "a pruned job's results must be gone"

# 6. The control plane counts them (admin API by method and code, jobs by kind and outcome).
step "The control plane counts them (admin API by method and code, jobs by kind and outcome)."
LM="$(grep -o 'metrics=[0-9.:]*' "$WORK/leader.out" | head -1 | cut -d= -f2)"
[ -n "$LM" ] || fail "the leader prints its metrics address"
SCRAPE="$(curl -fsS "http://$LM/metrics")"
show_top "$LM"
note "leader metrics http://$LM/metrics (admin API by protocol, method and code; jobs by kind and outcome):"
echo "$SCRAPE" | grep -E '^tributary_(admin_requests|jobs_created|job_attempts)_total' | sed 's/^/    /' | head -12 | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
for series in 'tributary_admin_requests_total{protocol="grpc",method="/tributary.fleet.v1.JobService/CreateJob",code="Ok"}' \
  'tributary_admin_requests_total{protocol="rest",method="rest",code="200"}' \
  'tributary_jobs_created_total{kind="collect_diagnostics"}' 'tributary_jobs_created_total{kind="prune_jobs"}' \
  'tributary_job_attempts_total{outcome="ok"}'; do
  echo "$SCRAPE" | grep -qF "$series" || fail "the scrape lacks $series"
done
pass "node job result, control-plane job as an operation, idempotent request id, cancel, retry, retention, metrics"
