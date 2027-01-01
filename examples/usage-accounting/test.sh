#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Usage accounting, real processes: a leader and a worker; the worker counts what it receives and
# sends in closed windows (2 seconds here, 60 by default), keeps them in a durable spool and
# delivers them to the leader, which stores each window under the time the worker measured it.
# The leader is killed (kill -9) while events keep arriving, then restarted: every window arrives
# in its own time slot, none is filed under "now", and the totals equal the events sent. Waits on
# conditions, never on fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/../lib.sh"
build_binary
ex_begin usage-accounting "Per-window usage: a worker counts events and bytes, spools closed windows, a killed leader comes back and every window lands in its own time slot; totals equal what was sent."
LEADER=""; AGENT=""
trap 'for p in $AGENT $LEADER; do kill -9 "$p" 2>/dev/null || true; done' EXIT

PORT="$(free_port)"; AGENT_PORT="$(free_port)"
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
cat > "$WORK/leader.yaml" <<YAML
capabilities: [CAPABILITY_CONTROL]
YAML
# usage.windowSeconds shortens the window for the demo; the default is 60.
cat > "$WORK/agent.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: leader, address: "http://127.0.0.1:$PORT"}]}
telemetry: {metricsListen: "127.0.0.1:0"}
usage: {windowSeconds: 2}
YAML

start_leader() {
  "$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
  LEADER=$!
  wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
}
agent_otlp() { grep -o 'source=in otlp_grpc=.*' "$WORK/agent.out" | tail -1 | sed 's/.*otlp_grpc=//'; }
agent_serving() { [ -n "$(agent_otlp)" ]; }
agent_metrics() { grep -o 'metrics=[0-9.:]*' "$WORK/agent.out" | head -1 | sed 's/metrics=//'; }
# metric NAME: the sum of a series of the agent over its labels (0 when it does not exist yet).
metric() { curl -fsS "http://$(agent_metrics)/metrics" | awk -v n="$1" 'index($0, n) == 1 && $0 !~ /^#/ { s += $NF } END { printf "%d\n", s }'; }
lines() { [ -f "$OUT" ] && [ "$(wc -l < "$OUT" | tr -d ' ')" = "$1" ]; }
send() { "$BIN" send-test --endpoint "http://$(agent_otlp)" --count "$1" --batch 100 --service demo | grep -q "sent $1" || fail "send-test $1"; }
epoch() { python3 -I -c 'import time; print(int(time.time()))'; }
iso() { python3 -I -c 'import sys, datetime; print(datetime.datetime.fromtimestamp(int(sys.argv[1]), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))' "$1"; }
after() { [ "$(epoch)" -ge "$1" ]; }
# report FROM TO COLUMNS: the usage report, rows only (the leader's answer, read with a viewer token).
report() { TRIBUTARY_ADMIN_TOKEN="$VIEWER" "$BIN" usage report --from "$1" --to "$2" --group-by "$3"; }
events() { report "$2" "$3" kind | awk -v k="$1" '$1 == k { print $2 }'; }
show_text() { if [ "$QUIET" = 1 ]; then cat > /dev/null; else sed 's/^/    /'; fi; }

# 1. a leader, a worker enrolled in group edge.
step "start the leader and a worker (leader log $WORK/leader.err, worker log $WORK/agent.err)"
# The first tokens are signed with the node's key file; everything else goes through the API.
export TRIBUTARY_ADMIN_TOKEN="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role admin --subject example --ttl 1h)"
VIEWER="$("$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role viewer --subject viewer --ttl 1h)"
start_leader
TOKEN="$("$BIN" fleet token-create --label role=edge --ttl 1h)"
"$BIN" fleet apply --fragment "$WORK/fragment.yaml" --group "$WORK/group.yaml" > /dev/null
: > "$WORK/agent.out"
"$BIN" run --config "$WORK/agent.yaml" --release-config "$WORK/agent.release.yaml" --leader leader --state-dir "$WORK/state" --enroll-token "$TOKEN" > "$WORK/agent.out" 2> "$WORK/agent.err" &
AGENT=$!
wait_for "the worker to apply its granted config" agent_serving
note "worker OTLP at $(agent_otlp), metrics http://$(agent_metrics)/metrics"
note "watch it yourself: tail -f $WORK/agent.err   and   curl -s http://$(agent_metrics)/metrics | grep tributary_usage"
START="$(( $(epoch) - 60 ))"

# 2. events flow; closed windows are delivered while the leader is up.
step "send 500 events; the worker closes a 2 second window and the leader stores it"
show_cmd "tributary send-test --endpoint http://$(agent_otlp) --count 500"
send 500
wait_for "500 events written" lines 500
acked_some() { [ "$(metric tributary_usage_windows_acked_total)" -ge 1 ]; }
wait_for "the first window to be acknowledged by the leader" acked_some
metrics_table "http://$(agent_metrics)/metrics" "tributary_usage_|events_(received|sent)_total"

# 3. the leader dies hard while events keep arriving.
step "kill -9 the leader and keep sending: the worker keeps counting and spools its windows"
kill -9 "$LEADER"; wait "$LEADER" 2>/dev/null || true; LEADER=""
ACKED_AT_KILL="$(metric tributary_usage_windows_acked_total)"
CLOSED_AT_KILL="$(metric tributary_usage_windows_closed_total)"
send 300
wait_for "800 events written while the leader is down" lines 800
T_SENT="$(epoch)"
closed_more() { [ "$(metric tributary_usage_windows_closed_total)" -gt "$CLOSED_AT_KILL" ]; }
wait_for "a window to close while the leader is down" closed_more
[ "$(metric tributary_usage_windows_acked_total)" -le "$((ACKED_AT_KILL + 1))" ] || fail "a window was acknowledged while the leader was dead"
note "windows closed: $(metric tributary_usage_windows_closed_total), acknowledged: $(metric tributary_usage_windows_acked_total) (the rest wait in the worker's spool)"
wait_for "the outage to be a few windows long" after "$((T_SENT + 4))"

# 4. the leader returns; the spool drains.
step "restart the leader: the worker delivers the spooled windows"
start_leader
T_RESTART="$(epoch)"
drained() { [ "$(metric tributary_usage_windows_acked_total)" -ge "$(metric tributary_usage_windows_closed_total)" ]; }
wait_for "every closed window to be acknowledged" drained
note "spool age after catching up: $(metric tributary_usage_spool_age_seconds) s"
wait_for "the clock to move past the restart" after "$((T_RESTART + 4))"
send 200
wait_for "1000 events written" lines 1000

# 5. the numbers: the leader's report equals what was sent, window by window.
step "read the usage back from the leader (tributary usage report)"
FUTURE="$(iso "$(( $(epoch) + 3600 ))")"
FROM="$(iso "$START")"
both_complete() { [ "$(events received "$FROM" "$FUTURE")" = 1000 ] && [ "$(events sent "$FROM" "$FUTURE")" = 1000 ]; }
wait_for "the report to show all 1000 events received and sent" both_complete
show_cmd "tributary usage report --from $FROM --to now+1h --group-by window,kind"
report "$FROM" "$FUTURE" window,kind > "$WORK/per-window.txt"; show_text < "$WORK/per-window.txt"
show_cmd "tributary usage report --group-by stage,kind"
report "$FROM" "$FUTURE" stage,kind > "$WORK/per-stage.txt"; show_text < "$WORK/per-stage.txt"

BEFORE_RESTART="$(iso "$T_RESTART")"
assert_eq "$(events received "$FROM" "$BEFORE_RESTART")" 800 "events in windows that closed before the restart (nothing is filed under the restart time)"
assert_eq "$(events received "$(iso "$T_RESTART")" "$FUTURE")" 200 "events in windows after the restart"
# The windows closed during the outage were acknowledged only after the restart.
DELIVERED_LATE="$(( $(metric tributary_usage_windows_acked_total) - ACKED_AT_KILL ))"
[ "$DELIVERED_LATE" -ge 2 ] || fail "no window was delivered from the spool after the restart"
assert_eq "$(events sent "$FROM" "$FUTURE")" 1000 "events delivered by the sink"
metrics_table "http://$(agent_metrics)/metrics" "tributary_usage_"

kill -TERM "$AGENT" "$LEADER"; wait "$AGENT" "$LEADER" || fail "unclean exit"; AGENT=""; LEADER=""
pass "1000 events counted and delivered; $DELIVERED_LATE windows waited in the spool while the leader was down and arrived in their own time slots"
