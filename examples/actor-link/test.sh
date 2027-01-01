#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Nodes talk as actors, real processes:
#   an edge node's actor sink sends batches to the center's actor source (PlexSpaces node gRPC);
#   the center is killed (kill -9); the edge keeps accepting and retrying; the center restarts on
#   the same address and every event arrives. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin actor-link "Nodes talk as actors: an edge node's actor sink sends batches to the center's actor source over node gRPC; the center is killed with kill -9, the edge keeps accepting and retrying, and every event arrives after the center returns."
EDGE=""; CENTER=""
trap 'for p in $EDGE $CENTER; do kill -9 "$p" 2>/dev/null || true; done' EXIT
N1=1000; N2=1500

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
EDGE_PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
# Per-host platform files (PlexSpaces release spec): identity, listen address, database, auth.
release() { # release NODE_ID PORT
  cat > "$WORK/$1.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: $1, listen_addr: "127.0.0.1:$2"}
runtime:
  db: {connection_string: "sqlite://$WORK/$1.db", auto_migrate: true}
  security: {disable_auth: true, mtls: {enable_mtls: false}}
YAML
}
release center "$PORT"
release edge "$EDGE_PORT"
cat > "$WORK/center.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: from_edge, actor: {}}]
sinks: [{id: file, file: {path: $WORK/out.ndjson}}]
pipelines: [{id: pass, outputs: [{sink: file}]}]
routes: [{source: from_edge, pipeline: pass}]
YAML
cat > "$WORK/edge.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: center, address: "http://127.0.0.1:$PORT"}]}
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: to_center
    retry: {initialBackoff: "0.05s", maxBackoff: "0.5s", maxAttempts: 100}
    circuitBreaker: {failureThreshold: 3, openFor: "1s"}
    actor: {peer: center, source: from_edge, ackTimeout: "2s"}
pipelines: [{id: pass, outputs: [{sink: to_center}]}]
routes: [{source: in, pipeline: pass}]
YAML

# start NAME CONFIG -> sets <NAME>_PID, <NAME>_OTLP (if any), <NAME>_METRICS from the startup lines
start() {
  local name="$1" cfg="$2"
  mkfifo "$WORK/$name.out"
  "$BIN" run --config "$cfg" --release-config "$WORK/$name.release.yaml" > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!
  exec 4< "$WORK/$name.out"
  local otlp="" metrics="" line
  while read -r line <&4; do
    case "$line" in
      *otlp_grpc=*) otlp="${line##*otlp_grpc=}";;
      *metrics=*)   metrics="${line##*metrics=}";;
      ready)        break;;
    esac
  done
  [ -n "$metrics" ] || fail "$name did not report its metrics address"
  note "$name up: ${otlp:+OTLP $otlp, }metrics http://$metrics/metrics, log $WORK/$name.err"
  eval "${name}_PID=$pid; ${name}_OTLP=$otlp; ${name}_METRICS=$metrics"
  rm -f "$WORK/$name.out"
}
metric() { curl -fsS "http://$1/metrics" | grep "^$2" | grep "$3" | awk '{print int($NF)}' | head -1; }

# 1. both up: events flow edge -> center as actor messages
step "both up: events flow edge -> center as actor messages"
show_cmd "tributary run --config center.yaml --release-config center.release.yaml; tributary run --config edge.yaml --release-config edge.release.yaml"
start center "$WORK/center.yaml"; CENTER=$center_PID
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
show_cmd "tributary send-test --endpoint http://$edge_OTLP --count $N1 --batch 100"
T0="$(now)"
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N1 --batch 100 --service demo | tee "$WORK/send1.out" | grep -q "sent $N1" || fail "send-test 1"
note "$(cat "$WORK/send1.out")"
sent() { [ "$(metric "$edge_METRICS" tributary_events_sent_total 'stage="sink:to_center"' || true)" = "$1" ]; }
wait_for "first $N1 events acknowledged by the center" sent $N1
# The center acknowledges once the batch is in its pipeline; kill it only after those events are on disk.
written() { [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null | tr -d ' ')" = "$1" ]; }
wait_for "the first $N1 events written by the center" written $N1
T1="$(now)"
note "edge metrics:"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped)_total|sink_retries_total'
note "center metrics:"
metrics_table "http://$center_METRICS/metrics" 'events_(received|sent|dropped)_total'
rate_line "events across the actor link" $N1 "$(python3 -I -c "print(max($T1-$T0,0.001))")"

# 2. the center dies hard; the edge keeps accepting
step "the center dies hard; the edge keeps accepting"
show_cmd "kill -9 <center pid>"
kill -9 "$CENTER"; wait "$CENTER" 2>/dev/null || true; CENTER=""
show_cmd "tributary send-test --endpoint http://$edge_OTLP --count $N2 --batch 100   # the center is down"
T2="$(now)"
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N2 --batch 100 --service demo | grep -q "sent $N2" || fail "send-test 2 (edge must accept while the center is down)"
retrying() { [ "$(metric "$edge_METRICS" tributary_sink_retries_total 'stage="sink:to_center"' || true)" -gt 0 ]; }
wait_for "the edge to start retrying" retrying
note "the edge accepted $N2 events while the center was down and is retrying:"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped)_total|sink_retries_total|sink_queued_events|circuit'

# 3. the center comes back on the same address; everything arrives
step "the center comes back on the same address; everything arrives"
show_cmd "tributary run --config center.yaml --release-config center.release.yaml   # same address"
start center "$WORK/center.yaml"; CENTER=$center_PID
wait_for "all $((N1 + N2)) events acknowledged" sent $((N1 + N2))
T3="$(now)"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped)_total|sink_retries_total'
rate_line "events delivered after the outage (retried)" $N2 "$(python3 -I -c "print(max($T3-$T2,0.001))")"

step "stop both nodes with SIGTERM and count the center's output"
kill -TERM "$EDGE" "$CENTER"; wait "$EDGE" "$CENTER" || fail "unclean exit"; EDGE=""; CENTER=""
LINES="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
[ "$LINES" = "$((N1 + N2))" ] || fail "center has $LINES events, want $((N1 + N2))"
note "output $WORK/out.ndjson has $LINES events; errors: the edge retried while the center was down, 0 events dropped"
pass "$((N1 + N2)) events crossed nodes as actor messages, across a kill -9 of the receiver"
