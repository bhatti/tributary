#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Dead-letter inspection and replay, real processes:
#   an edge node whose upstream is down gives up on 50 events -> they land in the dead-letter file
#   -> dlq summary counts them -> a healthy receiver starts -> dlq replay delivers them intact.
# Waits on conditions (bounded polling of a metric), never on fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin dlq "Dead-letter inspection and replay: an edge node whose upstream is down gives up on 50 events after 2 attempts, they land in the dead-letter file, dlq summary counts them, a healthy receiver starts, dlq replay delivers them intact."
PIDS=""
trap 'for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done' EXIT
N=50

DEAD="127.0.0.1:$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
cat > "$WORK/edge.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: up
    deadLetterPath: $WORK/dead.ndjson
    retry: {initialBackoff: "0.01s", maxBackoff: "0.05s", maxAttempts: 2}
    otlpGrpc: {endpoint: "http://$DEAD"}
pipelines: [{id: p, outputs: [{sink: up}], transforms: [{vrl: {source: '.attributes.checked = true'}}]}]
routes: [{source: in, pipeline: p}]
telemetry: {metricsListen: "127.0.0.1:0"}
YAML
cat > "$WORK/center.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: f, file: {path: $WORK/out.ndjson}}]
pipelines: [{id: p, outputs: [{sink: f}]}]
routes: [{source: in, pipeline: p}]
telemetry: {metricsListen: "127.0.0.1:0"}
YAML

start() { # start NAME CONFIG -> NAME_PID NAME_OTLP NAME_METRICS
  local name="$1" cfg="$2"
  mkfifo "$WORK/$name.out"
  "$BIN" run --config "$cfg" > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!; PIDS="$PIDS $pid"
  exec 4< "$WORK/$name.out"
  local otlp="" metrics="" line
  while read -r line <&4; do
    case "$line" in
      *otlp_grpc=*) otlp="${line##*otlp_grpc=}";;
      *metrics=*)   metrics="${line##*metrics=}";;
      ready)        break;;
    esac
  done
  [ -n "$otlp" ] && [ -n "$metrics" ] || fail "$name did not report its addresses"
  eval "${name}_PID=$pid; ${name}_OTLP=$otlp; ${name}_METRICS=$metrics"
}
metric() { curl -fsS "http://$1/metrics" | grep "^$2" | grep "$3" | awk '{print int($NF)}' | head -1; }

step "start the edge: its only sink points at $DEAD, where nothing listens; 2 attempts, then dead letter"
show_cmd "tributary run --config $WORK/edge.yaml"
start edge "$WORK/edge.yaml"
note "edge OTLP $edge_OTLP, metrics http://$edge_METRICS/metrics, log $WORK/edge.err"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped|dead_lettered)_total'
step "send $N events to the edge"
show_cmd "tributary send-test --endpoint http://$edge_OTLP --count $N --batch 10"
T0="$(now)"
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N --batch 10 --service demo | grep -q "sent $N" || fail "send-test"
gave_up() { [ "$(metric "$edge_METRICS" tributary_events_dead_lettered_total 'stage="sink:up"' || true)" = "$N" ]; }
for _ in $(seq 1 20000); do gave_up && break; done
gave_up || fail "events were not dead-lettered"
T1="$(now)"
step "the edge gave up: read its metrics"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped|dead_lettered)_total'
rate_line "events dead-lettered" $N "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "errors: all $N events failed delivery and are in $WORK/dead.ndjson, none lost"
kill -TERM "$edge_PID"; wait "$edge_PID" || fail "edge unclean exit"

step "inspect the dead-letter file"
show_cmd "tributary dlq summary $WORK/dead.ndjson"
SUMMARY="$("$BIN" dlq summary "$WORK/dead.ndjson")"
note "$SUMMARY"
echo "$SUMMARY" | grep -q "^$N dead-lettered events" || fail "summary: $SUMMARY"
echo "$SUMMARY" | grep -q "sink:up" || fail "summary does not name the stage"

step "start a healthy receiver and replay the dead letters into it"
start center "$WORK/center.yaml"
note "receiver OTLP $center_OTLP, metrics http://$center_METRICS/metrics"
show_cmd "tributary dlq replay $WORK/dead.ndjson --endpoint http://$center_OTLP --batch 20"
"$BIN" dlq replay "$WORK/dead.ndjson" --endpoint "http://$center_OTLP" --batch 20 | tee "$WORK/replay.out" | grep -q "replayed $N of $N" || fail "replay"
note "$(cat "$WORK/replay.out")"
metrics_table "http://$center_METRICS/metrics" 'events_(received|sent|dropped)_total'
kill -TERM "$center_PID"; wait "$center_PID" || fail "center unclean exit"

step "check the replayed events are intact (the edge's transform and resource survived)"
head -1 "$WORK/out.ndjson" | show_json
python3 -I - "$WORK/out.ndjson" "$N" <<'PY' || fail "replayed content"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert len(rows) == int(sys.argv[2]), len(rows)
assert all(r["attributes"]["checked"] is True for r in rows), "the edge's transformation survived"
assert all(r["resource"]["service.name"] == "demo" for r in rows)
assert sorted(r["severity_number"] for r in rows)[0] == 5
PY
pass "$N events dead-lettered, summarised, and replayed intact"
