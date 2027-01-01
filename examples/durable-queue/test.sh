#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Crash test for the durable sink queue, no mocks:
#   edge node (queue on disk) with its downstream DOWN -> send events -> kill -9 the edge
#   -> start the downstream -> restart the edge on the same queue file
#   -> every event arrives downstream; nothing was dead-lettered.
# Waits on conditions (bounded polling of a metric), never on fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin durable-queue "Crash test for the durable sink queue: an edge node (queue on disk) with its downstream down accepts 2000 events, is killed with kill -9, restarts on the same queue file, and every event arrives downstream."
EDGE=""; CENTER=""
trap 'for p in $EDGE $CENTER; do kill -9 "$p" 2>/dev/null || true; done' EXIT
N=2000

UPSTREAM="127.0.0.1:$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
sed -e "s|QUEUE_PATH|$WORK/queue.db|" -e "s|DEAD_LETTER_PATH|$WORK/dead.ndjson|" -e "s|UPSTREAM|$UPSTREAM|" "$HERE/edge.yaml" > "$WORK/edge.yaml"
sed -e "s|UPSTREAM|$UPSTREAM|" -e "s|OUT_PATH|$WORK/out.ndjson|" "$HERE/center.yaml" > "$WORK/center.yaml"

# start NAME CONFIG -> sets <NAME>_PID, <NAME>_OTLP, <NAME>_METRICS from the node's startup lines
start() {
  local name="$1" cfg="$2"
  mkfifo "$WORK/$name.out"
  "$BIN" run --config "$cfg" > "$WORK/$name.out" 2> "$WORK/$name.err" &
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
  [ -n "$otlp" ] && [ -n "$metrics" ] || fail "$name did not report its addresses"
  eval "${name}_PID=$pid; ${name}_OTLP=$otlp; ${name}_METRICS=$metrics"
  rm -f "$WORK/$name.out"
}
metric() { curl -fsS "http://$1/metrics" | grep "^$2" | grep "$3" | awk '{print int($NF)}' | head -1; }
wait_for() { # wait_for DESC CMD... ; bounded polling of a condition
  local desc="$1"; shift
  for _ in $(seq 1 20000); do "$@" && return 0; done
  fail "timed out waiting for: $desc"
}

# 1. edge up, downstream down: events are accepted and queued on disk
step "edge up, downstream down: events are accepted and queued on disk"
show_cmd "tributary run --config $WORK/edge.yaml   # queue at $WORK/queue.db, upstream $UPSTREAM is down"
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
note "edge OTLP $edge_OTLP, metrics http://$edge_METRICS/metrics, log $WORK/edge.err"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped|recovered)_total|sink_queued_events'
show_cmd "tributary send-test --endpoint http://$edge_OTLP --count $N --batch 100"
T0="$(now)"
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N --batch 100 --service demo | grep -q "sent $N" || fail "send-test"
queued() { [ "$(metric "$edge_METRICS" tributary_events_received_total 'stage="sink:upstream"' || true)" = "$N" ]; }
wait_for "all $N events queued at the edge sink" queued
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped|recovered)_total|sink_queued_events'
note "queue file: $(du -k "$WORK/queue.db" | cut -f1) KiB at $WORK/queue.db"

# 2. crash the edge (no graceful shutdown)
step "crash the edge (no graceful shutdown)"
show_cmd "kill -9 <edge pid>"
kill -9 "$EDGE"; wait "$EDGE" 2>/dev/null || true; EDGE=""
[ -s "$WORK/queue.db" ] || fail "queue file missing after crash"

# 3. bring the downstream up, restart the edge on the same queue
step "bring the downstream up, restart the edge on the same queue"
show_cmd "tributary run --config $WORK/center.yaml; tributary run --config $WORK/edge.yaml   # same queue file"
start center "$WORK/center.yaml"; CENTER=$center_PID
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
delivered() { [ "$(metric "$center_METRICS" tributary_events_sent_total 'stage="sink:file"' || true)" = "$N" ]; }
wait_for "all $N events delivered downstream" delivered
RECOVERED="$(metric "$edge_METRICS" tributary_events_recovered_total 'stage="sink:upstream"')"
T1="$(now)"
metrics_table "http://$edge_METRICS/metrics" 'events_(received|sent|dropped|recovered)_total|sink_queued_events'
metrics_table "http://$center_METRICS/metrics" 'events_(received|sent|dropped)_total'
rate_line "events recovered from disk and delivered" $N "$(python3 -I -c "print(max($T1-$T0,0.001))")"
[ "$RECOVERED" = "$N" ] || fail "edge reports $RECOVERED recovered events, want $N"

# 4. stop both cleanly; check the output
step "stop both cleanly; check the output"
kill -TERM "$EDGE" "$CENTER"; wait "$EDGE" "$CENTER" || fail "unclean exit"; EDGE=""; CENTER=""
LINES="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
[ "$LINES" = "$N" ] || fail "downstream has $LINES events, want $N"
note "dead-letter file: empty (nothing given up on); output $WORK/out.ndjson has $LINES lines"
[ ! -s "$WORK/dead.ndjson" ] || fail "events were dead-lettered"
pass "$N events survived kill -9 of the edge and arrived after restart"
