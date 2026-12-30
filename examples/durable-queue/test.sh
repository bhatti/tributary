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
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
EDGE=""; CENTER=""
trap 'rm -rf "$WORK"; for p in $EDGE $CENTER; do kill -9 "$p" 2>/dev/null || true; done' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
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
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N --batch 100 --service demo | grep -q "sent $N" || fail "send-test"
queued() { [ "$(metric "$edge_METRICS" tributary_events_received_total 'stage="sink:upstream"' || true)" = "$N" ]; }
wait_for "all $N events queued at the edge sink" queued

# 2. crash the edge (no graceful shutdown)
kill -9 "$EDGE"; wait "$EDGE" 2>/dev/null || true; EDGE=""
[ -s "$WORK/queue.db" ] || fail "queue file missing after crash"

# 3. bring the downstream up, restart the edge on the same queue
start center "$WORK/center.yaml"; CENTER=$center_PID
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
delivered() { [ "$(metric "$center_METRICS" tributary_events_sent_total 'stage="sink:file"' || true)" = "$N" ]; }
wait_for "all $N events delivered downstream" delivered
RECOVERED="$(metric "$edge_METRICS" tributary_events_recovered_total 'stage="sink:upstream"')"
[ "$RECOVERED" = "$N" ] || fail "edge reports $RECOVERED recovered events, want $N"

# 4. stop both cleanly; check the output
kill -TERM "$EDGE" "$CENTER"; wait "$EDGE" "$CENTER" || fail "unclean exit"; EDGE=""; CENTER=""
LINES="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
[ "$LINES" = "$N" ] || fail "downstream has $LINES events, want $N"
[ ! -s "$WORK/dead.ndjson" ] || fail "events were dead-lettered"
echo "PASS durable-queue: $N events survived kill -9 of the edge and arrived after restart"
