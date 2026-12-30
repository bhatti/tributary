#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# File tail with a real process and a real crash: follow a log file, kill -9 the node while it is
# reading, append more lines, restart on the same state directory, and check that every line
# arrived (duplicates are allowed, a missing line is not). Then a rotation (rename) is followed.
# Waits on conditions (bounded polling), never on fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
PID=""
trap 'rm -rf "$WORK"; [ -n "$PID" ] && kill -9 "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
mkdir "$WORK/logs"
N1=20000; N2=1000

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"
sed -e "s|/tmp/tributary-tail-state|$WORK/state|" -e "s|/tmp/tributary-tail-queue.db|$WORK/queue.db|" \
    -e "s|/tmp/tributary-tail.ndjson|$WORK/out.ndjson|" -e "s|/tmp/tributary-tail/|$WORK/logs/|" \
    -e "s|127.0.0.1:9464|127.0.0.1:0|" "$HERE/config.yaml" > "$WORK/run.yaml"

start() {
  rm -f "$WORK/stdout"; mkfifo "$WORK/stdout"
  "$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2>> "$WORK/stderr" &
  PID=$!
  exec 3< "$WORK/stdout"
  METRICS=""
  local line
  while read -r line <&3; do
    case "$line" in
      *metrics=*) METRICS="${line##*metrics=}";;
      ready)      break;;
    esac
  done
  [ -n "$METRICS" ] || fail "node did not report its metrics address"
}
wait_for() { # wait_for DESC CMD... ; bounded polling of a condition
  local desc="$1"; shift
  for _ in $(seq 1 1200); do "$@" && return 0; python3 -I -c 'import select; select.select([], [], [], 0.05)'; done
  fail "timed out waiting for: $desc"
}
distinct() { grep -o 'line-[0-9]*' "$WORK/out.ndjson" 2>/dev/null | sort -u | wc -l | tr -d ' '; }
some_in() { [ "$(curl -fsS "http://$METRICS/metrics" | grep '^tributary_events_received_total' | grep 'stage="source:logs"' | awk '{print int($NF)}' | head -1)" -gt 0 ] 2>/dev/null; }

python3 -I -c "
import sys
with open('$WORK/logs/app.log', 'w') as f:
    for i in range(1, $N1 + 1): f.write('line-%d\n' % i)"

# 1. read, then crash while reading
start
wait_for "the source delivered something" some_in
kill -9 "$PID"; wait "$PID" 2>/dev/null || true; PID=""
[ -s "$WORK/state/logs.tail" ] || fail "no checkpoint was written before the crash"

# 2. more lines while the node is down, restart on the same state
python3 -I -c "
with open('$WORK/logs/app.log', 'a') as f:
    for i in range($N1 + 1, $N1 + $N2 + 1): f.write('line-%d\n' % i)"
start
all_there() { [ "$(distinct)" = "$((N1 + N2))" ]; }
wait_for "all $((N1 + N2)) lines delivered after the crash" all_there

# 3. rotation: rename the file (no pattern matches its new name), append to it, start a new one
mv "$WORK/logs/app.log" "$WORK/logs/app.old"
echo "line-rotated-old" >> "$WORK/logs/app.old"
echo "line-rotated-new" > "$WORK/logs/app.log"
rotated() { grep -q 'line-rotated-old' "$WORK/out.ndjson" && grep -q 'line-rotated-new' "$WORK/out.ndjson"; }
wait_for "both sides of the rotation delivered" rotated

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"; PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS file-tail: $((N1 + N2)) lines survived kill -9 mid-read (none missing), and a rotation was followed on both sides"
