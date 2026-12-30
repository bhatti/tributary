#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The StatsD source with a real process: counters (scaled by the sample rate), gauges and timers
# with tags arrive as metric events, an unsupported line is counted as invalid, the counting rule
# balances, SIGTERM drains cleanly. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8125|127.0.0.1:0|" -e "s|/tmp/tributary-statsd.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
SD=""; METRICS=""
while read -r line <&3; do
  case "$line" in
    *statsd=*)  SD="${line##*statsd=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$SD" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"

python3 -I - "${SD%:*}" "${SD##*:}" <<'PY' || fail "could not send"
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.sendto(b"hits:3|c|@0.1|#env:prod\nlatency:320|ms\ndepth:12|g\nusers:5|s\n", (sys.argv[1], int(sys.argv[2])))
PY

for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 3 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "metric event shape"
import json, sys
rows = {r["metric"]["name"]: r for r in map(json.loads, open(sys.argv[1]))}
assert set(rows) == {"hits", "latency", "depth"}, rows.keys()
assert rows["hits"]["metric"]["value"] == 30.0 and rows["hits"]["metric"]["kind"] == "counter"
assert rows["hits"]["attributes"]["env"] == "prod"
assert rows["latency"]["metric"]["unit"] == "ms"
PY

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:sd"')"
OUT="$(val tributary_events_sent_total 'stage="source:sd"')"
BAD="$(val tributary_events_dropped_total 'stage="source:sd"' 'reason="invalid"')"
[ "${IN%.*}" = 4 ] && [ "${OUT%.*}" = 3 ] && [ "${BAD%.*}" = 1 ] || fail "metrics in=$IN out=$OUT invalid=$BAD (want 4/3/1)"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS statsd: counter (rate-scaled), gauge and timer delivered as metric events, a set line counted invalid, counting rule balanced, clean drain"
