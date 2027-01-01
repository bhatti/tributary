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
. "$HERE/../lib.sh"
build_binary
ex_begin statsd "The StatsD source: counters (scaled by the sample rate), gauges and timers with tags arrive as metric events; an unsupported line is counted as invalid; received = sent + dropped."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/statsd/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8125|127.0.0.1:0|" -e "s|/tmp/tributary-statsd.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node"
show_cmd "tributary run --config examples/statsd/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
SD=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *statsd=*)  SD="${line##*statsd=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$SD" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "StatsD UDP $SD, metrics http://$METRICS/metrics, node log $WORK/stderr"
step "metrics before any datagram"
metrics_table "http://$METRICS/metrics"

step "send one UDP datagram with four StatsD lines (counter at sample rate 0.1, timer, gauge, and a set that is not supported)"
note "request: hits:3|c|@0.1|#env:prod  latency:320|ms  depth:12|g  users:5|s"
T0="$(now)"

python3 -I - "${SD%:*}" "${SD##*:}" <<'PY' || fail "could not send"
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.sendto(b"hits:3|c|@0.1|#env:prod\nlatency:320|ms\ndepth:12|g\nusers:5|s\n", (sys.argv[1], int(sys.argv[2])))
PY

for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 3 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
step "check the delivered metric events"
note "counter hits:3 at rate 0.1 is scaled to 30; the first line as delivered:"
head -1 "$WORK/out.ndjson" | show_json
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "metric event shape"
import json, sys
rows = {r["metric"]["name"]: r for r in map(json.loads, open(sys.argv[1]))}
assert set(rows) == {"hits", "latency", "depth"}, rows.keys()
assert rows["hits"]["metric"]["value"] == 30.0 and rows["hits"]["metric"]["kind"] == "counter"
assert rows["hits"]["attributes"]["env"] == "prod"
assert rows["latency"]["metric"]["unit"] == "ms"
PY

step "read the metrics: 4 lines in, 3 events out, 1 dropped as invalid"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:sd"')"
OUT="$(val tributary_events_sent_total 'stage="source:sd"')"
BAD="$(val tributary_events_dropped_total 'stage="source:sd"' 'reason="invalid"')"
[ "${IN%.*}" = 4 ] && [ "${OUT%.*}" = 3 ] && [ "${BAD%.*}" = 1 ] || fail "metrics in=$IN out=$OUT invalid=$BAD (want 4/3/1)"

rate_line "StatsD lines handled" 4 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "errors: 1 invalid line, counted with reason=invalid and not delivered"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "counter (rate-scaled), gauge and timer delivered as metric events, a set line counted invalid, counting rule balanced, clean drain"
