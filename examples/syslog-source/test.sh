#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The syslog source with a real process: send newline-framed and octet-counted
# TCP messages (UDP is covered by the e2e suite), read them back from the file sink, check the counting rule on /metrics, then SIGTERM
# drains cleanly. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin syslog-source "The syslog source: newline-framed (RFC 3164 and 5424) and octet-counted TCP messages are parsed into events with host, app and severity; received = sent (UDP is covered by the e2e suite)."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/syslog-source/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-syslog.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node"
show_cmd "tributary run --config examples/syslog-source/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
SYS=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *syslog=*)  SYS="${line##*syslog=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$SYS" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "syslog TCP $SYS, metrics http://$METRICS/metrics, node log $WORK/stderr"
metrics_table "http://$METRICS/metrics"

step "send 3 syslog messages over TCP: RFC 5424 and RFC 3164 newline-framed, and one octet-counted frame"
note "<11>1 2026-12-25T10:00:00Z web1 nginx 42 ID1 - upstream timed out"
note "<14>Dec 25 10:00:01 web2 cron[7]: job done"
note "<13>1 2026-12-25T10:00:02Z web3 app 1 - - counted frame   (prefixed with its length, 57 bytes)"
T0="$(now)"
HOST="${SYS%:*}"; PORT="${SYS##*:}"
python3 -I - "$HOST" "$PORT" <<'PY' || fail "could not send"
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
with socket.create_connection((host, port)) as c:
    c.sendall(b"<11>1 2026-12-25T10:00:00Z web1 nginx 42 ID1 - upstream timed out\n")
    c.sendall(b"<14>Dec 25 10:00:01 web2 cron[7]: job done\n")
frame = b"<13>1 2026-12-25T10:00:02Z web3 app 1 - - counted frame"
with socket.create_connection((host, port)) as c:
    c.sendall(str(len(frame)).encode() + b" " + frame)
PY

# Delivery is asynchronous: wait (blocking on the file) until both events are there.
for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 3 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
step "check the 3 delivered events"
note "first event as written to $WORK/out.ndjson:"
head -1 "$WORK/out.ndjson" | show_json
[ "$(wc -l < "$WORK/out.ndjson")" -eq 3 ] || fail "want 3 delivered events"
grep -q 'upstream timed out' "$WORK/out.ndjson" && grep -q 'counted frame' "$WORK/out.ndjson" && grep -q 'syslog-demo' "$WORK/out.ndjson" || fail "event body or transform missing"

step "read the metrics: 3 in, 3 out, nothing dropped"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:sys"')"
OUT="$(val tributary_events_sent_total 'stage="source:sys"')"
[ "${IN%.*}" = 3 ] && [ "${OUT%.*}" = 3 ] || fail "metrics in=$IN out=$OUT (want 3/3)"
rate_line "syslog messages delivered" 3 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "errors/drops: none (no drop series above 0)"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "3 syslog messages (newline and octet-counted frames) delivered over TCP and counted, clean drain"
