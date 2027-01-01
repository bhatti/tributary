#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Pipeline outputs with a real process: every event goes to the archive sink, errors also go to
# the alerts sink, and the counting rule holds with each extra copy counted at the pipeline stage.
# Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin fan-out "One pipeline with two outputs: every event goes to the archive sink, errors also go to the alerts sink; each extra copy is counted at the pipeline stage (40 out for 30 in)."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8088|127.0.0.1:0|" \
  -e "s|/tmp/tributary-archive.ndjson|$WORK/archive.ndjson|" -e "s|/tmp/tributary-alerts.ndjson|$WORK/alerts.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
show_cmd "tributary validate --config examples/fan-out/config.yaml"
"$BIN" validate --config "$WORK/run.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"

step "start the node"
show_cmd "tributary run --config examples/fan-out/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
HTTP=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *http=*)    HTTP="${line##*http=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$HTTP" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "HTTP source $HTTP, metrics http://$METRICS/metrics, node log $WORK/stderr"
step "metrics before any event"
metrics_table "http://$METRICS/metrics"

step "send 30 events over HTTP: every third one has level=error"
show_cmd "curl -X POST -H 'content-type: application/x-ndjson' --data-binary @events.ndjson http://$HTTP/v1/events"
python3 -I -c '
import json
for i in range(30):
    print(json.dumps({"message": "m%d" % i, "level": "error" if i % 3 == 0 else "info"}))' > "$WORK/events.ndjson"
note "request body (first 2 of 30 lines): $(head -2 "$WORK/events.ndjson" | tr '\n' ' ')"
T0="$(now)"
curl -fsS -o /dev/null -w '  <- response: HTTP %{http_code}\n' -X POST -H 'content-type: application/x-ndjson' --data-binary @"$WORK/events.ndjson" "http://$HTTP/v1/events" | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }

count() { if [ -f "$1" ]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
for _ in $(seq 1 600); do
  [ "$(count "$WORK/archive.ndjson")" -ge 30 ] && [ "$(count "$WORK/alerts.ndjson")" -ge 10 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
step "check both outputs"
note "archive.ndjson: $(count "$WORK/archive.ndjson") lines; alerts.ndjson: $(count "$WORK/alerts.ndjson") lines"
[ "$(count "$WORK/archive.ndjson")" = 30 ] || fail "archive: want 30, got $(count "$WORK/archive.ndjson")"
[ "$(count "$WORK/alerts.ndjson")" = 10 ] || fail "alerts: want 10, got $(count "$WORK/alerts.ndjson")"
note "first alert:"
head -1 "$WORK/alerts.ndjson" | show_json
python3 -I - "$WORK/alerts.ndjson" <<'PY' || fail "alerts must hold errors only"
import json, sys
assert all(json.loads(l)["severity_number"] >= 17 for l in open(sys.argv[1]))
PY

step "read the metrics: the pipeline counts each extra copy, so 30 events in give 40 out"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="pipeline:main"')"; OUT="$(val tributary_events_sent_total 'stage="pipeline:main"')"
[ "${IN%.*}" = 40 ] && [ "${OUT%.*}" = 40 ] || fail "pipeline in=$IN out=$OUT (want 40/40: 30 events + 10 extra copies)"
rate_line "30 events fanned out to 2 sinks (40 deliveries)" 40 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
if echo "$M" | grep '^tributary_events_dropped_total' | grep -qv ' 0$'; then fail "events were dropped"; fi
note "dropped events: none (checked tributary_events_dropped_total)"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "30 events to the archive, 10 errors also to alerts, counting rule balanced (40 in, 40 out)"
