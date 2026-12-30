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
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8088|127.0.0.1:0|" \
  -e "s|/tmp/tributary-archive.ndjson|$WORK/archive.ndjson|" -e "s|/tmp/tributary-alerts.ndjson|$WORK/alerts.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
"$BIN" validate --config "$WORK/run.yaml" | grep -q '^OK' || fail "config rejected"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
HTTP=""; METRICS=""
while read -r line <&3; do
  case "$line" in
    *http=*)    HTTP="${line##*http=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$HTTP" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"

python3 -I -c '
import json
for i in range(30):
    print(json.dumps({"message": "m%d" % i, "level": "error" if i % 3 == 0 else "info"}))' \
  | curl -fsS -o /dev/null -X POST -H 'content-type: application/x-ndjson' --data-binary @- "http://$HTTP/v1/events"

count() { if [ -f "$1" ]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
for _ in $(seq 1 600); do
  [ "$(count "$WORK/archive.ndjson")" -ge 30 ] && [ "$(count "$WORK/alerts.ndjson")" -ge 10 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ "$(count "$WORK/archive.ndjson")" = 30 ] || fail "archive: want 30, got $(count "$WORK/archive.ndjson")"
[ "$(count "$WORK/alerts.ndjson")" = 10 ] || fail "alerts: want 10, got $(count "$WORK/alerts.ndjson")"
python3 -I - "$WORK/alerts.ndjson" <<'PY' || fail "alerts must hold errors only"
import json, sys
assert all(json.loads(l)["severity_number"] >= 17 for l in open(sys.argv[1]))
PY

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="pipeline:main"')"; OUT="$(val tributary_events_sent_total 'stage="pipeline:main"')"
[ "${IN%.*}" = 40 ] && [ "${OUT%.*}" = 40 ] || fail "pipeline in=$IN out=$OUT (want 40/40: 30 events + 10 extra copies)"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS fan-out: 30 events to the archive, 10 errors also to alerts, counting rule balanced (40 in, 40 out)"
