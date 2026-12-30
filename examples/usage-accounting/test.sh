#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Usage counters with a real process: events enter through one source and leave through two sinks;
# the byte counters for the source and the archive sink agree, the alerts sink (errors only) is
# smaller, events agree with what was sent, and the recording rules and the `usage report`
# command exist. Waits on conditions, never on sleeps.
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
  -e "s|/tmp/tributary-usage-archive.ndjson|$WORK/archive.ndjson|" -e "s|/tmp/tributary-usage-alerts.ndjson|$WORK/alerts.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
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
for i in range(200):
    print(json.dumps({"message": "event number %d with some text to give it a size" % i, "level": "error" if i % 4 == 0 else "info"}))' \
  | curl -fsS -o /dev/null -X POST -H 'content-type: application/x-ndjson' --data-binary @- "http://$HTTP/v1/events"

count() { if [ -f "$1" ]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
for _ in $(seq 1 600); do
  [ "$(count "$WORK/archive.ndjson")" -ge 200 ] && [ "$(count "$WORK/alerts.ndjson")" -ge 50 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
# Counters are updated just after the write; wait until the sink bytes are visible.
for _ in $(seq 1 600); do
  M="$(curl -fsS "http://$METRICS/metrics")"
  echo "$M" | grep -q '^tributary_bytes_sent_total{stage="sink:alerts"}' && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
SRC="$(val tributary_bytes_received_total 'stage="source:web"')"
ARC="$(val tributary_bytes_sent_total 'stage="sink:archive"')"
ALT="$(val tributary_bytes_sent_total 'stage="sink:alerts"')"
SRC_EV="$(val tributary_events_received_total 'stage="source:web"')"
ALT_EV="$(val tributary_events_sent_total 'stage="sink:alerts"')"
python3 -I - "$SRC" "$ARC" "$ALT" "$SRC_EV" "$ALT_EV" <<'PY' || fail "usage counters disagree: source=$SRC archive=$ARC alerts=$ALT events=$SRC_EV/$ALT_EV"
import sys
src, arc, alt, sev, aev = (float(x) for x in sys.argv[1:6])
assert sev == 200 and aev == 50, (sev, aev)
assert src > 200 * 40, src
assert abs(src - arc) <= 128, (src, arc)       # same events, same measure, a few bytes of batch ids
assert 0 < alt < arc / 2, (alt, arc)           # a quarter of the events
PY

grep -q 'tributary_bytes_received_total' "$ROOT/deploy/observability/usage-rules.yaml" || fail "usage recording rules missing"
"$BIN" usage report --help | grep -q -- '--prometheus' || fail "usage report command missing"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS usage-accounting: 200 events in (source $SRC B), archive $ARC B, alerts $ALT B (50 events), counters agree"
