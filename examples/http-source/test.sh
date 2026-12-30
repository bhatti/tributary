#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The HTTP source with a real process: POST JSON lines, read them back from the file sink, check
# the counting rule on /metrics (a line that is not JSON is counted as invalid), see the 400 for
# a body with nothing usable, then SIGTERM drains cleanly. Waits on conditions, never on sleeps.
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
sed -e "s|127.0.0.1:8088|127.0.0.1:0|" -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-http.ndjson|$WORK/out.ndjson|" \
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

CODE="$(printf '%s\n' '{"message":"disk full","level":"error","host":"a1"}' 'not json' '{"message":"ok","code":7}' \
  | curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/x-ndjson' --data-binary @- "http://$HTTP/v1/events")"
[ "$CODE" = 202 ] || fail "POST returned $CODE, want 202"
CODE="$(curl -sS -o /dev/null -w '%{http_code}' -X POST --data 'nope' "http://$HTTP/v1/events")"
[ "$CODE" = 400 ] || fail "a body with nothing usable returned $CODE, want 400"

# OTLP/HTTP logs on the same port: a protobuf body, plain and gzip. The bytes are encoded by hand
# (ExportLogsServiceRequest > ResourceLogs > ScopeLogs > LogRecord.body.string_value), so this
# does not depend on the node's own protobuf code.
python3 -I - "$HTTP" <<'PY' || fail "OTLP/HTTP logs"
import gzip, sys, urllib.request
def field(num, payload):  # length-delimited field with a one-byte length (bodies here are short)
    return bytes([num << 3 | 2, len(payload)]) + payload
def request(text):
    record = field(5, field(1, text.encode()))             # LogRecord.body = AnyValue.string_value
    return field(1, field(2, field(2, record)))            # resource_logs.scope_logs.log_records
def post(body, encoding=None, ctype="application/x-protobuf"):
    req = urllib.request.Request(f"http://{sys.argv[1]}/v1/logs", data=body, method="POST")
    req.add_header("content-type", ctype)
    if encoding:
        req.add_header("content-encoding", encoding)
    return urllib.request.urlopen(req).status
assert post(request("otlp plain")) == 200
assert post(gzip.compress(request("otlp gzip")), "gzip") == 200
try:
    post(b"{}", ctype="application/json"); raise SystemExit("json body must be refused")
except urllib.error.HTTPError as e:
    assert e.code == 415, e.code
PY

# Delivery is asynchronous: wait (blocking on the file) until both events are there.
for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 4 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ "$(wc -l < "$WORK/out.ndjson")" -eq 4 ] || fail "want 4 delivered events"
grep -q '"otlp plain"' "$WORK/out.ndjson" && grep -q '"otlp gzip"' "$WORK/out.ndjson" || fail "OTLP/HTTP events missing"
grep -q '"disk full"' "$WORK/out.ndjson" && grep -q 'http-demo' "$WORK/out.ndjson" || fail "event body or transform missing"

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:web"')"
OUT="$(val tributary_events_sent_total 'stage="source:web"')"
BAD="$(val tributary_events_dropped_total 'stage="source:web"' 'reason="invalid"')"
[ "${IN%.*}" = 6 ] && [ "${OUT%.*}" = 4 ] && [ "${BAD%.*}" = 2 ] || fail "metrics in=$IN out=$OUT invalid=$BAD (want 6/4/2)"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS http-source: 2 JSON events and 2 OTLP/HTTP log events (plain and gzip) delivered, 2 bad entries counted as invalid, 400/415 for unusable bodies, clean drain"
