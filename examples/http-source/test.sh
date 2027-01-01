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
. "$HERE/../lib.sh"
build_binary
ex_begin http-source "The HTTP source: POST JSON lines and OTLP/HTTP logs (protobuf, plain and gzip), read them back from the file sink; a line that is not JSON is counted as invalid; unusable bodies get 400 or 415."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/http-source/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:8088|127.0.0.1:0|" -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-http.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node"
show_cmd "tributary run --config examples/http-source/config.yaml"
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
metrics_table "http://$METRICS/metrics"

step "POST 3 lines of NDJSON (one is not JSON), then a body with nothing usable"
show_cmd "curl -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://$HTTP/v1/events"
note "request body: {\"message\":\"disk full\",\"level\":\"error\",\"host\":\"a1\"} / not json / {\"message\":\"ok\",\"code\":7}"
T0="$(now)"
CODE="$(printf '%s\n' '{"message":"disk full","level":"error","host":"a1"}' 'not json' '{"message":"ok","code":7}' \
  | curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/x-ndjson' --data-binary @- "http://$HTTP/v1/events")"
[ "$CODE" = 202 ] || fail "POST returned $CODE, want 202"
note "response: HTTP $CODE (accepted, the bad line is counted below)"
show_cmd "curl -X POST --data nope http://$HTTP/v1/events"
CODE="$(curl -sS -o /dev/null -w '%{http_code}' -X POST --data 'nope' "http://$HTTP/v1/events")"
[ "$CODE" = 400 ] || fail "a body with nothing usable returned $CODE, want 400"
note "response: HTTP $CODE (nothing usable in the body)"
step "send OTLP/HTTP logs on the same port: protobuf plain and gzip, then a JSON body that must be refused"
show_cmd "curl -X POST -H 'content-type: application/x-protobuf' --data-binary @request.pb http://$HTTP/v1/logs"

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
import os
verbose = os.environ.get("QUIET") != "1"
assert post(request("otlp plain")) == 200
assert post(gzip.compress(request("otlp gzip")), "gzip") == 200
if verbose: print("  <- response: 200 for the plain and 200 for the gzip body")
try:
    post(b"{}", ctype="application/json"); raise SystemExit("json body must be refused")
except urllib.error.HTTPError as e:
    assert e.code == 415, e.code
    if verbose: print("  <- response: %d for a JSON body (only protobuf is accepted)" % e.code)
PY

# Delivery is asynchronous: wait (blocking on the file) until both events are there.
for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 4 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
step "check the 4 delivered events"
note "first event as written to $WORK/out.ndjson:"
head -1 "$WORK/out.ndjson" | show_json
[ "$(wc -l < "$WORK/out.ndjson")" -eq 4 ] || fail "want 4 delivered events"
grep -q '"otlp plain"' "$WORK/out.ndjson" && grep -q '"otlp gzip"' "$WORK/out.ndjson" || fail "OTLP/HTTP events missing"
grep -q '"disk full"' "$WORK/out.ndjson" && grep -q 'http-demo' "$WORK/out.ndjson" || fail "event body or transform missing"

step "read the metrics: 6 entries in, 4 events out, 2 dropped as invalid"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:web"')"
OUT="$(val tributary_events_sent_total 'stage="source:web"')"
BAD="$(val tributary_events_dropped_total 'stage="source:web"' 'reason="invalid"')"
[ "${IN%.*}" = 6 ] && [ "${OUT%.*}" = 4 ] && [ "${BAD%.*}" = 2 ] || fail "metrics in=$IN out=$OUT invalid=$BAD (want 6/4/2)"

rate_line "events delivered" 4 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "errors: 2 entries counted invalid (the non-JSON line and the unusable body), 400 and 415 returned to the sender"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "2 JSON events and 2 OTLP/HTTP log events (plain and gzip) delivered, 2 bad entries counted as invalid, 400/415 for unusable bodies, clean drain"
