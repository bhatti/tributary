#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The Prometheus remote-write source with a real process. The request is encoded by hand from the
# published wire format (protobuf varints plus a Snappy literal block), so the test does not
# share code with the receiver. Checks the samples, a refused body and the counting rule.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin remote-write "The Prometheus remote-write source: a request encoded by hand from the published wire format (protobuf varints plus a Snappy literal block) delivers 2 samples; a body that is not Snappy is refused with 400."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/remote-write/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:9201|127.0.0.1:0|" -e "s|/tmp/tributary-remote-write.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node"
show_cmd "tributary run --config examples/remote-write/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
RW=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *prometheus_remote_write=*) RW="${line##*prometheus_remote_write=}";;
    *metrics=*)                 METRICS="${line##*metrics=}";;
    ready)                      break;;
  esac
done
[ -n "$RW" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "remote-write receiver http://$RW/api/v1/write, metrics http://$METRICS/metrics, node log $WORK/stderr"
step "metrics before any request"
metrics_table "http://$METRICS/metrics"

step "send two remote-write requests: a valid one (2 series) and one that is not Snappy"
show_cmd "POST http://$RW/api/v1/write  (body: Snappy block of a WriteRequest with jobs_total{queue=a}=7 and queue_depth=3.5)"
show_cmd "POST http://$RW/api/v1/write  (body: not snappy)"
T0="$(now)"

python3 -I - "$RW" <<'PY' || fail "remote write refused"
import os, struct, sys, urllib.request, urllib.error

def varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)

def field(num, payload):  # length-delimited
    return varint(num << 3 | 2) + varint(len(payload)) + payload

def label(k, v):
    return field(1, field(1, k.encode()) + field(2, v.encode()))

def sample(value, ts_ms):
    return field(2, varint(1 << 3 | 1) + struct.pack("<d", value) + varint(2 << 3) + varint(ts_ms))

def series(labels, samples):
    return field(1, b"".join(label(k, v) for k, v in labels) + b"".join(sample(*s) for s in samples))

def snappy_literal(data):  # a valid Snappy block made of one literal run
    n = len(data) - 1
    assert n < 1 << 16
    tag = bytes([n << 2]) if n < 60 else bytes([60 << 2, n & 0xFF]) if n < 256 else bytes([61 << 2, n & 0xFF, n >> 8])
    return varint(len(data)) + tag + data

body = series([("__name__", "jobs_total"), ("queue", "a")], [(7.0, 1700000000000)]) + \
       series([("__name__", "queue_depth")], [(3.5, 1700000001000)])
url = "http://%s/api/v1/write" % sys.argv[1]
r = urllib.request.urlopen(urllib.request.Request(url, data=snappy_literal(body), method="POST"))
assert r.status == 204, r.status
if os.environ.get("QUIET") != "1": print("  <- response: %d (accepted)" % r.status)
try:
    urllib.request.urlopen(urllib.request.Request(url, data=b"not snappy", method="POST"))
    raise SystemExit("garbage was accepted")
except urllib.error.HTTPError as e:
    assert e.code == 400, e.code
    if os.environ.get("QUIET") != "1": print("  <- response: %d (garbage refused)" % e.code)
PY

step "check the delivered metric events"
for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 2 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
note "first event, as written to $WORK/out.ndjson:"
head -1 "$WORK/out.ndjson" | show_json
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "metric event shape"
import json, sys
rows = {r["metric"]["name"]: r for r in map(json.loads, open(sys.argv[1]))}
assert set(rows) == {"jobs_total", "queue_depth"}, rows.keys()
assert rows["jobs_total"]["metric"]["kind"] == "counter" and rows["jobs_total"]["metric"]["value"] == 7.0
assert rows["jobs_total"]["attributes"]["queue"] == "a"
assert rows["queue_depth"]["metric"]["kind"] == "gauge" and rows["queue_depth"]["metric"]["value"] == 3.5
PY

step "read the metrics: 2 samples in, 2 out; the refused body never became events"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:rw"')"
OUT="$(val tributary_events_sent_total 'stage="source:rw"')"
[ "${IN%.*}" = 2 ] && [ "${OUT%.*}" = 2 ] || fail "metrics in=$IN out=$OUT (want 2/2)"

rate_line "samples delivered" 2 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "errors: 1 refused request (HTTP 400), 0 dropped events"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "a hand-encoded Snappy request delivered 2 samples as metric events, garbage refused with 400, counting rule balanced, clean drain"
