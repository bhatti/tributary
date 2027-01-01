#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The aggregate stage with a real process: StatsD timings are rolled up per service, and SIGTERM
# flushes the open window, so a clean stop loses no rolled-up metric. Counting rule checked on
# /metrics. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin aggregate "The aggregate stage: StatsD timings are rolled up per service into count, sum, max, avg and p95 per window; SIGTERM flushes the open window, so a clean stop loses no rolled-up metric."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/aggregate/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8125|127.0.0.1:0|" -e "s|window: 10s|window: 3600s|" \
  -e "s|/tmp/tributary-aggregate.ndjson|$WORK/out.ndjson|" "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node (the window is stretched to 3600 s, so only the shutdown flush can emit the roll-ups)"
show_cmd "tributary run --config examples/aggregate/config.yaml"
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
metrics_table "http://$METRICS/metrics"

step "send 103 StatsD timings: api 10 ms and 30 ms, web 5 ms, and bulk 1..100 ms (exact p95 is 95)"
note "latency:10|ms|#service:api   latency:30|ms|#service:api   latency:5|ms|#service:web   latency:1..100|ms|#service:bulk"
T0="$(now)"

python3 -I - "${SD%:*}" "${SD##*:}" <<'PY' || fail "could not send"
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.sendto(b"latency:10|ms|#service:api\nlatency:30|ms|#service:api\nlatency:5|ms|#service:web\n", (sys.argv[1], int(sys.argv[2])))
# 100 timings of 1..100 ms for one more service: the exact 95th percentile (nearest rank) is 95.
s.sendto("".join(f"latency:{v}|ms|#service:bulk\n" for v in range(1, 101)).encode(), (sys.argv[1], int(sys.argv[2])))
PY

# The 103 timings are absorbed when the pipeline has counted them as aggregated.
for _ in $(seq 1 600); do
  curl -fsS "http://$METRICS/metrics" | grep 'reason="aggregated"' | grep -q ' 103$' && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done

T1="$(now)"
step "read the metrics: the 103 timings were absorbed by the aggregate stage (counted as dropped with reason=aggregated, then emitted as roll-ups)"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
rate_line "timings absorbed" 103 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"

step "check the roll-ups written at shutdown"
note "one roll-up as delivered:"
grep -m1 request_latency_avg "$WORK/out.ndjson" | show_json
note "roll-ups written: $(wc -l < "$WORK/out.ndjson" | tr -d ' ') (count, sum, max, avg, p95 per service) from 103 timings"
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "rolled-up metrics"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
got = {(r["metric"]["name"], r["attributes"]["service"]): r["metric"]["value"] for r in rows}
want = {
    ("request_latency_count", "api"): 2.0, ("request_latency_sum", "api"): 40.0,
    ("request_latency_max", "api"): 30.0, ("request_latency_avg", "api"): 20.0,
    ("request_latency_count", "web"): 1.0, ("request_latency_sum", "web"): 5.0,
    ("request_latency_max", "web"): 5.0, ("request_latency_avg", "web"): 5.0,
}
# The percentile is approximate (1% relative error), so it is checked against the exact rank.
p95 = got.pop(("request_latency_p95", "bulk"))
assert abs(p95 - 95.0) <= 95.0 * 0.011, p95
for k in [k for k in got if k[1] == "bulk"]:
    got.pop(k)
for k in [k for k in got if k[0] == "request_latency_p95"]:
    low, high = {"api": (10.0, 30.0), "web": (5.0, 5.0)}[k[1]]
    assert low * 0.99 <= got.pop(k) <= high * 1.01, k
assert got == want, got
PY
pass "103 StatsD timings rolled up per service (count, sum, max, avg, p95) and flushed on SIGTERM, clean drain"
