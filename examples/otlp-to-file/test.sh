#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# End-to-end test of the walking skeleton, no mocks:
#   validate good and bad configs -> run a node -> send OTLP logs -> scrape /metrics
#   -> tributary top names the bottleneck under load -> SIGTERM -> check exit code, drain, and the output file.
# Waits on conditions (blocking reads), never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/../lib.sh"
build_binary
ex_begin otlp-to-file "One node: OTLP logs in, keep INFO and above, add env, rename a field, NDJSON file out; metrics show received = sent + dropped."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

# 1. config validation
step "validate the config before running it"
show_cmd "tributary validate --config examples/otlp-to-file/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "good config rejected"
note "$(cat "$WORK/validate.out")"
set +e; "$BIN" validate --config "$HERE/bad-config.yaml" >/dev/null 2>"$WORK/bad.err"; rc=$?; set -e
[ "$rc" -eq 2 ] || fail "bad config exit code $rc, want 2"
grep -q "unknown sink 'nowhere'" "$WORK/bad.err" || fail "bad config error does not name the problem"
note "a bad config is refused with exit 2: $(head -1 "$WORK/bad.err")"

# 2. run a node on free ports; output file in the work dir
step "start the node (leave it running in another terminal to watch it: tributary run --config examples/otlp-to-file/config.yaml)"
sed -e "s|127.0.0.1:4317|127.0.0.1:0|" -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-demo.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/node.err" &
PID=$!
exec 3< "$WORK/stdout"
OTLP=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";;
    *metrics=*)   METRICS="${line##*metrics=}";;
    ready)        break;;
  esac
done
[ -n "$OTLP" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "OTLP receiver $OTLP, metrics http://$METRICS/metrics, node log $WORK/node.err"
curl -fsS "http://$METRICS/live" >/dev/null || fail "/live"
curl -fsS "http://$METRICS/ready" >/dev/null || fail "/ready"

# 3. send 3000 events (severities cycle DEBUG, INFO, ERROR)
step "send 3000 OTLP log records (severities cycle DEBUG, INFO, ERROR)"
show_cmd "tributary send-test --endpoint http://$OTLP --count 3000 --batch 100"
T0="$(now)"
"$BIN" send-test --endpoint "http://$OTLP" --count 3000 --batch 100 --service demo | tee "$WORK/send.out" | grep -q "sent 3000" || fail "send-test"
note "$(cat "$WORK/send.out")"

# 4. metrics: in = out + dropped at the source stage
step "read the metrics: received = sent + dropped at the source (the route keeps severity 9 and above)"
show_cmd "curl http://$METRICS/metrics"
metrics_table "http://$METRICS/metrics"
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:otlp"')"
OUT="$(val tributary_events_sent_total 'stage="source:otlp"')"
DROP="$(val tributary_events_dropped_total 'stage="source:otlp"' 'reason="filtered"')"
[ "${IN%.*}" = 3000 ] && [ "${OUT%.*}" = 2000 ] && [ "${DROP%.*}" = 1000 ] || fail "metrics in=$IN out=$OUT dropped=$DROP (want 3000/2000/1000)"

# 5. where does the time go: top reads the metrics twice while a rate-limited load runs
step "find the bottleneck: run tributary top while 6000 more events arrive at 2000 events/s"
show_cmd "tributary send-test --endpoint http://$OTLP --count 6000 --rate 2000 --batch 100"
"$BIN" send-test --endpoint "http://$OTLP" --count 6000 --rate 2000 --batch 100 --service demo > "$WORK/send2.out" 2> "$WORK/send2.err" &
SENDER=$!
received_over() { curl -fsS "http://$METRICS/metrics" | awk '/^tributary_events_received_total\{stage="source:otlp"\}/ { if ($NF > 3000) found = 1 } END { exit !found }'; }
wait_for "the second load to start arriving" received_over
show_top "$METRICS" 1
"$BIN" top --endpoint "$METRICS" --interval 1 > "$WORK/top.out" || fail "tributary top"
wait "$SENDER" || fail "second send-test"
say "$(sed 's/^/    /' "$WORK/top.out")"
assert_top "$WORK/top.out"
note "top names the busiest stage as the bottleneck: $(grep -- '<-- bottleneck' "$WORK/top.out" | awk '{print $1}')"

# 6. graceful stop: SIGTERM, drain, exit 0
step "stop the node with SIGTERM: it drains in-flight events and exits 0"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "node did not report a clean stop"

# 7. output file content
step "check the output file"
note "first line: $(head -1 "$WORK/out.ndjson")"
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "output file content"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert len(rows) == 6000, len(rows)
assert all(r["severity_number"] >= 9 for r in rows)
assert all(r["attributes"]["env"] == "prod" and "service" in r["attributes"] and "seq" not in r["attributes"] for r in rows)
assert all(r["resource"]["service.name"] == "demo" for r in rows)
PY
pass "9000 in, 6000 delivered, 3000 filtered, bottleneck named, clean drain"
