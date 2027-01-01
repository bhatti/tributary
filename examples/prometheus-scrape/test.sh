#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The Prometheus scrape source with a real process: the node scrapes its own /metrics, the
# route filter keeps one metric family, samples arrive as metric events with kind, labels and
# server.address, and SIGTERM drains cleanly. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin prometheus-scrape "The node scrapes its own /metrics every second; the route filter keeps the tributary_events family; each sample arrives as a metric event with kind, labels and server.address; SIGTERM drains cleanly."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/prometheus-scrape/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
PORT="$(free_port)"
sed -e "s|127.0.0.1:9464|127.0.0.1:$PORT|g" -e "s|/tmp/tributary-scrape.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"

step "start the node: it scrapes http://127.0.0.1:$PORT/metrics (its own) every second"
show_cmd "tributary run --config examples/prometheus-scrape/config.yaml"
mkfifo "$WORK/stdout"
T0="$(now)"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
while read -r line <&3; do echo "$line" >> "$WORK/node.out"; [ "$line" = ready ] && break; done
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "node log: $WORK/stderr"

step "wait for the first scraped samples to reach the file"
for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 1 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ -s "$WORK/out.ndjson" ] || fail "no metric event delivered"
T1="$(now)"
note "first metric event, as written to $WORK/out.ndjson:"
head -1 "$WORK/out.ndjson" | show_json
python3 -I - "$WORK/out.ndjson" "$PORT" <<'PY' || fail "metric event shape"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert all(r["metric"]["name"].startswith("tributary_events") for r in rows), "filter let another family through"
r = rows[0]
assert r["metric"]["kind"] in ("counter", "gauge"), r
assert r["attributes"]["env"] == "demo", r
assert r["attributes"]["server.address"] == "127.0.0.1:" + sys.argv[2], r
PY
note "checked: only tributary_events* names, kind counter or gauge, env=demo, server.address=127.0.0.1:$PORT"

step "read the metrics: scrapes counted, samples received, filtered ones dropped with a reason"
M="$(curl -fsS "http://127.0.0.1:$PORT/metrics")"
metrics_table "http://127.0.0.1:$PORT/metrics" 'source_scrapes_total|events_(received|sent|dropped)_total'
echo "$M" | grep 'tributary_source_scrapes_total' | grep 'source="scrape"' | grep 'result="ok"' | grep -qv ' 0$' || fail "scrape not counted"
EV="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
rate_line "samples delivered since start" "$EV" "$(python3 -I -c "print(max($T1-$T0,0.001))")"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "samples scraped from /metrics delivered as metric events, filtered by family, counted, clean drain"
