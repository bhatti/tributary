#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The host metrics source with a real process: memory, CPU and filesystem metrics of this very
# machine arrive with OpenTelemetry names, units, the host name and the configured label; the
# counting rule balances; SIGTERM drains cleanly. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin host-metrics "The host metrics source: CPU, memory, filesystem and network metrics of this very machine arrive as metric events with OpenTelemetry names, units, the host name and the configured label."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/host-metrics/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-host.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node: it samples this host every second"
show_cmd "tributary run --config examples/host-metrics/config.yaml"
mkfifo "$WORK/stdout"
T0="$(now)"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$METRICS" ] || fail "node did not report its metrics address"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "metrics http://$METRICS/metrics, node log $WORK/stderr"

step "wait for the first memory utilization sample"

for _ in $(seq 1 600); do
  grep -q system.memory.utilization "$WORK/out.ndjson" 2>/dev/null && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
note "one sample, as written to $WORK/out.ndjson:"
grep -m1 system.memory.usage "$WORK/out.ndjson" | show_json
note "distinct metric names so far: $(python3 -I -c 'import json,sys;print(len({json.loads(l)["metric"]["name"] for l in open(sys.argv[1])}))' "$WORK/out.ndjson")"
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "host metric shape"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
names = {r["metric"]["name"] for r in rows}
for want in ("system.cpu.utilization", "system.memory.usage", "system.memory.utilization", "system.filesystem.usage", "system.network.io"):
    assert want in names, (want, sorted(names))
mem = next(r for r in rows if r["metric"]["name"] == "system.memory.usage" and r["attributes"]["system.memory.state"] == "used")
assert mem["metric"]["value"] > 0 and mem["metric"]["unit"] == "By", mem
assert all(r["attributes"]["env"] == "demo" and r["attributes"]["host.name"] for r in rows)
for r in rows:
    if r["metric"]["name"].endswith("utilization"):
        assert 0.0 <= r["metric"]["value"] <= 1.0, r
PY

step "read the metrics: the source counts every sample it produced"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:host"')"
OUT="$(val tributary_events_sent_total 'stage="source:host"')"
[ -n "$IN" ] && [ "${IN%.*}" -ge 5 ] || fail "source counted too little: in=$IN"
[ "${OUT%.*}" -le "${IN%.*}" ] || fail "more out than in: in=$IN out=$OUT"

rate_line "samples produced since start" "${IN%.*}" "$(python3 -I -c "print(max($T1-$T0,0.001))")"

step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "CPU, memory, filesystem and network metrics of this host delivered with OpenTelemetry names and units, counted, clean drain"
