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
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-host.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""
while read -r line <&3; do
  case "$line" in
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$METRICS" ] || fail "node did not report its metrics address"

for _ in $(seq 1 600); do
  grep -q system.memory.utilization "$WORK/out.ndjson" 2>/dev/null && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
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

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:host"')"
OUT="$(val tributary_events_sent_total 'stage="source:host"')"
[ -n "$IN" ] && [ "${IN%.*}" -ge 5 ] || fail "source counted too little: in=$IN"
[ "${OUT%.*}" -le "${IN%.*}" ] || fail "more out than in: in=$IN out=$OUT"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS host-metrics: CPU, memory, filesystem and network metrics of this host delivered with OpenTelemetry names and units, counted, clean drain"
