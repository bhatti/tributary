#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Edge case: follow many log files and ship the lines. Reports lines/s, MiB/s, CPU and memory.
# Not part of `make test-examples` (a measurement). Usage: examples/bench/bench-tail.sh [files] [lines per file] [bytes per line]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
FILES="${1:-100}"; LINES="${2:-5000}"; BYTES="${3:-200}"
cargo build --release --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>/dev/null
BIN="$ROOT/target/release/tributary"; WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
mkdir "$WORK/logs"
python3 -I - "$WORK/logs" "$FILES" "$LINES" "$BYTES" <<'PY'
import sys
d, files, lines, size = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
pad = "x" * max(0, size - 24)
for f in range(files):
    with open(f"{d}/pod{f}.log", "w") as out:
        for i in range(lines):
            out.write(f"line {f:03d}-{i:07d} {pad}\n"[:size - 1] + "\n")
PY
cat > "$WORK/c.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: logs, fileTail: {include: ["$WORK/logs/*.log"], stateDir: "$WORK/state", start: START_POSITION_BEGINNING}}]
sinks: [{id: out, batching: {maxEvents: 256, maxDelay: "0.1s"}, file: {path: "$WORK/out.ndjson"}}]
pipelines: [{id: main, outputs: [{sink: out}]}]
routes: [{source: logs, pipeline: main}]
YAML
TOTAL=$((FILES * LINES))
mkfifo "$WORK/o"; START="$(python3 -I -c 'import time; print(time.time())')"
"$BIN" run --config "$WORK/c.yaml" > "$WORK/o" 2>/dev/null & PID=$!
exec 3< "$WORK/o"; METRICS=""
while read -r l <&3; do case "$l" in *metrics=*) METRICS="${l##*metrics=}";; ready) break;; esac; done
for _ in $(seq 1 6000); do
  N="$(curl -fsS "http://$METRICS/metrics" | awk '/^tributary_events_sent_total/ && /sink:out/ {print int($NF)}')"
  [ "${N:-0}" -ge "$TOTAL" ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.1)'
done
END="$(python3 -I -c 'import time; print(time.time())')"
[ "${N:-0}" -ge "$TOTAL" ] || { echo "FAIL: only ${N:-0} of $TOTAL lines delivered" >&2; exit 1; }
SECS="$(echo "$END - $START" | bc -l)"
CPU="$(ps -o time= -p "$PID" | awk -F: '{s=0; for(i=1;i<=NF;i++) s=s*60+$i; print s}')"
RSS="$(( $(ps -o rss= -p "$PID") / 1024 ))"
echo "$TOTAL lines from $FILES files in $(printf '%.1f' "$SECS")s: $(printf '%.0f' "$(echo "$TOTAL / $SECS" | bc -l)") lines/s, $(printf '%.1f' "$(echo "$TOTAL * $BYTES / $SECS / 1048576" | bc -l)") MiB/s"
echo "node cpu: ${CPU}s total, $(printf '%.1f' "$(echo "$CPU * 1000000 / $TOTAL" | bc -l)") us per line; rss ${RSS} MB"
kill -TERM "$PID"; while read -r l <&3; do :; done; wait "$PID" || true; PID=""
