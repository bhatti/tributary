#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Steady load at a fixed rate for a fixed time (like the OpenTelemetry collector testbed): reports
# events/s, MiB/s, dropped percent, CPU and memory. A measurement, not part of `make test-examples`.
# Usage: examples/bench/bench-steady.sh [events per second] [seconds] [concurrency] [batch]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
. "$HERE/../lib.sh"
RATE="${1:-10000}"; SECS="${2:-60}"; CONC="${3:-4}"; BATCH="${4:-100}"
EVENTS=$((RATE * SECS))
cargo build --release --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>/dev/null
BIN="$ROOT/target/release/tributary"; WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
cat > "$WORK/c.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: out, batching: {maxEvents: 256, maxDelay: "0.1s"}, file: {path: "$WORK/out.ndjson"}}]
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms:
      - vrl: {source: '.attributes.env = "prod"'}
routes: [{source: in, pipeline: main}]
YAML
mkfifo "$WORK/o"; "$BIN" run --config "$WORK/c.yaml" > "$WORK/o" 2>/dev/null & PID=$!
exec 3< "$WORK/o"; OTLP=""; METRICS=""
while read -r l <&3; do case "$l" in *otlp_grpc=*) OTLP="${l##*otlp_grpc=}";; *metrics=*) METRICS="${l##*metrics=}";; ready) break;; esac; done
cpu() { ps -o time= -p "$PID" | awk -F: '{s=0; for(i=1;i<=NF;i++) s=s*60+$i; print s}'; }
rss() { echo $(( $(ps -o rss= -p "$PID") / 1024 )); }
echo "idle rss: $(rss) MB"
C0=$(cpu)
# Load in the background so `top` can sample the node while it works.
"$BIN" send-test --endpoint "http://$OTLP" --count "$EVENTS" --batch "$BATCH" --concurrency "$CONC" --rate "$RATE" > "$WORK/send.out" &
SENDER=$!
received_some() { curl -fsS "http://$METRICS/metrics" | awk '/^tributary_events_received_total\{stage="source:in"\}/ { if ($NF > 0) found = 1 } END { exit !found }'; }
wait_for "the load to start arriving" received_some
echo "tributary top --endpoint $METRICS --interval 1"
top_under_load "$SENDER" "$METRICS" "$WORK/top.out" 1
wait "$SENDER"
SENT="$(cat "$WORK/send.out")"
echo "$SENT"
ELAPSED="$(echo "$SENT" | sed -n 's/.* in \([0-9.]*\)s .*/\1/p')"
# The last batch is still waiting for its flush delay: wait (bounded) until everything is delivered.
for _ in $(seq 1 100); do
  M="$(curl -fsS "http://$METRICS/metrics")"
  [ "$(echo "$M" | awk '/^tributary_events_sent_total/ && /sink:out/ {s+=$NF} END {print int(s)}')" -ge "$EVENTS" ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.1)'
done
metric() { echo "$M" | awk -v n="$1" -v l="$2" '$0 ~ "^"n && $0 ~ l {s+=$NF} END {print int(s)}'; }
RECV="$(metric tributary_events_received_total source:in)"; DELIV="$(metric tributary_events_sent_total sink:out)"
DROPPED="$(metric tributary_events_dropped_total .)"; BYTES_IN="$(metric tributary_bytes_received_total source:in)"
C1=$(cpu)
echo "target ${RATE}/s for ${SECS}s: received $RECV, delivered $DELIV, dropped $DROPPED ($(echo "scale=3; 100 * $DROPPED / $EVENTS" | bc)%)"
echo "rate: $(echo "scale=0; $RECV / $ELAPSED" | bc) events/s, $(echo "scale=2; $BYTES_IN / $ELAPSED / 1048576" | bc) MiB/s; cpu $(echo "scale=1; 100 * ($C1 - $C0) / $ELAPSED" | bc)% of one core ($(echo "scale=1; ($C1 - $C0) * 1000000 / $EVENTS" | bc) us per event); rss $(rss) MB"
kill -TERM "$PID"; while read -r l <&3; do :; done; wait "$PID" || true; PID=""
[ "$RECV" -eq "$EVENTS" ] && [ "$DELIV" -eq "$EVENTS" ] || { echo "FAIL: events lost ($RECV received, $DELIV delivered of $EVENTS)" >&2; exit 1; }
