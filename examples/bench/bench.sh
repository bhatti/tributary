#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Throughput and memory of one node, release build. Not part of `make test-examples` (it is a
# measurement, not a pass/fail test). Usage: [SHARDS=n] examples/bench/bench.sh [events] [concurrency] [batch]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
. "$HERE/../lib.sh"
EVENTS="${1:-1000000}"; CONC="${2:-8}"; BATCH="${3:-256}"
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
    shards: ${SHARDS:-1}
    outputs: [{sink: out}]
    transforms:
      - vrl: {source: '.attributes.env = "prod"'}
      - vrl: {source: '.attributes.service = del(.attributes.svc)'}
routes: [{source: in, pipeline: main, filter: ".severity_number >= 9"}]
YAML
mkfifo "$WORK/o"; "$BIN" run --config "$WORK/c.yaml" > "$WORK/o" 2>/dev/null & PID=$!
exec 3< "$WORK/o"; OTLP=""; METRICS=""
while read -r l <&3; do case "$l" in *otlp_grpc=*) OTLP="${l##*otlp_grpc=}";; *metrics=*) METRICS="${l##*metrics=}";; ready) break;; esac; done
cpu() { ps -o time= -p "$PID" | awk -F: '{s=0; for(i=1;i<=NF;i++) s=s*60+$i; print s}'; }
echo "idle rss: $(( $(ps -o rss= -p "$PID") / 1024 )) MB"
C0=$(cpu)
# Load in the background so `top` can sample the node while it works.
"$BIN" send-test --endpoint "http://$OTLP" --count "$EVENTS" --batch "$BATCH" --concurrency "$CONC" > "$WORK/send.out" &
SENDER=$!
received_some() { curl -fsS "http://$METRICS/metrics" | awk '/^tributary_events_received_total\{stage="source:in"\}/ { if ($NF > 0) found = 1 } END { exit !found }'; }
wait_for "the load to start arriving" received_some
echo "tributary top --endpoint $METRICS --interval 1"
top_under_load "$SENDER" "$METRICS" "$WORK/top.out" 1
wait "$SENDER"
SENT="$(cat "$WORK/send.out")"
echo "$SENT"
SECS="$(echo "$SENT" | sed -n 's/.* in \([0-9.]*\)s .*/\1/p')"
BYTES_IN="$(curl -fsS "http://$METRICS/metrics" | awk '/^tributary_bytes_received_total/ && /source:in/ {print int($NF)}')"
C1=$(cpu)
echo "node cpu: $(echo "$C1 - $C0" | bc) s for $EVENTS events; peak-ish rss: $(( $(ps -o rss= -p "$PID") / 1024 )) MB"
echo "ingest: $(echo "scale=1; $EVENTS / $SECS / 1000" | bc) k events/s, $(echo "scale=1; $BYTES_IN / $SECS / 1048576" | bc) MiB/s (event bytes, $(( BYTES_IN / EVENTS )) B per event)"
kill -TERM "$PID"; while read -r l <&3; do :; done; wait "$PID" || true; PID=""
LINES="$(wc -l < "$WORK/out.ndjson")"; OUTB="$(wc -c < "$WORK/out.ndjson")"
echo "delivered lines: $LINES (expected about $((EVENTS * 2 / 3)))"
echo "egress: $(echo "scale=1; $OUTB / $SECS / 1048576" | bc) MiB/s file, $(( OUTB / LINES )) B per delivered line; cpu per event: $(echo "scale=2; ($C1 - $C0) * 1000000 / $EVENTS" | bc) us"
