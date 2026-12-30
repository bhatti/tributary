#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# What each kind of work costs per event: pass-through, route filter, VRL assignment, parsing
# (regex), masking, sampling (drops 9 of 10), state (suppress), enrichment (CSV lookup) and a
# durable sink queue. Same load for every case, so the difference between rows is the cost of the
# stage. A measurement, not part of `make test-examples`.
# Usage: examples/bench/bench-transforms.sh [events] [concurrency] [batch]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
EVENTS="${1:-1000000}"; CONC="${2:-8}"; BATCH="${3:-256}"
cargo build --release --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>/dev/null
BIN="$ROOT/target/release/tributary"; WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
printf 'region,zone\neu-west-1,a\nus-east-1,b\n' > "$WORK/zones.csv"

run_case() { # name, transforms (yaml, indented 6), sink extra (yaml, after id), route filter
  local name="$1" transforms="$2" sinkextra="$3" filter="$4"
  rm -f "$WORK/out.ndjson"; rm -rf "$WORK/q"
  {
    echo 'capabilities: [CAPABILITY_DATA]'
    echo 'telemetry: {metricsListen: "127.0.0.1:0"}'
    echo 'sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]'
    echo "sinks: [{id: out, batching: {maxEvents: 256, maxDelay: \"0.1s\"}, file: {path: \"$WORK/out.ndjson\"}$sinkextra}]"
    echo 'pipelines:'
    echo '  - id: main'
    echo '    outputs: [{sink: out}]'
    [ -n "$transforms" ] && { echo '    transforms:'; echo "$transforms"; }
    echo "routes: [{source: in, pipeline: main$filter}]"
  } > "$WORK/c.yaml"
  "$BIN" validate --config "$WORK/c.yaml" > /dev/null
  mkfifo "$WORK/o"; "$BIN" run --config "$WORK/c.yaml" > "$WORK/o" 2>/dev/null & PID=$!
  exec 3< "$WORK/o"; local otlp="" metrics=""
  while read -r l <&3; do case "$l" in *otlp_grpc=*) otlp="${l##*otlp_grpc=}";; *metrics=*) metrics="${l##*metrics=}";; ready) break;; esac; done
  cpu() { ps -o time= -p "$PID" | awk -F: '{s=0; for(i=1;i<=NF;i++) s=s*60+$i; print s}'; }
  local c0 sent secs c1 delivered
  c0=$(cpu)
  sent="$("$BIN" send-test --endpoint "http://$otlp" --count "$EVENTS" --batch "$BATCH" --concurrency "$CONC")"
  secs="$(echo "$sent" | sed -n 's/.* in \([0-9.]*\)s .*/\1/p')"
  c1=$(cpu)
  kill -TERM "$PID"; while read -r l <&3; do :; done; exec 3<&-; wait "$PID" || true; PID=""; rm -f "$WORK/o"
  delivered="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
  printf '%-34s %8.0f k events/s  %5.2f us/event  delivered %s of %s\n' "$name" \
    "$(echo "$EVENTS / $secs / 1000" | bc -l)" "$(echo "($c1 - $c0) * 1000000 / $EVENTS" | bc -l)" "$delivered" "$EVENTS"
}

run_case "pass-through (no stages)" "" "" ""
run_case "route filter (keeps 2 of 3)" "" "" ', filter: ".severity_number >= 9"'
run_case "VRL: one assignment" "      - vrl: {source: '.attributes.env = \"prod\"'}" "" ""
run_case "VRL: two programs" "      - vrl: {source: '.attributes.env = \"prod\"'}
      - vrl: {source: '.attributes.service = del(.attributes.svc)'}" "" ""
run_case "parse: regex on body" "      - vrl:
          source: |
            . |= parse_regex(string!(.body), r'test message (?P<n>[0-9]+)') ?? {}" "" ""
run_case "mask: two regex replaces" "      - vrl:
          source: |
            .body = replace(replace(string!(.body), r'[0-9]{4}', \"[n]\"), r'[a-z]+@[a-z.]+', \"[email]\")" "" ""
run_case "drop in VRL (abort 2 of 3)" "      - vrl: {source: 'if .severity_number < 17 { abort }'}" "" ""
run_case "sample 1 in 10" "      - sample: {rate: 10}" "" ""
run_case "suppress by seq (keeps state)" "      - suppress: {keyField: attributes.seq, window: \"600s\"}" "" ""
run_case "enrich: CSV lookup" "      - lookup: {path: \"$WORK/zones.csv\", keyField: attributes.region, matchColumn: region}" "" ""
run_case "durable sink queue (SQLite)" "" ", queuePath: \"$WORK/q\"" ""
