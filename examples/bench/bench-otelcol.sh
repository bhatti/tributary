#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Same flow and same load generator as bench.sh, through the OpenTelemetry Collector (contrib)
# for comparison. The collector binary is NOT downloaded by this script:
#   COLLECTOR=/path/to/otelcol-contrib examples/bench/bench-otelcol.sh [events] [concurrency] [batch]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
: "${COLLECTOR:?set COLLECTOR to the otelcol-contrib binary}"
EVENTS="${1:-1000000}"; CONC="${2:-8}"; BATCH="${3:-256}"; PORT="${PORT:-14319}"
cargo build --release --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>/dev/null
BIN="$ROOT/target/release/tributary"; WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
cat > "$WORK/c.yaml" <<YAML
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 127.0.0.1:$PORT
processors:
  filter/info:
    error_mode: ignore
    logs:
      log_record:
        - 'severity_number < SEVERITY_NUMBER_INFO'
  transform/rename:
    error_mode: ignore
    log_statements:
      - context: log
        statements:
          - set(attributes["env"], "prod")
          - set(attributes["service"], attributes["svc"])
          - delete_key(attributes, "svc")
exporters:
  file:
    path: $WORK/out.json
service:
  telemetry:
    metrics:
      level: none
    logs:
      level: error
  pipelines:
    logs:
      receivers: [otlp]
      processors: [filter/info, transform/rename]
      exporters: [file]
YAML
"$COLLECTOR" --config "$WORK/c.yaml" > "$WORK/log" 2>&1 & PID=$!
until nc -z 127.0.0.1 "$PORT" 2>/dev/null || ! kill -0 "$PID" 2>/dev/null; do :; done
kill -0 "$PID" || { cat "$WORK/log"; exit 1; }
cpu() { ps -o time= -p "$PID" | awk -F: '{s=0; for(i=1;i<=NF;i++) s=s*60+$i; print s}'; }
echo "collector idle rss: $(( $(ps -o rss= -p "$PID") / 1024 )) MB"
C0=$(cpu)
"$BIN" send-test --endpoint "http://127.0.0.1:$PORT" --count "$EVENTS" --batch "$BATCH" --concurrency "$CONC"
C1=$(cpu)
echo "collector cpu: $(echo "$C1 - $C0" | bc) s for $EVENTS events; rss: $(( $(ps -o rss= -p "$PID") / 1024 )) MB"
kill -TERM "$PID"; wait "$PID" || true; PID=""
echo "delivered log records in file: $(grep -o '"timeUnixNano"' "$WORK/out.json" | wc -l) (expected about $((EVENTS * 2 / 3)))"
