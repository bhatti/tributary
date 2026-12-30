#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Object-store sink with an independent reader: a node writes batched Parquet files to a local
# object store; DuckDB (a different implementation of Parquet) reads them back and checks the
# rows. Set DUCKDB to the binary, or have `duckdb` on PATH; without it the script says SKIP
# (the Rust e2e tests cover the same output with the Rust Parquet reader).
set -euo pipefail

DUCKDB="${DUCKDB:-$(command -v duckdb || true)}"
if [ -z "$DUCKDB" ] || [ ! -x "$DUCKDB" ]; then echo "SKIP object-store: duckdb not found (set DUCKDB=/path/to/duckdb)"; exit 0; fi

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill -9 "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

mkdir "$WORK/lake"
cat > "$WORK/config.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: lake
    batching: {maxEvents: 1000, maxDelay: "30s"}
    objectStore: {url: "file://$WORK/lake"}
pipelines:
  - id: main
    outputs: [{sink: lake}]
    transforms: [{vrl: {source: '.attributes.env = "prod"'}}]
routes: [{source: in, pipeline: main, filter: ".severity_number >= 9"}]
YAML

mkfifo "$WORK/out"
"$BIN" run --config "$WORK/config.yaml" > "$WORK/out" 2> "$WORK/err" &
PID=$!
exec 3< "$WORK/out"
OTLP=""
while read -r line <&3; do
  case "$line" in *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";; ready) break;; esac
done
[ -n "$OTLP" ] || fail "node did not report its address"
"$BIN" send-test --endpoint "http://$OTLP" --count 3000 --batch 100 --service demo | grep -q "sent 3000" || fail "send-test"
kill -TERM "$PID"
while read -r line <&3; do :; done
wait "$PID" || fail "unclean exit"
PID=""

GLOB="$WORK/lake/dt=*/hour=*/*.parquet"
FILES="$(ls $GLOB | wc -l | tr -d ' ')"
[ "$FILES" -ge 1 ] && [ "$FILES" -le 4 ] || fail "expected a few coalesced files, found $FILES"
RESULT="$("$DUCKDB" -noheader -csv -c "
  SELECT count(*),
         count(DISTINCT severity_number),
         min(severity_number),
         sum(CASE WHEN json_extract_string(attributes, '\$.env') = 'prod' THEN 1 ELSE 0 END),
         sum(CASE WHEN json_extract_string(resource, '\$.\"service.name\"') = 'demo' THEN 1 ELSE 0 END)
  FROM read_parquet('$GLOB');")"
[ "$RESULT" = "2000,2,9,2000,2000" ] || fail "DuckDB read '$RESULT', want 2000,2,9,2000,2000 (rows, severities, min severity, env=prod rows, service rows)"
echo "PASS object-store: 2000 events in $FILES Parquet file(s), read back by DuckDB"
