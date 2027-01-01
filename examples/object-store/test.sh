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
. "$HERE/../lib.sh"
build_binary
ex_begin object-store "Object-store sink with an independent reader: a node writes batched Parquet files (dt=/hour= layout) to a local object store; DuckDB, a different Parquet implementation, reads them back and checks the rows."
trap '[ -n "${PID:-}" ] && kill -9 "$PID" 2>/dev/null || true' EXIT

step "write the config: batches of up to 1000 events become Parquet files under file://$WORK/lake"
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

show_cmd "tributary validate --config $WORK/config.yaml"
"$BIN" validate --config "$WORK/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
step "start the node"
show_cmd "tributary run --config $WORK/config.yaml"
mkfifo "$WORK/out"
"$BIN" run --config "$WORK/config.yaml" > "$WORK/out" 2> "$WORK/err" &
PID=$!
exec 3< "$WORK/out"
OTLP=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";; ready) break;; esac
done
[ -n "$OTLP" ] || fail "node did not report its address"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "OTLP receiver $OTLP, node log $WORK/err"

step "send 3000 OTLP log records (the route keeps severity 9 and above, so 2000 are stored)"
show_cmd "tributary send-test --endpoint http://$OTLP --count 3000 --batch 100"
T0="$(now)"
"$BIN" send-test --endpoint "http://$OTLP" --count 3000 --batch 100 --service demo | tee "$WORK/send.out" | grep -q "sent 3000" || fail "send-test"
note "$(cat "$WORK/send.out")"
step "stop the node with SIGTERM: it flushes the open batch to the object store before exiting"
kill -TERM "$PID"
while read -r line <&3; do :; done
wait "$PID" || fail "unclean exit"
PID=""
T1="$(now)"

GLOB="$WORK/lake/dt=*/hour=*/*.parquet"
FILES="$(ls $GLOB | wc -l | tr -d ' ')"
step "list the files and read them back with DuckDB"
note "objects under $WORK/lake:"
(cd "$WORK/lake" && ls dt=*/hour=*/*.parquet) | sed 's/^/    /' | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
show_cmd "duckdb -c \"SELECT count(*), count(DISTINCT severity_number), min(severity_number) FROM read_parquet('$GLOB')\""
[ "$FILES" -ge 1 ] && [ "$FILES" -le 4 ] || fail "expected a few coalesced files, found $FILES"
RESULT="$("$DUCKDB" -noheader -csv -c "
  SELECT count(*),
         count(DISTINCT severity_number),
         min(severity_number),
         sum(CASE WHEN json_extract_string(attributes, '\$.env') = 'prod' THEN 1 ELSE 0 END),
         sum(CASE WHEN json_extract_string(resource, '\$.\"service.name\"') = 'demo' THEN 1 ELSE 0 END)
  FROM read_parquet('$GLOB');")"
[ "$RESULT" = "2000,2,9,2000,2000" ] || fail "DuckDB read '$RESULT', want 2000,2,9,2000,2000 (rows, severities, min severity, env=prod rows, service rows)"
BYTES="$(cat $GLOB | wc -c | tr -d ' ')"
rate_line "events written and read back" 2000 "$(python3 -I -c "print(max($T1-$T0,0.001))")" "$BYTES"
note "drops: 1000 filtered at the route (severity below 9), 0 lost: 3000 sent, 2000 stored"
pass "2000 events in $FILES Parquet file(s), read back by DuckDB"
