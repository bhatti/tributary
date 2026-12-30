#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Config reload (blue/green) with a real process, no mocks:
#   run with config "blue" -> send events -> edit the file to "green", SIGHUP -> new events use green
#   -> write an invalid config, SIGHUP -> refused, the node keeps serving green -> SIGTERM.
# Waits on the node's own output lines (blocking reads), never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill -9 "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

config() { # config GENERATION
  cat <<YAML
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: out, file: {path: "$WORK/out.ndjson"}}]
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms:
      - vrl: {source: '.attributes.generation = "$1"'}
routes: [{source: in, pipeline: main}]
YAML
}
config blue > "$WORK/config.yaml"

mkfifo "$WORK/stdout" "$WORK/stderr"
"$BIN" run --config "$WORK/config.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout" 5< "$WORK/stderr"
OTLP=""
while read -r line <&3; do
  case "$line" in
    *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";;
    ready)        break;;
  esac
done
[ -n "$OTLP" ] || fail "node did not report its address"

"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | grep -q "sent 100" || fail "send blue"

# reload to green
config green > "$WORK/config.yaml"
kill -HUP "$PID"
while read -r line <&3; do
  case "$line" in
    "reloaded generation=2 abandoned_events=0") break;;
    reloaded*) fail "unexpected reload result: $line";;
  esac
done
"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | grep -q "sent 100" || fail "send green"

# an invalid config is refused; the node keeps serving
echo "capabilities: [CAPABILITY_DATA]
sinks: [{id: out, file: {path: /nonexistent-dir/x}}]
pipelines: [{id: main, outputs: [{sink: nowhere}]}]" > "$WORK/config.yaml"
kill -HUP "$PID"
while read -r line <&5; do
  case "$line" in
    *"reload refused"*) break;;
  esac
done
"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | grep -q "sent 100" || fail "send after refused reload"

kill -TERM "$PID"
while read -r line <&3; do :; done
wait "$PID" || fail "unclean exit"
PID=""

python3 -I - "$WORK/out.ndjson" <<'PY' || fail "output content"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
gens = [r["attributes"]["generation"] for r in rows]
assert len(rows) == 300, len(rows)
assert gens.count("blue") == 100 and gens.count("green") == 200, (gens.count("blue"), gens.count("green"))
PY
echo "PASS reload: blue 100, green 200 (after reload and after a refused reload), nothing lost"
