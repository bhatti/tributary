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
. "$HERE/../lib.sh"
build_binary
ex_begin reload "Config reload (blue/green): run with config blue, send events, edit the file to green and SIGHUP, new events use green; an invalid config is refused and the node keeps serving green."
trap '[ -n "${PID:-}" ] && kill -9 "$PID" 2>/dev/null || true' EXIT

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

step "start the node with the blue config (a VRL transform sets attributes.generation = blue)"
show_cmd "tributary run --config $WORK/config.yaml"
mkfifo "$WORK/stdout" "$WORK/stderr"
"$BIN" run --config "$WORK/config.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout" 5< "$WORK/stderr"
OTLP=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";;
    ready)        break;;
  esac
done
[ -n "$OTLP" ] || fail "node did not report its address"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
step "send 100 events with the blue generation"
show_cmd "tributary send-test --endpoint http://$OTLP --count 100 --batch 10"
T0="$(now)"
"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | tee "$WORK/send.out" | grep -q "sent 100" || fail "send blue"
note "$(cat "$WORK/send.out")"

step "edit the config to green and send SIGHUP: a new generation is built beside the old one, swapped, and the old one drained"
show_cmd "kill -HUP <node pid>"
config green > "$WORK/config.yaml"
kill -HUP "$PID"
while read -r line <&3; do
  case "$line" in
    "reloaded generation=2 abandoned_events=0") note "node reports: $line"; break;;
    reloaded*) fail "unexpected reload result: $line";;
  esac
done
note "send 100 more events (now green)"
"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | grep -q "sent 100" || fail "send green"

step "write an invalid config (a pipeline output names a sink that does not exist) and send SIGHUP: refused, the node keeps serving green"
show_cmd "kill -HUP <node pid>"
# config is refused; the node keeps serving
echo "capabilities: [CAPABILITY_DATA]
sinks: [{id: out, file: {path: /nonexistent-dir/x}}]
pipelines: [{id: main, outputs: [{sink: nowhere}]}]" > "$WORK/config.yaml"
kill -HUP "$PID"
while read -r line <&5; do
  case "$line" in
    *"reload refused"*) note "node reports: $line"; break;;
  esac
done
"$BIN" send-test --endpoint "http://$OTLP" --count 100 --batch 10 --service demo | grep -q "sent 100" || fail "send after refused reload"

T1="$(now)"
rate_line "events sent across the two generations and the refused reload" 300 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
step "stop the node with SIGTERM and count generations in the output"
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
note "output $WORK/out.ndjson: $(grep -c blue "$WORK/out.ndjson") blue and $(grep -c green "$WORK/out.ndjson") green events; errors/drops: none, the refused reload changed nothing"
pass "blue 100, green 200 (after reload and after a refused reload), nothing lost"
