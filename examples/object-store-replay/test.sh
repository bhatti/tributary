#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Archive and replay with real processes: node 1 writes Parquet archive objects through the
# object-store sink, then node 2 replays them (plus a gzip JSON-lines object a "foreign" tool
# dropped and an object it cannot read) through the object store source into a file. A restart
# delivers only a newly dropped object. The expected events come from what the script sent, not
# from the code. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin object-store-replay "Archive and replay: node 1 writes Parquet objects through the object-store sink; node 2 replays them, plus a gzip JSON-lines object a foreign tool dropped and an object it cannot read, into a file; a restart delivers only a newly dropped object."
trap '[ -n "${PID:-}" ] && kill -9 "$PID" 2>/dev/null || true' EXIT
mkdir "$WORK/lake" "$WORK/state"

# $1 = yaml file; starts a node in the background and waits until it is ready.
start() {
  rm -f "$WORK/stdout"; mkfifo "$WORK/stdout"
  "$BIN" run --config "$1" > "$WORK/stdout" 2> "$WORK/stderr" &
  PID=$!
  exec 3< "$WORK/stdout"
  LINES_SEEN=""
  while read -r line <&3; do
    LINES_SEEN="$LINES_SEEN$line"$'\n'
    case "$line" in ready) break;; esac
  done
}
stop() {
  kill -TERM "$PID"
  STOPPED=0
  while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
  wait "$PID" || fail "node exit code $?"
  PID=""
  [ "$STOPPED" = 1 ] || fail "no clean stop"
  exec 3<&-
}
wait_lines() { # file count
  for _ in $(seq 1 1200); do
    [ -f "$1" ] && [ "$(wc -l < "$1")" -ge "$2" ] && return 0
    python3 -I -c 'import select; select.select([], [], [], 0.05)'
  done
  fail "fewer than $2 lines in $1"
}

# 1. Archive three events as Parquet.
step "Archive three events as Parquet."
cat > "$WORK/archive.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
sources: [{id: app, http: {listen: "127.0.0.1:0"}}]
sinks:
  - id: lake
    batching: {maxEvents: 1000, maxDelay: "30s"}
    objectStore: {url: "file://$WORK/lake"}
pipelines: [{id: main, outputs: [{sink: lake}]}]
routes: [{source: app, pipeline: main}]
YAML
show_cmd "tributary run --config $WORK/archive.yaml   # http source, object-store sink file://$WORK/lake"
start "$WORK/archive.yaml"
HTTP="$(printf '%s' "$LINES_SEEN" | sed -n 's/.*source=app http=//p')"
[ -n "$HTTP" ] || fail "no http address"
note "node 1 HTTP source $HTTP, log $WORK/stderr"
show_cmd "curl -X POST http://$HTTP/v1/events --data-binary @3-events.ndjson"
note "request body: archived one (error, web1), archived two, archived three (warn)"
curl -fsS -X POST "http://$HTTP/v1/events" -H 'content-type: application/x-ndjson' \
  --data-binary $'{"message":"archived one","level":"error","host":"web1"}\n{"message":"archived two"}\n{"message":"archived three","level":"warn"}\n' >/dev/null || fail "post"
stop
ls "$WORK"/lake/dt=*/hour=*/*.parquet >/dev/null 2>&1 || fail "no Parquet object was written"
note "objects in the lake: $(cd "$WORK/lake" && ls dt=*/hour=*/*.parquet | tr '\n' ' ')"

# 2. A foreign tool drops a gzip JSON-lines object (one bad line) and an object of no known kind.
step "A foreign tool drops a gzip JSON-lines object (one bad line) and an object of no known kind."
python3 -I - "$WORK/lake" <<'PY'
import gzip, sys
with gzip.open(sys.argv[1] + "/foreign.ndjson.gz", "wb") as f:
    f.write(b'{"message":"foreign one"}\nthis is not json\n{"message":"foreign two","level":"info"}\n')
open(sys.argv[1] + "/notes.csv", "w").write("a,b\n")
PY
note "dropped foreign.ndjson.gz (3 lines, one is not JSON) and notes.csv (unknown kind) into $WORK/lake"

# 3. Replay everything.
step "Replay everything."
cat > "$WORK/replay.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: archive, objectStore: {url: "file://$WORK/lake", stateDir: "$WORK/state", interval: "1s"}}]
sinks: [{id: out, file: {path: "$WORK/out.ndjson"}}]
pipelines: [{id: main, outputs: [{sink: out}]}]
routes: [{source: archive, pipeline: main}]
YAML
show_cmd "tributary validate --config $WORK/replay.yaml"
"$BIN" validate --config "$WORK/replay.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
show_cmd "tributary run --config $WORK/replay.yaml   # object-store source lists file://$WORK/lake every second"
T0="$(now)"
start "$WORK/replay.yaml"
METRICS="$(printf '%s' "$LINES_SEEN" | sed -n 's/.*metrics=//p')"
[ -n "$METRICS" ] || fail "no metrics address"
wait_lines "$WORK/out.ndjson" 5
# The listing and the objects are counted: 2 delivered, 1 skipped (and the bad line dropped as invalid).
for _ in $(seq 1 600); do
  PROM="$(curl -fsS "http://$METRICS/metrics" || true)"
  printf '%s' "$PROM" | grep -q 'tributary_source_objects_total{.*result="skipped".*} 1' && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
T1="$(now)"
note "node 2 metrics http://$METRICS/metrics"
metrics_table "http://$METRICS/metrics" 'source_objects_total|events_(received|sent|dropped)_total'
printf '%s' "$PROM" | grep 'tributary_source_objects_total' | grep 'result="ok"' | grep -q ' 2$' || fail "want 2 objects ok: $(printf '%s' "$PROM" | grep tributary_source_objects)"
printf '%s' "$PROM" | grep 'tributary_source_objects_total' | grep 'result="skipped"' | grep -q ' 1$' || fail "want 1 object skipped"
printf '%s' "$PROM" | grep 'tributary_events_dropped_total' | grep 'reason="invalid"' | grep -q ' 1$' || fail "want 1 invalid line"
stop
rate_line "events replayed (2 objects ok, 1 skipped, 1 bad line)" 5 "$(python3 -I -c "print(max($T1-$T0,0.001))")"
note "first replayed event:"
head -1 "$WORK/out.ndjson" | show_json
python3 -I - "$WORK/out.ndjson" 5 <<'PY' || fail "replayed events differ"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert len(rows) == int(sys.argv[2]), len(rows)
bodies = sorted(r["body"] for r in rows)
assert bodies == ["archived one", "archived three", "archived two", "foreign one", "foreign two"], bodies
one = next(r for r in rows if r["body"] == "archived one")
assert one["attributes"]["host"] == "web1" and one["severity_number"] == 17, one
PY

# 4. Restart: only an object dropped meanwhile is delivered.
step "Restart: only an object dropped meanwhile is delivered."
printf '{"message":"late"}\n' > "$WORK/lake/late.ndjson"
note "dropped late.ndjson into the lake, restarting node 2 on the same state directory"
start "$WORK/replay.yaml"
wait_lines "$WORK/out.ndjson" 6
stop
[ "$(wc -l < "$WORK/out.ndjson")" -eq 6 ] || fail "a delivered object was delivered again"
grep -q '"body":"late"' "$WORK/out.ndjson" || fail "the new object was not delivered"
pass "Parquet archive and gzip JSON lines replayed (bad line and unreadable object counted), restart delivered only the new object, clean drain"
