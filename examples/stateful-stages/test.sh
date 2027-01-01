#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Sample, suppress and lookup stages with a real process: 100 events sampled to 10, 50 events from
# 5 hosts suppressed to 5, events enriched from a CSV table, every dropped event counted with
# reason "filtered" and a lookup file that is missing refusing the config. Waits on conditions,
# never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin stateful-stages "Sample, suppress and lookup stages: 100 events sampled to 10, 50 events from 5 hosts suppressed to 5, events enriched from a CSV table; every dropped event is counted with reason filtered; a missing table refuses the config."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:810[123]|127.0.0.1:0|" \
  -e "s|/tmp/tributary-sampled.ndjson|$WORK/sampled.ndjson|" -e "s|/tmp/tributary-deduped.ndjson|$WORK/deduped.ndjson|" \
  -e "s|/tmp/tributary-enriched.ndjson|$WORK/enriched.ndjson|" \
  -e "s|examples/stateful-stages/teams.csv|$HERE/teams.csv|" "$HERE/config.yaml" > "$WORK/run.yaml"
step "validate the config"
show_cmd "tributary validate --config examples/stateful-stages/config.yaml"
"$BIN" validate --config "$WORK/run.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
step "start the node: three HTTP sources, one pipeline each (sample, suppress, lookup)"
show_cmd "tributary run --config examples/stateful-stages/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""; ADDRS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    "listening source="*) src="${line#listening source=}"; ADDRS="$ADDRS ${src%% *}=${src##*=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "sources:$ADDRS; metrics http://$METRICS/metrics; node log $WORK/stderr"
addr() { for a in $ADDRS; do if [ "${a%%=*}" = "$1" ]; then echo "${a#*=}"; fi; done; }
post() { curl -fsS -o /dev/null -X POST -H 'content-type: application/x-ndjson' --data-binary @- "http://$1/v1/events"; }
count() { if [ -f "$1" ]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
wait_lines() { for _ in $(seq 1 600); do [ "$(count "$1")" -ge "$2" ] && return 0; python3 -I -c 'import select; select.select([], [], [], 0.05)'; done; fail "$1 has $(count "$1") lines, want $2"; }

step "post 100 events to the sampled source, 50 (5 hosts) to the deduped source, 6 (3 hosts) to the enriched source"
T0="$(now)"
show_cmd "curl -X POST --data-binary @100-events.ndjson http://$(addr sampled)/v1/events"
python3 -I -c 'print("\n".join("{\"message\":\"m%d\",\"host\":\"web%d\"}" % (i, i % 5) for i in range(100)))' | post "$(addr sampled)"
python3 -I -c 'print("\n".join("{\"message\":\"m%d\",\"host\":\"web%d\"}" % (i, i % 5) for i in range(50)))' | post "$(addr deduped)"
python3 -I -c 'print("\n".join("{\"message\":\"m%d\",\"host\":\"web%d\"}" % (i, i % 3) for i in range(6)))' | post "$(addr enriched)"

wait_lines "$WORK/sampled.ndjson" 10
wait_lines "$WORK/deduped.ndjson" 5
wait_lines "$WORK/enriched.ndjson" 6
T1="$(now)"
step "check the outputs: counts, then an enriched event (the CSV row for web1 was joined in)"
note "sampled: $(count "$WORK/sampled.ndjson") of 100; deduped: $(count "$WORK/deduped.ndjson") of 50; enriched: $(count "$WORK/enriched.ndjson") of 6"
grep -m1 '"web1"' "$WORK/enriched.ndjson" | show_json
[ "$(count "$WORK/sampled.ndjson")" = 10 ] || fail "sampled: want exactly 10"
[ "$(count "$WORK/deduped.ndjson")" = 5 ] || fail "deduped: want exactly 5"
python3 -I - "$WORK/enriched.ndjson" <<'PY' || fail "lookup output wrong"
import json, sys
ev = [json.loads(l) for l in open(sys.argv[1])]
by_host = {}
for e in ev:
    by_host.setdefault(e["attributes"]["host"], []).append(e["attributes"])
assert all(a.get("lookup.team") == "payments" and a.get("lookup.pager") == "p1" for a in by_host["web1"]), by_host
assert all(a.get("lookup.team") == "search" for a in by_host["web2"]), by_host
assert all("lookup.team" not in a for a in by_host["web0"]), "a host not in the table passes unchanged"
PY

step "read the metrics: every dropped event is counted with reason=filtered"
metrics_table "http://$METRICS/metrics" 'events_dropped_total'
M="$(curl -fsS "http://$METRICS/metrics")"
dropped() { echo "$M" | grep '^tributary_events_dropped_total' | grep "$1" | grep 'reason="filtered"' | awk '{print $NF}' | head -1; }
S="$(dropped 'stage="pipeline:sample10"')"; D="$(dropped 'stage="pipeline:dedupe"')"
[ "${S%.*}" = 90 ] && [ "${D%.*}" = 45 ] || fail "dropped sampled=$S deduped=$D (want 90 and 45)"
rate_line "events posted to the three sources" 156 "$(python3 -I -c "print(max($T1-$T0,0.001))")"


step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"

step "start again with a lookup table that does not exist: the config is refused"
show_cmd "tributary run --config $WORK/bad.yaml   # lookup file $WORK/missing.csv"
# A lookup table that does not exist refuses the config; the node does not run without it.
sed -e "s|$HERE/teams.csv|$WORK/missing.csv|" "$WORK/run.yaml" > "$WORK/bad.yaml"
if "$BIN" run --config "$WORK/bad.yaml" >/dev/null 2>"$WORK/bad.err"; then fail "a missing lookup table must refuse to start"; fi
note "refused: $(head -1 "$WORK/bad.err")"
grep -q 'missing.csv' "$WORK/bad.err" || fail "the error must name the table: $(cat "$WORK/bad.err")"
pass "100 sampled to 10, 50 suppressed to 5, lookup enriched, drops counted, missing table refused"
