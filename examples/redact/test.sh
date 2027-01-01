#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Masking with a real process: card numbers and email addresses are replaced before the sink
# sees them, lines without sensitive data pass unchanged, nothing is dropped. Waits on
# conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin redact "Masking: card numbers and email addresses are replaced by a VRL transform before the sink sees them; lines without sensitive data pass unchanged; nothing is dropped."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/redact/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
step "write the input log file (3 lines, 2 with sensitive data)"
mkdir "$WORK/logs"
printf '%s\n' \
  'user bob@example.com paid with 4111 1111 1111 1111' \
  'card 5500-0000-0000-0004 declined for ann.lee+shop@mail.example.org' \
  'health check ok' > "$WORK/logs/app.log"
note "input $WORK/logs/app.log:"
sed 's/^/    /' "$WORK/logs/app.log" | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
sed -e "s|/tmp/tributary-redact-state|$WORK/state|" -e "s|/tmp/tributary-redact.ndjson|$WORK/out.ndjson|" \
  -e "s|/tmp/tributary-redact/|$WORK/logs/|" -e "s|127.0.0.1:9464|127.0.0.1:0|" "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node: the fileTail source reads the file from the beginning"
show_cmd "tributary run --config examples/redact/config.yaml"
mkfifo "$WORK/stdout"
T0="$(now)"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$METRICS" ] || fail "node did not report its metrics address"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "metrics http://$METRICS/metrics, node log $WORK/stderr"

step "wait for the 3 lines to reach the output file"

for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 3 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done

T1="$(now)"
note "output $WORK/out.ndjson (body field):"
python3 -I -c 'import json,sys
for l in open(sys.argv[1]): print("    " + json.loads(l)["body"])' "$WORK/out.ndjson" | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
step "read the metrics: 3 in, 3 out, nothing dropped"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
rate_line "lines masked and delivered" 3 "$(python3 -I -c "print(max($T1-$T0,0.001))")"

step "stop the node with SIGTERM, then check the output for leaks"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"

python3 -I - "$WORK/out.ndjson" <<'PY' || fail "masked output"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
bodies = sorted(r["body"] for r in rows)
assert bodies == sorted([
    "user [email] paid with [card]",
    "card [card] declined for [email]",
    "health check ok",
]), bodies
raw = open(sys.argv[1]).read()
for secret in ("4111", "5500", "example.com", "mail.example.org"):
    assert secret not in raw, secret
PY
pass "card numbers and emails masked before the sink, clean line unchanged, 3 of 3 delivered, clean drain"
