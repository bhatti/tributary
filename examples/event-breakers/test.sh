#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Event breakers with a real process: a multiline TCP stream (a stack trace stays one event, the
# open record is delivered when the sender goes idle), JSON lines (structured body, a bad line is
# flagged not dropped) and CSV datagrams (named fields). Reads the results back from the file sink
# and checks the counting rule on /metrics. Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:514[123]|127.0.0.1:0|" \
  -e "s|/tmp/tributary-breakers.ndjson|$WORK/out.ndjson|" "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""; ADDRS=""
while read -r line <&3; do
  case "$line" in
    "listening source="*) src="${line#listening source=}"; ADDRS="$ADDRS ${src%% *}=${src##*=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
addr() { for a in $ADDRS; do if [ "${a%%=*}" = "$1" ]; then echo "${a#*=}"; fi; done; }
STACK="$(addr stack)"; JSONL="$(addr jsonl)"; ROWS="$(addr rows)"
[ -n "$METRICS" ] && [ -n "$STACK" ] && [ -n "$JSONL" ] && [ -n "$ROWS" ] || fail "node did not report its addresses ($ADDRS)"

python3 -I - "$STACK" "$JSONL" "$ROWS" "$WORK/out.ndjson" <<'PY' || fail "could not send, or fewer than 6 events arrived"
import select, socket, sys, time
def hp(s): h, p = s.rsplit(":", 1); return h, int(p)
stack, jsonl, rows = (hp(a) for a in sys.argv[1:4])
out = sys.argv[4]
# Kept open until the events arrive: the last record is delivered by the idle flush, not by close.
keep = socket.create_connection(stack)
keep.sendall(b"2026-12-27 boom\n  at a\n  at b\n2026-12-27 open\n  more\n")
with socket.create_connection(jsonl) as c:
    c.sendall(b'{"user":"ann","n":3}\nnot json\n')
u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
u.sendto(b'10.0.0.1,"hello, world"\n10.0.0.2,bye\n', rows)
deadline = time.time() + 30
while time.time() < deadline:
    try:
        n = sum(1 for _ in open(out))
    except OSError:
        n = 0
    if n >= 6:
        sys.exit(0)
    select.select([], [], [], 0.05)
sys.exit(1)
PY

python3 -I - "$WORK/out.ndjson" <<'PY' || fail "events are not what the breakers should produce"
import json, sys
ev = [json.loads(l) for l in open(sys.argv[1])]
assert len(ev) == 6, len(ev)
bodies = [e["body"] for e in ev]
assert "2026-12-27 boom\n  at a\n  at b" in bodies, "stack trace must stay one event"
assert "2026-12-27 open\n  more" in bodies, "idle flush must deliver the open record"
j = [b for b in bodies if isinstance(b, dict) and "user" in b]
assert j == [{"user": "ann", "n": 3}], j
bad = [e for e in ev if e["body"] == "not json"]
assert len(bad) == 1 and "breaker.parse_error" in json.dumps(bad[0]), "bad JSON must be flagged, not dropped"
rows = [b for b in bodies if isinstance(b, dict) and "ip" in b]
assert {"ip": "10.0.0.1", "message": "hello, world"} in rows and {"ip": "10.0.0.2", "message": "bye"} in rows, rows
PY

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
for pair in stack:2 jsonl:2 rows:2; do
  s="${pair%%:*}"; want="${pair##*:}"
  IN="$(val tributary_events_received_total "stage=\"source:$s\"")"
  OUT="$(val tributary_events_sent_total "stage=\"source:$s\"")"
  [ "${IN%.*}" = "$want" ] && [ "${OUT%.*}" = "$want" ] || fail "source $s: in=$IN out=$OUT (want $want/$want)"
done

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS event-breakers: multiline stream kept whole and idle-flushed, JSON structured and bad line flagged, CSV fields named, counting rule balanced"
