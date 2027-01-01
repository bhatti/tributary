# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Shared helpers for the examples. Source it from an example's test.sh:
#
#   . "$(dirname "$0")/../lib.sh"
#   ex_begin otlp-to-file "OTLP logs in, a transform, NDJSON out"
#
# Every example then narrates what it does (steps, requests, responses, metrics, rates) and keeps
# its logs in target/examples/<name>/ so you can read them. QUIET=1 prints one line per example
# (what `make test-examples` uses); colours are off when output is not a terminal.
# A failed check calls `fail`, which prints the reason and the log paths and exits 1.

EX_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EX_TARGET="${CARGO_TARGET_DIR:-$EX_ROOT/target}"
QUIET="${QUIET:-0}"
if [ -t 1 ] && [ "$QUIET" != 1 ]; then C_B=$'\033[1m'; C_G=$'\033[32m'; C_R=$'\033[31m'; C_C=$'\033[36m'; C_0=$'\033[0m'; else C_B=; C_G=; C_R=; C_C=; C_0=; fi

say() { [ "$QUIET" = 1 ] || printf '%s\n' "$*"; }
ex_cleanup_hooks=()

# ex_begin NAME DESCRIPTION: makes target/examples/NAME (emptied), prints the header.
ex_begin() {
  EX_NAME="$1"; EX_DESC="$2"; EX_STEP=0
  WORK="$EX_TARGET/examples/$EX_NAME"
  rm -rf "$WORK"; mkdir -p "$WORK"
  EX_START="$(python3 -I -c 'import time;print(time.time())')"
  say ""
  say "${C_B}${C_C}== $EX_NAME ==${C_0}"
  say "$EX_DESC"
  say "logs and outputs of this run: $WORK"
  say "run the pieces yourself: see examples/$EX_NAME/README.md and scripts/tributary.sh"
  say "where the time goes on a node (its metrics address is the 'metrics=' line it prints): tributary top --endpoint HOST:PORT"
}

step() { EX_STEP=$((EX_STEP + 1)); say ""; say "${C_B}step $EX_STEP: $*${C_0}"; }
note() { say "  $*"; }
# show_cmd prints a command the example runs, as you could type it.
show_cmd() { say "  \$ $*"; }
# show_json pretty-prints a JSON document read from stdin, indented.
show_json() { if [ "$QUIET" = 1 ]; then cat > /dev/null; else python3 -I -c 'import json,sys
d=sys.stdin.read()
try: print("\n".join("    "+l for l in json.dumps(json.loads(d),indent=2).splitlines()))
except Exception: print("    "+d.strip()[:2000])'; fi; }
show_request() { say "  -> request: $*"; }
show_response() { say "  <- response: $*"; }

# show_top ADDR [SECONDS]: the command that shows per-stage rates, latency, saturation and the bottleneck.
show_top() { show_cmd "tributary top --endpoint $1 --interval ${2:-5}"; }

# metrics_table URL [PATTERN]: the tributary_ series of a node, as a short table.
metrics_table() {
  [ "$QUIET" = 1 ] && return 0
  show_top "$(echo "$1" | sed -e 's|^[a-z]*://||' -e 's|/metrics$||')"
  say "  metrics from $1 (drop series that are still 0 are not shown):"
  { curl -fsS "$1" 2>/dev/null | grep '^tributary_' | grep -v '^#' | grep -E "${2:-events_(received|sent|dropped)_total|bytes_(received|sent)_total|sink_queued_events|fleet_|usage_}" | grep -v 'events_dropped_total.* 0$' | sed 's/^/    /' | head -${METRICS_LINES:-14}; } || say "    (no matching series yet)"
  return 0
}

# rate_line LABEL EVENTS SECONDS [BYTES]: events/s and MiB/s.
rate_line() {
  [ "$QUIET" = 1 ] && return 0
  python3 -I - "$@" <<'PY'
import sys
label, ev, secs = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
bts = float(sys.argv[4]) if len(sys.argv) > 4 else 0
mib = f", {bts/secs/1048576:.1f} MiB/s" if bts else ""
print(f"  {label}: {ev:.0f} events in {secs:.2f}s = {ev/secs:,.0f} events/s{mib}")
PY
}

# assert_top OUTPUT_FILE: `tributary top` output names exactly one bottleneck, and it is the stage
# with the highest BUSY value in the same table (sources show "-" and are never named).
assert_top() {
  python3 -I - "$1" <<'PY' || fail "tributary top output is not consistent: $1"
import re, sys
lines = open(sys.argv[1]).read().splitlines()
rows = [l for l in lines if re.match(r"^(source|pipeline|sink):", l)]
marked = [l for l in rows if l.rstrip().endswith("<-- bottleneck")]
assert len(marked) == 1, f"want one bottleneck line, got {len(marked)}: {lines}"
def busy(l):
    m = re.search(r"(\d+)%", l)
    return int(m.group(1)) if m else -1
best = max(busy(l) for l in rows)
assert busy(marked[0]) == best and best > 0, f"bottleneck is not the busiest stage: {rows}"
PY
}

# top_under_load LOAD_PID ADDR OUTFILE SECONDS: runs `$BIN top` against a node while the load
# process LOAD_PID is still sending, prints the table and checks it names the busiest stage. If the
# load already ended there was nothing to measure, which it says instead of asserting.
top_under_load() {
  "$BIN" top --endpoint "$2" --interval "$4" > "$3" || fail "tributary top"
  if kill -0 "$1" 2>/dev/null; then assert_top "$3"; sed 's/^/  /' "$3"
  else echo "  (the load ended before the second sample, so top had no work to measure: use more events)"; fi
}

now() { python3 -I -c 'import time;print(time.time())'; }

free_port() { python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }

# wait_for DESCRIPTION CMD...: bounded polling of a condition (about 60 s), never a fixed delay.
wait_for() {
  local desc="$1"; shift; local i
  for i in $(seq 1 1200); do "$@" && return 0; python3 -I -c 'import select; select.select([], [], [], 0.05)'; done
  fail "timed out waiting for: $desc"
}

fail() {
  echo "${C_R}FAIL${C_0} ${EX_NAME:-example}: $*" >&2
  [ -n "${WORK:-}" ] && echo "logs: $WORK" >&2
  for f in "${WORK:-/nonexistent}"/*.err; do [ -f "$f" ] && { echo "--- last lines of $f" >&2; tail -5 "$f" >&2; }; done
  exit 1
}

assert_eq() { [ "$1" = "$2" ] || fail "${3:-value}: got '$1', want '$2'"; }

# pass MESSAGE: the last line of every example.
pass() {
  local secs; secs="$(python3 -I -c "import time;print(round(time.time()-$EX_START,1))")"
  echo "${C_G}PASS${C_0} $EX_NAME: $* (${secs}s)"
  [ "$QUIET" = 1 ] || echo "logs: $WORK"
}

# build_binary: builds the debug binary once per run and sets BIN.
build_binary() {
  local log; log="$(cargo build --quiet -p tributary --manifest-path "$EX_ROOT/Cargo.toml" 2>&1)" || { echo "$log" >&2; echo "FAIL: build" >&2; exit 1; }
  BIN="$EX_TARGET/debug/tributary"
}
