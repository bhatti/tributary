#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Runs every example (examples/*/test.sh) and prints a summary.
#   examples/test_all.sh                run all, narrated
#   QUIET=1 examples/test_all.sh        one line per example (make test-examples)
#   examples/test_all.sh --list         names only
#   examples/test_all.sh --resume       skip what passed in the last run, start at the first failure
#   examples/test_all.sh redact dlq     run only these
# Each example keeps its logs in target/examples/<name>/ (the console capture is target/examples/logs/<name>.log).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
STATE="$TARGET/examples/.test_state"
mkdir -p "$TARGET/examples"

resume=0; list=0; names=()
for a in "$@"; do case "$a" in --resume) resume=1;; --list) list=1;; -h|--help) sed -n '4,10p' "$0" | sed 's/^# \{0,1\}//'; exit 0;; *) names+=("$a");; esac; done

all=(); for t in "$HERE"/*/test.sh; do all+=("$(basename "$(dirname "$t")")"); done
[ ${#names[@]} -gt 0 ] && all=("${names[@]}")
if [ "$list" = 1 ]; then printf '%s\n' "${all[@]}"; exit 0; fi

passed=0; failed=0; skipped=0; started="$(date +%s)"; failed_name=""
if [ "$resume" = 1 ] && [ -f "$STATE" ]; then last_pass="$(cat "$STATE")"; else last_pass=""; : > "$STATE"; fi
for n in "${all[@]}"; do
  [ -f "$HERE/$n/test.sh" ] || { echo "no such example: $n" >&2; failed=$((failed + 1)); failed_name="$n"; break; }
  if [ "$resume" = 1 ] && grep -qx "$n" "$STATE"; then echo "SKIP  $n (passed last time)"; skipped=$((skipped + 1)); continue; fi
  mkdir -p "$TARGET/examples/logs"; log="$TARGET/examples/logs/$n.log"
  t0="$(date +%s)"
  if [ "${QUIET:-0}" = 1 ]; then bash "$HERE/$n/test.sh" > "$log" 2>&1; rc=$?; else bash "$HERE/$n/test.sh" 2>&1 | tee "$log"; rc=${PIPESTATUS[0]}; fi
  secs=$(( $(date +%s) - t0 ))
  if [ "$rc" -eq 0 ]; then
    passed=$((passed + 1)); echo "$n" >> "$STATE"
    if [ "${QUIET:-0}" = 1 ]; then grep -E '^(PASS|SKIP)' "$log" | tail -1 || echo "PASS $n (${secs}s)"; else echo "---- $n: ok (${secs}s)"; fi
  else
    failed=$((failed + 1)); failed_name="$n"
    echo "FAIL  $n (${secs}s), last lines of $log:"; tail -20 "$log"
    echo "fix it, then: examples/test_all.sh --resume"
    break
  fi
done
echo ""
echo "$passed passed, $failed failed, $skipped skipped in $(( $(date +%s) - started ))s${failed_name:+ (stopped at $failed_name)}"
[ "$failed" -eq 0 ]
