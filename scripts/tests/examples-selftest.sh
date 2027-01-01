#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Checks the shared example helpers and the runner without starting any node.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
fail() { echo "FAIL examples-selftest: $*" >&2; exit 1; }

# test_all.sh --list names every example that has a test.sh, and only those.
want="$(for t in "$ROOT"/examples/*/test.sh; do basename "$(dirname "$t")"; done)"
got="$("$ROOT/examples/test_all.sh" --list)"
[ "$want" = "$got" ] || fail "--list differs from the examples on disk"

# lib.sh helpers.
OUT="$(QUIET=0 bash -c '. "$1/examples/lib.sh"; assert_eq a a x; rate_line demo 1000 2 2097152' _ "$ROOT")"
echo "$OUT" | grep -q 'demo: 1000 events in 2.00s = 500 events/s, 1.0 MiB/s' || fail "rate_line: $OUT"
[ -z "$(QUIET=1 bash -c '. "$1/examples/lib.sh"; rate_line demo 1000 2 2097152' _ "$ROOT")" ] || fail "rate_line must print nothing under QUIET=1"
if QUIET=1 bash -c '. "$1/examples/lib.sh"; assert_eq a b value' _ "$ROOT" 2>/dev/null; then fail "assert_eq must fail on a mismatch"; fi
QUIET=1 bash -c '. "$1/examples/lib.sh"; ok() { true; }; wait_for "a true condition" ok' _ "$ROOT" || fail "wait_for on a true condition"
# assert_top accepts a table whose marked stage is the busiest, and refuses the others.
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
printf 'STAGE BUSY\nsource:in 1 -\npipeline:main 400 10%%\nsink:file 400 70%%  <-- bottleneck\n' > "$T/good"
printf 'STAGE BUSY\npipeline:main 400 10%%  <-- bottleneck\nsink:file 400 70%%\n' > "$T/wrong-stage"
printf 'STAGE BUSY\npipeline:main 400 10%%\nsink:file 400 70%%\n' > "$T/none"
printf 'STAGE BUSY\npipeline:main 400 0%%  <-- bottleneck\nsink:file 400 0%%\n' > "$T/idle"
QUIET=1 bash -c '. "$1/examples/lib.sh"; assert_top "$2"' _ "$ROOT" "$T/good" || fail "assert_top rejects a consistent table"
for bad in wrong-stage none idle; do
  if QUIET=1 bash -c '. "$1/examples/lib.sh"; assert_top "$2"' _ "$ROOT" "$T/$bad" 2>/dev/null; then fail "assert_top accepts the $bad table"; fi
done
echo "examples-selftest: OK"
