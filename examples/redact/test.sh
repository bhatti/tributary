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
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"
mkdir "$WORK/logs"
printf '%s\n' \
  'user bob@example.com paid with 4111 1111 1111 1111' \
  'card 5500-0000-0000-0004 declined for ann.lee+shop@mail.example.org' \
  'health check ok' > "$WORK/logs/app.log"
sed -e "s|/tmp/tributary-redact-state|$WORK/state|" -e "s|/tmp/tributary-redact.ndjson|$WORK/out.ndjson|" \
  -e "s|/tmp/tributary-redact/|$WORK/logs/|" -e "s|127.0.0.1:9464|127.0.0.1:0|" "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
METRICS=""
while read -r line <&3; do
  case "$line" in
    *metrics=*) METRICS="${line##*metrics=}";;
    ready)      break;;
  esac
done
[ -n "$METRICS" ] || fail "node did not report its metrics address"

for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 3 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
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
echo "PASS redact: card numbers and emails masked before the sink, clean line unchanged, 3 of 3 delivered, clean drain"
