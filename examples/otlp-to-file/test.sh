#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# End-to-end test of the walking skeleton, no mocks:
#   validate good and bad configs -> run a node -> send OTLP logs -> scrape /metrics
#   -> SIGTERM -> check exit code, drain, and the output file.
# Waits on conditions (blocking reads), never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; [ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. config validation
"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "good config rejected"
set +e; "$BIN" validate --config "$HERE/bad-config.yaml" >/dev/null 2>"$WORK/bad.err"; rc=$?; set -e
[ "$rc" -eq 2 ] || fail "bad config exit code $rc, want 2"
grep -q "unknown sink 'nowhere'" "$WORK/bad.err" || fail "bad config error does not name the problem"

# 2. run a node on free ports; output file in the work dir
sed -e "s|127.0.0.1:4317|127.0.0.1:0|" -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-demo.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
OTLP=""; METRICS=""
while read -r line <&3; do
  case "$line" in
    *otlp_grpc=*) OTLP="${line##*otlp_grpc=}";;
    *metrics=*)   METRICS="${line##*metrics=}";;
    ready)        break;;
  esac
done
[ -n "$OTLP" ] && [ -n "$METRICS" ] || fail "node did not report its addresses"
curl -fsS "http://$METRICS/live" >/dev/null || fail "/live"
curl -fsS "http://$METRICS/ready" >/dev/null || fail "/ready"

# 3. send 3000 events (severities cycle DEBUG, INFO, ERROR)
"$BIN" send-test --endpoint "http://$OTLP" --count 3000 --batch 100 --service demo | grep -q "sent 3000" || fail "send-test"

# 4. metrics: in = out + dropped at the source stage
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | grep "${3:-.}" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:otlp"')"
OUT="$(val tributary_events_sent_total 'stage="source:otlp"')"
DROP="$(val tributary_events_dropped_total 'stage="source:otlp"' 'reason="filtered"')"
[ "${IN%.*}" = 3000 ] && [ "${OUT%.*}" = 2000 ] && [ "${DROP%.*}" = 1000 ] || fail "metrics in=$IN out=$OUT dropped=$DROP (want 3000/2000/1000)"

# 5. graceful stop: SIGTERM, drain, exit 0
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "node did not report a clean stop"

# 6. output file content
python3 -I - "$WORK/out.ndjson" <<'PY' || fail "output file content"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert len(rows) == 2000, len(rows)
assert all(r["severity_number"] >= 9 for r in rows)
assert all(r["attributes"]["env"] == "prod" and "service" in r["attributes"] and "seq" not in r["attributes"] for r in rows)
assert all(r["resource"]["service.name"] == "demo" for r in rows)
PY
echo "PASS otlp-to-file: 3000 in, 2000 delivered, 1000 filtered, clean drain"
