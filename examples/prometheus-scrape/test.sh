#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The Prometheus scrape source with a real process: the node scrapes its own /metrics, the
# route filter keeps one metric family, samples arrive as metric events with kind, labels and
# server.address, and SIGTERM drains cleanly. Waits on conditions, never on sleeps.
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
PORT="$(python3 -I -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
sed -e "s|127.0.0.1:9464|127.0.0.1:$PORT|g" -e "s|/tmp/tributary-scrape.ndjson|$WORK/out.ndjson|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
while read -r line <&3; do [ "$line" = ready ] && break; done

for _ in $(seq 1 600); do
  [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge 1 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ -s "$WORK/out.ndjson" ] || fail "no metric event delivered"
python3 -I - "$WORK/out.ndjson" "$PORT" <<'PY' || fail "metric event shape"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert all(r["metric"]["name"].startswith("tributary_events") for r in rows), "filter let another family through"
r = rows[0]
assert r["metric"]["kind"] in ("counter", "gauge"), r
assert r["attributes"]["env"] == "demo", r
assert r["attributes"]["server.address"] == "127.0.0.1:" + sys.argv[2], r
PY

M="$(curl -fsS "http://127.0.0.1:$PORT/metrics")"
echo "$M" | grep 'tributary_source_scrapes_total' | grep 'source="scrape"' | grep 'result="ok"' | grep -qv ' 0$' || fail "scrape not counted"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS prometheus-scrape: samples scraped from /metrics delivered as metric events, filtered by family, counted, clean drain"
