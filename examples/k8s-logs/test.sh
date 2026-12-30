#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The Kubernetes logs source with a real process over a kubelet-style directory: partial CRI
# lines are joined, the event time and stream come from the line, the path names the pod, another
# namespace is not read, a line appended later is picked up, and the DaemonSet manifest's own
# config and the events Deployment's config validate. Waits on conditions, never on sleeps.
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
# The collector's own manifest carries a config: it must be valid for this binary.
awk '/logs.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/daemonset.yaml" | sed 's/^    //' > "$WORK/daemonset-config.yaml"
"$BIN" validate --config "$WORK/daemonset-config.yaml" | grep -q '^OK' || fail "DaemonSet config rejected"

awk '/events.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/events.yaml" | sed 's/^    //' > "$WORK/events-config.yaml"
"$BIN" validate --config "$WORK/events-config.yaml" | grep -q '^OK' || fail "events config rejected"

awk '/metrics.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/metrics.yaml" | sed 's/^    //' > "$WORK/metrics-config.yaml"
"$BIN" validate --config "$WORK/metrics-config.yaml" | grep -q '^OK' || fail "metrics config rejected"

mkdir -p "$WORK/pods/shop_cart-1_uid-a/web" "$WORK/pods/other_db-1_uid-b/pg"
printf '2026-12-27T10:00:00.5Z stdout P hello \n2026-12-27T10:00:00.6Z stdout F world\n2026-12-27T10:00:01Z stderr F oops\n' > "$WORK/pods/shop_cart-1_uid-a/web/0.log"
printf '2026-12-27T10:00:00Z stdout F not wanted\n' > "$WORK/pods/other_db-1_uid-b/pg/0.log"
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-pods-state|$WORK/state|" -e "s|/tmp/tributary-pods|$WORK/pods|" \
  -e "s|/tmp/tributary-k8s-logs.ndjson|$WORK/out.ndjson|" "$HERE/config.yaml" > "$WORK/run.yaml"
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

wait_lines() {
  for _ in $(seq 1 600); do
    [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge "$1" ] && return 0
    python3 -I -c 'import select; select.select([], [], [], 0.05)'
  done
  fail "timed out waiting for $1 events"
}
wait_lines 2
printf '2026-12-27T10:00:05Z stdout F later\n' >> "$WORK/pods/shop_cart-1_uid-a/web/0.log"
wait_lines 3

python3 -I - "$WORK/out.ndjson" <<'PY' || fail "event shape"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
assert sorted(r["body"] for r in rows) == ["hello world", "later", "oops"], rows
hello = next(r for r in rows if r["body"] == "hello world")
assert hello["time_unix_nano"] == 1798365600500000000, hello
a = hello["attributes"]
assert (a["k8s.namespace.name"], a["k8s.pod.name"], a["k8s.pod.uid"], a["k8s.container.name"]) == ("shop", "cart-1", "uid-a", "web"), a
assert a["k8s.container.restart_count"] == 0 and a["log.iostream"] == "stdout", a
assert next(r for r in rows if r["body"] == "oops")["attributes"]["log.iostream"] == "stderr"
PY

M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:pods"')"
OUT="$(val tributary_events_sent_total 'stage="source:pods"')"
[ "${IN%.*}" = 3 ] && [ "${OUT%.*}" = 3 ] || fail "metrics in=$IN out=$OUT (want 3/3)"

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS k8s-logs: CRI partial lines joined, pod identity from the path, other namespace skipped, appended line followed, DaemonSet, events and metrics configs valid, clean drain"
