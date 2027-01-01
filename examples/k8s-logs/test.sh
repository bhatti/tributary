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
. "$HERE/../lib.sh"
build_binary
ex_begin k8s-logs "The Kubernetes logs source over a kubelet-style directory: partial CRI lines are joined, the event time and stream come from the line, the path names the pod, another namespace is not read, a later line is followed."
trap '[ -n "${PID:-}" ] && kill "$PID" 2>/dev/null || true' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/k8s-logs/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"
# The collector's own manifest carries a config: it must be valid for this binary.
step "validate the configs shipped in the Kubernetes manifests (DaemonSet, events Deployment, metrics Deployment)"
awk '/logs.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/daemonset.yaml" | sed 's/^    //' > "$WORK/daemonset-config.yaml"
"$BIN" validate --config "$WORK/daemonset-config.yaml" | grep -q '^OK' || fail "DaemonSet config rejected"

awk '/events.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/events.yaml" | sed 's/^    //' > "$WORK/events-config.yaml"
"$BIN" validate --config "$WORK/events-config.yaml" | grep -q '^OK' || fail "events config rejected"

awk '/metrics.yaml: \|/{f=1;next} /^---/{f=0} f' "$ROOT/deploy/k8s/logs-collector/metrics.yaml" | sed 's/^    //' > "$WORK/metrics-config.yaml"
"$BIN" validate --config "$WORK/metrics-config.yaml" | grep -q '^OK' || fail "metrics config rejected"

note "all three configs are valid for this binary"
step "lay out two pods like the kubelet does (namespace_pod_uid/container/N.log); only namespace shop is wanted"
mkdir -p "$WORK/pods/shop_cart-1_uid-a/web" "$WORK/pods/other_db-1_uid-b/pg"
printf '2026-12-27T10:00:00.5Z stdout P hello \n2026-12-27T10:00:00.6Z stdout F world\n2026-12-27T10:00:01Z stderr F oops\n' > "$WORK/pods/shop_cart-1_uid-a/web/0.log"
printf '2026-12-27T10:00:00Z stdout F not wanted\n' > "$WORK/pods/other_db-1_uid-b/pg/0.log"
note "shop/cart-1 web/0.log (CRI format, P = partial line, F = full):"
sed 's/^/    /' "$WORK/pods/shop_cart-1_uid-a/web/0.log" | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|/tmp/tributary-pods-state|$WORK/state|" -e "s|/tmp/tributary-pods|$WORK/pods|" \
  -e "s|/tmp/tributary-k8s-logs.ndjson|$WORK/out.ndjson|" "$HERE/config.yaml" > "$WORK/run.yaml"
step "start the node on the pod log directory $WORK/pods"
show_cmd "tributary run --config examples/k8s-logs/config.yaml"
mkfifo "$WORK/stdout"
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
metrics_table "http://$METRICS/metrics"

wait_lines() {
  for _ in $(seq 1 600); do
    [ "$(wc -l < "$WORK/out.ndjson" 2>/dev/null || echo 0)" -ge "$1" ] && return 0
    python3 -I -c 'import select; select.select([], [], [], 0.05)'
  done
  fail "timed out waiting for $1 events"
}
T0="$(now)"
wait_lines 2
step "append one line to the log while the node runs"
printf '2026-12-27T10:00:05Z stdout F later\n' >> "$WORK/pods/shop_cart-1_uid-a/web/0.log"
wait_lines 3
T1="$(now)"
step "check the 3 delivered events"
note "the joined line as delivered:"
grep 'hello world' "$WORK/out.ndjson" | show_json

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

step "read the metrics: 3 in, 3 out; the other namespace was never read"
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
M="$(curl -fsS "http://$METRICS/metrics")"
val() { echo "$M" | grep "^$1" | grep "$2" | awk '{print $NF}' | head -1; }
IN="$(val tributary_events_received_total 'stage="source:pods"')"
OUT="$(val tributary_events_sent_total 'stage="source:pods"')"
[ "${IN%.*}" = 3 ] && [ "${OUT%.*}" = 3 ] || fail "metrics in=$IN out=$OUT (want 3/3)"
rate_line "log lines delivered" 3 "$(python3 -I -c "print(max($T1-$T0,0.001))")"


step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "CRI partial lines joined, pod identity from the path, other namespace skipped, appended line followed, DaemonSet, events and metrics configs valid, clean drain"
