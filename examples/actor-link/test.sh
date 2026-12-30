#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Nodes talk as actors, real processes:
#   an edge node's actor sink sends batches to the center's actor source (PlexSpaces node gRPC);
#   the center is killed (kill -9); the edge keeps accepting and retrying; the center restarts on
#   the same address and every event arrives. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
EDGE=""; CENTER=""
trap 'rm -rf "$WORK"; for p in $EDGE $CENTER; do kill -9 "$p" 2>/dev/null || true; done' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
N1=1000; N2=1500

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
EDGE_PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
# Per-host platform files (PlexSpaces release spec): identity, listen address, database, auth.
release() { # release NODE_ID PORT
  cat > "$WORK/$1.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: $1, listen_addr: "127.0.0.1:$2"}
runtime:
  db: {connection_string: "sqlite://$WORK/$1.db", auto_migrate: true}
  security: {disable_auth: true, mtls: {enable_mtls: false}}
YAML
}
release center "$PORT"
release edge "$EDGE_PORT"
cat > "$WORK/center.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: from_edge, actor: {}}]
sinks: [{id: file, file: {path: $WORK/out.ndjson}}]
pipelines: [{id: pass, outputs: [{sink: file}]}]
routes: [{source: from_edge, pipeline: pass}]
YAML
cat > "$WORK/edge.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: center, address: "http://127.0.0.1:$PORT"}]}
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: to_center
    retry: {initialBackoff: "0.05s", maxBackoff: "0.5s", maxAttempts: 100}
    circuitBreaker: {failureThreshold: 3, openFor: "1s"}
    actor: {peer: center, source: from_edge, ackTimeout: "2s"}
pipelines: [{id: pass, outputs: [{sink: to_center}]}]
routes: [{source: in, pipeline: pass}]
YAML

# start NAME CONFIG -> sets <NAME>_PID, <NAME>_OTLP (if any), <NAME>_METRICS from the startup lines
start() {
  local name="$1" cfg="$2"
  mkfifo "$WORK/$name.out"
  "$BIN" run --config "$cfg" --release-config "$WORK/$name.release.yaml" > "$WORK/$name.out" 2> "$WORK/$name.err" &
  local pid=$!
  exec 4< "$WORK/$name.out"
  local otlp="" metrics="" line
  while read -r line <&4; do
    case "$line" in
      *otlp_grpc=*) otlp="${line##*otlp_grpc=}";;
      *metrics=*)   metrics="${line##*metrics=}";;
      ready)        break;;
    esac
  done
  [ -n "$metrics" ] || fail "$name did not report its metrics address"
  eval "${name}_PID=$pid; ${name}_OTLP=$otlp; ${name}_METRICS=$metrics"
  rm -f "$WORK/$name.out"
}
metric() { curl -fsS "http://$1/metrics" | grep "^$2" | grep "$3" | awk '{print int($NF)}' | head -1; }
wait_for() { local desc="$1"; shift; for _ in $(seq 1 30000); do "$@" && return 0; done; fail "timed out waiting for: $desc"; }

# 1. both up: events flow edge -> center as actor messages
start center "$WORK/center.yaml"; CENTER=$center_PID
start edge "$WORK/edge.yaml"; EDGE=$edge_PID
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N1 --batch 100 --service demo | grep -q "sent $N1" || fail "send-test 1"
sent() { [ "$(metric "$edge_METRICS" tributary_events_sent_total 'stage="sink:to_center"' || true)" = "$1" ]; }
wait_for "first $N1 events acknowledged by the center" sent $N1

# 2. the center dies hard; the edge keeps accepting
kill -9 "$CENTER"; wait "$CENTER" 2>/dev/null || true; CENTER=""
"$BIN" send-test --endpoint "http://$edge_OTLP" --count $N2 --batch 100 --service demo | grep -q "sent $N2" || fail "send-test 2 (edge must accept while the center is down)"
retrying() { [ "$(metric "$edge_METRICS" tributary_sink_retries_total 'stage="sink:to_center"' || true)" -gt 0 ]; }
wait_for "the edge to start retrying" retrying

# 3. the center comes back on the same address; everything arrives
start center "$WORK/center.yaml"; CENTER=$center_PID
wait_for "all $((N1 + N2)) events acknowledged" sent $((N1 + N2))

kill -TERM "$EDGE" "$CENTER"; wait "$EDGE" "$CENTER" || fail "unclean exit"; EDGE=""; CENTER=""
LINES="$(wc -l < "$WORK/out.ndjson" | tr -d ' ')"
[ "$LINES" = "$((N1 + N2))" ] || fail "center has $LINES events, want $((N1 + N2))"
echo "PASS actor-link: $((N1 + N2)) events crossed nodes as actor messages, across a kill -9 of the receiver"
