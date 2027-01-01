#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Bounded memory with a blocked sink: a node whose only destination never accepts a batch is offered
# far more events than its in-flight window can hold, and its memory must stay within a bound
# computed from the configuration, not from this run. Passes only if (1) the events held in the sink
# queue never exceed WINDOW x BATCH, (2) resident memory grows by no more than (WINDOW + senders) x
# BATCH x EVENT_CEILING + SLACK, (3) the refusals are counted (`tributary_source_rejected_total`), and (4)
# every accepted event is accounted for: received = queued + delivered + dropped, none silently lost.
# A measurement script: not part of `make test-examples`. Waits only on bounded polls of metrics.
# Usage: examples/bench/bench-memory.sh [refused batches to wait for]   (default 64)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
. "$HERE/../lib.sh"
REFUSED_TARGET="${1:-64}"
BATCH=100
# Sender connections: each holds one refused batch in the source while it waits to be accepted.
CONC=32
# The node's in-flight window, from crates/runtime/src/adapters/runtime.rs (`max_in_flight_batches`).
WINDOW=256
# Allowed bytes of memory per held event: far above the decoded size of the test events, so the
# bound is a statement about the window, not about this payload.
EVENT_CEILING=4096
SLACK_MB=64
BOUND_EVENTS=$((WINDOW * BATCH))
HELD_EVENTS=$(((WINDOW + CONC) * BATCH))
BOUND_MB=$((HELD_EVENTS * EVENT_CEILING / 1048576 + SLACK_MB))
EX_NAME=bench-memory
WORK="$(mktemp -d)"
cargo build --release --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>/dev/null
BIN="$ROOT/target/release/tributary"
PID=""; SENDER=""
trap 'rm -rf "$WORK"; for p in $SENDER $PID; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done' EXIT
DEAD="127.0.0.1:$(free_port)"   # nothing listens here: every write is refused, so batches stay queued
cat > "$WORK/c.yaml" <<YAML
capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: "127.0.0.1:0"}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: out
    retry: {initialBackoff: "60s", maxBackoff: "60s", maxAttempts: 100}
    http: {url: "http://$DEAD/ingest", format: FORMAT_NDJSON}
pipelines: [{id: main, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: main}]
YAML
mkfifo "$WORK/o"; "$BIN" run --config "$WORK/c.yaml" --drain-timeout 1 > "$WORK/o" 2>"$WORK/node.err" & PID=$!
exec 3< "$WORK/o"; OTLP=""; METRICS=""
while read -r l <&3; do case "$l" in *otlp_grpc=*) OTLP="${l##*otlp_grpc=}";; *metrics=*) METRICS="${l##*metrics=}";; ready) break;; esac; done
rss() { echo $(( $(ps -o rss= -p "$PID") / 1024 )); }
metric() { curl -fsS "http://$METRICS/metrics" | awk -v n="$1" -v l="${2:-.}" '$0 ~ "^"n && $0 ~ l {s+=$NF} END {print int(s)}'; }
refused() { [ "$(metric tributary_source_rejected_total 'reason="busy"')" -ge "$REFUSED_TARGET" ]; }
IDLE="$(rss)"
echo "bound from config: window $WINDOW batches x $BATCH events = $BOUND_EVENTS events queued (plus $CONC senders x $BATCH waiting = $HELD_EVENTS held); memory growth <= $BOUND_MB MB ($EVENT_CEILING B per held event + $SLACK_MB MB)"
echo "idle rss: $IDLE MB; sink http://$DEAD is not listening"
# An effectively endless backlog: the sender retries refused batches until stopped.
"$BIN" send-test --endpoint "http://$OTLP" --count 100000000 --batch "$BATCH" --concurrency $CONC > "$WORK/send.out" 2>&1 & SENDER=$!
wait_for "$REFUSED_TARGET batches refused" refused
RSS="$(rss)"; GROWTH=$((RSS - IDLE))
RECV="$(metric tributary_events_received_total 'stage="sink:out"')"
QUEUED="$(metric tributary_sink_queued_events 'stage="sink:out"')"
SENT="$(metric tributary_events_sent_total 'stage="sink:out"')"
DROPPED="$(metric tributary_events_dropped_total 'stage="sink:out"')"
REFUSED="$(metric tributary_source_rejected_total 'reason="busy"')"
kill "$SENDER" 2>/dev/null || true; wait "$SENDER" 2>/dev/null || true; SENDER=""
echo "after $REFUSED refused batches ($((REFUSED * BATCH)) events told to retry): accepted $RECV, queued $QUEUED, delivered $SENT, dropped $DROPPED"
echo "rss $RSS MB (idle $IDLE MB): growth $GROWTH MB, bound $BOUND_MB MB"
kill -TERM "$PID"; while read -r l <&3; do :; done; wait "$PID" || true; PID=""
[ "$QUEUED" -le "$BOUND_EVENTS" ] || { echo "FAIL: $QUEUED events queued, window allows $BOUND_EVENTS" >&2; exit 1; }
[ "$GROWTH" -le "$BOUND_MB" ] || { echo "FAIL: memory grew $GROWTH MB, bound $BOUND_MB MB" >&2; exit 1; }
[ "$RECV" -eq $((QUEUED + SENT + DROPPED)) ] || { echo "FAIL: $RECV accepted but $QUEUED queued + $SENT delivered + $DROPPED dropped" >&2; exit 1; }
[ "$QUEUED" -gt 0 ] || { echo "FAIL: nothing queued; the sink was not blocked" >&2; exit 1; }
echo "PASS: memory bounded by the window, $REFUSED refusals counted, every accepted event accounted for"
