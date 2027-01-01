#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Start, watch and stop a leader and workers on this machine, each in the background with its own
# log, so you can read what it does. State lives in target/run/<name>/ (pid, log, config, ports).
#
#   scripts/tributary.sh build                 build the binary (PROFILE=release for a release build)
#   scripts/tributary.sh start-leader          start the control node, create an admin token
#   scripts/tributary.sh apply-demo            publish a demo config for workers labelled role=edge
#   scripts/tributary.sh start-worker [name]   start a worker that enrolls and syncs its config
#   scripts/tributary.sh start-data CONFIG [name]   start a stand-alone data node from a config file
#   scripts/tributary.sh send [name] [count]   send test logs to a worker or data node
#   scripts/tributary.sh status                what is running, with ports and log paths
#   scripts/tributary.sh logs [name]           follow a log (default: leader)
#   scripts/tributary.sh metrics [name]        print the node's /metrics counters
#   scripts/tributary.sh top [name]            per-stage rates, latency, saturation and the bottleneck (INTERVAL=5 seconds)
#   scripts/tributary.sh env                   print exports for the admin API (eval "$(...)")
#   scripts/tributary.sh stop [name|all]       stop by pid (SIGTERM, then wait)
#   scripts/tributary.sh clean                 stop everything and remove target/run
#   scripts/tributary.sh docker-up             leader and two workers with Docker Compose (needs the tributary:dev image)
#   scripts/tributary.sh docker-logs [service] follow the Compose logs (leader, worker-1, worker-2)
#
# Docker and Kubernetes: see docs/deployment.md (deploy/docker/compose/up.sh, make test-k8s).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
PROFILE="${PROFILE:-debug}"
BIN="${BIN:-$TARGET/$PROFILE/tributary}"
RUN="$TARGET/run"
TENANT="tributary"
ADMIN_USER="ops@example.com"

die() { echo "error: $*" >&2; exit 1; }
free_port() { python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }
# Bounded polling of a condition (about 60 s), never a fixed delay.
wait_for() { local what="$1"; shift; local i; for i in $(seq 1 1200); do "$@" && return 0; python3 -I -c 'import select; select.select([], [], [], 0.05)'; done; die "timed out waiting for $what"; }
need_bin() { [ -x "$BIN" ] || die "no binary at $BIN; run: scripts/tributary.sh build"; }
alive() { [ -f "$RUN/$1/pid" ] && kill -0 "$(cat "$RUN/$1/pid")" 2>/dev/null; }

cmd_build() {
  if [ "$PROFILE" = release ]; then cargo build --release -p tributary --manifest-path "$ROOT/Cargo.toml"
  else cargo build -p tributary --manifest-path "$ROOT/Cargo.toml"; fi
  echo "built $BIN"
}

write_release() { # NAME PORT [SEED]
  cat > "$RUN/$1/release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: $1, listen_addr: "127.0.0.1:$2"${3:+, cluster_seed_nodes: ["$3"]}}
runtime:
  db: {connection_string: "sqlite://$RUN/$1/node.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$RUN/jwt.pem"}
    allow_insecure_node_transport: true
$( [ "$1" = leader ] && echo "    bootstrap_admin: {email: $ADMIN_USER, tenant_id: $TENANT}" )
YAML
}

launch() { # NAME ARGS...  (runs tributary in the background with its own log)
  local name="$1"; shift
  : > "$RUN/$name/log"
  nohup "$BIN" run "$@" >> "$RUN/$name/log" 2>&1 &
  echo $! > "$RUN/$name/pid"
  wait_for "$name to be ready (see $RUN/$name/log)" grep -q '^ready' "$RUN/$name/log"
}

admin_env() { # prints the exports for the CLI
  [ -f "$RUN/leader/port" ] || die "no leader; run: scripts/tributary.sh start-leader"
  echo "export TRIBUTARY_ADMIN=http://127.0.0.1:$(cat "$RUN/leader/port")"
  [ -f "$RUN/admin.token" ] && echo "export TRIBUTARY_ADMIN_TOKEN=$(cat "$RUN/admin.token")"
  return 0
}
use_admin() { eval "$(admin_env)"; }

cmd_start_leader() {
  need_bin
  alive leader && die "the leader is already running (scripts/tributary.sh status)"
  mkdir -p "$RUN/leader"
  local port; port="$(free_port)"; local metrics; metrics="$(free_port)"
  echo "$port" > "$RUN/leader/port"
  write_release leader "$port"
  # The key file is created by the first command that needs it; every node of the fleet shares it.
  [ -f "$RUN/jwt.pem" ] || "$BIN" fleet token-sign --key-file "$RUN/jwt.pem" --role viewer --ttl 1m > /dev/null
  echo "capabilities: [CAPABILITY_CONTROL]
telemetry: {metricsListen: \"127.0.0.1:$metrics\"}" > "$RUN/leader/config.yaml"
  echo "$metrics" > "$RUN/leader/metrics_port"
  launch leader --config "$RUN/leader/config.yaml" --release-config "$RUN/leader/release.yaml" --control-store "$RUN/leader/store"
  export TRIBUTARY_ADMIN="http://127.0.0.1:$port"
  "$BIN" fleet api-token-create --key-file "$RUN/jwt.pem" --user "$ADMIN_USER" --name scripts --roles admin --ttl 7d 2>/dev/null > "$RUN/admin.token"
  chmod 600 "$RUN/admin.token"
  echo "leader started"
  echo "  admin API : http://127.0.0.1:$port   (token in $RUN/admin.token)"
  echo "  metrics   : http://127.0.0.1:$metrics/metrics"
  echo "  log       : $RUN/leader/log   (scripts/tributary.sh logs)"
  echo "  use the CLI: eval \"\$(scripts/tributary.sh env)\"; $BIN fleet nodes"
}

cmd_apply_demo() {
  need_bin; use_admin
  local out="$RUN/demo-out.ndjson"
  local frag="tenants/$TENANT/configFragments/demo/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV"
  cat > "$RUN/demo-fragment.yaml" <<YAML
name: $frag
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
  sinks: [{id: file, file: {path: "\${out}"}}]
  pipelines: [{id: pass, outputs: [{sink: file}]}]
  routes: [{source: in, pipeline: pass}]
params: [{name: out, required: true}]
YAML
  cat > "$RUN/demo-group.yaml" <<YAML
name: tenants/$TENANT/groups/edge
selector: {matchLabels: {role: edge}}
fragments: [{fragmentVersion: $frag, params: {out: "$out"}}]
rollout: {allAtOnce: {}}
YAML
  "$BIN" fleet apply --fragment "$RUN/demo-fragment.yaml" --group "$RUN/demo-group.yaml"
  echo "workers labelled role=edge will write events to $out"
}

cmd_start_worker() {
  need_bin; use_admin
  local name="${1:-worker-1}"
  alive "$name" && die "$name is already running"
  mkdir -p "$RUN/$name"
  local port metrics token; port="$(free_port)"; metrics="$(free_port)"
  echo "$port" > "$RUN/$name/port"; echo "$metrics" > "$RUN/$name/metrics_port"
  write_release "$name" "$port" "127.0.0.1:$(cat "$RUN/leader/port")"
  echo "capabilities: [CAPABILITY_DATA]
telemetry: {metricsListen: \"127.0.0.1:$metrics\"}
cluster: {peers: [{nodeId: leader, address: \"http://127.0.0.1:$(cat "$RUN/leader/port")\"}]}" > "$RUN/$name/config.yaml"
  token="$("$BIN" fleet token-create --label role=edge --ttl 1h)"
  launch "$name" --config "$RUN/$name/config.yaml" --release-config "$RUN/$name/release.yaml" --leader leader --state-dir "$RUN/$name/state" --enroll-token "$token"
  echo "$name started and enrolled"
  echo "  metrics   : http://127.0.0.1:$metrics/metrics"
  echo "  log       : $RUN/$name/log   (scripts/tributary.sh logs $name)"
  echo "  once the demo config is applied it prints 'listening source=in otlp_grpc=...' in its log"
}

cmd_start_data() {
  need_bin
  local cfg="${1:?usage: start-data CONFIG [name]}" name="${2:-data-1}"
  alive "$name" && die "$name is already running"
  mkdir -p "$RUN/$name"
  "$BIN" validate --config "$cfg" | head -1
  cp "$cfg" "$RUN/$name/config.yaml"
  launch "$name" --config "$RUN/$name/config.yaml"
  echo "$name started; log $RUN/$name/log"
  grep -E 'otlp_grpc=|metrics=|listening' "$RUN/$name/log" | sed 's/^/  /' || true
}

endpoint_of() { # NAME -> the first OTLP address in its log
  grep -o 'otlp_grpc=[^ ]*' "$RUN/$1/log" 2>/dev/null | tail -1 | sed 's/otlp_grpc=//'
}

cmd_send() {
  need_bin
  local name="${1:-worker-1}" count="${2:-1000}"
  [ -n "$(endpoint_of "$name")" ] || die "$name is not serving OTLP yet (did you run apply-demo? see scripts/tributary.sh logs $name)"
  echo "sending $count logs to $name ($(endpoint_of "$name"))"
  "$BIN" send-test --endpoint "http://$(endpoint_of "$name")" --count "$count" --batch 100 --concurrency 2
}

cmd_status() {
  [ -d "$RUN" ] || { echo "nothing started (scripts/tributary.sh start-leader)"; return 0; }
  local d name
  for d in "$RUN"/*/; do
    [ -d "$d" ] || continue; name="$(basename "$d")"
    if alive "$name"; then
      printf '%-12s running  pid=%s port=%s metrics=%s log=%s\n' "$name" "$(cat "$d/pid")" "$(cat "$d/port" 2>/dev/null || echo -)" "$(cat "$d/metrics_port" 2>/dev/null || echo -)" "$RUN/$name/log"
    else printf '%-12s stopped\n' "$name"; fi
  done
}

cmd_logs() { local name="${1:-leader}"; [ -f "$RUN/$name/log" ] || die "no log for $name"; echo "following $RUN/$name/log (Ctrl-C to stop)"; tail -n 50 -f "$RUN/$name/log"; }

cmd_metrics() {
  local name="${1:-leader}"; [ -f "$RUN/$name/metrics_port" ] || die "no metrics port for $name"
  curl -fsS "http://127.0.0.1:$(cat "$RUN/$name/metrics_port")/metrics" | grep '^tributary_' | grep -v '^#'
}

cmd_top() {
  need_bin
  local name="${1:-leader}"; [ -f "$RUN/$name/metrics_port" ] || die "no metrics port for $name"
  "$BIN" top --endpoint "127.0.0.1:$(cat "$RUN/$name/metrics_port")" --interval "${INTERVAL:-5}"
}

COMPOSE_DIR="$ROOT/deploy/docker/compose"
cmd_docker_up() {
  command -v docker >/dev/null || die "docker is required"
  "$COMPOSE_DIR/up.sh"
  echo "follow the logs : scripts/tributary.sh docker-logs [leader|worker-1|worker-2]"
  echo "metrics         : curl http://127.0.0.1:9464/metrics   (leader)"
  echo "where time goes : $BIN top --endpoint 127.0.0.1:9464"
  echo "stop and remove : (cd $COMPOSE_DIR && docker compose down -v)"
}

cmd_docker_logs() {
  command -v docker >/dev/null || die "docker is required"
  cd "$COMPOSE_DIR" && TRIBUTARY_UID="$(id -u)" TRIBUTARY_GID="$(id -g)" docker compose logs -f --tail 50 "$@"
}

stop_one() {
  local name="$1" pid i
  alive "$name" || { echo "$name: not running"; return 0; }
  pid="$(cat "$RUN/$name/pid")"
  kill -TERM "$pid"
  for i in $(seq 1 600); do kill -0 "$pid" 2>/dev/null || { echo "$name: stopped"; rm -f "$RUN/$name/pid"; return 0; }; python3 -I -c 'import select; select.select([], [], [], 0.1)'; done
  echo "$name: did not stop in 60 s, sending SIGKILL to pid $pid"; kill -9 "$pid" 2>/dev/null || true; rm -f "$RUN/$name/pid"
}

cmd_stop() {
  local target="${1:-all}" d
  if [ "$target" = all ]; then
    [ -d "$RUN" ] || return 0
    # Workers first, the leader last.
    for d in "$RUN"/*/; do [ -d "$d" ] || continue; [ "$(basename "$d")" = leader ] || stop_one "$(basename "$d")"; done
    [ -d "$RUN/leader" ] && stop_one leader
  else stop_one "$target"; fi
}

cmd_clean() { cmd_stop all; rm -rf "$RUN"; echo "removed $RUN"; }

sub="${1:-}"; shift || true
case "$sub" in
  build) cmd_build ;;
  start-leader) cmd_start_leader ;;
  apply-demo) cmd_apply_demo ;;
  start-worker) cmd_start_worker "$@" ;;
  start-data) cmd_start_data "$@" ;;
  send) cmd_send "$@" ;;
  status) cmd_status ;;
  logs) cmd_logs "$@" ;;
  metrics) cmd_metrics "$@" ;;
  top) cmd_top "$@" ;;
  docker-up) cmd_docker_up ;;
  docker-logs) cmd_docker_logs "$@" ;;
  env) admin_env ;;
  stop) cmd_stop "$@" ;;
  clean) cmd_clean ;;
  *) sed -n '4,23p' "$0" | sed 's/^# \{0,1\}//'; [ -z "$sub" ] || exit 2 ;;
esac
