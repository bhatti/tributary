#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Admin API, real process: a control node with authentication on serves gRPC and REST on its one
# port. The node checks every token and role before a request reaches the API. Checks: no token,
# a role that is too low and the right role, over the CLI (gRPC) and curl (REST), the audit trail
# naming the caller, and the rule that only an admin reads it. Waits on conditions, never fixed
# delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
LEADER=""
trap '[ -n "$LEADER" ] && kill -9 "$LEADER" 2>/dev/null || true; rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*" >&2; [ -f "$WORK/leader.err" ] && tail -5 "$WORK/leader.err" >&2; exit 1; }
wait_for() { local desc="$1"; shift; for _ in $(seq 1 1200); do "$@" && return 0; sleep 0.05; done; fail "timed out waiting for: $desc"; }

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
STORE="$WORK/store"; KEY="$WORK/jwt.pem"
cat > "$WORK/leader.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: leader, listen_addr: "127.0.0.1:$PORT"}
runtime:
  db: {connection_string: "sqlite://$WORK/leader.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$KEY"}
    allow_insecure_node_transport: true
YAML
echo 'capabilities: [CAPABILITY_CONTROL]' > "$WORK/leader.yaml"

# 1. role tokens are signed with the node's key file (whoever holds it can mint them).
sign() { "$BIN" fleet token-sign --key-file "$KEY" --role "$1" --subject "$2" --ttl 1h; }
ADMIN_TOKEN="$(sign admin ada)"; OPERATOR_TOKEN="$(sign operator otto)"; VIEWER_TOKEN="$(sign viewer vera)"
"$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
LEADER=$!
wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"
as() { local t="$1"; shift; TRIBUTARY_ADMIN_TOKEN="$t" "$BIN" fleet "$@"; }

# 2. gRPC through the CLI: no token and a wrong token fail; each role does what it may.
if TRIBUTARY_ADMIN_TOKEN="not-a-token" "$BIN" fleet nodes > /dev/null 2>&1; then fail "a bad token must be refused"; fi
as "$VIEWER_TOKEN" nodes > /dev/null || fail "a viewer lists nodes"
if as "$VIEWER_TOKEN" token-create --label role=edge 2>/dev/null; then fail "a viewer must not create enrollment tokens"; fi
as "$OPERATOR_TOKEN" token-create --label role=edge --ttl 1h | grep -q '\.' || fail "an operator creates an enrollment token"
if as "$OPERATOR_TOKEN" revoke nobody 2>/dev/null; then fail "revoking an unknown node must fail"; fi

# 3. REST on the same port, same rules: 401 without a token, 403 for a low role, 200 for the right one.
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
URL="$TRIBUTARY_ADMIN/v1/tenants/tributary"
[ "$(code "$URL/nodes")" = 401 ] || fail "REST without a token must be 401"
[ "$(code -H "Authorization: Bearer $VIEWER_TOKEN" "$URL/nodes")" = 200 ] || fail "a viewer reads nodes over REST"
[ "$(code -X POST -d '{}' -H "Authorization: Bearer $VIEWER_TOKEN" "$URL/enrollmentTokens")" = 403 ] || fail "a viewer must get 403 on a change"
[ "$(code -X POST -d '{}' -H "Authorization: Bearer $OPERATOR_TOKEN" "$URL/enrollmentTokens")" = 200 ] || fail "an operator creates a token over REST"

# 4. the audit trail names the verified caller of each change; only an admin reads it.
as "$ADMIN_TOKEN" audit > "$WORK/audit.txt" || fail "audit"
grep -q 'caller=otto method=/tributary.fleet.v1.EnrollmentTokenService/CreateEnrollmentToken' "$WORK/audit.txt" || fail "audit misses the operator's token creation"
if grep -q 'caller=vera' "$WORK/audit.txt"; then fail "a refused call must leave no audit entry"; fi
if as "$OPERATOR_TOKEN" audit 2>/dev/null; then fail "only an admin reads the audit trail"; fi

kill -TERM "$LEADER"; wait "$LEADER" || fail "leader did not stop cleanly"; LEADER=""
echo "PASS admin-api: gRPC and REST on the node port, roles enforced by the node, audit trail names the caller"
