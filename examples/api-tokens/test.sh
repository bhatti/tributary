#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Long-lived, revocable API tokens with no identity provider, real processes: the control node
# creates its first admin from `bootstrap_admin` in its release file; the operator mints an
# `operator` token for that user; the token works for what an operator may do and not for what
# only an admin may do; after `api-token-revoke` the same token is refused. Waits on conditions.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin api-tokens "Long-lived, revocable API tokens with no identity provider, real processes: the control node creates its first admin from bootstrap_admin in its release file; the operator mints an"
LEADER=""
trap '[ -n "$LEADER" ] && kill -9 "$LEADER" 2>/dev/null || true' EXIT

PORT="$(python3 -I -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"
cat > "$WORK/leader.release.yaml" <<YAML
name: tributary
version: 1.0.0
node: {id: leader, listen_addr: "127.0.0.1:$PORT"}
runtime:
  db: {connection_string: "sqlite://$WORK/leader.db", auto_migrate: true}
  security:
    disable_auth: false
    jwt: {private_key_file: "$WORK/jwt.pem"}
    bootstrap_admin: {email: ops@example.com, tenant_id: tributary}
YAML
echo 'capabilities: [CAPABILITY_CONTROL]' > "$WORK/leader.yaml"
# The key file is created by the first command that needs it (and by the node if missing).
"$BIN" fleet token-sign --key-file "$WORK/jwt.pem" --role viewer --ttl 1m > /dev/null
"$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$WORK/store" > "$WORK/leader.out" 2> "$WORK/leader.err" &
LEADER=$!
wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"

# A user that does not exist gets no token, with a message that says why.
"$BIN" fleet api-token-create --key-file "$WORK/jwt.pem" --user nobody@example.com --name x --roles operator 2> "$WORK/err.txt" && fail "a token for an unknown user"
grep -q "bootstrap_admin" "$WORK/err.txt" || fail "the refusal should point at bootstrap_admin"

TOKEN="$("$BIN" fleet api-token-create --key-file "$WORK/jwt.pem" --user ops@example.com --name ci --roles operator --ttl 1h 2> "$WORK/created.txt")"
[ -n "$TOKEN" ] || fail "no token printed"
note "token created (shown once): $(cut -c1-24 <<<"$TOKEN")... $(cat "$WORK/created.txt" | tr '\n' ' ')"
ID="$(sed -n 's/^token_id: \([^ ]*\).*/\1/p' "$WORK/created.txt")"
[ -n "$ID" ] || fail "no token id reported"
"$BIN" fleet api-token-list --key-file "$WORK/jwt.pem" --user ops@example.com | grep -q "^$ID	ci" || fail "the token is not listed"

# The operator token reads and changes fleet state, but the audit trail is admin only.
export TRIBUTARY_ADMIN_TOKEN="$TOKEN"
show_cmd "TRIBUTARY_ADMIN_TOKEN=<operator token> tributary fleet nodes   # allowed"
"$BIN" fleet nodes > /dev/null || fail "an operator token must read nodes"
"$BIN" fleet token-create --label role=edge --ttl 1h > /dev/null || fail "an operator token must create enrollment tokens"
show_cmd "tributary fleet audit   # operator role: refused, only admin reads the audit trail"
"$BIN" fleet audit > /dev/null 2>&1 && fail "an operator token must not read the audit trail"

# Revoked: the same token is refused from now on.
"$BIN" fleet api-token-revoke --key-file "$WORK/jwt.pem" "$ID" 2> /dev/null
show_cmd "tributary fleet api-token-revoke <id>; then the same token again"
"$BIN" fleet nodes > /dev/null 2>&1 && fail "a revoked token must be refused"
note "refused after revoke, as expected"
"$BIN" fleet api-token-list --key-file "$WORK/jwt.pem" --user ops@example.com | grep -q "^$ID" && fail "a revoked token should not be listed as active" || true

kill -TERM "$LEADER"; wait "$LEADER" 2>/dev/null || true; LEADER=""
pass "bootstrap admin, operator token minted, listed, allowed and denied by role, revoked and refused, unknown user refused"
