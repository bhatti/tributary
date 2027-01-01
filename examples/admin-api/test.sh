#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Admin API, real process: a control node with authentication on serves gRPC and REST on its one
# port. The node checks every token and role before a request reaches the API. Checks: no token,
# a role that is too low and the right role, over the CLI (gRPC) and curl (REST), the audit trail
# naming the caller, and the rule that only an admin reads it; then paging, filtering and ordering
# of a list over REST, a typed error that carries the request id, and a throttled request with a
# retry hint on a leader started with a small quota. Waits on conditions, never fixed delays.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
. "$HERE/../lib.sh"
build_binary
ex_begin admin-api "Admin API, real process: a control node with authentication on serves gRPC and REST on its one port. The node checks every token and role before a request reaches the API. Checks: no token,"
LEADER=""
trap '[ -n "$LEADER" ] && kill -9 "$LEADER" 2>/dev/null || true' EXIT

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
step "role tokens are signed with the node's key file (whoever holds it can mint them)."
sign() { "$BIN" fleet token-sign --key-file "$KEY" --role "$1" --subject "$2" --ttl 1h; }
ADMIN_TOKEN="$(sign admin ada)"; OPERATOR_TOKEN="$(sign operator otto)"; VIEWER_TOKEN="$(sign viewer vera)"
"$BIN" run --config "$WORK/leader.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader.out" 2> "$WORK/leader.err" &
LEADER=$!
wait_for "the leader to be ready" grep -q '^ready' "$WORK/leader.out"
export TRIBUTARY_ADMIN="http://127.0.0.1:$PORT"
as() { local t="$1"; shift; TRIBUTARY_ADMIN_TOKEN="$t" "$BIN" fleet "$@"; }

# 2. gRPC through the CLI: no token and a wrong token fail; each role does what it may.
step "gRPC through the CLI: no token and a wrong token fail; each role does what it may."
if TRIBUTARY_ADMIN_TOKEN="not-a-token" "$BIN" fleet nodes > /dev/null 2>&1; then fail "a bad token must be refused"; fi
as "$VIEWER_TOKEN" nodes > /dev/null || fail "a viewer lists nodes"
if as "$VIEWER_TOKEN" token-create --label role=edge 2>/dev/null; then fail "a viewer must not create enrollment tokens"; fi
as "$OPERATOR_TOKEN" token-create --label role=edge --ttl 1h | grep -q '\.' || fail "an operator creates an enrollment token"
if as "$OPERATOR_TOKEN" revoke nobody 2>/dev/null; then fail "revoking an unknown node must fail"; fi

# 3. REST on the same port, same rules: 401 without a token, 403 for a low role, 200 for the right one.
step "REST on the same port, same rules: 401 without a token, 403 for a low role, 200 for the right one."
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
URL="$TRIBUTARY_ADMIN/v1/tenants/tributary"
[ "$(code "$URL/nodes")" = 401 ] || fail "REST without a token must be 401"
[ "$(code -H "Authorization: Bearer $VIEWER_TOKEN" "$URL/nodes")" = 200 ] || fail "a viewer reads nodes over REST"
[ "$(code -X POST -d '{}' -H "Authorization: Bearer $VIEWER_TOKEN" "$URL/enrollmentTokens")" = 403 ] || fail "a viewer must get 403 on a change"
[ "$(code -X POST -d '{}' -H "Authorization: Bearer $OPERATOR_TOKEN" "$URL/enrollmentTokens")" = 200 ] || fail "an operator creates a token over REST"

# 4. the audit trail names the verified caller of each change; only an admin reads it.
step "the audit trail names the verified caller of each change; only an admin reads it."
as "$ADMIN_TOKEN" audit > "$WORK/audit.txt" || fail "audit"
grep -q 'caller=otto method=/tributary.fleet.v1.EnrollmentTokenService/CreateEnrollmentToken' "$WORK/audit.txt" || fail "audit misses the operator's token creation"
if grep -q 'caller=vera' "$WORK/audit.txt"; then fail "a refused call must leave no audit entry"; fi
if as "$OPERATOR_TOKEN" audit 2>/dev/null; then fail "only an admin reads the audit trail"; fi

# 5. a list is paged by an opaque token, filtered and ordered by name; every call has a request id.
step "a list is paged by an opaque token, filtered by field = \"value\" terms and ordered by name."
AUTH=(-H "Authorization: Bearer $OPERATOR_TOKEN")
SHA="$(printf 'a%.0s' $(seq 64))"; OTHER_SHA="$(printf 'b%.0s' $(seq 64))"
for v in 1.0.0 1.1.0 1.2.0 2.0.0 2.1.0; do
  sha="$SHA"; [ "$v" = 2.0.0 ] && sha="$OTHER_SHA"
  printf '{"artifactUri":"file:///tmp/%s.tar","sha256":"%s","signature":"c2ln"}' "$v" "$sha" > "$WORK/release.json"
  [ "$(code -X POST "${AUTH[@]}" -d @"$WORK/release.json" "$URL/softwareReleases?softwareReleaseId=$v")" = 200 ] || fail "register release $v"
done
show_cmd "curl -H 'Authorization: Bearer <token>' '$URL/softwareReleases?pageSize=2'"
names=""; token=""; pages=0
while :; do
  curl -s "${AUTH[@]}" "$URL/softwareReleases?pageSize=2&pageToken=$token" > "$WORK/page.json"
  show_json < "$WORK/page.json"
  names="$names $(python3 -I -c 'import json,sys; print(" ".join(r["name"].rsplit("/",1)[1] for r in json.load(open(sys.argv[1])).get("softwareReleases",[])))' "$WORK/page.json")"
  token="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("nextPageToken",""))' "$WORK/page.json")"
  pages=$((pages + 1)); [ -n "$token" ] || break
done
assert_eq "$(echo $names)" "1.0.0 1.1.0 1.2.0 2.0.0 2.1.0" "every release once, ascending by name"
[ "$pages" -ge 3 ] || fail "five releases at two a page need three pages, saw $pages"
note "$pages pages, names ascending: $(echo $names)"
FILTER="$(python3 -I -c 'import sys,urllib.parse; print(urllib.parse.quote(sys.argv[1]))' "sha256 = \"$OTHER_SHA\"")"
only="$(curl -s "${AUTH[@]}" "$URL/softwareReleases?filter=$FILTER" | python3 -I -c 'import json,sys; print(" ".join(r["name"].rsplit("/",1)[1] for r in json.load(sys.stdin).get("softwareReleases",[])))')"
assert_eq "$only" "2.0.0" "the filter keeps the one release with that digest"
show_cmd "a page token belongs to the request that made it: reuse with another filter"
reuse="$(curl -s -o "$WORK/err.json" -w '%{http_code}' "${AUTH[@]}" "$URL/softwareReleases?pageSize=2&pageToken=$(curl -s "${AUTH[@]}" "$URL/softwareReleases?pageSize=2" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["nextPageToken"])')&filter=$FILTER")"
assert_eq "$reuse" "400" "a token from another query is refused"
show_json < "$WORK/err.json"
python3 -I -c 'import json,sys; e=json.load(open(sys.argv[1])); assert e["details"][0]["reason"]=="ERROR_REASON_INVALID_ARGUMENT" and e["details"][0]["field"]=="page_token" and len(e["requestId"])==26, e' "$WORK/err.json" || fail "the error is typed, names the field and carries the request id"
rid="01ARZ3NDEKTSV4RRFFQ69G5FAV"
got="$(curl -s -D - -o /dev/null "${AUTH[@]}" -H "x-request-id: $rid" "$URL/nodes" | tr -d '\r' | sed -n 's/^x-request-id: //Ip')"
assert_eq "$got" "$rid" "the request id the caller sent comes back"

kill -TERM "$LEADER"; wait "$LEADER" || fail "leader did not stop cleanly"; LEADER=""

# 6. over its quota a tenant is told when to come back; the refusals are counted.
step "a leader with a small request quota refuses the excess with 429, Retry-After and a typed error."
cat > "$WORK/leader2.yaml" <<YAML
capabilities: [CAPABILITY_CONTROL]
control: {adminRequestsPerSecond: 1, adminBurst: 5}
YAML
"$BIN" run --config "$WORK/leader2.yaml" --release-config "$WORK/leader.release.yaml" --control-store "$STORE" > "$WORK/leader2.out" 2> "$WORK/leader2.err" &
LEADER=$!
wait_for "the small-quota leader to be ready" grep -q '^ready' "$WORK/leader2.out"
throttled=0; ok=0
for i in $(seq 1 40); do
  c="$(curl -s -o "$WORK/last.json" -D "$WORK/last.hdr" -w '%{http_code}' "${AUTH[@]}" "$URL/nodes")"
  if [ "$c" = 429 ]; then throttled=$((throttled + 1)); cp "$WORK/last.json" "$WORK/throttled.json"; cp "$WORK/last.hdr" "$WORK/throttled.hdr"; else [ "$c" = 200 ] && ok=$((ok + 1)); fi
done
note "40 rapid requests: $ok served, $throttled throttled"
[ "$ok" -ge 5 ] || fail "the burst of five is served, saw $ok"
[ "$throttled" -ge 1 ] || fail "a rate of one a second must throttle 40 rapid requests"
tr -d '\r' < "$WORK/throttled.hdr" | grep -qi '^retry-after: [1-9]' || fail "a throttled response carries Retry-After"
show_json < "$WORK/throttled.json"
python3 -I -c 'import json,sys; e=json.load(open(sys.argv[1])); assert e["details"][0]["reason"]=="ERROR_REASON_THROTTLED" and e["details"][0]["retryAfter"], e' "$WORK/throttled.json" || fail "the throttled error is typed and has a retry hint"
kill -TERM "$LEADER"; wait "$LEADER" || fail "leader did not stop cleanly"; LEADER=""
pass "gRPC and REST on the node port, roles enforced by the node, audit trail names the caller, paged filtered ordered lists, typed errors with request ids, throttling with a retry hint"
