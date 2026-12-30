#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Composable fleet config, offline dry run (`tributary preview`):
#   groups select nodes by labels, apply pinned config fragments with parameters, and compose by
#   union. Checks: label selection, parameter substitution, validation of the composed result,
#   and that two fragments defining the same id are an error rather than an override.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
V=tenants/acme/configFragments

cat > "$WORK/ingest.yaml" <<YAML
name: $V/ingest/versions/01H0000000000000000000000A
fragment:
  sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
YAML
cat > "$WORK/archive.yaml" <<YAML
name: $V/archive/versions/01H0000000000000000000000B
params: [{name: dir, required: true}, {name: file, defaultValue: out.ndjson}]
fragment:
  sinks: [{id: archive, file: {path: "\${dir}/\${file}"}}]
  pipelines: [{id: main, outputs: [{sink: archive}]}]
  routes: [{source: in, pipeline: main}]
YAML
cat > "$WORK/all.yaml" <<YAML
name: tenants/acme/groups/everyone
selector: {matchLabels: {fleet: acme}}
fragments: [{fragmentVersion: $V/ingest/versions/01H0000000000000000000000A}]
YAML
cat > "$WORK/prod.yaml" <<YAML
name: tenants/acme/groups/prod
selector: {matchLabels: {fleet: acme}, requirements: [{key: labels.env, operator: OPERATOR_IN, values: [prod]}]}
fragments: [{fragmentVersion: $V/archive/versions/01H0000000000000000000000B, params: {dir: /data/prod}}]
YAML
cat > "$WORK/stage.yaml" <<YAML
name: tenants/acme/groups/stage
selector: {matchLabels: {fleet: acme}, requirements: [{key: labels.env, operator: OPERATOR_IN, values: [stage]}]}
fragments: [{fragmentVersion: $V/archive/versions/01H0000000000000000000000B, params: {dir: /data/stage, file: s.ndjson}}]
YAML

G=(--group "$WORK/all.yaml" --group "$WORK/prod.yaml" --group "$WORK/stage.yaml")
F=(--fragment "$WORK/ingest.yaml" --fragment "$WORK/archive.yaml")

# 1. A prod node gets the shared ingest plus the prod archive, with its own parameter.
"$BIN" preview "${G[@]}" "${F[@]}" --label fleet=acme --label env=prod > "$WORK/prod.out" 2> "$WORK/prod.err" || fail "prod preview: $(cat "$WORK/prod.err")"
grep -q "everyone, tenants/acme/groups/prod" "$WORK/prod.err" || fail "prod groups: $(cat "$WORK/prod.err")"
grep -q "/data/prod/out.ndjson" "$WORK/prod.out" || fail "prod path: $(cat "$WORK/prod.out")"
grep -q "/data/stage" "$WORK/prod.out" && fail "prod node got the stage sink"

# 2. A stage node gets its own parameters, including an overridden default.
"$BIN" preview "${G[@]}" "${F[@]}" --label fleet=acme --label env=stage > "$WORK/stage.out" 2>/dev/null || fail "stage preview"
grep -q "/data/stage/s.ndjson" "$WORK/stage.out" || fail "stage path: $(cat "$WORK/stage.out")"

# 3. The preview output is itself a valid config.
"$BIN" validate --config "$WORK/prod.out" > /dev/null || fail "preview output does not validate"

# 4. A node outside the fleet matches no group: the preview says so and the config has no components.
"$BIN" preview "${G[@]}" "${F[@]}" --label fleet=other > "$WORK/none.out" 2> "$WORK/none.err" || fail "unselected preview: $(cat "$WORK/none.err")"
grep -q "(none)" "$WORK/none.err" || fail "unselected node should report no matched groups"
grep -q "sinks" "$WORK/none.out" && fail "unselected node got components"

# 5. Overlapping groups that define the same ids conflict; nothing is silently overridden.
cat > "$WORK/both.yaml" <<YAML
name: tenants/acme/groups/both
selector: {matchLabels: {fleet: acme}}
fragments: [{fragmentVersion: $V/archive/versions/01H0000000000000000000000B, params: {dir: /data/both}}]
YAML
if "$BIN" preview "${G[@]}" --group "$WORK/both.yaml" "${F[@]}" --label fleet=acme --label env=prod > /dev/null 2> "$WORK/conflict.err"; then fail "clashing ids must be an error"; fi
grep -q "more than one config fragment" "$WORK/conflict.err" || fail "conflict message: $(cat "$WORK/conflict.err")"

# 6. A required parameter that a group does not set is named.
cat > "$WORK/noparam.yaml" <<YAML
name: tenants/acme/groups/noparam
selector: {matchLabels: {fleet: acme}}
fragments: [{fragmentVersion: $V/archive/versions/01H0000000000000000000000B}]
YAML
if "$BIN" preview --group "$WORK/all.yaml" --group "$WORK/noparam.yaml" "${F[@]}" --label fleet=acme > /dev/null 2> "$WORK/param.err"; then fail "missing required parameter must be an error"; fi
grep -q "parameter 'dir' is required" "$WORK/param.err" || fail "param message: $(cat "$WORK/param.err")"

echo "PASS fleet-preview: label selection, parameters, validation, unselected nodes, conflicts and missing parameters"
