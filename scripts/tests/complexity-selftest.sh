#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
# Proves the complexity gate fires on a planted violation and passes on a clean tree and on a
# listed offender, without running clippy (canned clippy output).
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
CHECK="$HERE/../complexity-check.sh"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
rc=0
expect() { # name expected_exit args...
  local name="$1" want="$2"; shift 2
  "$CHECK" "$@" >/dev/null 2>&1; got=$?
  if [ "$got" -ne "$want" ]; then echo "selftest FAIL: $name exit=$got want=$want"; rc=1; else echo "selftest ok: $name"; fi
}
clippy_json() { # path function score
  python3 -I -c '
import json, sys
print(json.dumps({"reason": "compiler-message", "message": {"code": {"code": "clippy::cognitive_complexity"},
  "message": "the function has a cognitive complexity of (%s/25)" % sys.argv[3],
  "spans": [{"is_primary": True, "file_name": sys.argv[1], "text": [{"text": "fn %s() {" % sys.argv[2]}]}]}}))' "$@"
}
clippy_json_at() { # path function score line
  python3 -I -c '
import json, sys
print(json.dumps({"reason": "compiler-message", "message": {"code": {"code": "clippy::cognitive_complexity"},
  "message": "the function has a cognitive complexity of (%s/25)" % sys.argv[3],
  "spans": [{"is_primary": True, "file_name": sys.argv[1], "line_start": int(sys.argv[4]),
             "text": [{"text": "    fn %s(&self) {" % sys.argv[2]}]}]}}))' "$@"
}
tree() { mkdir -p "$T/$1/crates/x/src" "$T/$1/scripts"; }

tree clean;    : > "$T/clean.json"
expect clean-tree 0 "$T/clean" --clippy-json "$T/clean.json"

tree bigfile;  seq 1 1501 | sed 's/^/\/\/ /' > "$T/bigfile/crates/x/src/big.rs"
expect file-over-budget 1 "$T/bigfile" --clippy-json "$T/clean.json"
echo "file-size crates/x/src/big.rs one-line reason" > "$T/bigfile/scripts/complexity-allowlist.txt"
expect listed-big-file 0 "$T/bigfile" --clippy-json "$T/clean.json"

tree small;    seq 1 1500 | sed 's/^/\/\/ /' > "$T/small/crates/x/src/edge.rs"
expect file-at-budget 0 "$T/small" --clippy-json "$T/clean.json"

tree complex;  clippy_json crates/x/src/lib.rs busy 31 > "$T/complex.json"
expect new-complex-function 1 "$T/complex" --clippy-json "$T/complex.json"
echo "cognitive crates/x/src/lib.rs::busy one-line reason" > "$T/complex/scripts/complexity-allowlist.txt"
expect listed-complex-function 0 "$T/complex" --clippy-json "$T/complex.json"
echo "cognitive crates/x/src/lib.rs::busy" > "$T/complex/scripts/complexity-allowlist.txt"
expect allowlist-line-without-reason 1 "$T/complex" --clippy-json "$T/complex.json"

tree stale;    echo "cognitive crates/x/src/lib.rs::gone one-line reason" > "$T/stale/scripts/complexity-allowlist.txt"
expect stale-allowlist-line 1 "$T/stale" --clippy-json "$T/clean.json"
# Two methods with one name in one file are two offenders: listing one does not hide the other.
tree twins
cat > "$T/twins/crates/x/src/m.rs" <<'RS'
struct A;
struct B<T>(T);
impl A {
    fn run(&self) {}
}
impl<T> Tr for B<T>
where
    T: X,
{
    fn run(&self) {}
}
RS
{ clippy_json_at crates/x/src/m.rs run 40 4; clippy_json_at crates/x/src/m.rs run 41 10; } > "$T/twins.json"
expect two-same-named-methods 1 "$T/twins" --clippy-json "$T/twins.json"
echo "cognitive crates/x/src/m.rs::A::run one-line reason" > "$T/twins/scripts/complexity-allowlist.txt"
expect only-one-of-two-listed 1 "$T/twins" --clippy-json "$T/twins.json"
printf '%s\n' "cognitive crates/x/src/m.rs::A::run one-line reason" "cognitive crates/x/src/m.rs::B@Tr::run one-line reason" > "$T/twins/scripts/complexity-allowlist.txt"
expect both-listed 0 "$T/twins" --clippy-json "$T/twins.json"
echo "cognitive crates/x/src/m.rs::run one-line reason" > "$T/twins/scripts/complexity-allowlist.txt"
expect a-key-without-the-type-matches-neither 1 "$T/twins" --clippy-json "$T/twins.json"

# A compiler error in clippy's output means complexity was not measured: the gate must not pass.
tree broken
python3 -I -c '
import json
print(json.dumps({"reason": "compiler-message", "message": {"level": "error", "message": "cannot find value", "code": None, "spans": []}}))' > "$T/broken.json"
expect clippy-error-fails-the-gate 1 "$T/broken" --clippy-json "$T/broken.json"
exit $rc
