#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Complexity gate. Usage: scripts/complexity-check.sh [ROOT] [--clippy-json FILE]
#   file-size   no .rs file over 1500 lines
#   cognitive   no function over clippy's cognitive complexity threshold (clippy.toml, 25)
# Existing offenders are listed in scripts/complexity-allowlist.txt, one per line:
#   file-size <path> <reason>
#   cognitive <path>::<function> <reason>       (a free function)
#   cognitive <path>::<Type>::<function> <reason>   (a method; <Type>@<Trait> for a trait impl)
# A new offender fails the run; so does an allowlist line that no longer matches an offender (a
# function that was simplified or a file that was split leaves the list in the same change).
# --clippy-json reads the output of `cargo clippy --message-format=json` instead of running it.
set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="."
JSON=""
while [ $# -gt 0 ]; do
  case "$1" in
    --clippy-json) JSON="$2"; shift 2;;
    *) ROOT="$1"; shift;;
  esac
done
cd "$ROOT" || exit 2
MAX_LINES=1500
ALLOWLIST="scripts/complexity-allowlist.txt"
fail=0
report() { echo "FAIL [$1] $2"; fail=1; }

allowed() { # KIND KEY: is it listed with a reason?
  [ -f "$ALLOWLIST" ] && awk -v k="$1" -v key="$2" '$1 == k && $2 == key && NF >= 3 { found = 1 } END { exit !found }' "$ALLOWLIST"
}

offenders="$(mktemp)"
trap 'rm -f "$offenders"' EXIT

# file-size
while IFS= read -r f; do
  n="$(wc -l < "$f" | tr -d ' ')"
  if [ "$n" -gt "$MAX_LINES" ]; then
    echo "file-size $f" >> "$offenders"
    allowed file-size "$f" || report file-size "$f has $n lines (budget $MAX_LINES): split it along a seam or list it in $ALLOWLIST with a reason"
  fi
done < <(find crates apps examples scripts -name '*.rs' -not -path '*/generated/*' -not -path '*/target/*' -not -path '*/fixtures/*' 2>/dev/null | sort)

# cognitive complexity
if [ -z "$JSON" ]; then
  JSON="$(mktemp)"
  ERR="$(mktemp)"
  trap 'rm -f "$offenders" "$JSON" "$ERR"' EXIT
  if ! cargo clippy --workspace --all-targets --message-format=json -- -W clippy::cognitive_complexity > "$JSON" 2> "$ERR"; then
    echo "FAIL [cognitive] cargo clippy did not complete (the gate cannot see complexity without it):"
    tail -n 30 "$ERR"
    python3 -I "$HERE/complexity-keys.py" "$JSON" | grep '^!error' | cut -f2- | head -n 10
    exit 1
  fi
fi
cognitive="$(python3 -I "$HERE/complexity-keys.py" "$JSON")"
while IFS=$'\t' read -r key score; do
  [ -z "$key" ] && continue
  if [ "$key" = "!error" ]; then
    report cognitive "clippy reported an error, so complexity was not measured: $score"
    continue
  fi
  echo "cognitive $key" >> "$offenders"
  allowed cognitive "$key" || report cognitive "$key has cognitive complexity $score (limit 25): simplify it or list it in $ALLOWLIST with a reason"
done <<< "$cognitive"

# stale allowlist lines
if [ -f "$ALLOWLIST" ]; then
  while read -r kind key reason; do
    case "$kind" in ''|\#*) continue;; esac
    [ -z "$reason" ] && report allowlist "'$kind $key' has no reason"
    grep -qxF "$kind $key" "$offenders" || report allowlist "'$kind $key' is no longer an offender: remove it from $ALLOWLIST"
  done < "$ALLOWLIST"
fi

[ "$fail" -eq 0 ] && echo "complexity: OK"
exit "$fail"
