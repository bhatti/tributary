#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Observability gate. Usage: scripts/check-observability.sh [ROOT]
#   naming     every counter ends in _total; every histogram ends in _seconds or _bytes
#   shipped    every metric the shipped alert rules and dashboard use exists in the source
#   parseable  the dashboard is valid JSON
set -euo pipefail
ROOT="${1:-.}"
cd "$ROOT"
SRC=(crates apps)
fail=0
bad() { echo "check-observability: $*" >&2; fail=1; }

for kind in counter histogram; do
  while read -r name; do
    case "$kind:$name" in
      counter:*_total) ;;
      histogram:*_seconds|histogram:*_bytes) ;;
      *) bad "$kind '$name' breaks the naming convention" ;;
    esac
  done < <(grep -rhoE "metrics::$kind!\(\s*\"[a-z_]+\"|^\s*\"tributary_[a-z_]+\",?$" "${SRC[@]}" --include='*.rs' 2>/dev/null | grep -oE "tributary_[a-z_]+" | sort -u | while read -r n; do
    # keep only names declared with this macro somewhere
    if grep -rqE "$kind!\(\s*\"$n\"" "${SRC[@]}" --include='*.rs'; then echo "$n"; fi
  done)
done

python3 -I -c 'import json,sys; json.load(open("deploy/observability/dashboard.json"))' || bad "dashboard.json is not valid JSON"

used="$(grep -ohE "tributary_[a-z_]+" deploy/observability/alerts.yaml deploy/observability/usage-rules.yaml deploy/observability/dashboard.json | sed -E 's/_(bucket|count|sum)$//' | sort -u)"
for m in $used; do
  grep -rqE "\"$m\"" "${SRC[@]}" --include='*.rs' || bad "shipped rules use '$m', which no code emits"
done
exit $fail
