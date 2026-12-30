#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Hygiene gate. Usage: scripts/hygiene-check.sh [ROOT]
# Checks (each prints violations and fails the run):
#   spdx          every .rs/.proto/.sh file carries an AGPL SPDX header
#   forbidden     no term from the private deny-list appears in product files
#   no-ipc        no ad-hoc IPC (process spawning, raw TcpStream) outside adapter crates
#   no-global     no `static mut` or `lazy_static` in product code (design rules: no global state)
#   dep-rule      *-model crates have no I/O dependencies
# The deny-list lives OUTSIDE the repo (it names private terms):
#   FORBIDDEN_TERMS_FILE (default: $HOME/.config/tributary/forbidden-terms.txt)
# Product dirs scanned: crates apps proto deploy tests docs scripts (planning docs are exempt).
set -u

ROOT="${1:-.}"
cd "$ROOT" || exit 2
TERMS_FILE="${FORBIDDEN_TERMS_FILE:-$HOME/.config/tributary/forbidden-terms.txt}"
SCAN_DIRS=(crates apps proto deploy tests docs scripts)
fail=0

scan_files() {
  # Print product files under ROOT, excluding fixtures unless ROOT itself is a fixture.
  for d in "${SCAN_DIRS[@]}"; do
    [ -d "$d" ] || continue
    find "$d" -type f \( -name '*.rs' -o -name '*.proto' -o -name '*.sh' -o -name '*.md' -o -name '*.toml' -o -name '*.yaml' \) \
      -not -path '*/target/*' -not -path '*/generated/*' -not -path '*/fixtures/*'
  done
}

report() { echo "FAIL [$1] $2"; fail=1; }

# spdx
while IFS= read -r f; do
  case "$f" in *.rs|*.proto|*.sh)
    head -3 "$f" | grep -q 'SPDX-License-Identifier: AGPL-3.0-or-later' || report spdx "$f";;
  esac
done < <(scan_files)

# forbidden terms
if [ -f "$TERMS_FILE" ]; then
  while IFS= read -r term; do
    [ -z "$term" ] && continue
    case "$term" in \#*) continue;; esac
    while IFS= read -r f; do
      grep -qiF -- "$term" "$f" && report forbidden "$f contains a denied term"
    done < <(scan_files)
  done < "$TERMS_FILE"
else
  report forbidden "deny-list not found at $TERMS_FILE (set FORBIDDEN_TERMS_FILE)"
fi

# no global mutable state (docs/design-rules.md, rule 8)
while IFS= read -r f; do
  case "$f" in *.rs)
    grep -nE '^\s*(pub(\([a-z]+\))? )?static mut |lazy_static!' "$f" >/dev/null \
      && report no-global "$f declares global mutable state";;
  esac
done < <(scan_files)

# no ad-hoc IPC outside adapter crates (crates/**/adapters/**)
while IFS= read -r f; do
  case "$f" in */adapters/*) continue;; esac
  case "$f" in *.rs)
    grep -nE 'std::process::Command|tokio::process::Command|TcpStream::connect|UnixStream::connect' "$f" >/dev/null \
      && report no-ipc "$f uses process/socket IPC outside an adapter crate";;
  esac
done < <(scan_files)

# dependency rule: *-model crates may not depend on I/O crates
while IFS= read -r toml; do
  case "$toml" in *-model/Cargo.toml|*/model/Cargo.toml)
    if grep -qE '^(tonic|sqlx|hyper|reqwest|axum|object_store|tokio-net|rusqlite)\b' "$toml"; then
      report dep-rule "$toml depends on an I/O crate"
    fi;;
  esac
done < <(find crates -name Cargo.toml -not -path '*/fixtures/*' 2>/dev/null)

[ "$fail" -eq 0 ] && echo "hygiene: OK"
exit "$fail"
