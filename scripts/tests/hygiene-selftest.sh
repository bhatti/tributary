#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
# Proves each hygiene check fails on its bad fixture and passes on the good one.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
CHECK="$HERE/../hygiene-check.sh"
export FORBIDDEN_TERMS_FILE="$HERE/fixtures/terms.txt"
rc=0
expect() { # name expected_exit
  "$CHECK" "$HERE/fixtures/$1" >/dev/null 2>&1; got=$?
  if [ "$got" -ne "$2" ]; then echo "selftest FAIL: $1 exit=$got want=$2"; rc=1; else echo "selftest ok: $1"; fi
}
expect good 0
expect bad-spdx 1
expect bad-term 1
expect bad-ipc 1
expect bad-dep 1
expect bad-global 1
expect good-allowed 0
expect bad-reload 1
expect bad-retry 1
expect bad-uuid 1
expect bad-context 1
exit $rc
