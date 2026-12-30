#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The syslog sink with real processes: a stand-in TCP receiver (python stdlib) reads the
# octet-counted frames and the checks follow the RFC 5424 grammar (not the encoder).
# Waits on conditions, never on sleeps.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BUILD_LOG="$(cargo build --quiet -p tributary --manifest-path "$ROOT/Cargo.toml" 2>&1)" || { echo "$BUILD_LOG" >&2; echo "FAIL: build" >&2; exit 1; }
BIN="$TARGET/debug/tributary"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"; for p in ${PID:-} ${RECV:-}; do kill "$p" 2>/dev/null || true; done' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

"$BIN" validate --config "$HERE/config.yaml" | grep -q '^OK' || fail "config rejected"

# Receiver: prints its port, then writes each octet-counted frame as one line of $WORK/frames.
cat > "$WORK/receiver.py" <<'PY'
import socketserver, sys
out = sys.argv[1]
class H(socketserver.StreamRequestHandler):
    def handle(self):
        while True:
            n = b""
            while True:
                c = self.rfile.read(1)
                if not c: return
                if c == b" ": break
                n += c
            msg = self.rfile.read(int(n))
            with open(out, "ab") as f:
                f.write(msg.replace(b"\n", b"\\n") + b"\n")
srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
PY
mkfifo "$WORK/port"
python3 -I "$WORK/receiver.py" "$WORK/frames" > "$WORK/port" &
RECV=$!
read -r PORT < "$WORK/port"

sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8088|127.0.0.1:0|" -e "s|127.0.0.1:6514|127.0.0.1:$PORT|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
HTTP=""
while read -r line <&3; do
  case "$line" in
    *source=app\ http=*) HTTP="${line##*http=}";;
    ready) break;;
  esac
done
[ -n "$HTTP" ] || fail "node did not report its address"

curl -fsS -X POST "http://$HTTP/v1/events" -H 'content-type: application/x-ndjson' \
  --data-binary $'{"message":"disk almost full","level":"error","host.name":"web1","note":"a\\"b]c"}\n{"message":"all quiet","level":"info"}\n' >/dev/null || fail "post"

for _ in $(seq 1 600); do
  [ -f "$WORK/frames" ] && [ "$(wc -l < "$WORK/frames")" -ge 2 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ -f "$WORK/frames" ] && [ "$(wc -l < "$WORK/frames")" -eq 2 ] || fail "want 2 frames"

python3 -I - "$WORK/frames" <<'PY' || fail "RFC 5424 grammar"
import re, sys
# PRI VERSION TIMESTAMP HOSTNAME APP-NAME PROCID MSGID STRUCTURED-DATA MSG  (RFC 5424 section 6)
G = re.compile(r'^<(\d{1,3})>1 (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z) (\S+) (\S{1,48}) - - (-|\[\S+( \S+="(?:[^"\\\]]|\\["\\\]])*")*\]) (.*)$')
rows = [G.match(l) for l in open(sys.argv[1], encoding="utf-8").read().splitlines()]
assert all(rows), rows
by = {m.group(7): m for m in rows}
err, info = by["disk almost full"], by["all quiet"]
assert int(err.group(1)) == 16 * 8 + 3 and err.group(3) == "web1" and err.group(4) == "shipper", err.groups()
assert 'note="a\\"b\\]c"' in err.group(5), err.group(5)
assert int(info.group(1)) == 16 * 8 + 6 and info.group(3) == "-", info.groups()
PY

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS syslog-sink: 2 events delivered as RFC 5424 messages over octet-counted TCP, severity and facility mapped, structured data escaped, clean drain"
