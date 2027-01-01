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
. "$HERE/../lib.sh"
build_binary
ex_begin syslog-sink "The syslog sink: events are sent as RFC 5424 messages in octet-counted frames over TCP to a stand-in receiver (python stdlib); the checks follow the RFC grammar, not the encoder."
trap 'for p in ${PID:-} ${RECV:-}; do kill "$p" 2>/dev/null || true; done' EXIT

step "validate the config"
show_cmd "tributary validate --config examples/syslog-sink/config.yaml"
"$BIN" validate --config "$HERE/config.yaml" | tee "$WORK/validate.out" | grep -q '^OK' || fail "config rejected"
note "$(cat "$WORK/validate.out")"

step "start a stand-in receiver that reads octet-counted frames and writes each as one line to $WORK/frames"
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
step "start the node: its syslog sink connects to the receiver on 127.0.0.1:$PORT"
show_cmd "tributary run --config examples/syslog-sink/config.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
HTTP=""; METRICS=""
while read -r line <&3; do
  echo "$line" >> "$WORK/node.out"
  case "$line" in
    *source=app\ http=*) HTTP="${line##*http=}";;
    *metrics=*) METRICS="${line##*metrics=}";;
    ready) break;;
  esac
done
[ -n "$HTTP" ] || fail "node did not report its address"
note "node log lines: $(tr '\n' ' ' < "$WORK/node.out")"
note "metrics http://$METRICS/metrics"
note "HTTP source $HTTP, receiver 127.0.0.1:$PORT, node log $WORK/stderr"

step "post 2 events over HTTP: an error from web1 with a quote and bracket in a field, and an info line"
show_cmd "curl -X POST -H 'content-type: application/x-ndjson' --data-binary @- http://$HTTP/v1/events"
note "request: {\"message\":\"disk almost full\",\"level\":\"error\",\"host.name\":\"web1\",\"note\":\"a\\\"b]c\"} and {\"message\":\"all quiet\",\"level\":\"info\"}"
T0="$(now)"

curl -fsS -X POST "http://$HTTP/v1/events" -H 'content-type: application/x-ndjson' \
  --data-binary $'{"message":"disk almost full","level":"error","host.name":"web1","note":"a\\"b]c"}\n{"message":"all quiet","level":"info"}\n' >/dev/null || fail "post"

for _ in $(seq 1 600); do
  [ -f "$WORK/frames" ] && [ "$(wc -l < "$WORK/frames")" -ge 2 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ -f "$WORK/frames" ] && [ "$(wc -l < "$WORK/frames")" -eq 2 ] || fail "want 2 frames"

T1="$(now)"
step "check the frames the receiver got against the RFC 5424 grammar"
note "frames as received:"
sed 's/^/    /' "$WORK/frames" | { [ "$QUIET" = 1 ] && cat >/dev/null || cat; }
metrics_table "http://$METRICS/metrics" 'events_(received|sent|dropped)_total'
note "PRI 131 = facility 16 (local0) * 8 + severity 3 (error); the info event gets 134"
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
rate_line "events delivered as syslog frames" 2 "$(python3 -I -c "print(max($T1-$T0,0.001))")"


step "stop the node with SIGTERM"
kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
PID=""
[ "$STOPPED" = 1 ] || fail "no clean stop"
pass "2 events delivered as RFC 5424 messages over octet-counted TCP, severity and facility mapped, structured data escaped, clean drain"
