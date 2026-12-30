#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# The HTTP sink with real processes: a stand-in receiver (python, stdlib) records what each
# destination format puts on the wire, and the checks are written from the destinations' APIs
# (Splunk HEC, Elasticsearch bulk, Loki push, Prometheus remote write), not from the encoder.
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
PORT="$(python3 -I -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"

# The receiver: answers 204 to every POST and keeps path, headers and body of each in $WORK/req-N.
cat > "$WORK/receiver.py" <<'PY'
import http.server, sys
out, port = sys.argv[1], int(sys.argv[2])
count = 0
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        global count
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        count += 1
        with open(f"{out}/req-{count}.tmp", "wb") as f:
            f.write(self.path.encode() + b"\n" + str(dict((k.lower(), v) for k, v in self.headers.items())).encode() + b"\n" + body)
        import os; os.rename(f"{out}/req-{count}.tmp", f"{out}/req-{count}")
        self.send_response(204); self.send_header("content-length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", port), H).serve_forever()
PY
mkdir "$WORK/recv"
python3 -I "$WORK/receiver.py" "$WORK/recv" "$PORT" &
RECV=$!

sed -e "s|127.0.0.1:9464|127.0.0.1:0|" -e "s|127.0.0.1:8088|127.0.0.1:0|" -e "s|127.0.0.1:8125|127.0.0.1:0|" -e "s|127.0.0.1:9900|127.0.0.1:$PORT|" \
  "$HERE/config.yaml" > "$WORK/run.yaml"
mkfifo "$WORK/stdout"
"$BIN" run --config "$WORK/run.yaml" > "$WORK/stdout" 2> "$WORK/stderr" &
PID=$!
exec 3< "$WORK/stdout"
HTTP=""; SD=""
while read -r line <&3; do
  case "$line" in
    *source=logs\ http=*)    HTTP="${line##*http=}";;
    *source=metrics\ statsd=*) SD="${line##*statsd=}";;
    ready)                   break;;
  esac
done
[ -n "$HTTP" ] && [ -n "$SD" ] || fail "node did not report its addresses"

curl -fsS -X POST "http://$HTTP/v1/events" -d '{"message":"disk almost full","host":"web1"}' > /dev/null || fail "log post"
python3 -I - "${SD%:*}" "${SD##*:}" <<'PY' || fail "statsd send"
import socket, sys
socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"jobs.done:7|c|#queue:a\n", (sys.argv[1], int(sys.argv[2])))
PY

for _ in $(seq 1 600); do
  [ "$(ls "$WORK/recv" | grep -c '^req-[0-9]*$')" -ge 4 ] && break
  python3 -I -c 'import select; select.select([], [], [], 0.05)'
done
[ "$(ls "$WORK/recv" | grep -c '^req-[0-9]*$')" -eq 4 ] || fail "want 4 requests, got: $(ls "$WORK/recv")"

python3 -I - "$WORK/recv" <<'PY' || fail "wire format"
import ast, glob, gzip, json, sys
reqs = {}
for f in glob.glob(sys.argv[1] + "/req-?"):
    raw = open(f, "rb").read()
    path, head, body = raw.split(b"\n", 2)
    reqs[path.decode()] = (ast.literal_eval(head.decode()), body)
assert set(reqs) == {"/services/collector/event", "/_bulk", "/loki/api/v1/push", "/api/v1/write"}, reqs.keys()

h, body = reqs["/services/collector/event"]                       # Splunk HEC
assert h["authorization"].startswith("Splunk "), h
hec = json.loads(body)
assert hec["sourcetype"] == "_json" and hec["event"]["body"] == "disk almost full" and isinstance(hec["time"], float), hec

h, body = reqs["/_bulk"]                                         # Elasticsearch bulk
action, doc = [json.loads(l) for l in body.decode().strip().split("\n")]
assert action["index"]["_index"] == "app-logs" and action["index"]["_id"].endswith("-0"), action
assert doc["body"] == "disk almost full" and doc["attributes"]["host"] == "web1", doc

h, body = reqs["/loki/api/v1/push"]                              # Loki push (gzip)
assert h["content-encoding"] == "gzip", h
loki = json.loads(gzip.decompress(body))
stream = loki["streams"][0]
assert stream["stream"]["env"] == "demo" and stream["stream"]["source"] == "logs", stream
ts, line = stream["values"][0]
assert ts.isdigit() and line == "disk almost full", stream

h, body = reqs["/api/v1/write"]                                  # Prometheus remote write
assert h["content-encoding"] == "snappy" and h["x-prometheus-remote-write-version"] == "0.1.0", h
def varint(b, i):
    n = s = 0
    while True:
        c = b[i]; i += 1; n |= (c & 0x7F) << s; s += 7
        if not c & 0x80: return n, i
def snappy(b):
    n, i = varint(b, 0); out = bytearray()
    while i < len(b):
        tag = b[i]; i += 1
        assert tag & 3 == 0, "this test only reads literal runs"
        ln = tag >> 2
        if ln >= 60:
            k = ln - 59; ln = int.from_bytes(b[i:i+k], "little"); i += k
        out += b[i:i+ln+1]; i += ln + 1
    assert len(out) == n
    return bytes(out)
def fields(b):
    i = 0
    while i < len(b):
        key, i = varint(b, i); num, wire = key >> 3, key & 7
        if wire == 2:
            ln, i = varint(b, i); yield num, b[i:i+ln]; i += ln
        elif wire == 1: yield num, b[i:i+8]; i += 8
        else:
            v, i = varint(b, i); yield num, v
import struct
req = snappy(body)
(num, series), = list(fields(req))
labels, samples = {}, []
for num, v in fields(series):
    if num == 1:
        kv = dict(fields(v)); labels[kv[1].decode()] = kv[2].decode()
    elif num == 2:
        s = dict(fields(v)); samples.append(struct.unpack("<d", s[1])[0])
assert labels == {"__name__": "jobs_done", "queue": "a"} and samples == [7.0], (labels, samples)
PY

kill -TERM "$PID"
STOPPED=0
while read -r line <&3; do [ "$line" = "stopped cleanly" ] && STOPPED=1; done
wait "$PID" || fail "node exit code $?"
[ "$STOPPED" = 1 ] || fail "no clean stop"
echo "PASS http-sink: Splunk HEC, Elasticsearch bulk, Loki push (gzip) and Prometheus remote write bodies checked on the wire, clean drain"
