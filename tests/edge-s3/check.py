"""The parts of run.sh that are easier in Python. The second argument is its work directory."""

import base64
import http.server
import json
import os
import random
import re
import ssl
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

mode, work = sys.argv[1:]
API = "http://127.0.0.1:5090/api/default/"
HEADERS = {
    "Authorization": "Basic " + base64.b64encode(b"u:p").decode(),
    "Content-Type": "application/json",
}
urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))


def call(path, body, timeout=60):
    request = urllib.request.Request(API + path, json.dumps(body).encode(), HEADERS)
    return json.load(urllib.request.urlopen(request, timeout=timeout))


def acknowledged():
    with open(work + "/acked") as file:
        lines = file.read().split()
    return int(lines[-1]) if lines else 0


def write():
    """Sends numbered records, each batch again until the server has taken it."""
    n = refused = 0
    with open(work + "/acked", "w", buffering=1) as acked, open(work + "/refused", "w") as log:
        while True:
            batch = [
                {"n": i, "message": f"request {i} done {random.getrandbits(320):x}"}
                for i in range(n, n + 100)
            ]
            while True:
                try:
                    call("s/_json", batch, 10)
                    break
                except OSError:
                    refused += 1
                    log.seek(0)
                    log.write(str(refused))
                    log.flush()
                    time.sleep(0.3)
            n += 100
            acked.write(f"{n}\n")
            time.sleep(0.03)


def state():
    with open(work + "/refused") as log:
        print(f"{acknowledged()} records, {log.read() or 0} requests refused,", end=" ")


def check():
    seen, total, end = set(), 0, int(time.time() * 1e6) + 1
    # in stretches of ten seconds, since one search returns a limited number of records
    for start in range(end - 300_000_000, end, 10_000_000):
        body = {"stream": "s", "start": start, "end": start + 10_000_000, "size": 100000}
        hits = call("_query", body)["hits"]
        total += len(hits)
        seen.update(hit["n"] for hit in hits)
    lost = acknowledged() - len(seen & set(range(acknowledged())))
    print(f"  {acknowledged()} records acknowledged, {lost} lost, {total - len(seen)} twice")
    sys.exit(lost != 0)


def all_uploaded():
    """Whether the last flush was followed by an upload."""
    names = lambda dir: {f for _, _, files in os.walk(dir) for f in files if f.endswith(".lance")}
    wal = sum(os.path.getsize(f"{work}/data/wal/{f}") for f in os.listdir(work + "/data/wal"))
    on_s3 = {d for _, dirs, _ in os.walk(work + "/s3/edge") for d in dirs if d.endswith(".lance")}
    sys.exit(not (wal < 100 and names(work + "/data/logs") <= on_s3))


class Sts(http.server.BaseHTTPRequestHandler):
    """Passes logins on to S3, and says that the keys expire in a few seconds.

    The client renews keys five minutes before they expire."""

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        context = ssl.create_default_context(cafile=work + "/ca.crt")
        request = urllib.request.Request("https://127.0.0.1:9000" + self.path, b"", method="POST")
        try:
            answer = urllib.request.urlopen(request, context=context, timeout=10)
            status, body = answer.status, answer.read()
        except urllib.error.HTTPError as error:
            status, body = error.code, error.read()
        except OSError as error:
            status, body = 503, str(error).encode()
        soon = datetime.now(timezone.utc) + timedelta(seconds=306)
        soon = f"<Expiration>{soon:%Y-%m-%dT%H:%M:%SZ}</Expiration>"
        body = re.sub(rb"<Expiration>.*?</Expiration>", soon.encode(), body)
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_request(self, code="-", size="-"):
        # not the address, which has the token
        self.log_message("AssumeRole %s", code)


def sts():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 9443), Sts)
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(work + "/public.crt", work + "/private.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()


{"write": write, "state": state, "check": check, "all-uploaded": all_uploaded, "sts": sts}[mode]()
