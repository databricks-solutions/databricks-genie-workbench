#!/usr/bin/env python3
"""Self-test upstream for proxy.py: 401 unless the request carries the planted fake bearer token.

    python3 -I fake_upstream.py <port> <fake-token-file> <hits-file> [--max-seconds 300]

GET / -> a page that fetches /api/ping and shows "authorized: <answer>". GET /api/ping -> {"ok": true}.
Every request's verdict (auth ok or 401) is appended to <hits-file>, never the header itself.
"""
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, TOKEN, HITS = int(sys.argv[1]), open(sys.argv[2]).read().strip(), sys.argv[3]
MAX = int(sys.argv[5]) if len(sys.argv) > 5 else 300
PAGE = b"""<!doctype html><html><body><h1 id=t>loading</h1>
<script>fetch('/api/ping').then(r => r.text()).then(t => { document.getElementById('t').textContent = 'authorized: ' + t })</script>
</body></html>"""


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):  # noqa: N802
        ok = self.headers.get("Authorization") == "Bearer " + TOKEN
        with open(HITS, "a") as f:
            f.write(f"{self.path} {'auth-ok' if ok else '401'}\n")
        if not ok:
            body, code, ctype = b"unauthorized", 401, "text/plain"
        elif self.path.startswith("/api/ping"):
            body, code, ctype = b'{"ok": true}', 200, "application/json"
        else:
            body, code, ctype = PAGE, 200, "text/html"
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


srv = ThreadingHTTPServer(("127.0.0.1", PORT), H)
threading.Thread(target=lambda: (time.sleep(MAX), srv.shutdown()), daemon=True).start()
srv.serve_forever()
