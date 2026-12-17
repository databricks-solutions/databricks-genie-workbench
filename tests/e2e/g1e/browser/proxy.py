#!/usr/bin/env python3
"""127.0.0.1 reverse proxy that adds the bearer token on the way out (playwright-cli-notes).

    python3 -I proxy.py --upstream "$APP_URL" --port 4190 --log <file> [--max-seconds 900]
    python3 -I proxy.py --upstream http://127.0.0.1:<p> --port <p> --log <file> --fake-token-file <f>   (self-test only)

The token comes from `databricks auth token --profile <dev-profile>`, read by this process at start
(and again when it is within 5 minutes of expiry). It is held in memory only: never printed, logged,
written, put in an environment variable or passed to a child. The browser and every script see only
http://127.0.0.1:<port>. The log holds "METHOD PATH STATUS" lines, nothing else.

Refuses to start when the upstream is unset or not http(s), when a token variable is set in its
environment, or (for --fake-token-file) when the upstream isn't loopback. Keeps upstream connections
alive in one pool every thread takes from, as a browser keeps its one connection to the app (so a
timing through the proxy carries no handshake per browser connection), and retries once on a fresh
connection when a kept one was closed.
"""
from __future__ import annotations

import argparse
import http.client
import json
import os
import ssl
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

PROFILE = "<dev-profile>"
TOKEN_VARS = ("DATABRICKS_TOKEN", "DATABRICKS_ACCESS_TOKEN", "DATABRICKS_CLIENT_SECRET", "BEARER_TOKEN", "APP_TOKEN")
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers",
       "transfer-encoding", "upgrade", "content-length", "host", "authorization"}


def die(msg: str, code: int = 2) -> None:
    print(f"proxy: {msg}", file=sys.stderr)
    sys.exit(code)


class Token:
    """The bearer token, in memory. `fake` is the self-test's planted value."""

    def __init__(self, fake: str | None):
        self._fake = fake
        self._value: str | None = None
        self._expiry = 0.0
        self._lock = threading.Lock()

    def get(self) -> str:
        if self._fake is not None:
            return self._fake
        with self._lock:
            if self._value is None or time.time() > self._expiry - 300:
                self._refresh()
            return self._value  # type: ignore[return-value]

    def _refresh(self) -> None:
        env = {k: v for k, v in os.environ.items() if k not in TOKEN_VARS}
        try:
            out = subprocess.run(["databricks", "auth", "token", "--profile", PROFILE, "--output", "json"],
                                 capture_output=True, text=True, timeout=60, env=env)
        except (OSError, subprocess.TimeoutExpired) as exc:
            die(f"databricks auth token failed to run ({type(exc).__name__})", 3)
        if out.returncode != 0:
            # stderr of a failed token call carries no token; still, print only its first line.
            first = (out.stderr or "").strip().splitlines()[:1]
            die(f"databricks auth token --profile {PROFILE} exited {out.returncode}: {first[0] if first else ''}", 3)
        try:
            doc = json.loads(out.stdout)
            value = doc["access_token"]
        except (ValueError, KeyError):
            die("databricks auth token gave no access_token", 3)
        expiry = time.time() + 1800
        raw = doc.get("expiry")
        if isinstance(raw, str):
            try:
                expiry = datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()
            except ValueError:
                pass
        self._value, self._expiry = value, expiry


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--upstream", default=os.environ.get("APP_URL", ""))
    ap.add_argument("--port", type=int, default=4190)
    ap.add_argument("--log", required=True)
    ap.add_argument("--max-seconds", type=int, default=900)
    ap.add_argument("--fake-token-file", help="self-test only: read a planted fake token from this file")
    a = ap.parse_args()

    if not a.upstream:
        die("APP_URL is unset: pass --upstream or set APP_URL to {app_url} from deploy.md")
    for var in TOKEN_VARS:
        if os.environ.get(var):
            die(f"{var} is set in the environment; unset it. The proxy reads the token itself")
    up = urlsplit(a.upstream)
    if up.scheme not in ("http", "https") or not up.hostname:
        die("APP_URL must be an http(s) URL")
    fake = None
    if a.fake_token_file:
        if up.hostname not in ("127.0.0.1", "localhost"):
            die("--fake-token-file is for the loopback self-test only")
        fake = open(a.fake_token_file).read().strip()
    token = Token(fake)
    token.get()  # fail before listening when no token can be read

    host_header = up.netloc
    origin = f"{up.scheme}://{up.netloc}"
    ctx = ssl.create_default_context()
    log = open(a.log, "a", buffering=1)
    lock = threading.Lock()
    idle: list[http.client.HTTPConnection] = []

    def conn(fresh: bool = False) -> http.client.HTTPConnection:
        if not fresh:
            with lock:
                if idle:
                    return idle.pop()
        port = up.port or (443 if up.scheme == "https" else 80)
        return (http.client.HTTPSConnection(up.hostname, port, context=ctx, timeout=120) if up.scheme == "https"
                else http.client.HTTPConnection(up.hostname, port, timeout=120))

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # never the default (it can echo headers on errors)
            pass

        def handle_one(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else None
            headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
            for k in ("Origin", "Referer"):
                if k in headers:
                    headers[k] = headers[k].replace(f"http://{self.headers.get('Host')}", origin)
            headers["Host"] = host_header
            headers["Authorization"] = "Bearer " + token.get()
            path = (up.path.rstrip("/") + self.path) if up.path not in ("", "/") else self.path
            resp = None
            for attempt in (0, 1):
                c = conn(fresh=attempt == 1)
                try:
                    c.request(self.command, path, body=body, headers=headers)
                    resp = c.getresponse()
                    data = resp.read()
                except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError,
                        http.client.CannotSendRequest, http.client.BadStatusLine):
                    c.close()
                    if attempt == 1:
                        raise
                    continue
                except BaseException:
                    c.close()
                    raise
                if resp.will_close:
                    c.close()
                else:
                    with lock:
                        idle.append(c)
                break
            assert resp is not None
            self.send_response(resp.status, resp.reason)
            for k, v in resp.getheaders():
                kl = k.lower()
                if kl in HOP:
                    continue
                if kl == "location" and v.startswith(origin):
                    v = v[len(origin):] or "/"
                if kl == "set-cookie":
                    v = ";".join(p for p in v.split(";") if not p.strip().lower().startswith(("domain=", "secure")))
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
            mark = " oracle" if self.headers.get("X-QA-Oracle") else ""
            with lock:
                log.write(f"{self.command} {self.path} {resp.status}{mark}\n")

        def _do(self):
            try:
                self.handle_one()
            except Exception as exc:  # noqa: BLE001 - name the kind only; never the request headers
                with lock:
                    log.write(f"{self.command} {self.path} PROXY-ERROR {type(exc).__name__}\n")
                try:
                    msg = f"proxy: upstream failed ({type(exc).__name__})".encode()
                    self.send_response(502)
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                except OSError:
                    pass

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = _do  # noqa: N815

    srv = ThreadingHTTPServer(("127.0.0.1", a.port), H)
    threading.Thread(target=lambda: (time.sleep(a.max_seconds), srv.shutdown()), daemon=True).start()
    print(f"proxy: listening on http://127.0.0.1:{a.port} (upstream from APP_URL; token held in memory)", flush=True)
    srv.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
