"""E-01 dry run: a 127.0.0.1 stub that answers each Genie One Eval route with openapi 1.7's own 200
example, and 404 for an unknown run or question. `--plant <name>` breaks one answer, so E-01 must
fail on it. Usage: python stub_api.py <openapi.yaml> <port> [--plant drop_run_status|bad_datetime|unknown_200]
"""

import json
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import yaml

DOC = yaml.safe_load(open(sys.argv[1]))
PORT = int(sys.argv[2])
PLANT = sys.argv[4] if len(sys.argv) > 4 and sys.argv[3] == "--plant" else None
PREFIX = "/api/genie-one-eval"
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


def example(template, code="200"):
    r = DOC["paths"][PREFIX + template]["get"]["responses"][code]
    if "$ref" in r:
        r = DOC["components"]["responses"][r["$ref"].rsplit("/", 1)[1]]
    c = r["content"]["application/json"]
    return c["example"]


ROUTES = [(re.compile("^" + re.sub(r"\{[^}]+\}", "([^/]+)", t) + "$"), t) for t in (
    "/config", "/question-sets", "/runs", "/runs/{run_id}", "/runs/{run_id}/progress",
    "/runs/{run_id}/questions/{question_id}", "/runs/{run_id}/scorecard", "/runs/{run_id}/recommendations",
    "/runs/{run_id}/report", "/runs/{run_id}/compare")]
QUESTION_IDS = {q["question_id"] for q in example("/runs/{run_id}")["questions"]}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = urlsplit(self.path).path
        if not path.startswith(PREFIX):
            return self._send(404, {"detail": "Not Found"})
        sub = path[len(PREFIX):]
        for rx, t in ROUTES:
            m = rx.match(sub)
            if not m:
                continue
            ids = m.groups()
            if ids and ids[0] != RUN:
                if PLANT == "unknown_200":
                    return self._send(200, example(t))
                return self._send(404, example(t, "404"))
            if t.endswith("{question_id}") and ids[1] not in QUESTION_IDS:
                return self._send(404, example(t, "404"))
            body = json.loads(json.dumps(example(t)))
            if t == "/runs/{run_id}" and PLANT == "drop_run_status":
                body["run"].pop("status", None)
            if t == "/runs/{run_id}" and PLANT == "bad_datetime":
                body["run"]["started_at"] = "2026-10-31 10:00"
            return self._send(200, body)
        return self._send(404, {"detail": "Not Found"})


ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
