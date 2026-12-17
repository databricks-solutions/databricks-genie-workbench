#!/usr/bin/env python3
"""Dry-run stand-in for the dev app: the built frontend plus /api/genie-one-eval/* from the
openapi examples, with three runs R1, R2 (same set and version) and R3 (a must_never_break set).

    python3 -I mock_api.py --dist <frontend/dist> --openapi <openapi.yaml> --port 4180 \
        --log <file> [--report text|null|501] [--recs empty|example|501] [--max-seconds 900]

Binds 127.0.0.1 only. Logs "METHOD PATH STATUS" per request to --log, the same shape proxy.py logs,
so check.py reads the call order the same way in both modes. Prints the three run ids on start.
Never used against the deployed app.
"""
from __future__ import annotations

import argparse
import copy
import json
import mimetypes
import threading
import time
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import yaml

R1 = "11111111-1111-4111-8111-111111111111"
R2 = "22222222-2222-4222-8222-222222222222"
R3 = "33333333-3333-4333-8333-333333333333"
SET_A, VER_A = "/Volumes/mock/genie_one_eval/question_sets/demo.yaml", "a" * 64
SET_B, VER_B = "/Volumes/mock/genie_one_eval/question_sets/demo_mnb.yaml", "b" * 64
# Characters a sloppy copy path would trim or mangle, plus HTML that must stay text (AC-26.1).
REPORT_TEXT = (
    "# demo, run of 31 Oct\n\nAnswer accuracy 75% (3 of 4 evaluable)\n\n"
    "<img src=x onerror=alert(1)> and <b>x</b> stay text.\n"
    "Unicode: café − — ✓\n\n  trailing spaces and a final blank line  \n\n"
)

BASE = "/api/genie-one-eval"


def examples(openapi: Path) -> dict:
    doc = yaml.safe_load(openapi.read_text())
    out = {}
    for path, ops in doc["paths"].items():
        for method, op in ops.items():
            if not isinstance(op, dict):
                continue
            for code, resp in op.get("responses", {}).items():
                if not str(code).startswith("2"):
                    continue
                for media in (resp.get("content") or {}).values():
                    if "example" in media:
                        out[(method.upper(), path)] = media["example"]
    return out


def summaries(ex: dict) -> dict:
    base = ex[("GET", BASE + "/runs")][0]

    def mk(run_id, ref, ver, kind, start, finish):
        s = copy.deepcopy(base)
        s.update(run_id=run_id, status="succeeded", question_set_ref=ref, question_set_version=ver,
                 question_set_name=Path(ref).stem, set_kind=kind, started_at=start, finished_at=finish,
                 triggered_by="tester@example.invalid")
        return s

    return {
        R1: mk(R1, SET_A, VER_A, "target", "2026-10-31T10:00:00Z", "2026-10-31T10:20:00Z"),
        R2: mk(R2, SET_A, VER_A, "target", "2026-10-31T11:00:00Z", "2026-10-31T11:20:00Z"),
        R3: mk(R3, SET_B, VER_B, "must_never_break", "2026-10-31T12:00:00Z", "2026-10-31T12:20:00Z"),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dist", required=True)
    ap.add_argument("--openapi", required=True)
    ap.add_argument("--port", type=int, default=4180)
    ap.add_argument("--log", required=True)
    ap.add_argument("--report", choices=["text", "null", "501"], default="text")
    ap.add_argument("--recs", choices=["empty", "example", "501"], default="empty")
    ap.add_argument("--max-seconds", type=int, default=900)
    a = ap.parse_args()

    dist = Path(a.dist).resolve()
    if not (dist / "index.html").is_file():
        print(f"mock_api: no index.html in {dist}", file=sys.stderr)
        return 2
    ex = examples(Path(a.openapi))
    runs = summaries(ex)
    log = open(a.log, "a", buffering=1)
    lock = threading.Lock()

    def detail(run_id):
        d = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}")])
        d["run"] = runs[run_id]
        d["error"] = None
        d["asks_failed"] = 0
        for q in d["questions"]:
            q["kind"] = runs[run_id]["set_kind"]
        # a miss after a pass, so the runner's "first fail row" pick is exercised
        extra = copy.deepcopy(d["questions"][0])
        extra.update(question_id="q-net-revenue-last-q", question="What was net revenue last quarter?", outcome="fail")
        d["questions"].append(extra)
        return d

    def question(run_id, qid):
        q = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}/questions/{question_id}")])
        q["run_id"], q["question_id"], q["kind"] = run_id, qid, runs[run_id]["set_kind"]
        if len(q["repeats"]) < 2:
            r2 = copy.deepcopy(q["repeats"][0])
            r2["repeat"] = 2
            for s in r2["scores"]:
                s["repeat"] = 2
            q["repeats"].append(r2)
        if q.get("diagnosis"):
            q["diagnosis"].update(run_id=run_id, question_id=qid)
        return q

    def compare(run_id, with_id):
        a_, b_ = runs[run_id], runs[with_id]
        if (a_["question_set_ref"], a_["question_set_version"]) != (b_["question_set_ref"], b_["question_set_version"]):
            return 409, {"detail": "These runs used different question sets or versions, so they can't be compared"}
        c = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}/compare")])
        c.update(run_id=run_id, with_run_id=with_id, question_set_ref=a_["question_set_ref"],
                 question_set_version=a_["question_set_version"])
        # One unchanged measure and one unchanged question: the view must leave both out.
        c["measures"].append({"id": "consistency", "label": "Consistency", "run": {"value": 0.6, "evaluable": 5, "total": 5},
                              "with": {"value": 0.6, "evaluable": 5, "total": 5}, "delta_pts": 0})
        c["questions"].append({"question_id": "q-unchanged", "question": "Unchanged question?", "run_outcome": "pass",
                               "with_outcome": "pass", "change": "unchanged"})
        return 200, c

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # request lines go to --log only
            pass

        def send(self, code, body: bytes, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            mark = " oracle" if self.headers.get("X-QA-Oracle") else ""
            with lock:
                log.write(f"{self.command} {self.path} {code}{mark}\n")

        def js(self, code, obj):
            self.send(code, json.dumps(obj).encode())

        def do_GET(self):  # noqa: N802
            u = urlsplit(self.path)
            p, qs = u.path, parse_qs(u.query)
            if p.startswith("/api/"):
                return self.api(p, qs)
            f = (dist / p.lstrip("/")).resolve()
            if not str(f).startswith(str(dist)) or not f.is_file():
                f = dist / "index.html"
            ctype = mimetypes.guess_type(str(f))[0] or "application/octet-stream"
            self.send(200, f.read_bytes(), ctype)

        def api(self, p, qs):
            parts = p[len(BASE):].strip("/").split("/") if p.startswith(BASE) else None
            if parts is None:
                return self.js(404, {"detail": "Not Found"})
            if parts == ["config"]:
                return self.js(200, ex[("GET", BASE + "/config")])
            if parts == ["question-sets"]:
                return self.js(200, ex[("GET", BASE + "/question-sets")])
            if parts == ["runs"]:
                rows = sorted(runs.values(), key=lambda r: r["started_at"], reverse=True)
                ref = (qs.get("question_set_ref") or [None])[0]
                if ref:
                    rows = [r for r in rows if r["question_set_ref"] == ref]
                return self.js(200, rows[: int((qs.get("limit") or ["20"])[0])])
            if len(parts) < 2 or parts[0] != "runs" or parts[1] not in runs:
                return self.js(404, {"detail": "Run not found"})
            rid, rest = parts[1], parts[2:]
            if rest == []:
                return self.js(200, detail(rid))
            if rest == ["progress"]:
                pr = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}/progress")])
                pr.update(status="succeeded", phase="publish", asks_done=pr["asks_total"], asks_failed=0)
                for ph in pr["phases"]:
                    ph["status"] = "succeeded"
                return self.js(200, pr)
            if rest == ["scorecard"]:
                sc = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}/scorecard")])
                sc["run_id"] = rid
                return self.js(200, sc)
            if len(rest) == 2 and rest[0] == "questions":
                return self.js(200, question(rid, rest[1]))
            if rest == ["recommendations"]:
                if a.recs == "501":
                    return self.js(501, {"detail": "Not built"})
                rec = copy.deepcopy(ex[("GET", BASE + "/runs/{run_id}/recommendations")])
                rec["run_id"] = rid
                if a.recs == "empty":
                    rec["groups"] = []
                return self.js(200, rec)
            if rest == ["report"]:
                if a.report == "501":
                    return self.js(501, {"detail": "Not built"})
                text = REPORT_TEXT if a.report == "text" else None
                return self.js(200, {"run_id": rid, "status": "succeeded", "report": text,
                                     "report_ref": None if text is None else f"/Volumes/mock/raw/{rid}/report.md"})
            if rest == ["compare"]:
                w = (qs.get("with") or [""])[0]
                if w not in runs:
                    return self.js(404, {"detail": "Run not found"})
                code, body = compare(rid, w)
                return self.js(code, body)
            return self.js(404, {"detail": "Not Found"})

    srv = ThreadingHTTPServer(("127.0.0.1", a.port), H)
    threading.Thread(target=lambda: (time.sleep(a.max_seconds), srv.shutdown()), daemon=True).start()
    print(f"mock_api: http://127.0.0.1:{a.port} R1={R1} R2={R2} R3={R3} report={a.report} recs={a.recs}", flush=True)
    srv.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
