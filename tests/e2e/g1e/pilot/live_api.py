"""qa's slice-006 live API reads, through the 127.0.0.1 token proxy (never a token here).

    .venv/bin/python -I live_api.py <base> <out-dir> get <name> <path> [k=v ...]   # GET, validate, save
    .venv/bin/python -I live_api.py <base> <out-dir> start <name> <question_set_ref> [repeats]   # POST /runs

Each body is validated against api/openapi.yaml with qa's strict validator (tests/contract/g1e/_contracts.py)
for the status the server answered. A status the contract doesn't declare, a non-JSON body where JSON is declared,
or a schema error prints FAIL. The raw body goes to <out-dir>/<name>.json; only a summary is printed.
"""
import importlib.util
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

WT = Path(__file__).resolve().parents[4]  # tests/e2e/g1e/pilot -> the repo root
_spec = importlib.util.spec_from_file_location("g1e_contracts_live", WT / "tests/contract/g1e/_contracts.py")
C = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(C)
PREFIX = "/api/genie-one-eval"


def call(base, method, path, body=None, **query):
    url = base.rstrip("/") + PREFIX + path + ("?" + urllib.parse.urlencode(query) if query else "")
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method.upper(),
                                 headers={"Accept": "application/json", **({"Content-Type": "application/json"} if data else {})})
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type", ""), e.read()


def template_for(path):
    doc = C.openapi_doc()
    parts = path.split("?")[0].strip("/").split("/")
    for t in doc["paths"]:
        if not t.startswith(PREFIX):
            continue
        tp = t[len(PREFIX):].strip("/").split("/")
        if len(tp) == len(parts) and all(a.startswith("{") or a == b for a, b in zip(tp, parts)):
            return t
    return None


def check(method, path, status, ctype, raw):
    doc = C.openapi_doc()
    t = template_for(path)
    if t is None:
        return f"FAIL no contract path for {path}"
    responses = doc["paths"][t][method]["responses"]
    r = responses.get(str(status))
    if r is None:
        return f"FAIL {method.upper()} {t} answered {status}, not declared ({sorted(responses)})"
    if "$ref" in r:
        r = doc["components"]["responses"][r["$ref"].rsplit("/", 1)[1]]
    content = (r.get("content") or {}).get("application/json")
    if not content:
        return f"ok {status} (no JSON schema declared)"
    if "json" not in ctype:
        return f"FAIL {status} content type {ctype!r}, the contract says JSON"
    problem = C.first_error(C.api_validator(content["schema"]), json.loads(raw))
    return f"FAIL {status} schema: {problem}" if problem else f"ok {status} valid against {t} ({doc['info']['version']})"


def main():
    base, out, op, name = sys.argv[1], Path(sys.argv[2]), sys.argv[3], sys.argv[4]
    out.mkdir(parents=True, exist_ok=True)
    if op == "get":
        path = sys.argv[5]
        query = dict(a.split("=", 1) for a in sys.argv[6:])
        status, ctype, raw = call(base, "get", path, **query)
        verdict = check("get", path, status, ctype, raw)
    elif op == "start":
        ref = sys.argv[5]
        body = {"question_set_ref": ref, "repeats": int(sys.argv[6]) if len(sys.argv) > 6 else 2}
        path = "/runs"
        status, ctype, raw = call(base, "post", path, body)
        verdict = check("post", path, status, ctype, raw)
    else:
        sys.exit(f"unknown op {op}")
    (out / f"{name}.json").write_bytes(raw)
    print(f"{name}: {op.upper()} {path} -> {verdict}")
    return 1 if verdict.startswith("FAIL") else 0


if __name__ == "__main__":
    sys.exit(main())
