"""E-01: the deployed dev app's Genie One Eval API against api/openapi.yaml 1.7.

Replaces the skipped placeholder `test_dev_responses_validate` in
`tests/contract/g1e/test_api_contract_v1.py`. Every response body is checked against the schema its
operation declares for that status code, with qa's strict `date-time` checker (`_contracts.py`).

Inputs, from platform's `.harness/sprints/004/platform/deploy.md` and qa's runs (A-03), never
committed:
- `G1E_DEV_BASE_URL`: the 127.0.0.1 reverse proxy in front of `{app_url}`. The proxy adds the
  bearer token on the way out, so this test never holds one.
- `G1E_R1`, `G1E_R2`: run ids of qa's two runs of `{question_set_ref}`.
- `G1E_QUESTION_SET_REF`: `{question_set_ref}`.

With any of them unset, the module skips. A skip is never evidence: qa-03 runs it with all of them set.
Run: `scratch/qa/s004e/run_e01.sh` (sets the inputs, starts the proxy, scans for the token).
"""

from __future__ import annotations

import importlib.util
import json
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

import pytest

_C = Path(__file__).resolve().parents[2] / "contract" / "g1e" / "_contracts.py"
_spec = importlib.util.spec_from_file_location("g1e_contracts_for_e2e", _C)
contracts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(contracts)

NEEDED = ("G1E_DEV_BASE_URL", "G1E_R1", "G1E_R2", "G1E_QUESTION_SET_REF")
_missing = [n for n in NEEDED if not os.environ.get(n)]
pytestmark = pytest.mark.skipif(bool(_missing), reason=f"E-01 inputs unset: {', '.join(_missing)} (qa-03 sets them)")

BASE = (os.environ.get("G1E_DEV_BASE_URL") or "").rstrip("/")
PREFIX = "/api/genie-one-eval"
TIMEOUT_S = 60


def _get(path: str, **query):
    """(status, content type, body bytes) for one GET through the proxy."""
    url = BASE + PREFIX + path + ("?" + urllib.parse.urlencode(query) if query else "")
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", ""), exc.read()


def _response_schema(method: str, template: str, status: int) -> dict | None:
    doc = contracts.openapi_doc()
    responses = doc["paths"][PREFIX + template][method]["responses"]
    r = responses.get(str(status))
    assert r is not None, f"{method.upper()} {template} answered {status}, which the contract doesn't declare"
    if "$ref" in r:
        r = doc["components"]["responses"][r["$ref"].rsplit("/", 1)[1]]
    content = (r.get("content") or {}).get("application/json")
    return content["schema"] if content else None


def _check(method: str, template: str, path: str, *, expect=None, **query):
    status, ctype, body = _get(path, **query)
    if expect is not None:
        assert status in expect, f"GET {path} {query or ''}: {status}, expected one of {sorted(expect)}"
    schema = _response_schema(method, template, status)
    if schema is not None:
        assert "json" in ctype, f"GET {path}: {status} with content type {ctype!r}, the contract says JSON"
        doc = json.loads(body)
        problem = contracts.first_error(contracts.api_validator(schema), doc)
        assert problem is None, f"GET {path} {status}: {problem}"
        return status, doc
    return status, None


def _runs():
    return [os.environ["G1E_R1"], os.environ["G1E_R2"]]


def test_e01_config_question_sets_and_runs_validate():
    _check("get", "/config", "/config", expect={200})
    _check("get", "/question-sets", "/question-sets", expect={200})
    _check("get", "/runs", "/runs", expect={200})
    _, doc = _check("get", "/runs", "/runs", expect={200}, question_set_ref=os.environ["G1E_QUESTION_SET_REF"], limit=2)
    assert doc is not None


@pytest.mark.parametrize("which", [0, 1], ids=["R1", "R2"])
def test_e01_run_routes_validate(which):
    rid = _runs()[which]
    _, run = _check("get", "/runs/{run_id}", f"/runs/{rid}", expect={200})
    _check("get", "/runs/{run_id}/progress", f"/runs/{rid}/progress", expect={200})
    questions = (run or {}).get("questions") or []
    assert questions, f"run {which + 1} has no questions to open"
    qid = questions[0]["question_id"]
    _check("get", "/runs/{run_id}/questions/{question_id}", f"/runs/{rid}/questions/{qid}", expect={200})
    # Built this slice or not built yet, each answer must be one the contract declares.
    for template in ("/scorecard", "/recommendations", "/report"):
        status, _ = _check("get", "/runs/{run_id}" + template, f"/runs/{rid}{template}", expect={200, 501})
        print(f"E-01 R{which + 1} {template}: {status}")


def test_e01_compare_r2_with_r1_validates():
    r1, r2 = _runs()
    status, _ = _check("get", "/runs/{run_id}/compare", f"/runs/{r2}/compare", expect={200, 501}, **{"with": r1})
    print(f"E-01 compare R2 with R1: {status}")


def test_e01_unknown_run_and_question_are_404():
    unknown = str(uuid.uuid4())
    _check("get", "/runs/{run_id}", f"/runs/{unknown}", expect={404})
    _check("get", "/runs/{run_id}/progress", f"/runs/{unknown}/progress", expect={404})
    r1 = _runs()[0]
    _check("get", "/runs/{run_id}/questions/{question_id}", f"/runs/{r1}/questions/qa-no-such-question", expect={404})
