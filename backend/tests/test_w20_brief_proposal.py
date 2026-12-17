""": "Describe a change" + Apply failed with "Couldn't
propose a change." The browser gave up on POST /plan/brief at 30 s and the Databricks Apps proxy answered 502, while
the app was still reading 16 source tables' keys (each unread) and then calling the model.

Two causes, two fixes. The brief read the join evidence it never uses (a brief never proposes a cross cell, and the
save re-reads it), so it no longer does. And the model call (two attempts of up to 60 s each) can outlast any request
the proxy holds, so the screen proposes in the background (api 1.212): POST .../plan/brief/proposals answers 202 at once
and GET .../plan/brief/proposals/{proposal_id} says proposing, then the unsaved plan or the reason in a code and words.
Synthetic data only; no model call.
"""

from __future__ import annotations

import json
import threading
import time

import httpx
import openai
import pytest
from genie_one_eval.scorers.ai import GenerateCallError

from backend.services import genie_one_eval_brief_proposals as proposals
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, SCOPE, SECRET, rig  # noqa: F401
from backend.tests.test_wi_m3g_19_resolve_and_plan import FakeCompleter, gateway  # noqa: F401

API = "api/openapi.yaml"
PROPOSALS = f"/scopes/{SCOPE}/plan/brief/proposals"
ANOTHER_ADMIN = {"X-Forwarded-Groups": "admins,users", "X-Forwarded-Email": "admin2@example.com"}
# The request bound the fix holds to: well inside the ~30 s the Databricks Apps proxy holds a request.
REQUEST_BOUND_S = 2.0


@pytest.fixture(autouse=True)
def _fresh():
    proposals.clear()
    yield
    proposals.clear()


@pytest.fixture
def slow_model(gateway, monkeypatch):  # noqa: F811
    """The gateway fake, held on an Event: the model "thinks" until the test releases it."""
    release = threading.Event()
    answer = FakeCompleter.__call__

    def held(self, prompt, fields):
        assert release.wait(30), "the test never released the model"
        return answer(self, prompt, fields)

    monkeypatch.setattr(FakeCompleter, "__call__", held)
    yield release
    release.set()


def _settled(rig, proposal_id: str, headers=None) -> dict:  # noqa: F811
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = rig.get(f"{PROPOSALS}/{proposal_id}", **({"headers": headers} if headers else {}))
        assert response.status_code == 200, response.text
        body = response.json()
        if body["status"] != "proposing":
            validate_against(contract(API), "BriefProposal", body)
            return body
        time.sleep(0.02)
    raise AssertionError("the proposal never settled")


def _propose(rig, brief="Revenue by region") -> dict:  # noqa: F811
    response = rig.post(PROPOSALS, json={"brief": brief})
    assert response.status_code == 202, response.text
    return response.json()


# ── the root cause: the brief reads no join evidence ────────────────────────────────────────────────────────────────

def test_w20_the_brief_reads_no_join_evidence(rig, gateway, monkeypatch):  # noqa: F811
    rig.resolved()

    def no_joins(*args, **kwargs):
        raise AssertionError("a brief never proposes a cross cell, so it never reads the join evidence")

    monkeypatch.setattr(scopes, "read_join_inputs", no_joins)
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 200, response.text
    proposal = _settled(rig, _propose(rig)["proposal_id"])
    assert proposal["status"] == "proposed"


# ── the route answers within the bound while the model is slow ──────────────────────────────────────────────────────

def test_w20_propose_answers_at_once_while_the_model_is_still_thinking(rig, slow_model):  # noqa: F811
    rig.resolved()
    rows = [dict(r) for r in rig.scope_rows()]
    started = time.monotonic()
    body = _propose(rig)
    assert time.monotonic() - started < REQUEST_BOUND_S
    assert (body["status"], body["scope_id"], body["brief"], body["plan"], body["failure"]) == (
        "proposing", SCOPE, "Revenue by region", None, None)
    validate_against(contract(API), "BriefProposal", body)
    started = time.monotonic()
    polled = rig.get(f"{PROPOSALS}/{body['proposal_id']}")
    assert time.monotonic() - started < REQUEST_BOUND_S
    assert polled.status_code == 200 and polled.json()["status"] == "proposing"
    slow_model.set()
    done = _settled(rig, body["proposal_id"])
    assert done["status"] == "proposed" and done["failure"] is None
    plan = done["plan"]
    assert (plan["source"], plan["brief"], plan["plan_version"]) == ("brief", "Revenue by region", None)
    assert [c["target_count"] for c in plan["cells"]] == [5]
    # A proposal never overwrites the saved plan: nothing is stored until the person saves it (PUT /plan).
    assert [dict(r) for r in rig.scope_rows()] == rows


def test_w20_a_proposal_is_its_callers_and_its_scopes_only(rig, gateway):  # noqa: F811
    rig.resolved()
    proposal_id = _propose(rig)["proposal_id"]
    _settled(rig, proposal_id)
    assert rig.get(f"{PROPOSALS}/{proposal_id}", headers=ANOTHER_ADMIN).status_code == 404
    assert rig.get(f"/scopes/other-scope/plan/brief/proposals/{proposal_id}").status_code == 404
    assert rig.get(f"{PROPOSALS}/00000000-0000-4000-8000-000000000000").status_code == 404


def test_w20_an_empty_or_long_brief_is_422_and_starts_nothing(rig, gateway):  # noqa: F811
    rig.resolved()
    for brief in ("", "x" * 4001):
        assert rig.post(PROPOSALS, json={"brief": brief}).status_code == 422
    assert gateway.prompts == []


# ── each failure, with its reason in words ──────────────────────────────────────────────────────────────────────────

def _request():
    return httpx.Request("POST", "https://gateway.example/serving-endpoints/chat/completions")


def _exhausted(cause: BaseException) -> GenerateCallError:
    error = GenerateCallError("exhausted")
    error.cause = cause
    return error


@pytest.mark.parametrize(("raised", "code", "words"), [
    (_exhausted(openai.APITimeoutError(request=_request())), "model_timeout", "didn't answer in time"),
    (_exhausted(openai.RateLimitError(SECRET, response=httpx.Response(429, request=_request()), body=None)),
     "model_rate_limited", "rate limit"),
    (_exhausted(openai.APIConnectionError(message=SECRET, request=_request())), "model_unavailable", "can't be reached"),
    (_exhausted(openai.InternalServerError(SECRET, response=httpx.Response(503, request=_request()), body=None)),
     "model_unavailable", "can't be reached"),
    (GenerateCallError("client_unavailable"), "model_unavailable", "can't be reached"),
    (_exhausted(ValueError(SECRET)), "brief_call_failed", "model call failed"),
])
def test_w20_a_failed_model_call_is_failed_with_its_reason(rig, gateway, caplog, raised, code, words):  # noqa: F811
    rig.resolved()
    gateway.answer = raised
    body = _settled(rig, _propose(rig)["proposal_id"])
    assert body["status"] == "failed" and body["plan"] is None
    assert body["failure"]["code"] == code and words in body["failure"]["detail"]
    assert SECRET not in json.dumps(body) and SECRET not in caplog.text


def test_w20_the_old_route_keeps_its_502_for_a_failed_model_call(rig, gateway):  # noqa: F811
    rig.resolved()
    gateway.answer = _exhausted(openai.APITimeoutError(request=_request()))
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 502
    assert response.json() == {"detail": "Planning from the brief failed: brief_call_failed"}


def test_w20_a_brief_naming_an_outside_asset_fails_naming_it_and_calls_no_model(rig, gateway):  # noqa: F811
    rig.resolved()
    body = _settled(rig, _propose(rig, f"Compare {MV} with main.hr.salaries")["proposal_id"])
    assert body["failure"] == {"code": "asset_outside_scope", "detail": "asset_outside_scope: main.hr.salaries",
                               "asset": "main.hr.salaries", "cell_id": None,
                               "rule": "brief_names_outside_asset"}  # api 1.213
    assert gateway.prompts == []


def test_w20_an_unresolved_scope_and_an_unknown_scope_fail_with_their_codes(rig, gateway):  # noqa: F811
    assert rig.create().status_code == 201
    assert _settled(rig, _propose(rig)["proposal_id"])["failure"]["code"] == "scope_not_resolved"
    response = rig.post("/scopes/nope/plan/brief/proposals", json={"brief": "revenue"})
    assert response.status_code == 202
    body = response.json()
    deadline = time.monotonic() + 10
    while body["status"] == "proposing" and time.monotonic() < deadline:
        body = rig.get(f"/scopes/nope/plan/brief/proposals/{body['proposal_id']}").json()
    assert body["failure"]["code"] == "scope_not_found"
    assert gateway.prompts == []


def test_w20_an_unusable_answer_is_brief_invalid_naming_the_part(rig, gateway):  # noqa: F811
    rig.resolved()
    gateway.answer = f"not json {SECRET}"
    body = _settled(rig, _propose(rig)["proposal_id"])
    assert body["failure"]["code"] == "brief_invalid"
    assert body["failure"]["detail"] == "brief_invalid: not one JSON object with cells"
    assert SECRET not in json.dumps(body)


def test_w20_a_failed_read_is_upstream_error_naming_its_class_only(rig, gateway, monkeypatch):  # noqa: F811
    rig.resolved()

    def boom(*args, **kwargs):
        raise ConnectionError(SECRET)

    monkeypatch.setattr(scopes, "read_plan_semantics", boom)
    body = _settled(rig, _propose(rig)["proposal_id"])
    assert body["failure"]["code"] == "upstream_error"
    assert "OSError" in body["failure"]["detail"] and SECRET not in json.dumps(body)


def test_w20_a_proposal_still_proposing_at_the_deadline_reads_failed_timed_out(rig, slow_model, monkeypatch):  # noqa: F811
    rig.resolved()
    monkeypatch.setattr(proposals, "DEADLINE_S", 0.05)
    proposal_id = _propose(rig)["proposal_id"]
    time.sleep(0.1)
    body = rig.get(f"{PROPOSALS}/{proposal_id}").json()
    assert body["status"] == "failed" and body["failure"]["code"] == "proposal_timed_out"
    slow_model.set()  # a late answer never turns a timed-out proposal into a plan
    time.sleep(0.1)
    assert rig.get(f"{PROPOSALS}/{proposal_id}").json()["failure"]["code"] == "proposal_timed_out"
