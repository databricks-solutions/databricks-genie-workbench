"""Offline Advisor composition: real routes, Task 3 reads, transport and Postgres store SQL."""

from __future__ import annotations

import json
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import APIRouter, FastAPI, Request
from fastapi.testclient import TestClient
from genie_one_eval.advisor.definition import build_advisor_definition, definition_hash
from genie_one_eval.advisor.knowledge import MANIFEST_FILENAME, build_knowledge_bundle
from genie_one_eval.targets.eval_advisor import EvalAdvisorConfig, HttpxAdvisorTransport

from backend.routers import genie_one_eval, genie_one_eval_chat
from backend.services import auth
from backend.services import genie_one_eval_access as access
from backend.services import genie_one_eval_identity as identity
from backend.services.genie_one_eval_chat import review_session
from backend.services.genie_one_eval_chat.review_binding import (
    AdvisorReadback,
    inspect_advisor_binding,
)
from backend.tests._g1e_fakes import ADMIN, MEMBER, RUN_A, g1e  # noqa: F401
from backend.tests._g1e_m2_fixtures import insert_questions
from backend.tests.test_eval_advisor_containment import (
    _block_network,
    _completed_sse,
)
from backend.tests.test_g1e_authoritative_publication_parity import (
    RUN_MAIN,
    RUN_RETEST_UNCOMMITTED,
    _commit_retest,
    _member_gate,
    _restrict,
    _verified_pair,
)
from backend.tests.test_g1e_task3_review_read_model import (
    TABLE_CITED_OK,
    _commit_warehouse_publication,
    _insert_obs,
    _insert_run,
    _obs_doc,
    _score,
)
from backend.tests.test_review_binding import inspection  # noqa: F401
from backend.tests.test_review_durable_reservations import (
    PREFIX,
    _CancelPool,
    _parse_sse,
)

TURN = f"{PREFIX}/review/turn"
VIEWER = MEMBER | {"X-Forwarded-Access-Token": "synthetic-viewer"}
OWNER = ADMIN | {"X-Forwarded-Access-Token": "synthetic-owner"}
HOST = "https://advisor.invalid"


class _ReviewPool(_CancelPool):
    """Only the asyncpg boundary is fake. No PostgreSQL locking claims from SQLite."""

    async def fetchrow(self, sql, *args):
        return await super().fetchrow(sql.replace("::jsonb", ""), *args)

    async def fetch(self, sql, *args):
        with closing(self.store._connect()) as conn:
            bindings = {str(i): arg for i, arg in enumerate(args, 1)}
            return conn.execute(sql.replace("genie.", ""), bindings).fetchall()


def _publish_attempt(wh, *, citations=None, persona="base", scope=None, questions=("q1",)):
    wh.create_contract_tables()
    _insert_run(wh, RUN_A, repeats=1)
    if scope:
        wh.db.execute("UPDATE runs SET scope_id=?, scope_version=1", (scope,))
    config = {"schema_version": 1, "eval_principal": "eval-id", "eval_principal_name": "base-group"}
    insert_questions(wh, RUN_A, list(questions))
    if persona != "base":
        config.update(
            persona_access={persona: {"role_group": "base-group"}},
            asking_groups=[{"source": "chosen", "group_id": "eval-id", "group_name": "base-group"}],
        )
        wh.db.execute("UPDATE questions SET persona=?", (persona,))
    wh.db.execute("UPDATE runs SET eval_identity='group', config_json=?", (json.dumps(config),))
    for qid in questions:
        doc = _obs_doc(RUN_A, qid, 1, persona=persona, final_answer="PRIVATE_ANSWER", citations=citations)
        _insert_obs(wh, RUN_A, qid, 1, {**doc, "run_as": "base-group"}, run_as="base-group", persona=persona)
        for repeat in (0, 1):
            wh.insert("scores", **(_score(qid, "rows_match", "fail", repeat=repeat) | {"persona": persona}))
    return _commit_warehouse_publication(wh)


def _runtime_app(tmp_path, monkeypatch, upstream):
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    _block_network(monkeypatch)
    for method in ("connect", "connect_ex"):
        monkeypatch.setattr(socket.socket, method, lambda *_: pytest.fail("Unexpected socket connection"))
    monkeypatch.setattr(auth, "_get_default_client", lambda: pytest.fail("Unexpected principal fallback"))
    monkeypatch.setattr(review_session, "pool", lambda: pytest.fail("Unexpected ambient session pool"))
    _member_gate(monkeypatch)
    guide = Path(__file__).resolve().parents[2] / "docs/docs/platform/genie-one-eval/guide"
    files, manifest = build_knowledge_bundle(guide, source_revision="synthetic")
    definition = build_advisor_definition(serving_catalog="synthetic")
    config = EvalAdvisorConfig(HOST, "advisor", "warehouse", definition_hash(definition), manifest["manifest_sha256"])
    db = tmp_path / "review.sqlite"
    args = {
        "config": config, "definition": definition, "guide_files": files,
        "readback": AdvisorReadback(config, "c" * 64),
        "transport": HttpxAdvisorTransport(contain_diagnostics=access.contained, transport=httpx.MockTransport(upstream)),
        "pool": _ReviewPool(review_session.SqliteReviewTurnReservationStore(db)),
    }
    app = FastAPI()
    app.state.advisor_runtime = runtime.build_review_runtime(**args)
    rig = SimpleNamespace(app=app, args=args, db=db, access={}, obo=True, host=HOST,
                          allowed=set(), reads=[], on_lookup=None)

    @app.middleware("http")
    async def synthetic_identity(request: Request, call_next):
        user = request.headers.get("X-Forwarded-Email")
        request.state.user_token = request.headers.get("X-Forwarded-Access-Token", "")
        proof = {
            "viewer": user, "binding": config, "genie_scope": True, "agent_allowed": True,
            "views_allowed": True, "volume_readable": True, "managed_revision": "c" * 64,
        }
        def refresh():
            return runtime.AdvisorAccess(**(proof | rig.access)) if rig.access is not None else None

        if rig.access is not None:
            request.state.advisor_access = refresh()
            if not getattr(rig, "no_refresh", False):
                request.state.refresh_advisor_access = refresh

        def lookup(*, full_name):
            rig.reads.append((user, full_name))
            if rig.on_lookup:
                rig.on_lookup()
            if user not in rig.allowed:
                raise PermissionError("PRIVATE_ASSET")

        obo = SimpleNamespace(config=SimpleNamespace(host=rig.host), tables=SimpleNamespace(get=lookup))
        token = auth._obo_client.set(obo if rig.obo else None)
        try:
            return await call_next(request)
        finally:
            auth._obo_client.reset(token)

    probe = APIRouter(route_class=access.AccessBeforeBodyRoute)
    probe.add_api_route("/available", runtime.advisor_available, methods=["GET"])
    app.include_router(probe)
    app.include_router(genie_one_eval.router)
    app.include_router(genie_one_eval_chat.router)
    return rig


@pytest.fixture
def wired(g1e, tmp_path, monkeypatch):  # noqa: F811
    def upstream(request):
        rig.sends.append(request)
        if request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={
                "status": "CANCELLED", "space_id": "advisor", "conversation_id": "conv-c1", "message_id": "resp-c1",
            })
        if rig.on_send:
            rig.on_send()
        frames = _completed_sse(json.dumps(rig.reply))
        if rig.interrupt:
            frames = frames.split(b"\n\n", 1)[0] + b"\n\n"
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=frames)

    rig = _runtime_app(tmp_path, monkeypatch, upstream)
    rig.sends, rig.on_send, rig.interrupt = [], None, False
    rig.reply = {"intent": "ask_clarification", "evidence_refs": ["ev:question:q1"], "next": "answer"}
    rig.wh = g1e.warehouse
    with TestClient(rig.app) as client:
        rig.client = client
        yield rig


def _body(rig, **kwargs):
    publication = _publish_attempt(rig.wh, **kwargs)
    return {"run_id": RUN_A, "publication_id": publication, "turn_id": "first", "message": "Why?",
            "focus_question_id": "q1", "focus_repeat_num": 1}


@pytest.mark.parametrize("prior, candidate, count", [
    ("q1", "q2", 2), ("q2", "q1", 2), ("q1", "q1", 2), ("q1", "q2", 3), (None, "q1", 2),
])
def test_other_question_is_bound_to_last_confirmed_member_not_an_agent_guess(wired, prior, candidate, count):
    questions = ("q1", "q2", "q3")[:count]
    publication = _publish_attempt(wired.wh, questions=questions)
    body = {"run_id": RUN_A, "publication_id": publication, "turn_id": "first", "message": "PRIVATE_FIRST"}
    wired.reply = ({"intent": "explain_question_finding", "evidence_refs": [f"ev:review:{prior}"]} if prior
                   else {"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{RUN_A}"]})
    first = dict(_parse_sse(wired.client.post(TURN, headers=VIEWER, json=body).text))
    assert first["message"]["verified"], first
    sid = first["session"]["session_id"]
    path = f"{PREFIX}/review/sessions/{sid}"
    assert wired.client.get(path, headers=VIEWER).json()["messages"][-1] == first["message"]
    follow = dict(body, turn_id="next", session_id=sid, message="What about the other question?")
    wired.reply = {"intent": "explain_question_finding", "evidence_refs": [f"ev:review:{candidate}"]}
    reply = dict(_parse_sse(wired.client.post(TURN, headers=VIEWER, json=follow).text))["message"]
    other = next(q for q in questions if q != prior) if count == 2 and prior else None
    assert reply["verified"] is (candidate == other)
    assert [d["question_id"] for d in reply["ui_elements"]] == ([other] if other else [])
    request = json.loads(wired.sends[-1].content)
    assert "conversation_id" not in request and b"PRIVATE_FIRST" not in wired.sends[-1].content
    packet = json.loads(request["input"][0]["content"][0]["text"])["evidence_packet"]
    assert [item["question_id"] for item in packet["review_items"]] == ([other] if other else [])
    assert packet["run"]["review_question_count"] == count
    assert wired.client.get(path, headers=VIEWER).json()["messages"][-1] == reply
    replay = wired.client.post(TURN, headers=VIEWER, json=follow)
    assert dict(_parse_sse(replay.text))["message"] == reply
    assert len(wired.sends) == 2


@pytest.mark.parametrize("candidate", ["q1", "q2"])
def test_server_pins_explicit_ordinal_before_verification_and_replay(wired, candidate):
    publication = _publish_attempt(wired.wh, questions=("q1", "q2"))
    body = {"run_id": RUN_A, "publication_id": publication, "turn_id": "first", "message": "Why did Q2 fail?"}
    wired.reply = {"intent": "explain_question_finding", "evidence_refs": [f"ev:review:{candidate}"]}
    events = dict(_parse_sse(wired.client.post(TURN, headers=VIEWER, json=body).text))
    reply = events["message"]
    assert reply["verified"] is (candidate == "q2")
    assert [dest["question_id"] for dest in reply["ui_elements"]] == ["q2"]
    request = json.loads(wired.sends[0].content)
    packet = json.loads(request["input"][0]["content"][0]["text"])["evidence_packet"]
    assert [(item["question_id"], item["question_number"]) for item in packet["review_items"]] == [("q2", 2)]
    path = f"{PREFIX}/review/sessions/{events['session']['session_id']}"
    assert wired.client.get(path, headers=VIEWER).json()["messages"][-1] == reply
    assert dict(_parse_sse(wired.client.post(TURN, headers=VIEWER, json=body).text))["message"] == reply
    assert len(wired.sends) == 1


def test_question_position_requires_complete_authorized_membership(wired, monkeypatch):
    publication = _publish_attempt(wired.wh, questions=("q1", "q2"))
    read = genie_one_eval.get_run

    async def extra_member(*args, **kwargs):
        result = await read(*args, **kwargs)
        extra = result.questions[0].model_copy(update={"question_id": "different"})
        return result.model_copy(update={"questions": [extra, *result.questions]})

    monkeypatch.setattr(genie_one_eval, "get_run", extra_member)
    body = {"run_id": RUN_A, "publication_id": publication, "turn_id": "first", "message": "Why did Q2 fail?"}
    response = wired.client.post(TURN, headers=VIEWER, json=body)
    assert response.status_code == 409
    assert not wired.sends


@pytest.mark.parametrize("missing", [
    "default", "binding", "invalid", "proof", "caller", "obo", "token", "host", "scope", "agent", "views", "revision",
])
def test_availability_and_send_fail_closed_before_reads(wired, missing):
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    client, headers = wired.client, VIEWER
    if missing in ("default", "binding"):
        del wired.app.state.advisor_runtime
        if missing == "default":
            wired.access = None
    elif missing == "invalid":
        wired.app.state.advisor_runtime = object()
    elif missing == "proof":
        wired.access = None
    elif missing == "caller":
        wired.access["viewer"] = OWNER["X-Forwarded-Email"]
    elif missing == "obo":
        wired.obo = False
    elif missing == "token":
        headers = MEMBER
    elif missing == "host":
        wired.host = "https://unqualified.invalid"
    elif missing == "revision":
        wired.access["binding"] = replace(wired.args["config"], definition_hash="a" * 64)
    else:
        wired.access[{"scope": "genie_scope", "agent": "agent_allowed", "views": "views_allowed"}[missing]] = False
    assert not runtime.advisor_available(Request({"type": "http"}))
    assert client.get("/available", headers=headers).json() is False
    assert client.post(TURN, headers=headers, json={"run_id": RUN_A, "turn_id": "no", "message": "Why?"}).status_code in (
        403, 503,
    )
    assert not wired.sends and not wired.wh.statements


@pytest.mark.parametrize("change", [
    "definition", "guide", "hash", "adapter", "pool", "host", "definition_version", "bundle_revision", "source_revision",
])
def test_only_qualified_revisions_can_be_composed(wired, change):
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    args = wired.args
    if change == "definition":
        args["definition"]["instructions"] = ["changed"]
    elif change == "definition_version":
        args["definition"]["definition_version"] = "unknown"
        args["config"] = replace(args["config"], definition_hash=definition_hash(args["definition"]))
    elif change in ("bundle_revision", "source_revision"):
        # Even a matching content hash is insufficient when the source or bundle is unversioned.
        manifest = json.loads(args["guide_files"][MANIFEST_FILENAME])
        del manifest[change], manifest["manifest_sha256"]
        manifest["manifest_sha256"] = definition_hash(manifest)
        args["guide_files"][MANIFEST_FILENAME] = json.dumps(manifest).encode()
        args["config"] = replace(args["config"], manifest_hash=manifest["manifest_sha256"])
    elif change == "guide":
        args["guide_files"]["unapproved.md"] = b"unexpected"
    elif change == "hash":
        args["config"] = replace(args["config"], manifest_hash="a" * 64)
    elif change == "host":
        args["config"] = replace(args["config"], workspace_host="https://user@advisor.invalid")
    else:
        args["transport" if change == "adapter" else "pool"] = None
    # Exercise the original validation even with a matching readback.
    args["readback"] = replace(args["readback"], config=args["config"])
    assert runtime.build_review_runtime(**args) is None
    assert not wired.sends and not wired.wh.statements


def test_local_definition_and_guide_alone_cannot_enable_a_managed_advisor(wired):
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    assert runtime.build_review_runtime(**{k: v for k, v in wired.args.items() if k != "readback"}) is None
    for change in ({"revision": "invalid"}, {"config": replace(wired.args["config"], warehouse_id="other")}):
        stale = replace(wired.args["readback"], **change)
        assert runtime.build_review_runtime(**(wired.args | {"readback": stale})) is None


def test_changed_managed_revision_disables_send_even_with_same_portable_definition(wired):
    wired.access["managed_revision"] = "d" * 64
    assert wired.client.get("/available", headers=VIEWER).json() is False
    assert wired.client.post(TURN, headers=VIEWER, json={
        "run_id": RUN_A, "turn_id": "changed", "message": "Why?",
    }).status_code == 503
    assert not wired.sends and not wired.wh.statements


@pytest.mark.parametrize("changed", ["view", "volume", "agent"])
def test_sdk_readback_pins_the_actual_router_without_a_managed_send(wired, inspection, changed):  # noqa: F811
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    meta, calls, inputs = inspection
    observed = inspect_advisor_binding(**inputs)
    assert observed is not None
    args = {key: inputs[key] for key in ("config", "definition", "guide_files")}
    wired.app.state.advisor_runtime = runtime.build_review_runtime(**(wired.args | args | {"readback": observed}))
    wired.host = observed.config.workspace_host
    wired.access.update(binding=observed.config, managed_revision=observed.revision)
    calls.clear()
    assert wired.client.get("/available", headers=VIEWER).json() is True
    assert calls == []

    if changed == "view":
        next(iter(meta["tables"].values()))["table_id"] = "new-id"
    elif changed == "volume":
        meta["volume"]["volume_id"] = "new-id"
    else:
        meta["agent"]["etag"] = "new-tag"
    latest = inspect_advisor_binding(**inputs)
    assert latest is not None and latest.revision != observed.revision
    wired.access["managed_revision"] = latest.revision
    calls.clear()
    assert wired.client.get("/available", headers=VIEWER).json() is False
    assert wired.client.post(TURN, headers=VIEWER, json={
        "run_id": RUN_A, "turn_id": "changed", "message": "Why?",
    }).status_code == 503
    assert not calls and not wired.sends and not wired.wh.statements


@pytest.mark.parametrize("changed", ["guide", "managed_objects"])
def test_newly_qualified_revision_cannot_restore_or_reuse_a_prior_session(wired, changed):
    from backend.services.genie_one_eval_chat import review_runtime as runtime

    body = _body(wired)
    first = wired.client.post(TURN, headers=VIEWER, json=body)
    sid = dict(_parse_sse(first.text))["session"]["session_id"]
    path = f"{PREFIX}/review/sessions/{sid}"
    assert wired.client.get(path, headers=VIEWER).json()["messages"]
    args = dict(wired.args)
    if changed == "guide":
        guide = Path(__file__).resolve().parents[2] / "docs/docs/platform/genie-one-eval/guide"
        args["guide_files"], manifest = build_knowledge_bundle(guide, source_revision="another-synthetic")
        args["config"] = replace(args["config"], manifest_hash=manifest["manifest_sha256"])
        args["readback"] = replace(args["readback"], config=args["config"])
    else:
        args["readback"] = replace(args["readback"], revision="d" * 64)
    wired.app.state.advisor_runtime = runtime.build_review_runtime(**args)
    assert wired.client.get("/available", headers=VIEWER).json() is False
    wired.access.update(binding=args["config"], managed_revision=args["readback"].revision)
    assert wired.client.get("/available", headers=VIEWER).json() is True
    assert wired.client.get(path, headers=VIEWER).json()["messages"] == []
    for request in (body, body | {"session_id": sid, "turn_id": "second"}):
        assert wired.client.post(TURN, headers=VIEWER, json=request).status_code == 409
    assert len(wired.sends) == 1


@pytest.mark.parametrize("volume", [True, False, None])
def test_current_viewer_get_and_send_share_obo_and_recheck_every_disclosure(wired, volume):
    client = wired.client
    body = _body(wired, citations=[TABLE_CITED_OK])
    wired.access["volume_readable"] = volume
    wired.reply["guide_refs"] = ["cause-to-fix"]
    assert client.get("/available", headers=VIEWER).json() is True
    assert not wired.sends and not wired.reads
    assert client.post(TURN, headers={"X-Forwarded-Groups": "users"}, content=b"{").status_code == 403
    url = f"/api/genie-one-eval/runs/{RUN_A}/questions/q1"
    assert client.get(url, headers=VIEWER).json()["redaction"]
    assert client.post(TURN, headers=VIEWER, json=body).status_code == 409 and not wired.sends
    viewer = VIEWER["X-Forwarded-Email"]
    wired.allowed.add(viewer)
    readable = client.get(url, headers=VIEWER).json()
    assert readable.get("redaction") is None and readable["repeats"][0]["final_answer"] == "PRIVATE_ANSWER"
    stream = client.post(TURN, headers=VIEWER, json=body)
    assert stream.status_code == 200, stream.text
    events = dict(_parse_sse(stream.text))
    assert not events["message"]["guide_citations"]
    path = f"{PREFIX}/review/sessions/{events['session']['session_id']}"
    assert client.get(path, headers=OWNER).status_code == 404
    assert client.get(path, headers=VIEWER).json()["messages"][-1] == events["message"]
    wired.allowed.clear()
    assert client.get(path, headers=VIEWER).json()["messages"] == []
    assert client.post(TURN, headers=VIEWER, json=body).status_code == 409
    assert set(wired.reads) == {(viewer, TABLE_CITED_OK["ref"])}
    request, = wired.sends
    assert request.headers["Authorization"] == "Bearer synthetic-viewer"
    assert b"PRIVATE_ANSWER" not in request.content and b"synthetic-viewer" not in request.content
    packet = json.loads(json.loads(request.content)["input"][0]["content"][0]["text"])["evidence_packet"]
    assert packet["guidance_available"] is (volume is True)
    assert bool(packet["allowed_guide_sections"]) is (volume is True)


def test_one_time_advisor_proof_does_not_authorize_delivery(wired):
    wired.no_refresh = True
    assert wired.client.get("/available", headers=VIEWER).json() is False
    assert wired.client.post(TURN, headers=VIEWER, json=_body(wired)).status_code == 503
    assert not wired.sends


@pytest.mark.parametrize("right", ["agent_allowed", "views_allowed", "genie_scope", "volume_readable", "managed_revision"])
def test_change_of_advisor_rights_stops_delivery_before_storing_reply(wired, right):
    wired.on_send = lambda: wired.access.update({right: "d" * 64 if right == "managed_revision" else False})
    body = _body(wired)
    stream = wired.client.post(TURN, headers=VIEWER, json=body)
    assert "review_evidence_changed" in stream.text and "event: message" not in stream.text
    record = wired.args["pool"].store.get_reservation(
        owner=VIEWER["X-Forwarded-Email"], run_id=RUN_A, turn_id=body["turn_id"],
    )
    assert record["reply"] is None and len(wired.sends) == 1


@pytest.mark.parametrize("when", ["send", "restore"])
def test_directory_cache_cannot_authorize_disclosure_or_reuse(wired, monkeypatch, when):
    headers = {k: v for k, v in VIEWER.items() if k != "X-Forwarded-Groups"}
    groups = {"admins", "genie-evaluators"}
    monkeypatch.setattr(identity, "_from_obo", lambda _: frozenset(groups))
    monkeypatch.setattr(identity, "_from_directory", lambda _: pytest.fail("Unexpected fallback"))
    identity.clear_cache()
    try:
        body = _body(wired, citations=[TABLE_CITED_OK])
        if when == "send":
            wired.on_send = groups.clear
        stream = wired.client.post(TURN, headers=headers, json=body)
        events = dict(_parse_sse(stream.text))
        if when == "send":
            assert "message" not in events and events["done"]["status"] == "failed"
            path = f"{PREFIX}/review/sessions/{events['session']['session_id']}"
            assert wired.client.get(path, headers=headers).status_code == 403
            assert wired.client.post(path + "/turns/first/cancel", headers=headers).status_code == 403
        else:
            assert events["message"]["verified"]
            groups.remove("admins")
            path = f"{PREFIX}/review/sessions/{events['session']['session_id']}"
            assert wired.client.get(path, headers=headers).json()["messages"] == []
            assert wired.client.post(TURN, headers=headers, json=body).status_code == 409
        assert len(wired.sends) == 1
    finally:
        identity.clear_cache()


def test_advisor_access_changed_during_results_read_blocks_commit(wired):
    body = _body(wired, citations=[TABLE_CITED_OK])
    viewer = VIEWER["X-Forwarded-Email"]
    wired.allowed.add(viewer)

    def revoke_during_read():
        wired.access["views_allowed"] = False

    def change():
        wired.on_lookup = revoke_during_read

    wired.on_send = change
    stream = wired.client.post(TURN, headers=VIEWER, json=body)
    assert "event: message" not in stream.text
    record = wired.args["pool"].store.get_reservation(owner=viewer, run_id=RUN_A, turn_id="first")
    assert record["reply"] is None


@pytest.mark.parametrize("change", ["revoked", "runtime", "group"])
def test_stream_uses_current_evidence_even_after_request_handler_returns(wired, change):
    body = _body(wired, citations=[TABLE_CITED_OK])
    wired.allowed.add(VIEWER["X-Forwarded-Email"])

    def revoke():
        if change == "revoked":
            wired.allowed.clear()
        elif change == "runtime":
            del wired.app.state.advisor_runtime
        else:
            wired.wh.db.execute("UPDATE observations SET run_as='other'")
            wired.wh.db.commit()

    wired.on_send = revoke
    result = wired.client.post(TURN, headers=VIEWER, json=body)
    assert result.status_code == 200 and len(wired.sends) == 1
    assert "review_evidence_changed" in result.text and "event: message" not in result.text


def test_simultaneous_sse_reads_never_share_callers(wired):
    body = _body(wired, citations=[TABLE_CITED_OK])
    waiting, resume = threading.Event(), threading.Event()

    def hold_owner():
        waiting.set()
        assert resume.wait(10)

    wired.on_send = hold_owner
    with ThreadPoolExecutor(max_workers=1) as executor:
        sent = executor.submit(wired.client.post, TURN, headers=OWNER, json=body)
        try:
            assert waiting.wait(5)
            assert wired.client.post(TURN, headers=VIEWER, json=body).status_code == 409
        finally:
            resume.set()
        assert "event: message" in sent.result().text
    request, = wired.sends
    assert request.headers["Authorization"] == "Bearer synthetic-owner"
    assert set(wired.reads) == {(VIEWER["X-Forwarded-Email"], TABLE_CITED_OK["ref"])}


def test_recorded_persona_cannot_be_changed_or_borrow_a_different_group(wired):
    body = _body(wired, persona="analyst")
    assert wired.client.post(TURN, headers=OWNER, json=body).status_code == 409
    body["asker"] = "persona:analyst"
    response = wired.client.post(TURN, headers=OWNER, json=body)
    assert "event: message" in response.text, response.text
    wired.wh.db.execute("UPDATE observations SET run_as='other'")
    wired.wh.db.commit()
    assert wired.client.post(TURN, headers=OWNER, json=body).status_code == 409
    assert len(wired.sends) == 1


def test_each_focused_detail_read_once_but_visibility_renewed_for_each_boundary(wired, monkeypatch):
    body = _body(wired, citations=[TABLE_CITED_OK])
    wired.allowed.add(VIEWER["X-Forwarded-Email"])
    calls = []
    for name in ("run_detail", "run_recommendations", "question_detail"):
        original = getattr(genie_one_eval.results, name)

        def counted(*args, _fn=original, _name=name, **kwargs):
            calls.append(_name)
            return _fn(*args, **kwargs)

        monkeypatch.setattr(genie_one_eval.results, name, counted)
    for turn in ("first", "second"):
        calls.clear()
        stream = wired.client.post(TURN, headers=VIEWER, json=body | {"turn_id": turn})
        events = dict(_parse_sse(stream.text))
        assert events["message"]["verified"]
        body["session_id"] = events["session"]["session_id"]
        assert calls.count("question_detail") == 1
        # Reservation, dispatch, persistence and delivery each need fresh run and review proof.
        assert calls.count("run_detail") == calls.count("run_recommendations") == 4


def test_drift_in_question_inputs_during_send_refuses_reuse_even_with_same_header(wired):
    def change():
        wired.wh.db.execute("UPDATE questions SET expectations_json=json_set(expectations_json,"
                            " '$.expected_answer', 'Changed during send')")
        wired.wh.db.commit()

    wired.on_send = change
    stream = wired.client.post(TURN, headers=VIEWER, json=_body(wired))
    assert len(wired.sends) == 1 and "review_evidence_changed" in stream.text
    assert "event: message" not in stream.text


def test_summary_rechecks_current_scope_owners_without_question_reads(wired, monkeypatch):
    body = _body(wired, scope="flights", citations=[TABLE_CITED_OK])
    body.pop("focus_question_id")
    body.pop("focus_repeat_num")
    wired.reply = {"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{RUN_A}"]}
    monkeypatch.setattr(genie_one_eval.results, "question_detail", lambda *_: pytest.fail("Unexpected detail read"))
    scope = {"scope_id": "flights", "created_at": "2026-12-14T09:00:00Z", "definition_json": "{}"}
    wired.wh.insert("scopes", version=1, created_by=VIEWER["X-Forwarded-Email"], **scope)
    stream = wired.client.post(TURN, headers=VIEWER, json=body)
    assert "event: message" in stream.text and not wired.reads
    sid = dict(_parse_sse(stream.text))["session"]["session_id"]
    path = f"{PREFIX}/review/sessions/{sid}"
    assert wired.client.get(path, headers=VIEWER).json()["messages"]
    wired.wh.insert("scopes", version=2, created_by=OWNER["X-Forwarded-Email"], **scope)
    assert wired.client.get(path, headers=VIEWER).json()["messages"] == []
    assert wired.client.post(TURN, headers=VIEWER, json=body).status_code == 409
    assert wired.reads and len(wired.sends) == 1


def test_cancel_after_interruption_uses_only_the_current_owners_obo(wired):
    wired.interrupt = True
    stream = wired.client.post(TURN, headers=VIEWER, json=_body(wired))
    assert "uncertain" in stream.text
    sid = dict(_parse_sse(stream.text))["session"]["session_id"]
    path = f"{PREFIX}/review/sessions/{sid}/turns/first/cancel"
    assert wired.client.post(path, headers=OWNER).status_code == 404
    assert len(wired.sends) == 1
    assert wired.client.post(path, headers=VIEWER).json()["confirmed"] is True
    _, cancel = wired.sends
    assert cancel.url.path.endswith("/conversations/conv-c1/responses/resp-c1/cancel")
    assert cancel.headers["Authorization"] == "Bearer synthetic-viewer"


def test_stop_during_async_reauthorization_never_starts_an_upstream_turn(wired):
    body = _body(wired, citations=[TABLE_CITED_OK])
    viewer = VIEWER["X-Forwarded-Email"]
    wired.allowed.add(viewer)
    waiting, resume = threading.Event(), threading.Event()
    store = wired.args["pool"].store

    def reservation():
        return store.get_reservation(owner=viewer, run_id=RUN_A, turn_id=body["turn_id"])

    def hold_read():
        if reservation() and not waiting.is_set():
            waiting.set()
            assert resume.wait(10)

    wired.on_lookup = hold_read
    with ThreadPoolExecutor(max_workers=1) as executor, TestClient(wired.app) as other_worker:
        sent = executor.submit(wired.client.post, TURN, headers=VIEWER, json=body)
        try:
            assert waiting.wait(5)
            path = f"{PREFIX}/review/sessions/{reservation()['session_id']}/turns/first/cancel"
            assert other_worker.post(path, headers=VIEWER).json()["status"] == "cancel_unconfirmed"
        finally:
            resume.set()
        assert "event: message" not in sent.result().text
    assert not wired.sends


def test_only_the_selected_retest_can_supply_proof_and_both_sides_require_access(wired):
    wh = wired.wh
    _verified_pair(wh, group=True)
    application, = wh.rows("fix_applications")
    rec_id = application["recommendation_id"]
    selected = RUN_RETEST_UNCOMMITTED
    latest = _commit_retest(wh, application, 1, group=True)
    baseline = wh.rows("runs")[0]
    for rid in (selected, latest):
        metadata = {
            "schema_version": 1, "target_version": baseline["question_set_version"], "recommendation_ids": [rec_id],
            "fixes": [{"before_run_id": RUN_MAIN, "recommendation_id": rec_id, "question_ids": ["a", "b"],
                       "applied_at": application["applied_at"]}],
        }
        wh.db.execute("UPDATE runs SET config_json=json_set(config_json,'$.retest',json(?)) WHERE run_id=?",
                      (json.dumps(metadata), rid))
    wh.db.commit()
    _restrict(wh, latest, "b")
    body = {"run_id": RUN_MAIN, "publication_id": baseline["publication_id"], "turn_id": "fix",
            "message": "Did it help?", "focus_recommendation_id": rec_id, "focus_retest_run_id": selected}
    recs = wired.client.get(f"/api/genie-one-eval/runs/{RUN_MAIN}/recommendations", headers=VIEWER,
                            params={"include_review": True, "verification_run_id": selected}).json()
    fix = recs["groups"][0]["levers"][0]["recommendations"][0]
    assert fix["verification"] and fix["verification"]["retest_run_id"] == selected
    wired.reply = {"intent": "explain_retest_outcome", "evidence_refs": [f"ev:fix:{rec_id}"]}
    assert wired.client.post(TURN, headers=VIEWER, json=body | {"focus_retest_run_id": latest}).status_code == 409
    response = wired.client.post(TURN, headers=VIEWER, json=body)
    assert "event: message" in response.text, response.text
    request, = wired.sends
    assert selected.encode() in request.content and latest.encode() not in request.content
    _restrict(wh, selected, "b")
    assert wired.client.post(TURN, headers=VIEWER, json=body).status_code == 409
    assert len(wired.sends) == 1
