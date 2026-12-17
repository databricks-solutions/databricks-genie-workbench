"""Deployment-only Advisor admission, using the real gated routes with all network blocked."""

import ast
import asyncio
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from backend.routers import genie_one_eval, genie_one_eval_chat
from backend.services import auth
from backend.services import genie_one_eval_identity as identity
from backend.services.genie_one_eval_chat import review, review_runtime, review_session
from backend.services.genie_one_eval_chat.review_binding import inspect_advisor_binding
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401
from backend.tests.test_eval_advisor_containment import _completed_sse
from backend.tests.test_review_binding import HOST, VOLUME, inspection  # noqa: F401
from backend.tests.test_review_runtime import (
    PREFIX,
    TURN,
    VIEWER,
    _body,
    _parse_sse,
    _ReviewPool,
)

CONFIG = "/api/genie-one-eval/config"
EMAIL = VIEWER["X-Forwarded-Email"]
PRIVATE = "PRIVATE_GOVERNANCE_DIAGNOSTIC"


def test_main_composes_after_pool_and_before_serving():
    # Importing main would also boot unrelated integrations and read local deployment settings.
    tree = ast.parse((Path(__file__).parents[1] / "main.py").read_text())
    lifespan = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "lifespan")
    statements = [ast.unparse(s) for s in lifespan.body]
    assert statements.index("await init_pool()") < statements.index("install_review_runtime(app)") < statements.index("yield")


@pytest.fixture
def pilot(g1e, inspection, monkeypatch, tmp_path):  # noqa: F811
    from backend.services.genie_one_eval_chat import (
        review_qualification as qualification,
    )

    meta, calls, inputs = inspection
    observed = inspect_advisor_binding(**inputs)
    assert observed is not None
    calls.clear()
    monkeypatch.setenv("DATABRICKS_APP_NAME", "synthetic")
    monkeypatch.setenv("GSO_CATALOG", inputs["engine_catalog"])
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", inputs["access_group"])
    monkeypatch.setattr(auth, "_get_default_client", lambda: pytest.fail("Principal fallback"))
    monkeypatch.setattr(identity, "get_workspace_client", auth.get_workspace_client)
    monkeypatch.setattr(identity, "_from_directory", lambda _: pytest.fail("Directory fallback"))
    monkeypatch.setattr(genie_one_eval.grants, "check_setup_full", lambda *a, **kw: ([], set(), None, []))
    monkeypatch.setattr(genie_one_eval.grants, "not_used", lambda *a: [])
    monkeypatch.setattr(genie_one_eval, "_setup_act_as", lambda *a: [])

    app = FastAPI()
    app.include_router(genie_one_eval.router)
    app.include_router(genie_one_eval_chat.router)
    pool = _ReviewPool(review_session.SqliteReviewTurnReservationStore(tmp_path / "advisor.sqlite"))
    approval = qualification.AdvisorApproval(
        expected=observed, engine_catalog=inputs["engine_catalog"], access_group=inputs["access_group"],
        retention_sha256="1" * 64, caller_policy_sha256="2" * 64, data_owner_sha256="3" * 64,
        valid_from=900, expires_at=1100, max_age_seconds=30,
    )
    access = review_runtime.AdvisorAccess(
        viewer=EMAIL, binding=observed.config, managed_revision=observed.revision,
        genie_scope=True, agent_allowed=True, views_allowed=True, volume_readable=False,
    )
    rig = SimpleNamespace(
        app=app, now=1000, wh=g1e.warehouse, pool=pool, calls=calls, sends=[], membership=[], host=HOST,
        meta=meta, inputs=inputs, access=access, viewer={}, on_send=None, groups=[inputs["access_group"]],
        drift=qualification.BindingEvidence(approval, observed, observed_at=990, expires_at=1015),
    )
    monkeypatch.setattr(qualification, "time", lambda: rig.now)
    monkeypatch.setattr(review_session, "pool", lambda: rig.pool)

    def viewer(client):
        if rig.viewer is None:
            return None
        if isinstance(rig.viewer, Exception):
            raise rig.viewer
        proof = qualification.ViewerEvidence(approval, client, rig.access, observed_at=990, expires_at=1015)
        return replace(proof, **rig.viewer)

    rig.deployment = qualification.AdvisorDeployment(
        approval=approval, serving_catalog="demo", serving_schema="serving", knowledge_volume_path=VOLUME,
        guide_files=tuple(inputs["guide_files"].items()), current_binding=lambda: rig.drift, current_viewer=viewer,
    )

    def install():
        app.state.advisor_deployment = rig.deployment
        qualification.install_review_runtime(app)

    rig.install = install

    @app.middleware("http")
    async def forwarded_identity(request: Request, call_next):
        # Only the existing Apps identity middleware's effects. No request-state Advisor proof.
        request.state.user_token = request.headers.get("X-Forwarded-Access-Token", "")

        def me():
            rig.membership.append(True)
            return SimpleNamespace(user_name=EMAIL, groups=[{"display": name} for name in rig.groups])

        client = SimpleNamespace(config=SimpleNamespace(host=rig.host), current_user=SimpleNamespace(me=me))
        token = auth._obo_client.set(client if request.state.user_token else None)
        try:
            return await call_next(request)
        finally:
            auth._obo_client.reset(token)

    def upstream(_transport, request):
        rig.sends.append(request)
        if rig.on_send:
            rig.on_send()
        reply = {"intent": "ask_clarification", "evidence_refs": ["ev:question:q1"], "next": "answer"}
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=_completed_sse(json.dumps(reply)))

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", upstream)
    with TestClient(app) as client:
        rig.client = client
        yield rig
    assert not calls, "The application must not re-run the administrator inspection"


def test_closed_panel_is_local_and_explicit_send_uses_the_current_viewer(pilot):
    pilot.install()
    assert not pilot.membership
    assert pilot.client.get("/api/genie-one-eval/availability", headers=VIEWER).is_success
    pilot.membership.clear()  # The ordinary Eval access check is already warm.
    assert pilot.client.get(CONFIG, headers=VIEWER).json()["advisor_enabled"] is True
    assert not pilot.membership and not pilot.wh.statements and not pilot.sends
    body = _body(pilot)
    result = dict(_parse_sse(pilot.client.post(TURN, headers=VIEWER, json=body).text))
    assert result["message"]["verified"] and pilot.membership
    send, = pilot.sends
    assert str(send.url) == f"{HOST}/api/2.0/genie/agents/{pilot.inputs['config'].agent_id}/responses"
    assert send.headers["Authorization"] == "Bearer synthetic-viewer"
    assert b"synthetic-viewer" not in send.content
    packet = json.loads(json.loads(send.content)["input"][0]["content"][0]["text"])["evidence_packet"]
    assert packet["guidance_available"] is False
    path = f"{PREFIX}/review/sessions/{result['session']['session_id']}"
    assert pilot.client.get(path, headers=VIEWER).json()["messages"][-1] == result["message"]
    pilot.viewer = None
    assert pilot.client.get(path, headers=VIEWER).status_code == 503
    assert pilot.client.post(path + "/turns/first/cancel", headers=VIEWER).status_code == 503
    assert len(pilot.sends) == 1


@pytest.mark.parametrize("policy", ["retention_sha256", "caller_policy_sha256", "data_owner_sha256"])
def test_another_approval_cannot_reuse_history_for_the_same_installed_objects(pilot, policy):
    pilot.install()
    body = _body(pilot)
    result = dict(_parse_sse(pilot.client.post(TURN, headers=VIEWER, json=body).text))
    sid = result["session"]["session_id"]
    path = f"{PREFIX}/review/sessions/{sid}"
    # Renewing current evidence under the same approval must work across workers.
    pilot.viewer = {"observed_at": 1000}
    pilot.drift = replace(pilot.drift, observed_at=1000)
    pilot.install()
    assert pilot.client.get(path, headers=VIEWER).json()["messages"][-1] == result["message"]
    approval = replace(pilot.deployment.approval, **{policy: "4" * 64})
    pilot.deployment = replace(pilot.deployment, approval=approval)
    pilot.drift = replace(pilot.drift, approval=approval)
    pilot.viewer = {"approval": approval}
    pilot.install()
    assert pilot.client.get(CONFIG, headers=VIEWER).json()["advisor_enabled"] is True
    assert pilot.client.get(path, headers=VIEWER).json()["messages"] == []
    assert pilot.client.post(TURN, headers=VIEWER, json=body).status_code == 409
    assert len(pilot.sends) == 1


@pytest.mark.parametrize("fault", [
    "no_deployment", "no_source", "not_hosted", "pool", "guide", "definition", "retention_sha256",
    "data_owner_sha256", "caller_policy_sha256", "engine_catalog", "access_group", "not_yet", "expired",
    "no_limit", "no_readback", "different_approval", "different_revision", "old_inspection", "mutable_guide",
    "duplicate_file", "agent_id", "warehouse_id",
])
def test_missing_or_unqualified_install_never_keeps_a_previous_runtime(pilot, monkeypatch, fault):
    pilot.install()
    assert pilot.app.state.advisor_runtime is not None
    deployment = pilot.deployment
    if fault == "no_deployment":
        pilot.deployment = None
    elif fault == "no_source":
        pilot.deployment = replace(deployment, current_viewer=None)
    elif fault == "not_hosted":
        monkeypatch.delenv("DATABRICKS_APP_NAME")
    elif fault == "pool":
        pilot.pool = None
    elif fault == "guide":
        pilot.deployment = replace(deployment, guide_files=deployment.guide_files[:-1])
    elif fault == "mutable_guide":
        pilot.deployment = replace(deployment, guide_files=list(deployment.guide_files))
    elif fault == "duplicate_file":
        pilot.deployment = replace(deployment, guide_files=deployment.guide_files + deployment.guide_files[:1])
    elif fault in ("agent_id", "warehouse_id"):
        expected = deployment.approval.expected
        receipt = replace(expected, config=replace(expected.config, **{fault: "invalid"}))
        approval = replace(deployment.approval, expected=receipt)
        pilot.deployment = replace(deployment, approval=approval)
        pilot.drift = replace(pilot.drift, approval=approval, readback=receipt)
    elif fault == "definition":
        pilot.deployment = replace(deployment, serving_schema="other")
    elif fault == "no_readback":
        pilot.drift = None
    elif fault == "different_approval":
        pilot.drift = replace(pilot.drift, approval=replace(deployment.approval, retention_sha256="4" * 64))
    elif fault == "different_revision":
        pilot.drift = replace(pilot.drift, readback=replace(pilot.drift.readback, revision="4" * 64))
    elif fault == "old_inspection":
        pilot.drift = replace(pilot.drift, observed_at=970)
    else:
        change = {"not_yet": {"valid_from": 1001}, "expired": {"expires_at": 1000},
                  "no_limit": {"max_age_seconds": False}}.get(fault, {fault: "unknown"})
        approval = replace(deployment.approval, **change)
        pilot.deployment = replace(deployment, approval=approval)
        pilot.drift = replace(pilot.drift, approval=approval)
    pilot.install()
    assert pilot.app.state.advisor_runtime is None
    assert not pilot.membership and not pilot.sends and not pilot.wh.statements


@pytest.mark.parametrize("fault", [
    "no_viewer", "expired", "stale", "future", "obo", "host", "viewer", "wrong_policy", "revoked",
    "expired_drift", "changed_view", "agent_allowed", "views_allowed", "genie_scope", "no_token", "provider",
    "detached", "lost_pool", "missing_volume", "nonboolean_volume", "expired_approval",
])
def test_config_and_direct_send_reject_unproven_access_without_reading_results(pilot, fault, caplog):
    pilot.install()
    headers = VIEWER | {"X-Advisor-Access": "true", "X-Advisor-Revision": pilot.drift.readback.revision}
    assert pilot.client.get(CONFIG, headers=headers).json()["advisor_enabled"] is True
    caplog.set_level(logging.DEBUG)
    if fault == "no_viewer":
        pilot.viewer = None
    elif fault == "provider":
        pilot.viewer = PermissionError(PRIVATE)
    elif fault == "no_token":
        del headers["X-Forwarded-Access-Token"]
    elif fault == "host":
        pilot.host = "https://different.invalid"
    elif fault == "detached":
        del pilot.app.state.advisor_deployment
    elif fault == "lost_pool":
        pilot.pool = None
    elif fault == "expired_approval":
        pilot.now = pilot.deployment.approval.expires_at
        pilot.drift = replace(pilot.drift, observed_at=pilot.now, expires_at=pilot.now + 1)
        pilot.viewer = {"observed_at": pilot.now, "expires_at": pilot.now + 1}
    elif fault == "missing_volume":
        pilot.access = review_runtime.AdvisorAccess(
            viewer=EMAIL, binding=pilot.access.binding, managed_revision=pilot.access.managed_revision,
            genie_scope=True, agent_allowed=True, views_allowed=True,
        )
    elif fault == "nonboolean_volume":
        pilot.access = replace(pilot.access, volume_readable=1)
    elif fault == "viewer":
        pilot.access = replace(pilot.access, viewer=f"other-{EMAIL}")
    elif fault in ("agent_allowed", "views_allowed", "genie_scope"):
        pilot.access = replace(pilot.access, **{fault: 1})
    elif fault == "revoked":
        pilot.drift = None
    elif fault == "expired_drift":
        pilot.drift = replace(pilot.drift, expires_at=1000)
    elif fault == "changed_view":
        next(iter(pilot.meta["tables"].values()))["table_id"] = "replaced"
        latest = inspect_advisor_binding(**pilot.inputs)
        assert latest is not None and latest != pilot.drift.readback
        pilot.calls.clear()
        pilot.drift = replace(pilot.drift, readback=latest)
    else:
        pilot.viewer = {
            "expired": {"expires_at": 1000}, "stale": {"observed_at": 970}, "future": {"observed_at": 1001},
            "obo": {"obo": object()}, "wrong_policy": {"approval": replace(pilot.drift.approval, data_owner_sha256="4" * 64)},
        }[fault]
    config = pilot.client.get(CONFIG, headers=headers)
    assert config.json()["advisor_enabled"] is False
    reply = pilot.client.post(TURN, headers=headers, json={"run_id": RUN_A, "turn_id": "first", "message": "Why?"})
    assert reply.status_code == 503
    assert not pilot.sends and not pilot.wh.statements
    assert PRIVATE not in caplog.text + config.text + reply.text


def test_expiry_while_queued_prevents_worker_dispatch(pilot, monkeypatch):
    pilot.install()
    compose = review._compose_upstream_input
    release = Event()

    def occupy_before_dispatch(*args):
        payload = compose(*args)
        loop = asyncio.get_running_loop()
        submit = loop.run_in_executor

        def enqueue(executor, fn, *args):
            monkeypatch.setattr(loop, "run_in_executor", submit)
            queued = submit(worker, fn, *args)
            pilot.now = pilot.drift.expires_at
            release.set()
            return queued

        monkeypatch.setattr(loop, "run_in_executor", enqueue)
        return payload

    monkeypatch.setattr(review, "_compose_upstream_input", occupy_before_dispatch)
    with ThreadPoolExecutor(max_workers=1) as worker:
        held = worker.submit(release.wait, 5)
        stream = pilot.client.post(TURN, headers=VIEWER, json=_body(pilot))
        assert held.result(), "The send must queue behind an occupied worker"
    assert not pilot.sends
    assert "review_evidence_changed" in stream.text and "event: message" not in stream.text
    record = pilot.pool.store.get_reservation(owner=EMAIL, run_id=RUN_A, turn_id="first")
    assert record["status"] == "failed" and record["reply"] is None


@pytest.mark.parametrize("change", ["viewer", "drift", "expired", "membership"])
def test_revocation_after_dispatch_suppresses_storage_and_delivery(pilot, change):
    pilot.install()

    def revoke():
        if change == "expired":
            pilot.now = 1015
        elif change == "membership":
            pilot.groups = ["users"]
        else:
            setattr(pilot, change, None)

    pilot.on_send = revoke
    stream = pilot.client.post(TURN, headers=VIEWER, json=_body(pilot))
    assert len(pilot.sends) == 1
    assert "review_evidence_changed" in stream.text and "event: message" not in stream.text
    record = pilot.pool.store.get_reservation(owner=EMAIL, run_id=RUN_A, turn_id="first")
    assert record["reply"] is None


def test_a_recreated_lakebase_pool_keeps_the_advisor_and_reserves_in_the_new_pool(pilot, tmp_path):
    """Found on dev: the app recreates its Lakebase pool at every token refresh (about hourly). The runtime
    pinned the pool seen at startup, so the Advisor turned off after the first refresh, and its reservations used the
    closed pool, ending turns uncertain. Only a missing pool refuses the Advisor."""
    pilot.install()
    headers = VIEWER | {"X-Advisor-Access": "true", "X-Advisor-Revision": pilot.drift.readback.revision}
    replacement = _ReviewPool(review_session.SqliteReviewTurnReservationStore(tmp_path / "replacement.sqlite"))
    pilot.pool = replacement
    assert pilot.client.get(CONFIG, headers=headers).json()["advisor_enabled"] is True
    pilot.client.post(TURN, headers=VIEWER, json=_body(pilot))
    assert len(pilot.sends) == 1
    assert replacement.store.get_reservation(owner=EMAIL, run_id=RUN_A, turn_id="first") is not None
