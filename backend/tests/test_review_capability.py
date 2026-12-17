"""The real config response never borrows Advisor availability from the checklist cache."""

from backend.routers import genie_one_eval as routes

from ._g1e_fakes import g1e  # noqa: F401
from .test_review_runtime import VIEWER, wired  # noqa: F401


def test_config_rechecks_the_caller_without_contacting_the_agent(wired, monkeypatch):  # noqa: F811
    monkeypatch.setattr(routes.grants, "check_setup_full", lambda *a, **kw: ([], set(), None, []))
    monkeypatch.setattr(routes.grants, "not_used", lambda *a: [])
    monkeypatch.setattr(routes, "_setup_act_as", lambda *a: [])
    for access, expected in (({}, True), ({"agent_allowed": False}, False), (None, False), ({}, True)):
        wired.access = access
        reply = wired.client.get("/api/genie-one-eval/config", headers=VIEWER)
        assert reply.status_code == 200
        assert reply.json()["advisor_enabled"] is expected
    del wired.app.state.advisor_runtime
    assert wired.client.get("/api/genie-one-eval/config", headers=VIEWER).json()["advisor_enabled"] is False
    assert wired.sends == wired.reads == []
