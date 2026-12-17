"""FX-17 slice 3 (audit gap 2): Lakebase (for Chat's drafts) and the AI Gateway route are optional Setup rows and never block
Start; the runner job row's words point to serverless compute. Fakes only; no Lakebase or gateway call."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services import lakebase
from backend.services.genie_one_eval_grants import EvalSettings, ProbeContext

LAKEBASE = grants.LAKEBASE_GRANT
GATEWAY = grants.AI_GATEWAY_GRANT


def _ctx(ws=None) -> ProbeContext:
    return ProbeContext(settings=EvalSettings(enabled=True, group="", catalog="syn", schema="sch", job_id=1,
                                              warehouse_id="w"), ws=ws, app_id="app-sp")


def _spec(gid: str):
    return next(s for s in grants.GRANTS if s.id == gid)




# ── Lakebase: the pool's own state ────────────────────────────────────────────────────────────────────────────────────


def test_a_connected_lakebase_pool_is_ok(monkeypatch):
    monkeypatch.setattr(lakebase, "connected_pool", lambda: object())
    assert grants._run_probe(_spec(LAKEBASE), _ctx()).status == grants.OK


def test_an_unconnected_lakebase_is_missing(monkeypatch):
    monkeypatch.setattr(lakebase, "connected_pool", lambda: None)
    assert grants._run_probe(_spec(LAKEBASE), _ctx()).status == grants.MISSING


def test_the_lakebase_words_say_only_chat_drafts_need_it():
    assert _spec(LAKEBASE).grant_sql(None, "") == "Lakebase isn't connected. Only Chat drafts need it; runs don't."


# ── the AI Gateway route ──────────────────────────────────────────────────────────────────────────────────────────────


def test_the_gateway_row_is_config_only_and_ok_with_no_probe(monkeypatch):
    """No probe. A route is always configured, so the row is ok whatever the workspace client is."""
    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    assert grants._run_probe(_spec(GATEWAY), _ctx(None)).status == grants.OK
    assert _spec(GATEWAY).source == "config" and _spec(GATEWAY).required is False


def test_the_gateway_words_state_the_configured_route(monkeypatch):
    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    gateway = _spec(GATEWAY).grant_sql(None, "")
    assert "through the AI Gateway (the default route)" in gateway and "classic" in gateway
    monkeypatch.setenv("GENIE_LLM_ROUTE", "classic")
    classic = _spec(GATEWAY).grant_sql(None, "")
    assert "classic serving endpoints" in classic and "isn't used" in classic


def test_an_unknown_route_value_is_the_gateway_route_never_classic(monkeypatch):
    monkeypatch.setenv("GENIE_LLM_ROUTE", "something-else")
    assert "through the AI Gateway" in _spec(GATEWAY).grant_sql(None, "")


# ── neither blocks Start; serverless is named in the runner's words ───────────────────────────────────────────────────


@pytest.mark.parametrize("gid", [LAKEBASE, GATEWAY])
def test_the_optional_rows_never_block_start(gid):
    assert _spec(gid).required is False
    assert grants.missing_required([SimpleNamespace(id=gid, required=False, source="config", status=grants.MISSING)]) == []


def test_the_runner_row_points_to_serverless_compute():
    assert "serverless compute" in _spec("app_sp.job.can_manage").grant_sql(None, "")


def test_serverless_gets_no_row_of_its_own():
    assert not [s for s in grants.GRANTS if "serverless" in s.id]
