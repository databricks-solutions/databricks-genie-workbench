"""FX-17 slice 1 (audit gap 1): the Genie One API preview and the Genie One MCP service are probed run-free, as the app's
service principal, with no ask. They're config-sourced, so a missing one blocks Start, and the words say whose access was
tested. Fakes only; no workspace or MCP call."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import EvalSettings, ProbeContext
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS, QS_DIR, g1e  # noqa: F401 - g1e is a fixture

SETTINGS = EvalSettings(enabled=True, group="", catalog="syn_catalog", schema="syn_schema", job_id=None, warehouse_id=None)
API_ROW = "eval_identity.genie_one_api.preview"
MCP_ROW = "eval_identity.genie_one_mcp.access"


def _api(ws):
    return grants._probe_genie_one_api_preview(ProbeContext(settings=SETTINGS, ws=ws, app_id="app-sp"))


def test_no_service_principal_client_is_unknown():
    with pytest.raises(grants.Undecided):
        _api(None)


def _mcp(monkeypatch, result):
    from genie_one_eval.targets import genie_one_mcp

    class Target:
        def probe(self, *, run_id="-"):
            assert run_id == "-"  # no run, no ask
            return result

    monkeypatch.setattr(genie_one_mcp.GenieOneMcpTarget, "from_workspace_client", classmethod(lambda cls, ws: Target()))
    return grants._probe_genie_one_mcp(ProbeContext(settings=SETTINGS, ws=object(), app_id="app-sp"))


def test_the_mcp_service_is_ok_when_its_tools_are_listed(monkeypatch):
    assert _mcp(monkeypatch, {"status": "ok", "http_status": 200, "tools": []}) == grants.OK


def test_mcp_refusing_the_app_is_forbidden(monkeypatch):
    result = _mcp(monkeypatch, {"status": "missing", "http_status": 403, "tools": []})
    assert result.status == grants.MISSING and result.reason == grants.FORBIDDEN


def test_mcp_without_a_tool_is_tools_missing(monkeypatch):
    result = _mcp(monkeypatch, {"status": "missing", "http_status": 200, "tools": ["one"]})
    assert result.status == grants.MISSING and result.reason == grants.TOOLS_MISSING


def test_mcp_unknown_stays_unknown(monkeypatch):
    with pytest.raises(grants.Undecided):
        _mcp(monkeypatch, {"status": "unknown", "http_status": None, "tools": []})


def test_both_rows_are_config_sourced_so_a_missing_one_blocks_start():
    specs = {s.id: s for s in grants.GRANTS}
    assert specs[API_ROW].source == "config" and specs[MCP_ROW].source == "config"
    assert specs[API_ROW].required and specs[MCP_ROW].required
    checklist = [SimpleNamespace(id=API_ROW, required=True, source="config", status=grants.MISSING),
                 SimpleNamespace(id=MCP_ROW, required=True, source="config", status=grants.OK)]
    assert grants.missing_required(checklist) == [API_ROW]


def test_a_run_recorded_row_never_blocks_start_as_before():
    assert grants.missing_required([SimpleNamespace(id=MCP_ROW, required=True, source="run", status=grants.MISSING)]) == []


@pytest.mark.parametrize("key", [(API_ROW, grants.PREVIEW_OFF), (API_ROW, grants.FORBIDDEN),
                                 (MCP_ROW, grants.FORBIDDEN), (MCP_ROW, grants.TOOLS_MISSING)])
def test_each_missing_reason_has_words_that_say_whose_access_was_tested(key):
    words = grants.RUN_FREE_WORDS[key]
    assert "Tested as the app's service principal, with no ask sent" in words
    assert "the asking group's own access is confirmed when the run starts" in words


def test_the_preview_off_words_say_where_to_turn_it_on():
    assert "Settings → Previews" in grants.RUN_FREE_WORDS[(API_ROW, grants.PREVIEW_OFF)]


# Retargeted from test_wi_m1_24_genie_one_eval_recorded_probe.py (the recorded-MCP module, deleted with the decider): the
# live behaviour those two tests pinned, with no run's record in the picture.

@pytest.fixture
def _m1_era_job(g1e):  # noqa: F811 - the rig's job is the deployed one; these tests start on the M1-era job
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)


def _body(rig) -> dict:
    return rig.get("/config", params={"refresh": "true"}).json()


def test_every_config_row_is_probed_now_and_only_the_reference_row_reads_a_run(g1e, _m1_era_job):  # noqa: F811
    g1e.warehouse.create_runs_table()
    body = _body(g1e)
    config_rows = [g for g in body["grants"] if g["source"] == "config"]
    assert {API_ROW, MCP_ROW} <= {g["id"] for g in config_rows}
    for row in config_rows:
        assert (row["recorded_run_id"], row["recorded_at"]) == (None, None), row["id"]
    assert [g["id"] for g in body["grants"] if g["source"] == "run"] == ["app_sp.reference_data.select"]


def test_a_config_missing_still_blocks_start_and_names_only_it(g1e, _m1_era_job):  # noqa: F811
    """ holds for the config rows: a missing one sets can_start false, and POST /runs answers 409 naming
    it, and only it."""
    g1e.warehouse.create_runs_table()
    g1e.ws.deny.add("catalog")
    body = _body(g1e)
    started = g1e.post("/runs", json={"question_set_ref": f"{QS_DIR}/finance.yaml"})
    assert body["can_start"] is False
    assert started.status_code == 409
    assert started.json()["missing_grants"] == ["app_sp.catalog.use_catalog"]
    assert g1e.ws.run_now_calls == []
