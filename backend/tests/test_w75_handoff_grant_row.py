"""Setup's row for reading a hand-off on a Genie Agent (api,
app_sp.genie_agents.can_manage). Grade reads the asking group's hand-off as the app service principal, which the Genie
API allows only with CAN MANAGE on the space (list_conversations include_all). The row is read from the newest run's
record (runs.config_json.preflight.handoff_access, which grade writes): missing names the agents a read was refused on;
ok when every agent's read succeeded; unknown before any run reached an agent. A Genie Agent's permission is a
workspace permission, not SQL, so the row gives the UI path. Synthetic data only."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

ROW = "app_sp.genie_agents.can_manage"
SETTINGS = EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=None, warehouse_id="w")


def _spec():
    [spec] = [s for s in grants.GRANTS if s.id == ROW]
    return spec


def test_w75_the_row_is_the_app_service_principals_optional_run_sourced_can_manage():
    spec = _spec()
    assert (spec.identity, spec.privilege, spec.required, spec.source) == ("app_sp", "CAN_MANAGE", False, "run")
    assert "handoff_access" in store.PREFLIGHT_KEYS


def test_w75_its_words_give_the_ui_path_and_what_is_lost():
    spec = _spec()
    words = spec.grant_sql(SETTINGS, "app-sp-id")
    assert "Can Manage" in words and "app-sp-id" in words and "GRANT" not in words  # a workspace permission, not SQL
    assert any("hand-off" in n for n in spec.needed_for)
    named = spec.objects_sql(("agent-a", "agent-b"), "app-sp-id")
    assert "agent-a" in named and "agent-b" in named


def test_w75_the_decision_reads_the_record_grade_wrote():
    decide = grants._decide_handoff_access
    assert decide([{"agent_id": "a", "status": "ok"}, {"agent_id": "b", "status": "no_access"}]) == (
        grants.MISSING, ("b",))
    assert decide([{"agent_id": "a", "status": "ok"}]) == (grants.OK, ())
    assert decide([]) is None  # a run with no hand-off says nothing: an older run decides
    assert decide("garbled") == (grants.UNKNOWN, ())


def test_w75_the_probe_names_the_refused_agents_from_the_newest_run(monkeypatch):
    rows = [{"run_id": "r2", "started_at": "2026-12-09T10:00:00+00:00",
             "config_json": json.dumps({"preflight": {"handoff_access": []}})},
            {"run_id": "r1", "started_at": "2026-12-09T09:00:00+00:00",
             "config_json": json.dumps({"preflight": {"handoff_access": [
                 {"agent_id": "agent-x", "status": "no_access"}]}})}]
    monkeypatch.setattr(store, "recent_preflight_records", lambda s, key: iter(rows if key == "handoff_access" else []))
    got = _spec().probe(grants.ProbeContext(settings=SETTINGS, ws=None, app_id="app-sp-id"))
    assert (got.status, got.run_id, got.objects) == (grants.MISSING, "r1", ("agent-x",))
