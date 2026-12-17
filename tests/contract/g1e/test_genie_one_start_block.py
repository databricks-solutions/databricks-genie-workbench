"""qa's oracle across F-063 and F-064 (ADR-035 amendment, api 1.6; architect's Q-01 notice to qa).

A recorded Genie One `missing` no longer blocks Start. The guarantee that decision rests on (moved to the
asking run by ADR-118): the MCP probe is the asking group's, made by each asking run's task before anything is asked.
With access still missing, that task fails with `genie_one_mcp missing` and asks nothing, and the run records `missing`
for the next checklist read. This chains the engine and the backend on the same runs rows: the engine's asking run
writes the record, the backend's checklist reads it (its runs read replaced by those rows), and the next run checks again.

The engine side uses the engine's unit test helpers (`packages/genie-one-eval/tests/unit`: the fake MCP server of the
wi_m1_23 tests, and the group-ask fakes of test_lane_b28p_group_ask), loaded as a package of their own.
"""

from __future__ import annotations

import dataclasses
import importlib
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from genie_one_eval import group_ask, pipeline
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.group_ask import AskingError

REPO_ROOT = Path(__file__).resolve().parents[3]
UNIT = REPO_ROOT / "packages" / "genie-one-eval" / "tests" / "unit"
GENIE_ONE = "eval_identity.genie_one_mcp.access"
RUN_1 = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
OK_PROBE = {"status": "ok", "http_status": 200, "tools": ["genie_ask"]}


def _engine_unit(name: str):
    """A module of the engine's unit tests, imported under the package name `g1e_engine_unit`."""
    pkg = "g1e_engine_unit"
    if pkg not in sys.modules:
        spec = importlib.util.spec_from_file_location(pkg, UNIT / "__init__.py", submodule_search_locations=[str(UNIT)])
        module = importlib.util.module_from_spec(spec)
        sys.modules[pkg] = module
        spec.loader.exec_module(module)
    return importlib.import_module(f"{pkg}.{name}")


@pytest.fixture
def engine():
    probe = _engine_unit("test_wi_m1_23_genie_one_probe")
    group = _engine_unit("test_lane_b28p_group_ask")
    return probe, group


def _checklist(monkeypatch, live=None):
    """The backend's GET /config checklist with every `source: config` probe ok, except the MCP row, which answers ``live``
    when given (the row is probed live as the app's service principal, never read from a run)."""
    from backend.services import genie_one_eval_grants as grants
    from backend.services.genie_one_eval_settings import EvalSettings

    monkeypatch.setattr(grants, "get_service_principal_client", lambda: object())
    monkeypatch.setattr(grants, "app_sp_application_id", lambda ws: "00000000-0000-4000-8000-000000000001")

    def probe_for(spec):
        if spec.id == GENIE_ONE and live is not None:
            return lambda ctx, answer=live: answer
        return lambda ctx: grants.OK

    monkeypatch.setattr(grants, "GRANTS", tuple(
        dataclasses.replace(s, probe=probe_for(s)) if s.source == "config" or s.id == GENIE_ONE else s
        for s in grants.GRANTS))
    settings = EvalSettings(enabled=True, group="", catalog="main", schema="genie_one_eval", job_id=1,
                            warehouse_id="wh-1")
    checklist = grants.probe_grants(settings)
    return checklist, grants.missing_required(checklist)


def _child_params(run_id: str, group) -> dict:
    items = [{"question_id": "q0", "question": "Q0?", "repeat": 1, "order_sensitive": False, "persona": "base"}]
    return {"mode": "ask", "run_id": run_id, "group_name": group.CHOSEN.group_name, "group_id": group.CHOSEN.group_id,
            "items": json.dumps(items), "alone": "false", "concurrency": "1"}


def _patch_ask(monkeypatch, group) -> None:
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)


def _questions():
    return [Question(id="q0", question="Q0?", persona="base"), Question(id="q1", question="Q1?", persona="base")]


def test_wi_m1_24_a_recorded_missing_fails_the_asking_run_before_any_ask(engine, monkeypatch):
    probe, group = engine
    _patch_ask(monkeypatch, group)

    # 1. The asking run's probe is refused: its task stops before any question is asked, with the words.
    denied = probe.FakeMcpServer(status=403)
    with pytest.raises(AskingError, match="genie_one_mcp missing"):
        group_ask.run_child(_child_params(RUN_1, group), workspace_client=group.NoScim(), workspace_id="7",
                            target=probe._target(denied))
    assert denied.methods[0] == "initialize"  # it probed, not trusting a recorded result
    assert "tools/call" not in denied.methods  # nothing was asked

    # 2. The submitter fails the ask step with those words, writes no observation, and records the probe as missing.
    words = "genie_one_mcp missing (http 403)"
    jobs = group.FakeJobs(result="FAILED", outputs={100: {"error": words}, 101: {"error": words}})
    store = group.FakeStore(_questions())
    s = SimpleNamespace(store=store, now=lambda: group.ASKED, group_jobs=jobs, group_context=group.CTX)
    with pytest.raises(AskingError, match="genie_one_mcp missing"):
        pipeline._ask_as_groups(group.RUN, group._config(group.CHOSEN, repeats=1), s)
    assert store.obs == []
    recorded = json.loads(store.rows[group.RUN]["config_json"])
    assert recorded["preflight"]["genie_one_mcp"]["status"] == "missing"

    # 3. FX-17 (audit gap 1): the Setup row is probed live as the app's service principal, never read from the run's record:
    # the refusal is still missing, and it blocks Start, with the words for that reason.
    from backend.services import genie_one_eval_grants as grants

    checklist, blocking = _checklist(monkeypatch, live=grants.Recorded(grants.MISSING, reason=grants.FORBIDDEN))
    row = next(g for g in checklist if g.id == GENIE_ONE)
    assert (row.status, row.source, row.recorded_run_id, row.required) == ("missing", "config", None, True)
    assert blocking == [GENIE_ONE]  # the live row blocks Start, whatever the asking run's record says

    # 4. Access fixed: the next asking run's probe is ok, recorded, and the checklist shows ok from that run.
    obs = [group._obs(group.RUN, f"q{i}", 1, "1001").model_dump(mode="json") for i in range(2)]
    good = {100: group._exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0,
                                                            "kept_recent": 0}, "genie_one_mcp": OK_PROBE}),
            101: group._exit({"mode": "ask", "observations": obs, "raw": [], "genie_one_mcp": OK_PROBE})}
    store = group.FakeStore(_questions())
    s = SimpleNamespace(store=store, now=lambda: group.ASKED, group_jobs=group.FakeJobs(outputs=good),
                        group_context=group.CTX)
    pipeline._ask_as_groups(group.RUN, group._config(group.CHOSEN, repeats=1), s)
    assert len(store.obs) == 2
    recorded = json.loads(store.rows[group.RUN]["config_json"])
    assert recorded["preflight"]["genie_one_mcp"]["status"] == "ok"
    checklist, blocking = _checklist(monkeypatch, live=grants.Recorded(grants.OK))
    row = next(g for g in checklist if g.id == GENIE_ONE)
    assert (row.status, row.source, row.recorded_run_id) == ("ok", "config", None)  # live, not the run's record
    assert blocking == []
