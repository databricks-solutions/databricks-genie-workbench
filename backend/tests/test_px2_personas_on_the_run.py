"""PX2 addendum (live): a persona run's persona results were invisible. RunSummary.personas was [] (nothing
filled it), so the run's persona matrix never showed; and the matrix counted a question only for a persona its
document names, so a benchmark run (asked as every registered persona, its questions naming none) had only base.
Synthetic rows in the fake warehouse only."""

from __future__ import annotations

import json
from types import SimpleNamespace

from backend.services import genie_one_eval_matrix as matrix
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3_21_6_persona_rows_in_base_readers import RUN, _seed

TABLE_A, TABLE_B = "demo_catalog.demo_schema.table_a", "demo_catalog.demo_schema.table_b"
ACCESS = {
    "analyst": {"role_group": "demo-analysts", "assets": {TABLE_A: "readable", TABLE_B: "cant_tell"},
                "reason": None, "cant_tell": {TABLE_B: "grants_unreadable"}},
    "exec": {"role_group": "demo-execs", "assets": {TABLE_A: "readable", TABLE_B: "readable"},
             "reason": None, "cant_tell": {}},
}


def _group_run(warehouse, config_extra: dict) -> None:
    """The seeded run, as a group run whose start recorded the personas' access, with each persona's outcome on qb."""
    _seed(warehouse)
    config = {"question_set_ref": "demo-set", "asking_groups": [
        {"group_name": "demo-askers", "group_id": "123", "source": "chosen"}], **config_extra}
    warehouse.db.execute("UPDATE runs SET eval_identity = 'group', config_json = ? WHERE run_id = ?",
                         (json.dumps(config), RUN))
    warehouse.db.commit()
    for persona, outcome, reason in (("analyst", "not_evaluable", "access_unknown"), ("exec", "pass", None)):
        warehouse.insert("scores", run_id=RUN, question_id="qb", repeat=0, check_id="persona_outcome", outcome=outcome,
                         reason=reason, grader_kind="exact", persona=persona, evidence_json=json.dumps({
                             "expect": "answer" if outcome == "pass" else None, "unreadable": [],
                             "access_reason": None,
                             "cant_tell": [{"asset": TABLE_B, "reason": "grants_unreadable"}] if reason else []}))


def test_px2_a_group_runs_summary_lists_each_persona_that_asked_with_why_its_access_is_unknown(g1e):
    _group_run(g1e.warehouse, {"persona_access": ACCESS, "persona_access_reason": None})
    body = g1e.get(f"/runs/{RUN}").json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    personas = {p["persona_id"]: p for p in body["run"]["personas"]}
    # finance asked (its rows are in the seed) but the start recorded nothing for it: not_recorded
    assert sorted(personas) == ["analyst", "exec", "finance"]
    assert (personas["exec"]["status"], personas["exec"]["access_reason"], personas["exec"]["cant_tell"]) == (
        "ok", None, [])
    assert personas["exec"]["role_group"] == "demo-execs"
    assert personas["analyst"]["status"] == "unknown"
    assert personas["analyst"]["cant_tell"] == [{"asset": TABLE_B, "reason": "grants_unreadable"}]
    assert (personas["finance"]["status"], personas["finance"]["access_reason"]) == ("unknown", "not_recorded")


def test_px2_the_starts_run_level_code_names_every_persona_without_an_entry(g1e):
    _group_run(g1e.warehouse, {"persona_access": {}, "persona_access_reason": "scope_unpinned"})
    personas = g1e.get(f"/runs/{RUN}").json()["run"]["personas"]
    assert {p["persona_id"]: p["access_reason"] for p in personas} == {
        "analyst": "scope_unpinned", "exec": "scope_unpinned", "finance": "scope_unpinned"}


def test_px2_a_run_that_asked_as_no_group_lists_no_personas(g1e):
    _seed(g1e.warehouse)
    assert g1e.get(f"/runs/{RUN}").json()["run"]["personas"] == []


def test_px2_the_matrix_counts_each_persona_that_asked_a_question_its_document_doesnt_name(monkeypatch):
    # a benchmark question names no persona; every registered persona asked it (benchmark 1.68)
    doc = json.dumps({"schema_version": 1, "domains": []})
    monkeypatch.setattr(store, "run_row", lambda settings, run_id: {
        "status": "succeeded", "eval_identity": "group", "config_json": json.dumps({"persona_access": ACCESS})})
    monkeypatch.setattr(store, "question_expectations", lambda settings, run_id: [
        {"question_id": "q1", "expectations_json": doc}, {"question_id": "q2", "expectations_json": doc}])
    monkeypatch.setattr(store, "persona_outcome_rows", lambda settings, run_id: [
        {"question_id": "q1", "persona": "exec", "outcome": "pass", "reason": None},
        {"question_id": "q2", "persona": "exec", "outcome": "fail", "reason": "access_leak"},
        {"question_id": "q1", "persona": "analyst", "outcome": "not_evaluable", "reason": "access_unknown"},
        {"question_id": "q2", "persona": "analyst", "outcome": "not_evaluable", "reason": "access_unknown"}])
    out = matrix.run_matrix(SimpleNamespace(), RUN)
    validate_against(contract("api/openapi.yaml"), "PersonaMatrix", out.model_dump(mode="json"))
    assert [r.persona for r in out.rows] == ["analyst", "exec"]
    overall = {c.persona: c for c in out.overall}
    assert (overall["exec"].value, overall["exec"].evaluable, overall["exec"].total) == (0.5, 1 + 1, 2)
    rows = {r.persona: r for r in out.rows}
    assert rows["analyst"].not_evaluable is True
    assert rows["analyst"].not_evaluable_reasons == {"access_unknown": 2}
    assert rows["exec"].not_evaluable is False and rows["exec"].not_evaluable_reasons == {}
