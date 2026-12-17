"""(uc and api 1.153): resolve updates the version it resolves in place and writes no
version, so a stored version counts real saves and every screen shows one number.

- create, then resolve: the scope is version 1, resolved;
- a save (PUT, a definition change): version 2;
- a re-resolve: still version 2, its resolution read afresh;
- a run records the version it ran;
- resolve is refused while a generate run of the scope reads that version (409 generate_running).

The rig is the scopes rig (test_wi_m3g_19_resolve_and_plan's). Synthetic data only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import AGENT, SCOPE, definition_input, rig  # noqa: F401 - rig is a fixture


def _versions(rig) -> list[int]:
    return [int(r["version"]) for r in rig.scope_rows()]


def test_m24j_create_then_resolve_is_version_1_resolved(rig):
    body = rig.resolved()
    assert body["version"] == 1 and body["resolution"]["scope_version"] == 1
    assert _versions(rig) == [1]
    [row] = rig.scope_rows()
    assert row["resolved_assets_json"] is not None and json.loads(row["readiness_json"])["scope_version"] == 1
    assert rig.get(f"/scopes/{SCOPE}").json()["version"] == 1


def test_m24j_a_save_is_version_2_and_a_re_resolve_keeps_it(rig):
    rig.resolved()
    saved = rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input(name="Finance revenue, renamed")})
    assert saved.status_code == 200, saved.text
    assert saved.json()["version"] == 2 and _versions(rig) == [1, 2]
    again = rig.post(f"/scopes/{SCOPE}/resolve")
    assert again.status_code == 200, again.text
    assert again.json()["version"] == 2 and again.json()["resolution"]["scope_version"] == 2
    assert _versions(rig) == [1, 2]
    assert rig.get(f"/scopes/{SCOPE}").json()["version"] == 2


def test_m24j_re_resolving_reads_the_scope_again(rig):
    rig.resolved()
    first = [r for r in rig.scope_rows() if int(r["version"]) == 1][0]["resolved_assets_json"]
    calls = len(rig.user.calls)
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    assert len(rig.user.calls) > calls  # the agents are read again, never served from the first resolve's reads
    assert _versions(rig) == [1]
    assert json.loads(first)["scope_version"] == 1


def test_m24j_a_generate_run_records_the_saved_version_it_ran_and_a_re_resolve_never_moves_it(rig):
    saved = rig.saved_plan()  # create (v1), resolve (still v1), plan save (still v1: M24j follow-up 1)
    assert saved["scope_version"] == 1
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code == 202, response.text
    (call,) = rig.ws.run_now_calls
    assert call["job_parameters"]["scope_version"] == "1"
    assert call["job_parameters"]["plan_version"] == "1"
    (row,) = rig.generate_rows()
    assert (row["scope_version"], row["plan_version"]) == (1, 1)


# ── M24j follow-up 1: a plan save writes no version; it updates the latest version's plan in place ──────────────

def _plan_body(rig) -> dict:
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    return {"source": "edited", "brief": None, "cells": plan["cells"], "rubric_items": plan["rubric_items"]}


def test_m24j_a_plan_save_stays_at_version_1_and_the_next_one_replaces_it_in_place(rig):
    saved = rig.saved_plan()
    assert (saved["scope_version"], saved["plan_version"]) == (1, 1)
    assert _versions(rig) == [1]
    [row] = rig.scope_rows()
    assert json.loads(row["plan_json"])["plan_version"] == 1
    again = rig.put(f"/scopes/{SCOPE}/plan", json=_plan_body(rig))
    assert again.status_code == 200, again.text
    assert (again.json()["scope_version"], again.json()["plan_version"]) == (1, 2)
    assert _versions(rig) == [1]
    assert rig.get(f"/scopes/{SCOPE}").json()["plan"]["plan_version"] == 2
    # Only a definition save makes version 2, with no plan of its own.
    assert rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input(name="Renamed")}).json()["version"] == 2
    assert _versions(rig) == [1, 2]


def test_m24j_a_plan_save_while_a_generate_run_is_live_is_409_and_stores_nothing(rig, monkeypatch):
    from backend.services import genie_one_eval_scopes as scopes

    rig.saved_plan()
    before = rig.scope_rows()
    body = _plan_body(rig)
    monkeypatch.setattr(scopes, "_held", lambda settings, ws, scope_id, own=None: True)
    response = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "generate_running"
    assert rig.scope_rows() == before


# ── M24j follow-up 2: a re-resolve that changes the resolution marks the saved plan for a recheck ───────────────

def _stored_plan(rig) -> dict:
    [row] = rig.scope_rows()
    return json.loads(row["plan_json"])


def test_m24j_a_re_resolve_with_no_change_keeps_the_plan_valid(rig):
    rig.saved_plan()
    stored = _stored_plan(rig)
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    assert _stored_plan(rig) == stored and "needs_recheck" not in stored
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert plan.get("needs_recheck", False) is False
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).status_code == 202


def test_m24j_a_re_resolve_that_changes_the_resolution_marks_the_plan_and_generate_refuses_it(rig):
    rig.saved_plan()
    rig.user.spaces = []  # the Genie Agent found from the metric view is gone: the reach changed
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    assert response.status_code == 200, response.text
    assert _versions(rig) == [1]
    stored = _stored_plan(rig)
    assert stored["needs_recheck"] is True and stored["plan_version"] == 1
    assert rig.get(f"/scopes/{SCOPE}").json()["plan"]["needs_recheck"] is True
    plan = rig.get(f"/scopes/{SCOPE}/plan")
    assert plan.status_code == 200, plan.text
    assert plan.json()["needs_recheck"] is True and plan.json()["plan_version"] == 1
    refused = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert refused.status_code == 409, refused.text
    assert refused.json()["code"] == "plan_needs_recheck"
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_m24j_saving_the_plan_again_is_the_recheck(rig):
    rig.saved_plan()
    rig.user.spaces = []
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    body = _plan_body(rig)
    body["cells"] = [c for c in body["cells"] if c["asset_ref"] != AGENT]
    saved = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert saved.status_code == 200, saved.text
    assert saved.json().get("needs_recheck", False) is False and saved.json()["plan_version"] == 2
    assert "needs_recheck" not in _stored_plan(rig)
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 2}).status_code == 202


def test_m24j_a_resolve_while_a_generate_reads_the_version_is_409_and_stores_nothing(rig, monkeypatch):
    from backend.services import genie_one_eval_scopes as scopes

    rig.resolved()
    before = rig.scope_rows()
    monkeypatch.setattr(scopes, "_held", lambda settings, ws, scope_id, own=None: True)
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "generate_running"
    assert rig.scope_rows() == before


# ── M24j follow-up 2 (uc and api 1.153): a benchmark keeps the plan it was generated from ─────────────────────────

def _finish_runs(rig) -> None:
    """Every generate run so far ended, so the scope isn't held."""
    with rig.warehouse.lock:
        rig.warehouse.db.execute("UPDATE generate_runs SET status = 'succeeded'")
        rig.warehouse.db.commit()


def _generated_then_replanned(rig) -> dict:
    """create, resolve, plan 1 saved and generated, then plan 2 saved in place over it."""
    first = rig.saved_plan()
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).status_code == 202
    _finish_runs(rig)
    body = _plan_body(rig)
    body["cells"] = body["cells"][:-1]
    assert rig.put(f"/scopes/{SCOPE}/plan", json=body).json()["plan_version"] == 2
    return first


def test_m24j_the_generate_row_records_the_plan_it_started_from(rig):
    saved = rig.saved_plan()
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).status_code == 202
    (row,) = rig.generate_rows()
    assert json.loads(row["plan_json"]) == _stored_plan(rig)
    assert json.loads(row["plan_json"])["plan_version"] == saved["plan_version"] == 1


def test_m24j_a_re_plan_after_generate_leaves_the_old_benchmarks_estimate_readable(rig):
    _generated_then_replanned(rig)
    assert _stored_plan(rig)["plan_version"] == 2  # plan 1 is no longer on the scope
    old = rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 1})
    assert old.status_code == 200, old.text
    new = rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 2})
    assert (old.json()["plan_version"], old.json()["scope_version"]) == (1, 1)
    assert old.json()["questions"] == new.json()["questions"] + 1  # plan 1's own cells, not the draft's
    assert old.json()["repeats"] >= 1


def test_m24j_a_restart_of_an_old_plan_version_starts_from_its_recorded_copy(rig):
    first = _generated_then_replanned(rig)
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code == 202, response.text
    call = rig.ws.run_now_calls[-1]
    assert (call["job_parameters"]["scope_version"], call["job_parameters"]["plan_version"]) == ("1", "1")
    restart = [r for r in rig.generate_rows() if r["status"] == "queued"]
    assert len(restart) == 1
    copy = json.loads(restart[0]["plan_json"])
    assert copy["plan_version"] == 1 and [c["cell_id"] for c in copy["cells"]] == [c["cell_id"] for c in first["cells"]]


def test_m24j_an_old_row_with_no_copy_whose_plan_was_replaced_is_not_recorded_404(rig):
    rig.saved_plan()
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).status_code == 202
    _finish_runs(rig)
    with rig.warehouse.lock:  # a row from before uc 1.59: no copy
        rig.warehouse.db.execute("UPDATE generate_runs SET plan_json = NULL")
        rig.warehouse.db.commit()
    assert rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 1}).status_code == 200  # still on the scope
    assert rig.put(f"/scopes/{SCOPE}/plan", json=_plan_body(rig)).status_code == 200  # plan 2 replaces it
    assert rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 1}).status_code == 404
    assert rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}).status_code == 404


def test_m24j_a_start_against_a_generate_runs_table_without_plan_json_succeeds_and_records_no_copy(rig):
    """The column's one owner is store/ddl.py ensure_tables (uc DDL ownership: the router never ALTERs). Until it has
    added plan_json, the start writes the columns the table has, and that run's plan reads as not recorded."""
    from backend.services import genie_one_eval_scopes as scopes

    columns = ", ".join(f"{c.name} {c.type}{'' if c.nullable else ' NOT NULL'}"
                        for c in scopes.GENERATE_RUNS.columns if c.name != "plan_json")
    with rig.warehouse.lock:
        rig.warehouse.db.execute(f"CREATE TABLE generate_runs ({columns})")
        rig.warehouse.db.commit()
    rig.saved_plan()
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code == 202, response.text
    (row,) = rig.generate_rows()
    assert "plan_json" not in row and row["plan_version"] == 1
    assert rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 1}).status_code == 200  # from the scope


def test_w26_get_scope_right_after_a_re_resolve_reads_the_new_readiness(rig, monkeypatch):
    """Walk W26 : the Plan step's Re-check reads GET /scopes/{id} as soon as POST
    .../resolve answers. Nothing serves that read from before the resolve: the scope's GET is read from the table each
    time (PF1's per-caller cache keeps only the lists, and the resolve's write fence moves the caller's generation), so
    it carries the re-resolve's resolution and readiness, and GET /scopes's row agrees with it."""
    from datetime import UTC, datetime

    from backend.services import genie_one_eval_scopes as scopes

    monkeypatch.setattr(scopes, "_now", lambda: datetime(2026, 12, 12, 6, 59, 0, tzinfo=UTC))
    rig.resolved()
    before = rig.get(f"/scopes/{SCOPE}").json()
    assert rig.get("/scopes").status_code == 200  # the list read is kept; the resolve must not leave it behind
    monkeypatch.setattr(scopes, "_now", lambda: datetime(2026, 12, 12, 7, 0, 9, tzinfo=UTC))
    reply = rig.post(f"/scopes/{SCOPE}/resolve")
    assert reply.status_code == 200, reply.text
    after = rig.get(f"/scopes/{SCOPE}").json()
    assert after["resolution"]["resolved_at"] != before["resolution"]["resolved_at"]
    assert after["resolution"]["resolved_at"] == reply.json()["resolution"]["resolved_at"]
    assert after["readiness"] == reply.json()["readiness"]
    [row] = [r for r in rig.get("/scopes").json() if r["scope_id"] == SCOPE]
    assert row["version"] == after["version"]
