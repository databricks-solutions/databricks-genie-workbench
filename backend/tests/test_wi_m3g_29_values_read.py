"""AC-WI-M3G-29.1, 29.2, 29.6 and 29.7 at the backend: the default plan's inputs (scope 1.27) and its
bounded values read (scope 1.29), on resolve and on the plan read.

The default plan takes the next benchmark version (the latest stored + 1, or 1), the pattern_id of every stored item
(only that column is read) and the values of generate.values' bounded read, run as the app service principal: one
statement per asset, cached per (scope_id, scope_version); an unread asset is never cached, gets no filtered cell, and
is named in the Plan's values_unread with its reason. The engine's planner runs for real on the scopes rig; the
warehouse is its SQLite fake, and the values statement is answered by a spy. The clock is injected, so nothing sleeps.
"""

from __future__ import annotations

from genie_one_eval.generate import plan as plan_module

from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, SCOPE, rig  # noqa: F401 - rig is a fixture

VALUES = {"region": ["APAC", "EMEA"]}


def _spy_plan(monkeypatch) -> list[dict]:
    """Each default_plan call's keyword inputs, the real planner still run."""
    real = plan_module.default_plan
    seen: list[dict] = []

    def spy(*args, **kwargs):
        seen.append({**kwargs, "_args": args})
        return real(*args, **kwargs)

    monkeypatch.setattr(plan_module, "default_plan", spy)
    return seen


def _is_values_read(sql: str) -> bool:
    return "AS `dimension`" in sql and "AS `value`" in sql


def _spy_values(monkeypatch, *, fail: bool = False, on_read=None) -> list[str]:
    """Every values statement (generate.values' per-asset shape), answered from VALUES as (dimension, value) rows, or
    raising when ``fail``; ``on_read`` runs first. Anything else goes to the rig's warehouse as before."""
    real = store.execute
    reads: list[str] = []

    def execute(settings, sql, params=None):
        if _is_values_read(sql):
            reads.append(sql)
            if on_read is not None:
                on_read()
            if fail:
                raise store.StatementError("FAILED: values refused")
            return [{"dimension": d, "value": v} for d, vals in VALUES.items() if f"`{d}` IS NOT NULL" in sql
                    for v in vals]
        return real(settings, sql, params)

    monkeypatch.setattr(store, "execute", execute)
    return reads


def _stored_item(rig, pattern_id: str, benchmark_version: int = 1) -> None:
    """One live item of a stored version of the scope (benchmark 1.4's columns, the NOT NULL ones given)."""
    rig.warehouse.insert("benchmark_items", scope_id=SCOPE, item_id=f"g-stored-{benchmark_version}-{pattern_id}",
                         scope_version=1, benchmark_version=benchmark_version, pattern_id=pattern_id,
                         question="What was revenue?", restatement="Revenue", item_kind="keyed", expect="answer",
                         key_strength="draft", provenance="{}", qualification_json='{"state": "qualified"}', holdout=0,
                         review="auto_qualified", created_at="2026-11-22T07:00:00+00:00")


def _filtered_on(cells: list[dict], ref: str) -> list[dict]:
    """The cells filtered on a value the read gave (scope 1.57's period on a date column is the plan day's, not read)."""
    return [c for c in cells if c["asset_ref"] == ref and any(f["dimension"] in VALUES for f in c["filters"])]


def _pool(seen: list[dict], ref: str) -> list[dict]:
    """The planner's own candidates for ``ref`` from the last default_plan call's inputs: one cell per pattern key is
    planned, so whether the value-filtered one or the scalar aggregate is picked is the seed's (scope 1.27b)."""
    _, resolution, semantics = seen[-1]["_args"][:3]
    asset = next(a for a in resolution["assets"] if a["ref"] == ref)
    sem = next(s for s in semantics if s.asset_ref == ref)
    return plan_module.candidate_cells(ref, asset, sem, seen[-1]["values"].get(ref), seen[-1]["benchmark_version"],
                                       as_of=plan_module.plan_day(seen[-1]["created_at"]))


def test_wi_m3g_29_resolve_and_the_plan_read_pass_the_next_version_and_the_used_pattern_ids(rig, monkeypatch):  # noqa: F811
    reads = _spy_values(monkeypatch)
    seen = _spy_plan(monkeypatch)
    rig.resolved()
    assert seen[-1]["benchmark_version"] == 1 and list(seen[-1]["used_pattern_ids"]) == []  # resolve, nothing stored
    assert seen[-1]["values"] == {MV: VALUES}
    _stored_item(rig, "concept-a", benchmark_version=1)
    _stored_item(rig, "concept-b", benchmark_version=2)
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    assert seen[-1]["benchmark_version"] == 3  # the latest stored + 1
    assert sorted(seen[-1]["used_pattern_ids"]) == ["concept-a", "concept-b"]
    assert seen[-1]["values"] == {MV: VALUES}
    assert "values_unread" not in response.json()  # left out while empty (api 1.72)
    assert _filtered_on(_pool(seen, MV), MV)  # the values became filtered candidate cells
    stored_reads = [s for s in rig.warehouse.statements if "benchmark_items" in s and s.lstrip().startswith("SELECT")]
    assert any(s.startswith("SELECT DISTINCT pattern_id FROM") for s in stored_reads)  # SELECT only pattern_id
    assert all("*" not in s and "question" not in s for s in stored_reads)
    assert len(reads) == 1  # resolve read MV once; the plan read of the same version came from the cache


def test_wi_m3g_29_one_statement_per_asset_holds_its_string_dimensions_and_no_date_column(rig, monkeypatch):  # noqa: F811
    reads = _spy_values(monkeypatch)
    rig.resolved()
    assert len(reads) == 1
    assert "`region` IS NOT NULL" in reads[0] and "order_date" not in reads[0]  # order_date is the time dimension


def test_wi_m3g_29_a_repeat_read_of_the_version_makes_no_second_statement_but_rereads_an_unread_asset(rig, monkeypatch):  # noqa: F811
    reads = _spy_values(monkeypatch, fail=True)
    seen = _spy_plan(monkeypatch)
    rig.resolved()
    first = len(reads)
    assert first == 1
    body = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert len(reads) == 2  # the failed read was not kept: it is read again
    assert body["values_unread"] == [{"asset_ref": MV, "reason": "read_failed"}]
    reads = _spy_values(monkeypatch)  # the warehouse answers now
    assert rig.get(f"/scopes/{SCOPE}/plan").status_code == 200
    assert len(reads) == 1
    body = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert len(reads) == 1  # read once, then kept for this scope version
    assert "values_unread" not in body and _filtered_on(_pool(seen, MV), MV)


def test_wi_m3g_29_a_failed_read_is_read_failed_with_no_filtered_cells(rig, monkeypatch):  # noqa: F811
    _spy_values(monkeypatch, fail=True)
    seen = _spy_plan(monkeypatch)
    rig.resolved()
    body = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert body["values_unread"] == [{"asset_ref": MV, "reason": "read_failed"}]
    assert _filtered_on(body["cells"], MV) == []  # nothing guessed
    assert MV not in seen[-1]["values"]


def test_wi_m3g_29_a_slow_read_times_out_within_the_budget_with_no_filtered_cells(rig, monkeypatch):  # noqa: F811
    now = [1000.0]
    monkeypatch.setattr(scopes, "_values_clock", lambda: now[0])

    def slow():  # the statement takes longer than the whole budget, by the injected clock
        now[0] += scopes.VALUES_READ_BUDGET_S + 1

    reads = _spy_values(monkeypatch, on_read=slow)
    rig.resolved()
    body = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert body["values_unread"] == [{"asset_ref": MV, "reason": "timed_out"}]
    assert _filtered_on(body["cells"], MV) == []
    assert len(reads) == 2  # a timed-out asset is never kept: the plan read read it again
