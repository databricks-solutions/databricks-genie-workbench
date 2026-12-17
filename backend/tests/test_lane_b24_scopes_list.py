"""(WK2's Scopes list, the human's approved mock): GET /scopes says what each scope holds, its
benchmark, its latest run's Certified-or-Defined headline with its change against the baseline, and what is running,
all from one read of the stored rows. Optional fields: a scope with nothing to say reads null, never a guess.
The scopes rig's warehouse is the sqlite fake; the by-level scorecard is stood in per run (its own tests are 's)."""

from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace

from backend.services import genie_one_eval_scorecard as scorecard
from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, SCOPE, rig  # noqa: F401 - rig is a fixture

OTHER = "retail-sales"
LATEST, BASELINE = "00000000-0000-4000-8000-0000000000b2", "00000000-0000-4000-8000-0000000000b1"


def _run(rig, run_id, *, status, started_at, finished_at=None):  # noqa: F811
    try:
        rig.warehouse.rows("runs")
    except sqlite3.OperationalError:  # the first run's tables, as prepare creates them
        rig.warehouse.create_contract_tables("runs", "questions")
    rig.warehouse.insert("runs", run_id=run_id, question_set_ref="main.demo.benchmark_finance_revenue__b1",
                         status=status, triggered_by=ADMIN["X-Forwarded-Email"], eval_identity="app", repeats=1,
                         config_json=json.dumps({}), started_at=started_at, finished_at=finished_at,
                         scope=SCOPE, scope_id=SCOPE, scope_version=1, benchmark_version=1)
    rig.warehouse.insert("questions", run_id=run_id, question_id="q-1", kind="target",
                         question="What was net revenue?", expectations_json="{}")


def _card(value, certified, defined):
    level = lambda name, v, e, t: SimpleNamespace(level=name, value=v, evaluable=e, total=t)  # noqa: E731
    return SimpleNamespace(ready=True, headline=SimpleNamespace(value=value, evaluable=20, total=23),
                           by_level=[level("certified", *certified), level("defined", *defined),
                                     level("inferred", 0.5, 2, 2)])


def _rows(rig) -> dict[str, dict]:  # noqa: F811
    response = rig.get("/scopes")
    assert response.status_code == 200, response.text
    return {row["scope_id"]: row for row in response.json()}


def test_lane_b24_each_row_says_what_the_scope_holds_and_its_check(rig):  # noqa: F811
    # A scope saved with the Domains API's resource path as the name lists the tag key's last segment.
    rig.resolved(SCOPE, domains=[{"domain_id": None, "tag_key": "finance", "name": "domains/d-000"}])
    assert rig.create(OTHER, name="Retail sales", assets=[{"kind": "schema", "ref": "demo_retail.sales"},
                                                          {"kind": "catalog", "ref": "demo_retail"}]).status_code == 201
    rows = _rows(rig)
    resolved, saved = rows[SCOPE], rows[OTHER]
    assert resolved["name"] == "Finance revenue"
    assert resolved["domains"] == [{"tag_key": "finance", "name": "finance"}]
    assert resolved["asset_counts"]["metric_view"] >= 1
    assert resolved["asset_counts"]["scope_version"] == resolved["version"]  # counted as of the version resolved
    assert resolved["scope_check"]["verdict"] in ("adequate", "thin", "not_plannable")
    assert saved["name"] == "Retail sales"
    assert saved["contains"] == {"catalogs": ["demo_retail"], "schemas": ["demo_retail.sales"]}
    assert (saved["asset_counts"], saved["scope_check"], saved["latest_run"], saved["active"]) == (None, None, None, None)


def test_lane_b24_the_latest_run_carries_the_strength_headline_and_its_change_against_the_baseline(rig, monkeypatch):  # noqa: F811
    rig.resolved(SCOPE)
    _run(rig, BASELINE, status="succeeded", started_at="2026-12-01T09:00:00+00:00", finished_at="2026-12-01T09:30:00+00:00")
    _run(rig, LATEST, status="succeeded", started_at="2026-12-02T09:00:00+00:00", finished_at="2026-12-02T09:40:00+00:00")
    cards = {LATEST: _card(0.85, (0.875, 16, 16), (0.75, 4, 4)), BASELINE: _card(0.82, (0.8, 15, 15), (0.75, 4, 4))}
    monkeypatch.setattr(scorecard, "level_strengths",
                        lambda settings, run_ids: {r: cards[r] for r in run_ids if r in cards})
    run = _rows(rig)[SCOPE]["latest_run"]
    assert (run["run_id"], run["status"]) == (LATEST, "succeeded")
    assert run["headline"] == {"value": 0.85, "evaluable": 20, "total": 23}
    assert run["certified"] == {"value": 0.875, "evaluable": 16, "total": 16}
    assert run["defined"] == {"value": 0.75, "evaluable": 4, "total": 4}
    assert round(run["change_pts"], 6) == 3.0  # 85% against the baseline's 82%: the same headline's change


def test_lane_b24_the_batched_strengths_are_the_run_scorecards_headline_and_levels(g1e):  # noqa: F811
    """level_strengths reads many runs at once; each one's figures are its own level_scorecard's."""
    from backend.services.genie_one_eval_settings import load_settings
    from backend.tests._g1e_fakes import RUN_A
    from backend.tests._g1e_scorecard_rig import TABLES, item_row, seed_run

    g1e.warehouse.create_contract_tables(*TABLES)
    items = ([item_row(f"c-{i}", "certified") for i in range(4)] + [item_row("d-0", "defined")]
             + [item_row("i-0", "corroborated"), item_row("hc-0", "certified", holdout=True)])
    seed_run(g1e.warehouse, items, {"c-0": "pass", "c-1": "pass", "c-2": "fail", "c-3": "pass", "d-0": "fail",
                                    "i-0": "pass", "hc-0": "fail"})
    settings = load_settings()
    card = scorecard.level_scorecard(settings, RUN_A)
    strengths = scorecard.level_strengths(settings, [RUN_A, "00000000-0000-4000-8000-00000000dead"])
    assert list(strengths) == [RUN_A]  # an unknown run is absent
    assert strengths[RUN_A].headline == card.headline
    assert strengths[RUN_A].by_level == card.by_level


def test_lane_b24_a_running_run_or_generate_is_the_rows_active_work_and_a_failed_scorecard_reads_null(rig, monkeypatch):  # noqa: F811
    rig.resolved(SCOPE)
    _run(rig, LATEST, status="running", started_at="2026-12-02T09:00:00+00:00")

    def broken(settings, run_ids):
        raise RuntimeError("scorecard read failed")

    monkeypatch.setattr(scorecard, "level_strengths", broken)
    row = _rows(rig)[SCOPE]
    assert row["active"] == {"kind": "run", "run_id": LATEST, "started_at": row["active"]["started_at"]}
    assert row["latest_run"]["headline"] is None and row["latest_run"]["change_pts"] is None


def test_l3_8_a_row_whose_latest_run_failed_carries_the_result_before_it(rig, monkeypatch):  # noqa: F811
    # Walk 3 (api 1.147): last_result is the newest finished run's, beside the failed latest one.
    rig.resolved(SCOPE)
    _run(rig, BASELINE, status="succeeded", started_at="2026-12-01T09:00:00+00:00", finished_at="2026-12-01T09:30:00+00:00")
    _run(rig, LATEST, status="failed", started_at="2026-12-02T09:00:00+00:00", finished_at="2026-12-02T09:05:00+00:00")
    cards = {BASELINE: _card(1.0, (1.0, 1, 1), (None, 0, 0))}
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {r: cards[r] for r in run_ids if r in cards})
    row = _rows(rig)[SCOPE]
    assert (row["latest_run"]["run_id"], row["latest_run"]["status"]) == (LATEST, "failed")
    assert row["last_result"]["run_id"] == BASELINE
    assert row["last_result"]["headline"] == {"value": 1.0, "evaluable": 20, "total": 23}


def test_l3_8_a_row_whose_latest_run_is_its_result_carries_no_second_one(rig, monkeypatch):  # noqa: F811
    rig.resolved(SCOPE)
    _run(rig, LATEST, status="succeeded", started_at="2026-12-02T09:00:00+00:00", finished_at="2026-12-02T09:40:00+00:00")
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {r: _card(0.85, (0.875, 16, 16), (0.75, 4, 4)) for r in run_ids})
    assert _rows(rig)[SCOPE]["last_result"] is None
