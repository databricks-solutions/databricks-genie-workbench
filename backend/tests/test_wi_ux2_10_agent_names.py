""", api 1.29: a run's recommendations name the agents and Pages they target as the
run's answers cite them, so a Fixes view needn't read the run's whole detail for them. The names
are the ones the frontend's agentNamesOf takes from GET /runs/{run_id}; the shared cases in
fixtures/agent_names_cases.json hold both to one rule.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from backend.models import Citation
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import insert_questions, seed_run_a

CASES = json.loads((Path(__file__).parent / "fixtures" / "agent_names_cases.json").read_text())["cases"]


def _cite(kind: str, ref: str, label: str) -> dict:
    return {"kind": kind, "ref": ref, "label": label, "url": f"https://workspace.example.com/{ref}"}


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
def test_wi_ux2_10_agent_names_follow_the_shared_cases(case):
    citations = [Citation(**_cite(*c)) for question in case["questions"] for repeat in question for c in repeat]

    assert list(results.agent_names(citations).items()) == [tuple(pair) for pair in case["names"]]


def _detail_names(detail: dict) -> dict[str, str]:
    """agentNamesOf over GET /runs/{run_id}: its questions, their repeats, their citations."""
    return results.agent_names(
        Citation(**c) for q in detail["questions"] for r in q["repeats"] for c in r["citations"])


def _observe(wh, question_id: str, repeat: int, citations) -> None:
    wh.insert("observations", run_id=RUN_A, question_id=question_id, repeat=repeat, status="completed",
              latency_ms=1000, created_at="2026-10-30T10:03:00+00:00",
              observation=json.dumps({"schema_version": 1, "status": "completed", "citations": citations}))


@pytest.fixture
def cited(g1e):
    wh = g1e.warehouse
    wh.create_contract_tables()
    seed_run_a(wh)
    insert_questions(wh, RUN_A, ["q8"], kind="not_a_set_kind")  # the detail leaves it out
    _observe(wh, "q1", 2, [_cite("agent", "01aa", "Fleet Ops"), _cite("page", "p1", "Revenue")])
    _observe(wh, "q1", 1, [_cite("agent", "01aa", "Fleet Ops agent"), _cite("agent", "01bb", "Revenue agent")])
    _observe(wh, "q2", 1, [_cite("agent", "01aa", "Fleet Ops agent"), _cite("page", "p1", "p1")])
    _observe(wh, "q8", 1, [_cite("agent", "01aa", "Fleet Ops")] * 3)
    _observe(wh, "q-no-question", 1, [_cite("agent", "01bb", "Not this")] * 3)
    _observe(wh, "q4", 1, {"not": "a list"})
    return g1e


def test_wi_ux2_10_a_runs_recommendations_name_its_agents_as_its_detail_does(cited):
    detail = cited.get(f"/runs/{RUN_A}").json()
    body = cited.get(f"/runs/{RUN_A}/recommendations").json()

    assert body["groups"]
    assert body["agent_names"] == _detail_names(detail)
    assert list(body["agent_names"].items()) == [
        ("01aa", "Fleet Ops agent"), ("01bb", "Revenue agent"), ("p1", "Revenue")]


def test_wi_ux2_10_the_names_read_is_one_statement_of_citations_only(cited):
    seen = []
    inner = store.execute
    cited.monkeypatch.setattr(store, "execute",
                              lambda s, sql, params=None: seen.append(sql) or inner(s, sql, params))
    from backend.services.genie_one_eval_settings import load_settings

    rows = store.cited(load_settings(), RUN_A)

    assert len(seen) == 1
    assert rows and all(set(r) == {"kind", "citations"} for r in rows)
    assert None in [r["citations"] for r in rows]  # q4's citations aren't a list


def test_wi_ux2_10_a_run_with_no_citations_names_nothing(g1e):
    wh = g1e.warehouse
    wh.create_contract_tables()
    seed_run_a(wh)
    with wh.lock:
        wh.db.execute("DELETE FROM observations")
        wh.db.commit()

    assert g1e.get(f"/runs/{RUN_A}/recommendations").json()["agent_names"] == {}
