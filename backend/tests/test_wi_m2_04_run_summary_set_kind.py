"""WI-M2-04 AC-WI-M2-04.4: the run summary shows the set kind.

``RunSummary.set_kind`` in ``GET /runs`` and in ``GET /runs/{run_id}``'s ``run`` comes from
the run's ``questions`` rows: their kind, null before prepare has written any, and null with
a warning when they carry more than one kind (the loader refuses mixed sets). Fixture rows
are in the uc/genie_one_eval.yaml shapes.
"""

from __future__ import annotations

import logging

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    RUN_A,
    RUN_B,
    RUN_C,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_m2_fixtures import insert_questions, insert_run

RUN_D = "44444444-4444-4444-8444-444444444444"
_RESULTS_LOGGER = "backend.services.genie_one_eval_results"


@pytest.fixture
def kinds(g1e):
    """RUN_A target, RUN_B must_never_break, RUN_C before prepare (no question rows)."""
    g1e.warehouse.create_contract_tables()
    insert_run(g1e.warehouse, RUN_A, started_at="2026-10-30T10:00:00+00:00")
    insert_questions(g1e.warehouse, RUN_A, ["q1", "q2", "q3"], kind="target")
    insert_run(g1e.warehouse, RUN_B, started_at="2026-10-30T11:00:00+00:00")
    insert_questions(g1e.warehouse, RUN_B, ["n1", "n2"], kind="must_never_break")
    insert_run(g1e.warehouse, RUN_C, status="queued", started_at="2026-10-30T12:00:00+00:00")
    return g1e


def _list(rig) -> dict[str, dict]:
    response = rig.get("/runs")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunSummary", body[0])
    return {r["run_id"]: r for r in body}


def _detail_run(rig, run_id: str) -> dict:
    response = rig.get(f"/runs/{run_id}")
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    return body["run"]


@pytest.mark.parametrize(("run_id", "kind", "total"), [
    (RUN_A, "target", 3),
    (RUN_B, "must_never_break", 2),
])
def test_wi_m2_04_run_summary_set_kind_from_question_rows_on_list_and_detail(
        kinds, run_id, kind, total):
    listed = _list(kinds)[run_id]
    detail = _detail_run(kinds, run_id)

    assert (listed["set_kind"], listed["questions_total"]) == (kind, total)
    assert (detail["set_kind"], detail["questions_total"]) == (kind, total)


def test_wi_m2_04_run_summary_set_kind_null_before_prepare(kinds):
    assert _list(kinds)[RUN_C]["set_kind"] is None
    assert _detail_run(kinds, RUN_C)["set_kind"] is None


def test_wi_m2_04_run_summary_set_kinds_differ_per_run_in_one_list(kinds):
    assert {r: s["set_kind"] for r, s in _list(kinds).items()} == {
        RUN_A: "target", RUN_B: "must_never_break", RUN_C: None}


def test_wi_m2_04_run_summary_mixed_kinds_is_null_and_logged(kinds, caplog):
    insert_run(kinds.warehouse, RUN_D, started_at="2026-10-30T13:00:00+00:00")
    insert_questions(kinds.warehouse, RUN_D, ["q1"], kind="target")
    insert_questions(kinds.warehouse, RUN_D, ["n1"], kind="must_never_break")

    with caplog.at_level(logging.WARNING, logger=_RESULTS_LOGGER):
        listed = _list(kinds)
        detail = _detail_run(kinds, RUN_D)

    assert (listed[RUN_D]["set_kind"], listed[RUN_D]["questions_total"]) == (None, 2)
    assert (detail["set_kind"], detail["questions_total"]) == (None, 2)
    # The other runs keep their kinds: one broken run doesn't blank the list.
    assert (listed[RUN_A]["set_kind"], listed[RUN_B]["set_kind"]) == ("target", "must_never_break")
    warnings = [r for r in caplog.records
                if r.name == _RESULTS_LOGGER and r.levelno == logging.WARNING]
    assert [r.args for r in warnings] == [(RUN_D, ["must_never_break", "target"])] * 2


def test_wi_m2_04_run_summary_unknown_kind_is_null_and_logged_in_the_list(kinds, caplog):
    insert_run(kinds.warehouse, RUN_D, started_at="2026-10-30T13:00:00+00:00")
    insert_questions(kinds.warehouse, RUN_D, ["q1"], kind="targets")

    with caplog.at_level(logging.WARNING, logger=_RESULTS_LOGGER):
        listed = _list(kinds)

    assert listed[RUN_D]["set_kind"] is None
    assert listed[RUN_A]["set_kind"] == "target"
    assert [r.args for r in caplog.records if r.name == _RESULTS_LOGGER] == [
        (RUN_D, ["targets"])]


def test_wi_m2_04_run_detail_unknown_kind_reads_as_broken_not_502(kinds, caplog):
    """slice-004 P2: the detail route recovers an unknown kind as the list does. The row
    can't be a QuestionResult (its kind enum), so it's left out, never mapped to a kind."""
    insert_run(kinds.warehouse, RUN_D, started_at="2026-10-30T13:00:00+00:00")
    insert_questions(kinds.warehouse, RUN_D, ["q1"], kind="targets")

    with caplog.at_level(logging.WARNING, logger=_RESULTS_LOGGER):
        response = kinds.get(f"/runs/{RUN_D}")

    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    assert (body["run"]["set_kind"], body["run"]["questions_total"]) == (None, 1)
    assert body["questions"] == []
    assert [r.args for r in caplog.records if r.name == _RESULTS_LOGGER] == [
        (RUN_D, ["targets"])]


def test_wi_m2_04_run_detail_unknown_kind_beside_a_valid_one_keeps_the_valid_row(kinds):
    insert_run(kinds.warehouse, RUN_D, started_at="2026-10-30T13:00:00+00:00")
    insert_questions(kinds.warehouse, RUN_D, ["q1"], kind="target")
    insert_questions(kinds.warehouse, RUN_D, ["q2"], kind="targets")
    kinds.warehouse.insert("observations", run_id=RUN_D, question_id="q2", repeat=1,
                           status="error", latency_ms=None, observation="{}",
                           created_at="2026-10-30T13:01:00+00:00")

    response = kinds.get(f"/runs/{RUN_D}")

    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "RunDetail", body)
    assert (body["run"]["set_kind"], body["run"]["questions_total"]) == (None, 2)
    assert [(q["question_id"], q["kind"]) for q in body["questions"]] == [("q1", "target")]
    # The left-out row's failed ask still counts: the run reads as broken, not as clean.
    assert body["asks_failed"] == 1
