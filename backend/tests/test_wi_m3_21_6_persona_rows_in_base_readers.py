""" (part 1): a question's own fields read only its own asker's rows.

Each question in a run has one asker: its ``persona`` (null is base). ``question_detail`` and ``run_detail`` read the
question's checks, repeats, citations, repeats_errored and diagnosis through ``store.asked_by``; a row of any other
persona never reaches them, and ``run_detail``'s ``asks_failed`` counts only each question's own asks. Synthetic
rows in the fake warehouse only.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import RUN_A, g1e, seed_completed_run  # noqa: F401 - g1e is a fixture

RUN = RUN_A
FINANCE = "finance"


def _seed(warehouse) -> None:
    """A completed run with a base question that passes, and a finance persona's ask of it that fails."""
    seed_completed_run(warehouse)
    # The seeded questions (q13, q05) are base; add a base question with one check, and two asks of it. The writer
    # stores a base question's persona as 'default' (uc 1.16), not null, so the probe question is written that way.
    warehouse.insert("questions", run_id=RUN, question_id="qb", kind="target",
                     question="Base probe question?", persona="default")
    warehouse.insert("scores", run_id=RUN, question_id="qb", repeat=0, check_id="rows_match", outcome="pass",
                     grader_kind="exact", evidence_json=json.dumps({"inconsistent": False}))
    # The persona's combined verdict on the base question: never the base question's verdict.
    warehouse.insert("scores", run_id=RUN, question_id="qb", repeat=0, check_id="rows_match", outcome="fail",
                     grader_kind="exact", persona=FINANCE, evidence_json=json.dumps({"inconsistent": True}))
    warehouse.insert("observations", run_id=RUN, question_id="qb", repeat=1, status="completed",
                     created_at="2026-10-29T10:03:00+00:00", persona=None,
                     observation=json.dumps({"status": "completed", "citations": [], "deep_link": None}))
    warehouse.insert("observations", run_id=RUN, question_id="qb", repeat=1, status="error",
                     created_at="2026-10-29T10:03:00+00:00", persona=FINANCE,
                     observation=json.dumps({"status": "error", "citations": [], "deep_link": None,
                                             "error": {"code": "timeout", "message": "x", "retryable": True}}))


def _seed_persona_question(warehouse) -> None:
    """A question asked only as finance (its persona is on the question row), with a base row under the same ID
    that must not reach it."""
    warehouse.insert("questions", run_id=RUN, question_id="qp", kind="target", question="Finance question?",
                     persona=FINANCE)
    warehouse.insert("scores", run_id=RUN, question_id="qp", repeat=0, check_id="rows_match", outcome="fail",
                     grader_kind="exact", persona=FINANCE)
    warehouse.insert("scores", run_id=RUN, question_id="qp", repeat=0, check_id="rows_match", outcome="pass",
                     grader_kind="exact")
    warehouse.insert("observations", run_id=RUN, question_id="qp", repeat=1, status="error",
                     created_at="2026-10-29T10:04:00+00:00", persona=FINANCE,
                     observation=json.dumps({"status": "error", "citations": [], "deep_link": None,
                                             "error": {"code": "timeout", "message": "x", "retryable": True}}))
    warehouse.insert("observations", run_id=RUN, question_id="qp", repeat=2, status="completed",
                     created_at="2026-10-29T10:04:00+00:00", persona=FINANCE,
                     observation=json.dumps({"status": "completed", "citations": [], "deep_link": None}))
    warehouse.insert("observations", run_id=RUN, question_id="qp", repeat=1, status="completed",
                     created_at="2026-10-29T10:04:00+00:00", persona=None,
                     observation=json.dumps({"status": "completed", "citations": [], "deep_link": None}))


def test_wi_m3_21_6_base_pass_with_a_persona_fail_is_a_pass_with_one_check(g1e):
    _seed(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN}/questions/qb").json()

    assert body["outcome"] == "pass"
    assert [(c["check_id"], c["outcome"]) for c in body["checks"]] == [("rows_match", "pass")]
    assert body["inconsistent"] is False


def test_wi_m3_21_6_base_question_repeats_exclude_a_persona_ask(g1e):
    _seed(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN}/questions/qb").json()

    assert [r["repeat"] for r in body["repeats"]] == [1]
    assert [r["status"] for r in body["repeats"]] == ["completed"]


def test_wi_m3_21_6_a_persona_question_shows_its_own_persona_verdict(g1e):
    _seed(g1e.warehouse)
    _seed_persona_question(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN}/questions/qp").json()

    assert body["persona"] == FINANCE
    assert body["outcome"] == "fail"
    assert [(c["check_id"], c["outcome"]) for c in body["checks"]] == [("rows_match", "fail")]
    assert [(r["repeat"], r["status"]) for r in body["repeats"]] == [(1, "error"), (2, "completed")]


def test_wi_m3_21_6_run_detail_repeats_and_asks_failed_exclude_other_askers(g1e):
    _seed(g1e.warehouse)
    _seed_persona_question(g1e.warehouse)

    body = g1e.get(f"/runs/{RUN}").json()

    by_id = {q["question_id"]: q for q in body["questions"]}
    # The base question: its base verdict and its base asks; the finance error is not its repeat.
    assert by_id["qb"]["outcome"] == "pass"
    assert [(c["check_id"], c["outcome"]) for c in by_id["qb"]["checks"]] == [("rows_match", "pass")]
    assert [r["status"] for r in by_id["qb"]["repeats"]] == ["completed"]
    assert by_id["qb"]["repeats_errored"] == 0
    # The finance question: its own verdict and its own asks, the base row under its ID aside.
    assert by_id["qp"]["outcome"] == "fail"
    assert [(c["check_id"], c["outcome"]) for c in by_id["qp"]["checks"]] == [("rows_match", "fail")]
    assert [r["status"] for r in by_id["qp"]["repeats"]] == ["error", "completed"]
    assert by_id["qp"]["repeats_errored"] == 1
    # asks_failed counts each question's own failed asks: q05's seeded error and qp's own error. qb's finance
    # error is another asker's ask and is not counted.
    assert body["asks_failed"] == 2


def test_wi_m3_21_6_the_asker_of_a_question_is_persona_key_base_for_null_empty_default_and_base():
    """The asker is the core's one rule, ``ask.persona_key``: null, empty, ``default`` and ``base`` are base."""
    from genie_one_eval.ask import persona_key

    from backend.services import genie_one_eval_store as store

    for value in (None, "", "default", "base"):
        assert store.asker_of(value) == persona_key(value) == "base", value
    assert store.asker_of(FINANCE) == persona_key(FINANCE) == FINANCE
    rows = [{"persona": None}, {"persona": "base"}, {"persona": "default"}, {"persona": FINANCE}]
    assert [r["persona"] for r in store.asked_by(rows, "default")] == [None, "base", "default"]
    assert [r["persona"] for r in store.asked_by(rows, FINANCE)] == [FINANCE]
