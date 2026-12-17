"""A run's headline and what changed against another run, as
seeded property tests (core harness PR-JDG-01, MR-JDG-03, MR-JDG-04).

The rules run as functions on generated combined verdicts (repeat 0, the rows ``store.combined_scores``
returns). The expected figures come from the generator's own tally of each question's answer check, never from
the code under test. Only ``rows_match`` counts in Answer accuracy: ``facts_match`` names the measure but is
``in_measure: false``, so the generator gives it every outcome too.

Seeded random until Hypothesis is locked (manual M18): ``G1E_PROPERTY_SEED`` and ``G1E_PROPERTY_RUNS`` set the
seed and the count, and a failure names the seed and the run; ``G1E_PROPERTY_RUNS=<run + 1>`` replays it last.
"""

from __future__ import annotations

import os
import random

from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import CATALOG, SCHEMA

SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261111"))
RUNS = int(os.environ.get("G1E_PROPERTY_RUNS", "3000"))
RUN, OTHER = "run-a", "run-b"
CHECKS = ("rows_match", "facts_match", "citation_match", "consistency", "groundedness")
OUTCOMES = ("pass", "fail", "not_evaluable", "uncalibrated")
REASONS = ("repeat_error", "reference_no_access", "rows_differ", None)
SETTINGS = EvalSettings(enabled=True, group="", catalog=CATALOG, schema=SCHEMA, job_id=None, warehouse_id=None)


def _runs(salt: int):
    for n in range(RUNS):
        yield f"seed {SEED}, run {n} (G1E_PROPERTY_SEED={SEED})", random.Random(f"{SEED}:{salt}:{n}")


def _row(run_id: str, qid: str, check: str, outcome: str, rng: random.Random) -> dict:
    # CD2f: each property question is a reference-SQL question (rows_match is its one answer check), so the row carries
    # the expectations the rule reads.
    return {"run_id": run_id, "question_id": qid, "check_id": check, "outcome": outcome,
            "reason": rng.choice(REASONS) if outcome == "not_evaluable" else None,
            "expectations_json": '{"reference_sql": "SELECT 1"}', "calibration_status": None,
            "calibration_pairs": None, "calibration_kappa": None}


def _scores(rng: random.Random, n: int) -> list[dict]:
    """A run of ``n`` questions, some with no row at all (not graded), and another run's rows mixed in."""
    rows = [_row(run_id, f"q{k:02d}", check, rng.choice(OUTCOMES), rng)
            for run_id in (RUN, OTHER) for k in range(n) for check in CHECKS if rng.random() < 0.6]
    rng.shuffle(rows)
    return rows


def _tally(rows: list[dict]) -> tuple[set[str], set[str]]:
    """The generator's own count: questions whose decided answer checks all pass, and those with one failing."""
    decided: dict[str, list[str]] = {}
    for r in rows:
        if r["run_id"] == RUN and r["check_id"] == "rows_match" and r["outcome"] in ("pass", "fail"):
            decided.setdefault(r["question_id"], []).append(r["outcome"])
    passed = {q for q, outcomes in decided.items() if set(outcomes) == {"pass"}}
    return passed, set(decided) - passed


def test_wi_ux2_18_pr_jdg_01_the_headline_is_null_exactly_when_nothing_is_evaluable():
    """PR-JDG-01: for any mix of outcomes, value is null exactly when evaluable is 0, evaluable <= total, and
    pass + fail = evaluable; the questions not evaluable are total - evaluable, each under one reason."""
    seen = {"none": 0, "some": 0}
    for where, rng in _runs(1):
        n = rng.randint(0, 10)
        rows = _scores(rng, n)
        # The callers' total is the run's question rows, or None with none; every scored question is one.
        total = rng.choice((n, n + rng.randint(1, 3))) if n else rng.choice((None, 0))
        status = rng.choice(("succeeded", "partial"))
        h = results.headline(status, total, rows, RUN)
        passed, failed = _tally(rows)
        evaluable = len(passed) + len(failed)
        assert (h.evaluable, h.right) == (evaluable, len(passed) if evaluable else None), where
        assert (h.value is None) == (evaluable == 0) == (h.reason == "nothing_evaluable"), where
        if evaluable:
            assert h.value == len(passed) / evaluable, where
        assert h.evaluable <= h.total == max(total or 0, evaluable), where
        assert h.not_evaluable == h.total - h.evaluable == sum(h.not_evaluable_by_reason.values()), where
        assert h.partial == (status == "partial"), where
        seen["some" if evaluable else "none"] += 1
    assert min(seen.values()) > RUNS // 20, seen  # both sides of the null rule exercised


def test_wi_ux2_18_pr_jdg_01_a_run_still_grading_or_failed_has_no_headline():
    for status in ("queued", "running", "failed"):
        assert results.headline(status, 3, [_row(RUN, "q00", "rows_match", "pass", random.Random(0))], RUN) is None


def _not_evaluable_question(rng: random.Random, qid: str) -> list[dict]:
    """A question that adds nothing to Answer accuracy: no row, its row check undecided, or only a
    facts_match verdict (in_measure false), with other checks beside it but never consistency."""
    kind = rng.choice(("no_rows", "rows_match", "facts_only"))
    if kind == "no_rows":
        return []
    rows = [_row(RUN, qid, c, rng.choice(OUTCOMES), rng) for c in ("citation_match", "groundedness")
            if rng.random() < 0.5]
    if kind == "rows_match":
        return [*rows, _row(RUN, qid, "rows_match", rng.choice(("not_evaluable", "uncalibrated")), rng)]
    return [*rows, _row(RUN, qid, "facts_match", rng.choice(("pass", "fail")), rng)]


def test_wi_ux2_18_mr_jdg_03_adding_a_not_evaluable_question_changes_no_headline_count():
    """MR-JDG-03: right, evaluable, value and the consistency counts stay; total and not evaluable gain one."""
    for where, rng in _runs(3):
        n = rng.randint(0, 10)
        rows, total = _scores(rng, n), n + rng.randint(0, 2)
        more = rows + _not_evaluable_question(rng, f"q{n + 5:02d}")
        rng.shuffle(more)
        before, after = (results.headline("succeeded", t, r, RUN) for t, r in ((total, rows), (total + 1, more)))
        kept = ("right", "evaluable", "value", "reason", "consistent", "consistency_evaluable")
        assert {k: getattr(after, k) for k in kept} == {k: getattr(before, k) for k in kept}, where
        assert (after.total, after.not_evaluable) == (before.total + 1, before.not_evaluable + 1), where


def _facts(rng: random.Random, run_id: str, universe: list[str], version: str):
    ids = {q for q in universe if rng.random() < 0.8}
    verdicts = {q: rng.choice(("pass", "fail")) for q in ids if rng.random() < 0.7}
    row = {"run_id": run_id, "status": "succeeded", "eval_identity": "app", "scope": "finance",
           "question_set_ref": None, "question_set_version": version}
    return results._Facts(row, ("finance", "target"), ids, verdicts)


def test_wi_ux2_18_mr_jdg_04_swapping_run_and_baseline_swaps_improved_with_regressed():
    """MR-JDG-04: improved and regressed trade places, new and retired too; unchanged, the shared and the
    evaluable-in-both counts stay, and the change in points changes sign."""
    compared = 0
    for where, rng in _runs(4):
        universe = [f"q{k:02d}" for k in range(rng.randint(1, 10))]
        versions = ("v1", rng.choice(("v1", "v2")))
        run, base = (_facts(rng, rid, universe, v) for rid, v in zip((RUN, OTHER), versions, strict=True))
        forward, there = results.changes_between(SETTINGS, run, base)
        backward, back = results.changes_between(SETTINGS, base, run)
        assert forward.comparable == backward.comparable, where
        if not forward.comparable:
            assert forward.reason == backward.reason == "nothing_shared", where
            continue
        compared += 1
        assert (there["improved_ids"], there["regressed_ids"]) == (back["regressed_ids"], back["improved_ids"]), where
        assert (there["new_ids"], there["retired_ids"]) == (back["retired_ids"], back["new_ids"]), where
        assert there["unchanged_ids"] == back["unchanged_ids"], where
        assert (forward.improved, forward.regressed) == (backward.regressed, backward.improved), where
        for same in ("shared_questions", "evaluable_in_both", "unchanged", "versions_differ"):
            assert getattr(forward, same) == getattr(backward, same), (where, same)
        assert (forward.delta_pts is None) == (backward.delta_pts is None), where
        if forward.delta_pts is not None:
            assert forward.delta_pts == -backward.delta_pts, where
    assert compared > RUNS // 2
