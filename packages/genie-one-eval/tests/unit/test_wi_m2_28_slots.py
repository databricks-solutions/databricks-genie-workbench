"""WI-M2-28 AC-WI-M2-28.6: every step slot runs in design order and records not_built
(package/diagnosis.yaml@1 check_ids)."""

from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval import run_eval
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers import BUILT
from genie_one_eval.scorers.slots import ALL_SLOTS, M2_SLOTS, Slot, run_slots
from genie_one_eval.store import Store
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import DIAGNOSIS_AHEAD, ahead_of, load_fixture
from .test_wi_m1_08_job_phases import RUN_1, _config, _target, _workspace

DIAGNOSIS = Path(__file__).resolve().parents[4] / "contracts" / "package" / "diagnosis.yaml"
M1_CHECKS = ("rows_match", "citation_match")


@pytest.mark.skipif(not DIAGNOSIS.is_file(), reason="contract files are not in this checkout")
def test_wi_m2_28_slots_are_the_contract_m2_check_ids_in_order():
    contract = load_yaml(DIAGNOSIS)
    checks = contract["check_ids"]
    # recommendation is written by publish, only as not_evaluable / leakage: no grade slot.
    m2 = [c for c in checks if c["since"] == "M2" and c["id"] != "recommendation"]
    ahead = ahead_of(contract, DIAGNOSIS_AHEAD)  # earlier_conversation, while the file in force is before 1.5
    assert [(s.check_id, s.tier, s.repeat_0) for s in M2_SLOTS if s.check_id not in ahead] == [
        (c["id"], c["tier"], bool(c.get("repeat_0"))) for c in m2
    ]
    assert all(s.run is None for s in M2_SLOTS)  # none is built in WI-M2-28


def test_wi_m2_28_slots_a_full_fake_run_records_not_built_in_design_order(monkeypatch):
    graded: list[list[Score]] = []
    upsert = Store.upsert_scores
    monkeypatch.setattr(Store, "upsert_scores", lambda self, scores: (graded.append(list(scores)), upsert(self, scores))[1])

    w = _workspace()
    run_eval(_config(), workspace_client=w, target=_target(), run_id=RUN_1)

    (scores,) = graded  # grade writes once
    # The slots, then the slots (-13). relay_match writes rows only for a routing key, and these
    # curated questions have none, so it has no row here.
    # right_tool writes rows only for a question with expected_tools, and these declare none.
    # data_unavailable and intent_clarify (diagnosis 1.16) write rows only for an expect no_data or clarify
    # item, and these curated questions have no expect.
    no_rows = ("relay_match", "right_tool", "data_unavailable", "intent_clarify")
    order = [s.check_id for s in ALL_SLOTS if s.check_id not in no_rows]
    for question in ("q01", "q02", "q13"):
        mine = [s.check_id for s in scores if s.question_id == question]
        slot_ids = [c for c in mine if c not in M1_CHECKS]
        assert list(dict.fromkeys(slot_ids)) == order  # every slot, in design order
        assert mine.index(order[0]) > max(mine.index(c) for c in M1_CHECKS)  # after the checks

    rows = w.engine.table("scores").rows
    slot_rows = [r for r in rows if r["check_id"] not in M1_CHECKS]
    built = set(BUILT)  # later work items fill slots; a slot not yet built stays not_built, never pass or fail
    assert {s.check_id for s in ALL_SLOTS} <= built  # every and slot is built now (-13)
    # A curated question with no expected_route stays not_built, never a pass or fail. An expected_route naming a
    # Genie Agent is built (diagnosis 1.11, WI-M3G-12 test_wi_m3g_12_1_*); these three have none, so they stay not_built.
    not_built = [r for r in slot_rows if r["reason"] == "not_built"]
    assert {r["check_id"] for r in not_built} == {"route_match"}
    assert {(r["outcome"], r["reason"]) for r in not_built} == {("not_evaluable", "not_built")}
    for slot in ALL_SLOTS:
        if slot.check_id in no_rows:  # no row for these questions (no routing key, no tools, no expect)
            continue
        for question in ("q01", "q02", "q13"):
            repeats = sorted(r["repeat"] for r in slot_rows if (r["check_id"], r["question_id"]) == (slot.check_id, question))
            assert repeats == (["0"] if slot.repeat_0 else ["0", "1", "2"]), (slot.check_id, question)
    assert all(r["grader_kind"] == next(s.tier for s in ALL_SLOTS if s.check_id == r["check_id"]) for r in slot_rows)
    assert all(r["reason"] != "not_built" for r in rows if r["check_id"] in M1_CHECKS)
    assert w.engine.table("runs").rows[0]["status"] == "succeeded"


def test_wi_m2_28_slots_a_filled_slot_runs_instead_of_not_built():
    obs = [observation_from_fixture(load_fixture("q13"), run_id=RUN_1, question_id="q13", repeat=r) for r in (1, 2)]
    from genie_one_eval.contracts.question_set import Question

    q = Question(id="q13", question="x")
    seen = []
    # A built slot returns its per-repeat rows; the cascade writes repeat 0 (a stray one is dropped).
    built = Slot("facts_match", "exact", run=lambda question, observations, ctx: seen.append((question.id, ctx.run_id)) or [
        Score(run_id=RUN_1, question_id=question.id, repeat=r, check_id="facts_match", outcome="pass") for r in (1, 0)])
    scores = run_slots(q, obs, (built, Slot("route_match", "exact")))
    assert seen == [("q13", RUN_1)]
    assert [(s.check_id, s.repeat, s.outcome, s.reason) for s in scores] == [
        ("facts_match", 1, "pass", None),
        ("route_match", 1, "not_evaluable", "not_built"),
        ("route_match", 2, "not_evaluable", "not_built"),
        ("route_match", 0, "not_evaluable", "not_built"),
    ]
    assert run_slots(q, []) == []  # a question with no observation gets no rows
