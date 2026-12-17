"""One public T1 replay. A simulated verdict tests the route, never the quality of a model."""

import json
from dataclasses import replace
from itertools import permutations

import pytest
from genie_one_eval.attribution.rules import NO_MISS, NO_RULE
from genie_one_eval.contracts.question_set import ExpectedSource
from genie_one_eval.rules.answer import answer_check, answer_verdict
from genie_one_eval.scorers.ai import Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.prompts import REFERENCE_WRONG
from genie_one_eval.scorers.reference_wrong import grader_fields

from . import seeded_defects as sd
from ._generation_sales import GROSS, NET, Ledger
from .contract_yaml import load_yaml
from .test_judge1_release import _picks
from .test_wi_n_sources import DASH

FIXTURE = sd.PKG / "tests" / "fixtures" / "eval_to_fix.yaml"
SUITE = load_yaml(FIXTURE)
CASES = {c["id"]: c for c in SUITE["cases"]}
ASSETS = {name: f"main.demo.{name}" for name in ("orders", "refunds", "regions")}
TARGETS = {"sales": "agent:" + sd.AGENT, "question": "question:example"}


def _calculation(given, side):
    formula = given.get(f"{side}_formula")
    if formula is None:
        return f"SELECT {given[side]} AS total"
    sql = {"gross": GROSS, "net": NET}[formula]
    assert Ledger().execute(sql).rows == [[str(given[side])]]
    return sql


def playback(given, simulated):
    """The same question ID for every independent run. No access to the key or expected action."""
    sources = [("table_or_metric_view", ASSETS[name]) for name in given.get("expected", [])]
    question = sd._question("example", given["question"], sources=sources, sql=_calculation(given, "reference"))
    if "rows_match" in given:
        question = question.model_copy(update={"rows_match": given["rows_match"]})
    links = [sd._cite(k, sd._table_url(ASSETS[k])) for k in given.get("cited", [])]
    agent = sd.AGENT if given.get("handoff") else None
    if agent:
        links.append(sd._cite("Sales", f"{sd.HOST}/genie/rooms/{agent}"))
    result = sd.Answer(" ".join([given["answer"], *links]), _calculation(given, "result"),
                       ("total",), ((given["result"],),), via_agent=agent)
    env = sd.Env(tables=tuple(sd._table(v, "Quarterly data.") for v in ASSETS.values()),
                 grants=sd._access(*ASSETS.values()),
                 verdicts=((REFERENCE_WRONG, Verdict(False, "Synthetic", pick=simulated)),))
    reference = sd._reference(("total",), ((given["reference"],),))
    return sd.Playback(question, reference, result, result, env, env)


def replay(given, simulated):
    return sd.run_case(playback(given, simulated), faulted=True, answer="wrong")


def _reading(run):
    question = run.case.question
    check = answer_check(question.model_dump())
    combined = [s.model_dump() for s in run.scores if s.repeat == 0]
    answer = answer_verdict(check, combined, trusted=False)
    return check, answer, {s.check_id: s for s in run.scores if s.repeat == 1}


def _proposal(case):
    expected = case["expect"]["proposal"]
    if expected is None:
        return []
    lever, action, target, role = expected
    return [(lever, action, TARGETS[target], role, ["example"])]


def _actual(run):
    return [(r.lever, r.action, r.target_ref, r.owner_role, r.evidence.question_ids) for r in run.proposals]


@pytest.mark.parametrize("case", SUITE["cases"], ids=list(CASES))
def test_effective_grade_primary_cause_and_every_proposal_are_distinct_assertions(case):
    run = replay(case["given"], case.get("simulate"))
    expected = case["expect"]
    check, answer, scores = _reading(run)
    failed = expected["failed_check"]
    assert check == "rows_match"
    assert answer == ("fail" if failed == check else "pass")
    if failed:
        assert scores[failed].outcome == "fail"
    if case["family"] == "sources":
        assert scores["source_exists"].outcome == "pass"
        missing = [k for k in ("orders", "refunds") if k not in case["given"]["cited"]]
        assert scores["citation_match"].evidence["missing"] == [["table_or_metric_view", ASSETS[k]] for k in missing]
    if "simulate" in case:
        ref = scores["reference_wrong"]
        if case["simulate"] in REFERENCE_WRONG.choices:
            assert ref.evidence["pick"] == case["simulate"]
        else:
            assert (ref.outcome, ref.reason) == ("not_evaluable", "grader_error")
    assert not run.errors and not run.refusals
    assert _actual(run) == _proposal(case)
    assert all(r.expected_effect.question_ids == r.evidence.question_ids for r in run.proposals)
    if expected["supported_cause"]:
        assert [d.category for d in run.diagnoses] == [expected["supported_cause"]]
        assert not run.unplaced
    else:
        assert not run.diagnoses
        assert run.unplaced == {"example": NO_RULE if failed else NO_MISS}


def test_same_visible_packet_cannot_reveal_two_different_hidden_causes():
    a, b = (CASES[k] for k in ("responsible_query_unobserved", "same_packet_different_snapshot"))
    assert a["expect"]["business_cause"] != b["expect"]["business_cause"]
    first, second = [replay(c["given"], c["simulate"]) for c in (a, b)]
    assert first.packets == second.packets
    assert (first.diagnoses, first.proposals, first.unplaced) == (second.diagnoses, second.proposals, second.unplaced)


def test_production_shaped_packets_have_no_labels_sql_or_old_release_hints():
    seen = set()
    for case in SUITE["cases"]:
        run = replay(case["given"], case.get("simulate"))
        _, answer, scores = _reading(run)
        packets = [p for ref, p in run.packets if ref == REFERENCE_WRONG.ref]
        if answer == "pass":
            assert packets == []
            continue
        packet, = packets
        ctx = SlotContext(run_id=sd.RUN, metadata=sd._reader(run.case.faulted))
        assert packet == grader_fields(run.case.question, run.observations[0], scores["rows_match"], ctx)
        assert set(packet) == {"question", "answer", "expected_sources", "cited_sources", "row_match"}
        assert set(packet["row_match"]) == {"evidence", "reason", "outcome"}
        assert packet["row_match"]["evidence"]["items"][0]["reason"] == "rows_differ"
        raw = json.dumps(packet)
        assert all(hint not in raw for hint in (case["id"], case["expect"]["business_cause"], "SELECT ", '"note"'))
        seen.add(case["simulate"])
    assert set(REFERENCE_WRONG.choices) <= seen


def test_six_way_development_cohort_measures_only_what_the_judge_can_see():
    """Inspect packets before scoring or supplying predictions. An exact and a projected
    comparison can disagree about how much is knowable, even with identical answers."""
    cases = SUITE["reference_cases"]
    packets = {}
    for case in cases:
        given = case["given"]
        run = replay(given, None)
        packet, = [fields for ref, fields in run.packets if ref == REFERENCE_WRONG.ref]
        item, = packet["row_match"]["evidence"]["items"]
        if given["rows_match"] == "exact":
            delta = item["first_difference"]
            assert [int(delta[k][0]) for k in ("row", "reference_row")] == [given["result"], given["reference"]]
        else:
            assert "first_difference" not in item and item["unmatched_reference_column"]["name"] == "total"
        assert all(key not in packet for key in ("id", "pick", "label", "simulate", "reference_sql"))
        packets[case["id"]] = packet
    assert packets["missing_comparison"] == packets["indistinguishable_totals"]
    assert packets["cancellations"] != packets["wrong_totals"]
    # Plumbing only: both controls below inject outputs. Neither claims a model's accuracy.
    def score(swaps):
        return _picks("reference_wrong", cases, [
            (c["id"], Verdict(False, "offline", pick=swaps.get(c["pick"], c["pick"]))) for c in cases])

    control = score({})
    assert control.macro_f1 == 1 and not control.missing_classes
    mistaken = score({"genie_one_correct": "reference_right", "reference_right": "genie_one_correct"})
    assert mistaken.exact == (5, 7) and mistaken.binary == (7, 7)
    assert mistaken.opposite == 2 and mistaken.macro_f1 == pytest.approx(4 / 6)
    assert mistaken.recall["reference_right"] == mistaken.precision["genie_one_correct"] == 0


def test_swapping_sides_changes_which_question_gets_a_seed_without_changing_the_count():
    """Use each simulated response once for scoring and routing. Give both sides a linked query."""
    cases = SUITE["reference_cases"]

    def arm(first, second):
        replies = [first, second, "reference_wrong", "both_right", "neither", "none_of_these", "none_of_these"]
        predictions, actions = [], {}
        for case, pick in zip(cases, replies, strict=True):
            run = replay({**case["given"], "handoff": "sales"}, pick)
            request, = [fields for ref, fields in run.packets if ref == REFERENCE_WRONG.ref]
            assert request["question"] == case["given"]["question"]
            (prompt, reply), = run.case.faulted.verdicts
            assert prompt == REFERENCE_WRONG and _reading(run)[2]["reference_wrong"].evidence["pick"] == reply.pick
            predictions.append((case["id"], reply))
            assert not run.refusals and not run.errors
            if run.proposals:
                actions[case["id"]] = _actual(run)
        return _picks("reference_wrong", cases, predictions), actions

    control, intended = arm("reference_right", "genie_one_correct")
    swapped, mistaken = arm("genie_one_correct", "reference_right")
    assert control.binary == swapped.binary == control.exact == (7, 7)
    assert swapped.exact == (5, 7) and swapped.opposite == 2
    seed = [("auto_optimize_seeds", "seed_benchmark", TARGETS["sales"], "agent_author", ["example"])]
    review = [("benchmark_fix", "fix_reference", TARGETS["question"], "question_set_author", ["example"])]
    assert intended == {"cancellations": seed, "partial_book": review}
    assert mistaken == {"cancellations_reversed": seed, "partial_book": review}


def test_routing_replay_separates_no_judge_from_a_failed_judge_and_a_supported_opinion():
    given = CASES["refunds_omitted_in_agent"]["given"]
    current = replay(given, "reference_right")
    deterministic = sd.run_case(current.case, faulted=True, answer="wrong", judge_enabled=False)
    failed = replay(given, None)
    inconclusive = replay(given, "none_of_these")
    assert not deterministic.packets
    assert [_reading(r)[2]["reference_wrong"].reason for r in (deterministic, failed)] == [
        "no_llm_endpoint", "grader_error"]
    assert _reading(inconclusive)[2]["reference_wrong"].evidence["pick"] == "none_of_these"
    for run in (deterministic, failed, inconclusive):
        assert not run.proposals and run.unplaced == {"example": NO_RULE}
        assert _reading(run)[:2] == _reading(current)[:2] == ("rows_match", "fail")
    assert _actual(current) == _proposal(CASES["refunds_omitted_in_agent"])


def test_a_missing_dashboard_is_not_a_reason_to_consolidate_the_cited_page():
    case = next(c for c in sd.CASES if c.id == "missing_context")
    sources = [*case.question.expected_sources, ExpectedSource(kind="dashboard", ref=DASH)]
    trial = replace(case, question=case.question.model_copy(update={"expected_sources": sources}))
    result = sd.run_case(trial, faulted=False, answer="right")
    _, answer, checks = _reading(result)
    assert answer == "pass" and checks["source_exists"].outcome == "pass"
    assert checks["citation_match"].outcome == "fail"
    diff = checks["citation_match"].evidence
    assert diff["missing"] == [["dashboard", DASH]] and diff["extra"] == []
    assert not result.proposals and not result.refusals and not result.errors
    assert not result.diagnoses and result.unplaced == {trial.question.id: NO_RULE}


@pytest.mark.parametrize("case", ["answer_right_reference_gross", "refunds_omitted_in_agent"])
def test_saved_facts_and_a_calculation_can_point_to_opposite_sides_of_the_same_dispute(case):
    """A human-authored fact stays in the question. Only one of these two agent queries is wrong."""
    trial = playback(CASES[case]["given"], "reference_right")
    q = trial.question.model_copy(update={"expected_facts": ["Net sales were $4,200,000."]})
    result = sd.run_case(replace(trial, question=q), faulted=True, answer="wrong")
    check, answer, checks = _reading(result)
    assert (check, answer) == ("rows_match", "fail")
    assert checks["reference_wrong"].evidence["pick"] == "reference_right"
    assert not result.errors and not result.refusals
    if case == "answer_right_reference_gross":
        assert checks["facts_match"].reason == "values_found"
        assert checks["correctness"].outcome == "pass"
        assert not result.proposals and not result.diagnoses
        assert result.unplaced == {q.id: NO_RULE}
    else:
        assert checks["facts_match"].reason == checks["correctness"].reason == "expected_value_missing"
        assert _actual(result) == _proposal(CASES[case])


def test_review_sources_is_not_affected_by_order_repeats_or_held_out_membership():
    source = CASES["omitted_refund_citation"]["given"]
    for expected in permutations(source["expected"]):
        for cited in permutations(["orders", "regions", "orders"]):
            result = replay({**source, "expected": expected, "cited": cited}, None)
            assert result.answer_right and result.unplaced == {"example": NO_RULE}
            assert not result.proposals
    positive = next(c for c in sd.CASES if c.id == "wrong_query_in_agent")
    held = replace(positive, question=positive.question.model_copy(update={"holdout": True}))
    assert sd.run_case(positive, faulted=True, answer="wrong").proposals
    assert not sd.run_case(held, faulted=True, answer="wrong").proposals
