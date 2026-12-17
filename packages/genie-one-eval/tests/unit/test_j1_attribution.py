"""JR-1 P2-6 (diagnosis 1.20): scope_match names its domain by code-point order, not the evidence's order. JR-2 item 1
(diagnosis 1.21, JR-1 P1-2 decided): a placed exact finding is primary over a placed uncalibrated AI finding, so a
wrong answer that also mismatches its rows is the exact cause, with the vague context secondary.

Synthetic score rows only, built with the rules test's helpers.
"""

from __future__ import annotations

import pytest
from genie_one_eval.attribution.rules import NO_RULE, NotPlaced, diagnose_run
from genie_one_eval.attribution.rules import diagnose as _diagnose
from genie_one_eval.scorers.exact import RESULT_SET_INCOMPLETE
from genie_one_eval.scorers.prompts import CORRECTNESS, REFERENCE_WRONG
from genie_one_eval.scorers.sources import citation_match

from .test_wi_m2_09_rules import (
    AI_FAIL,
    CTX,
    MV,
    TBL,
    cite,
    obs,
    passing,
    query_miss,
    query_obs,
    query_question,
    question,
    row,
    with_rows,
)


def run(rows, q=None):
    return _diagnose(q or query_question(), rows, [query_obs(r) for r in sorted({s.repeat for s in rows if s.repeat})], CTX)


@pytest.mark.parametrize("pick", ["genie_one_correct", "both_right", "neither", "none_of_these", "unexpected", None])
def test_a_disputed_or_unreadable_pick_is_not_exact_proof_of_a_bad_agent_query(pick):
    decision = run(with_rows(passing(), query_miss()[0],
                             row("reference_wrong", "pass", pick=pick)))
    assert decision == NotPlaced(NO_RULE)


def test_an_old_binary_pass_cannot_replace_the_original_attempts_choice():
    miss, _ = query_miss()
    combined = row("reference_wrong", "uncalibrated", repeat=0, verdicts={"1": "pass", "2": None})
    assert combined.outcome == "pass"
    supported = row("reference_wrong", "uncalibrated", pick="reference_right")
    assert run([miss, supported, combined]).category == "wrong_query_in_agent"
    assert run([miss, combined]) == NotPlaced(NO_RULE)
    for evidence, original in [({}, "not_evaluable"), ({"pick": "unknown"}, "pass"),
                               ({"pick": "genie_one_correct"}, "pass")]:
        reading = row("reference_wrong", "uncalibrated", **evidence)
        assert reading.outcome == original
        assert run([miss, reading, combined]) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("change", [
    {"run_id": "other"}, {"question_id": "other"}, {"turn": 2}, {"persona": "reader"},
    {"outcome": "fail"}, {"trace_id": "another-trace"}, {"grader_kind": "exact"},
])
def test_a_contradictory_or_crossed_review_row_does_not_confirm_the_query(change):
    miss, review = query_miss()
    assert run([miss, review]).category == "wrong_query_in_agent"
    assert run([miss, review.model_copy(update=change)]) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("field,stale", [
    ("rows_match", "column_count"), ("prompt", "other@1"), ("prompt_hash", "other"),
])
def test_incompatible_recorded_review_cannot_decide_either_side(field, stale):
    rows, _ = query_miss()
    for pick, outcome, category in (("reference_right", "pass", "wrong_query_in_agent"),
                                    ("reference_wrong", "fail", "benchmark_fix")):
        review = row("reference_wrong", outcome, pick=pick, rows_match=rows.reason,
                     prompt=REFERENCE_WRONG.ref, prompt_hash=REFERENCE_WRONG.sha256)
        assert run([rows, review]).category == category
        review.evidence[field] = stale
        assert run([rows, review]) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("delta", [
    {"missing": [["table_or_metric_view", TBL]]}, {"expected": [["page", "old"]]},
    {"extra": ["not-a-pair"]}, {"missing": None}, {"extra": None},
    {"unobserved": [["skill", "unknown", "not_observed"]]},
])
def test_a_stale_source_diff_is_not_a_reason_to_consolidate_a_different_asset(delta):
    q, o = question(), obs(citations=[cite("table_or_metric_view", TBL)])
    changed = citation_match(o, q, CTX.metadata)
    assert changed.evidence["missing"] == [["table_or_metric_view", MV]]
    scores = with_rows(passing(), changed)
    assert _diagnose(q, scores, [o], CTX).asset_ref == f"table:{TBL}"
    changed.evidence.update(delta)
    assert _diagnose(q, scores, [o], CTX) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("duplicate", ["citation_match", "source_exists", "observation"])
def test_a_duplicate_cannot_decide_the_source_by_arrival_order(duplicate):
    q, o = question(), obs(citations=[cite("table_or_metric_view", TBL)])
    scores = with_rows(passing(), citation_match(o, q, CTX.metadata))
    observations = [o]
    if duplicate == "observation":
        observations.append(obs(citations=[cite("table_or_metric_view", MV)]))
    elif duplicate == "citation_match":
        scores.append(row("citation_match", "pass"))
    else:
        scores.append(row("source_exists", "not_evaluable", "no_metadata_access"))
    for rows, answers in ((scores, observations), (scores[::-1], observations[::-1])):
        assert _diagnose(q, rows, answers, CTX) == NotPlaced(NO_RULE)


def test_the_same_substitute_with_two_spellings_is_still_one_source():
    q = question()
    for refs in ([TBL, f"`{TBL.upper()}`"], [TBL.upper(), TBL], [TBL, "main.finance.other"]):
        o = obs(citations=[cite("table_or_metric_view", ref) for ref in refs])
        scores = with_rows(passing(), citation_match(o, q, CTX.metadata))
        result = _diagnose(q, scores, [o], CTX)
        if refs[-1].endswith("other"):
            assert result == NotPlaced(NO_RULE)
        else:
            assert (result.category, result.asset_ref) == ("conflicting_definitions", f"table:{TBL}")


def test_one_missing_requirement_does_not_implicate_a_correct_citation_or_change_the_all_required_check():
    from itertools import permutations

    from genie_one_eval.recommend import recommend

    table = "table_or_metric_view"
    extra = "main.finance.other"
    for expected in permutations((TBL, MV)):
        q = question(expected_sources=[{"kind": table, "ref": ref} for ref in expected])
        for names in ((TBL,), (extra, TBL), (TBL, extra), (TBL, MV, extra)):
            answer = obs(citations=[cite(table, name) for name in names])
            check = citation_match(answer, q, CTX.metadata)
            assert check.evidence["missing"] == ([] if MV in names else [[table, MV]])
            assert check.evidence["extra"] == ([[table, extra]] if extra in names else [])
            assert check.outcome == ("pass" if MV in names else "fail")
            scores = with_rows(passing(), check)
            diagnoses, _ = diagnose_run([q], scores, [answer], CTX)
            assert not diagnoses and recommend(diagnoses, [q], [answer], scores) == ([], [])


def test_a_read_but_uncited_requirement_is_not_a_source_substitution():
    from genie_one_eval.contracts.observation import PathEvent

    q = question()
    cited = obs(citations=[cite("table_or_metric_view", TBL)])
    rows = with_rows(passing(), citation_match(cited, q, CTX.metadata))
    unknown = _diagnose(q, rows, [cited], CTX)
    assert unknown.category == "conflicting_definitions" and "couldn't confirm" in unknown.reason
    read = PathEvent(seq=1, kind="sql_table", ref=f"metric_view:{MV}", label="Read")
    answer = cited.model_copy(update={"path": [read]})
    assert citation_match(answer, q, CTX.metadata).outcome == "fail"
    assert _diagnose(q, rows, [answer], CTX) == NotPlaced(NO_RULE)


def test_multiple_expected_tables_do_not_choose_an_out_of_scope_edit_by_position():
    from genie_one_eval.recommend import recommend

    outside = row("scope_match", "fail", "out_of_scope_source", out_of_scope=["table:main.other.outside"], domains=[])
    for names in ((TBL, MV), (MV, TBL)):
        q = question(expected_sources=[{"kind": "table_or_metric_view", "ref": name} for name in names])
        answer = obs(citations=[cite("table_or_metric_view", "main.other.outside")])
        scores = with_rows(passing(), outside, citation_match(answer, q, CTX.metadata))
        d = _diagnose(q, scores, [answer], CTX)
        assert d.category == "out_of_scope_source" and d.asset_ref is None
        assert recommend([d], [q], [answer], scores) == ([], [])


@pytest.mark.parametrize("target", ["agent", "table"])
def test_a_displaced_fact_cannot_be_the_reason_to_edit_the_cited_context(target):
    kind, ref = ("table_or_metric_view", TBL) if target == "table" else ("agent", "synthetic-agent")
    q = question(expected_facts=["Net sales were $4,200,000."], expected_sources=[{"kind": kind, "ref": ref}])
    derived = q.model_copy(update={"expected_facts": ["4500000"]})
    answer = obs(citations=[cite(kind, ref)])
    rows = [citation_match(answer, derived, CTX.metadata), row("context_sufficiency", "fail", **AI_FAIL)]
    found, _ = diagnose_run([derived], rows, [answer], CTX, pinned={q.id: derived})
    # The sufficiency judge only saw table descriptions, never agent instructions.
    assert [(d.category, d.asset_ref) for d in found] == [("vague_context", f"table:{TBL}" if target == "table" else None)]
    assert not diagnose_run([derived], rows, [answer], CTX, pinned={q.id: q})[0]


@pytest.mark.parametrize("other", ["absent", "not_evaluable", "pass"])
def test_one_benchmark_vote_cannot_retire_a_question_on_an_unsettled_second_ask(other):
    scores = [query_miss()[0], row("reference_wrong", "fail", pick="reference_wrong")]
    if other != "absent":
        scores.append(row("rows_match", other, repeat=2))
    assert _diagnose(query_question(), scores, [query_obs(), query_obs(2)], CTX) == NotPlaced(NO_RULE)


def test_a_disputed_human_correction_blocks_agent_blame_even_with_a_matched_handoff():
    corrected = query_question(expected_answer="Revenue was 10.")
    rows = [*query_miss(), row("correctness", "pass", verdict="pass")]
    assert _diagnose(corrected, rows, [query_obs()], CTX) == NotPlaced(NO_RULE)


def test_attribution_uses_the_same_persona_expectation_as_the_judge():
    q = query_question(personas={"analyst": {"expect": "answer", "expected_answer": "Revenue was 10."}})
    own = [*query_miss(), row("correctness", "pass", verdict="pass")]
    scores = [*query_miss(), *(s.model_copy(update={"persona": "analyst"}) for s in own)]
    base = query_obs()
    analyst = base.model_copy(update={"persona": "analyst"})
    placed, unplaced = diagnose_run([q], scores, [analyst, base], CTX)
    assert [(d.persona, d.category) for d in placed] == [("base", "wrong_query_in_agent")]
    assert unplaced == {f"{q.id}@analyst": NO_RULE}


@pytest.mark.parametrize("has_fact", [False, True])
@pytest.mark.parametrize("change", [
    None, {"outcome": "not_evaluable"}, {"evidence": {"verdict": "pass"}}, {"evidence": {}},
    {"trace_id": "another-trace"}, {"run_id": "other"}, {"repeat": 2}, {"persona": "reader"},
    {"grader_kind": "exact"}, {"grader_ref": "old@1"}, {"evidence": {"verdict": "fail", "prompt_hash": "old"}},
])
def test_losing_the_check_against_an_expected_answer_cannot_license_agent_blame(change, has_fact):
    q = query_question(expected_answer="Revenue was 12.")
    scores = [*query_miss()]
    asked = query_obs().model_copy(update={"final_answer": "Revenue was 10, not 12."})
    if has_fact:
        q = q.model_copy(update={"expected_facts": ["Revenue was 12."]})
        scores.append(row("facts_match", "not_evaluable", "values_found"))
    correct = row("correctness", "fail", verdict="fail", prompt=CORRECTNESS.ref, prompt_hash=CORRECTNESS.sha256)
    assert _diagnose(q, [*scores, correct], [asked], CTX).category == "wrong_query_in_agent"
    extra = [] if change is None else [correct.model_copy(update=change)]
    assert _diagnose(q, [*scores, *extra], [asked], CTX) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("fact, reason", [
    ("Revenue was 12.", "values_found"), ("Revenue increased.", "no_expected_values"),
])
def test_finding_the_numbers_is_not_the_verdict_on_a_saved_fact(fact, reason):
    q = question(reference_sql="SELECT 12 AS revenue", expected_facts=[fact])
    asked = query_obs().model_copy(update={"final_answer": "Revenue fell to 10, not 12."})
    found = row("facts_match", "not_evaluable", reason)
    rejected = row("correctness", "fail", verdict="fail")

    def decision(*extra):
        return _diagnose(q, [*query_miss(), *extra], [asked], CTX)

    assert decision(found, rejected).category == "wrong_query_in_agent"
    for reading in ([], [found], [rejected], [found, row("correctness", "not_evaluable", "grader_error")],
                    [found, row("correctness", "pass", verdict="pass")], [found, found, rejected],
                    [found.model_copy(update={"persona": "other"}), rejected],
                    [found.model_copy(update={"trace_id": "other"}), rejected],
                    [found.model_copy(update={"reason": "no_expected_facts"}), rejected]):
        assert decision(*reading) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("mutation", [
    {"handoff": None}, {"handoff": query_obs().handoff.model_copy(update={"message_id": None})},
    {"run_id": "other"}, {"persona": "analyst"}, {"turn": 2}, {"status": "incomplete"},
    {"query_items": [query_obs().query_items[0].model_copy(update={"sql": "SELECT 12"})]},
    {"query_items": [query_obs().query_items[0].model_copy(update={"source": "mcp"})]},
    {"result": []}, {"result": query_obs().result * 2},
    {"path_reasons": [RESULT_SET_INCOMPLETE]},
    {"result": [query_obs().result[0].model_copy(update={"row_count": 2})]},
    {"result": [query_obs().result[0].model_copy(update={"item_id": "other"})]},
    {"citations": [*query_obs().citations, cite("agent", "other")]},
])
def test_a_link_to_the_wrong_or_unverified_query_blocks_the_whole_seed(mutation):
    scores = [*query_miss(1), *query_miss(2)]
    changed = query_obs(2).model_copy(update=mutation)
    assert _diagnose(query_question(), scores, [query_obs(), query_obs(2)], CTX).category == "wrong_query_in_agent"
    assert _diagnose(query_question(), scores, [query_obs(), changed], CTX) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("statement,other", [("first", "second"), ("first", None), (None, "second")])
def test_same_sql_and_item_id_cannot_authorize_a_seed_for_another_statement(statement, other):
    from genie_one_eval.recommend import recommend

    q = query_question()
    scores = [*query_miss(1), *query_miss(2)]
    observations = [query_obs(1), query_obs(2)]
    second = observations[1]
    second.handoff.statement_id = second.query_items[0].statement_id = statement
    placed, _ = diagnose_run([q], scores, observations, CTX)
    assert [d.category for d in placed] == ["wrong_query_in_agent"]
    assert len(recommend(placed, [q], observations, scores)[0]) == 1

    second.query_items[0].statement_id = other
    placed, unplaced = diagnose_run([q], scores, observations, CTX)
    assert (placed, unplaced) == ([], {q.id: NO_RULE})
    assert recommend(placed, [q], observations, scores) == ([], [])


def test_ambiguous_evidence_is_not_resolved_by_last_write_or_another_attempt():
    scores = [*query_miss(1), *query_miss(2)]
    crossed = row("reference_wrong", "pass", repeat=2, pick="both_right")
    observed = [query_obs(1), query_obs(2)]
    assert _diagnose(query_question(), scores, observed, CTX).category == "wrong_query_in_agent"
    for conflict in ([crossed, *scores], [*scores, crossed]):
        assert _diagnose(query_question(), conflict, observed, CTX) == NotPlaced(NO_RULE)
    for duplicate in ([*observed, query_obs(2)], [query_obs(2), *observed]):
        assert _diagnose(query_question(), scores, duplicate, CTX) == NotPlaced(NO_RULE)
    changed = query_obs(2)
    changed.citations = [cite("agent", "other")]
    changed.handoff.agent_id = "other"
    assert _diagnose(query_question(), scores, [observed[0], changed], CTX) == NotPlaced(NO_RULE)


@pytest.mark.parametrize("repeat", [1, 2])
@pytest.mark.parametrize("other", ["reference_right", "reference_wrong"])
def test_a_second_conflicting_attempt_cannot_license_a_seed_or_expand_retirement(repeat, other):
    rows = with_rows(passing(1) + passing(2),
                     *(query_miss(i)[0] for i in (1, 2)),
                     row("reference_wrong", "pass", repeat=repeat, pick="genie_one_correct"),
                     row("reference_wrong", "fail" if other == "reference_wrong" else "pass",
                         repeat=3 - repeat, pick=other))
    assert run(rows) == run(list(reversed(rows))) == NotPlaced(NO_RULE)
    # An independent access problem still stands. Neither result blames an agent secondarily.
    access = row("source_exists", "fail", "hidden_from_identity", findings=[
        {"ref": MV, "kind": "metric_view", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}])
    d = run(with_rows(rows, access))
    assert (d.category, d.secondary) == ("hidden_from_identity", [])


def test_j2_1_an_exact_rows_fail_is_primary_over_an_uncalibrated_vague_context():
    """JR-2 item 1 (diagnosis 1.21, JR-1 P1-2 decided): a wrong answer that also mismatches its rows is the exact cause.
    The rows fail (exact, step 4) is primary, and the uncalibrated vague_context (ai, step 2) is secondary."""
    d = run(with_rows(passing(), row("context_sufficiency", "uncalibrated", **AI_FAIL),
                      *query_miss()))
    assert (d.step, d.category, d.confidence, d.owner_role) == (4, "wrong_query_in_agent", "exact", "agent_author")
    assert [(s.step, s.category, s.check_id, s.repeat) for s in d.secondary] == [
        (2, "vague_context", "context_sufficiency", 1)]


def test_j2_1_an_uncalibrated_vague_context_alone_is_still_primary():
    """With no exact finding placed, the uncalibrated step-2 finding is the diagnosis, as before."""
    d = run(with_rows(passing(), row("context_sufficiency", "uncalibrated", **AI_FAIL)))
    assert (d.step, d.category, d.confidence) == (2, "vague_context", "ai")
    assert d.secondary == []


def test_j2_1_an_unplaced_exact_fail_ahead_of_the_vague_context_keeps_the_walk():
    """A holder (an exact fail no rule places) that the step order puts ahead of the exact cause holds the walk: the
    vague_context stays primary, as it did before the rule (diagnosis 1.21's holder clause). The holder is an
    unlisted consistency reason, a step-2 hold with no category."""
    rows = with_rows(passing(), row("context_sufficiency", "uncalibrated", **AI_FAIL),
                     *query_miss(), row("consistency", "fail", "unlisted_reason"))
    d = run(rows)
    assert (d.step, d.category, d.confidence) == (2, "vague_context", "ai")
    assert [(s.step, s.category) for s in d.secondary] == [(4, "wrong_query_in_agent")]


@pytest.mark.parametrize(("exact", "secondary"), [
    (row("route_match", "fail", "route_differs"), "wrong_agent"),
    (row("facts_match", "fail", "expected_value_missing", missing_values=["12"]), "unsupported_claim"),
], ids=["wrong_agent", "unsupported_claim"])
def test_j2_1_the_rule_is_rows_match_only_other_exact_causes_keep_the_step_order(exact, secondary):
    """JR-2 item 1 names rows_match. A wrong agent or a missing fact stays behind the uncalibrated vague context at the
    earlier step, as the step order has it. Widening the rule to every exact cause would hide the vague seed (its wrong
    answer always misses a fact), so that wider reading is a human call, not made here."""
    d = run(with_rows(passing(), row("context_sufficiency", "uncalibrated", **AI_FAIL), exact), question())
    assert (d.step, d.category, d.confidence) == (2, "vague_context", "ai")
    assert [s.category for s in d.secondary] == [secondary]


def test_j2_1_an_earlier_exact_cause_is_never_overridden_by_rows_match():
    """The walk's first exact finding leads the AI findings. A step-2 exact cause ahead of the vague finding (a cited
    deprecated asset, stale_context) stays primary, and the rows fail is secondary."""
    dep = row("deprecated_cited", "fail", "deprecated_cited", deprecated_cited={"assets": [f"table:{TBL}"]})
    d = run(with_rows(passing(), row("context_sufficiency", "uncalibrated", **AI_FAIL),
                      *query_miss(), dep))
    assert (d.step, d.category, d.confidence) == (2, "stale_context", "exact")
    assert sorted((s.step, s.category) for s in d.secondary) == [(2, "vague_context"), (4, "wrong_query_in_agent")]


def test_j2_1_a_placed_exact_step_is_primary_over_a_later_placed_ai_step():
    """A grader's uncalibrated groundedness finding (step 5) is secondary to the exact rows fail (step 4), as before."""
    d = run(with_rows(passing(), row("groundedness", "uncalibrated", **AI_FAIL), *query_miss()))
    assert (d.step, d.category, d.confidence) == (4, "wrong_query_in_agent", "exact")
    assert [(s.step, s.category, s.check_id) for s in d.secondary] == [(5, "unsupported_claim", "groundedness")]


def test_j1_p2_6_scope_names_its_domain_by_code_point_order_not_the_evidence_order():
    """scope_match's domain is the scope's domain key that sorts first, whatever order the evidence lists them in."""
    scope = row("scope_match", "fail", "out_of_scope_agent", out_of_scope=["agent:01ef"], domains=["sales", "finance"])
    reordered = row("scope_match", "fail", "out_of_scope_agent", out_of_scope=["agent:01ef"], domains=["finance", "sales"])
    rows = with_rows(passing(), *query_miss(), scope)
    for changed in (rows, with_rows(rows, reordered)):
        d = run(changed)
        assert (d.step, d.category, d.asset_ref) == (3, "out_of_scope_agent", "domain:finance")


# --- RT-1 (diagnosis 1.22, the human's repeatability ruling): repeats that disagree are Genie One not being sure --------


def test_rt1_repeats_that_disagree_on_the_rows_place_ambiguous_repeatable_not_a_wrong_query():
    """One repeat passes and another fails on the rows, nothing else changed: the cause is the ambiguity, at step 4,
    owned by the question-set author until the owner is confirmed, and never wrong_query_in_agent."""
    rows = with_rows(passing(1) + passing(2), row("rows_match", "fail", "rows_differ", repeat=1))
    d = run(rows)
    assert (d.step, d.category, d.confidence, d.owner_role) == (4, "ambiguous_repeatable", "exact", "agent_author")
    assert d.secondary == []


def test_rt1_every_repeat_failing_the_same_way_is_still_a_wrong_query():
    """Consistent failures are a wrong query, as before: the repeats agree, so nothing is ambiguous."""
    rows = with_rows(passing(1) + passing(2), *query_miss(1), *query_miss(2))
    d = run(rows)
    assert (d.step, d.category, d.owner_role) == (4, "wrong_query_in_agent", "agent_author")


def test_rt1_an_ambiguous_question_proposes_the_repeatability_note():
    """ADR-120 step 5: the cause's lever is the drafted note for the agent's author, so it proposes one."""
    from genie_one_eval.contracts.diagnosis import Diagnosis
    from genie_one_eval.recommend import proposes_fix

    d = Diagnosis(run_id="r", question_id="q-1", step=4, category="ambiguous_repeatable", owner_role="question_set_author",
                  asset_ref="agent:01ef", reason="x", confidence="exact", provisional=True, inconsistent=True, secondary=[])
    assert proposes_fix(d, None) is True
