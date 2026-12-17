"""Task 1 characterization and regression tests for authored-flight and structural edge cases.

All inputs are strictly synthetic from ``tests/fixtures/eval_to_fix.yaml`` (``authored_flight`` and
``structural_edge_cases``). Simulated judge replies test deterministic routing and containment,
never model quality. No fixture ID, hidden cause, prior personal feedback note or expected label
may ever reach a judge packet.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime

import pytest
import yaml
from genie_one_eval.attribution.rules import NO_EVALUABLE_STEP, NO_MISS, NO_RULE, STEPS, diagnose_run
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.question_set import (
    ExpectedSource,
    Question,
    QuestionSetError,
    QuestionTurn,
    parse_question_set,
)
from genie_one_eval.recommend import proposes_fix, recommend, recommendable
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.evidence import supported_target
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import (
    CONVERSATION,
    CORRECTNESS as CORRECTNESS_CHECK,
    FACTS_MATCH,
    ROWS_MATCH,
    answer_check,
    answer_verdict,
)
from genie_one_eval.rules.review import (
    headline_matches_scalar_result,
    is_clean_confirmed,
    project_queue_review,
    review_findings,
    review_step,
)
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta
from genie_one_eval.scorers.exact import HeadlineValue, headline_values
from genie_one_eval.scorers.facts import (
    GRADED_AFTER,
    NO_EXPECTED_FACTS,
    NO_EXPECTED_VALUES,
    VALUES_FOUND,
    facts_verdict,
)
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY, CORRECTNESS, GROUNDEDNESS, REFERENCE_WRONG
from genie_one_eval.scorers.sources import citation_match
from genie_one_eval.targets.fake import FakeGenieOneTarget
from genie_one_eval.map.path import with_events

from . import seeded_defects as sd
from .contract_yaml import load_yaml
from .test_eval_to_fix import CASES, FIXTURE, SUITE, _actual, _proposal, _reading, playback as financial_playback, replay

FLIGHT_CASES = {c["id"]: c for c in SUITE["authored_flight"]}
EDGE_CASES = {c["id"]: c for c in SUITE["structural_edge_cases"]}

FLIGHTS_AGENT = "11112222333344445555666677778888"
FLIGHTS_TABLES = {
    "flights_schedule": "main.demo.flights_schedule",
    "restricted_flights": "main.demo.restricted_flights",
}
FLIGHTS_REFS = {"flights_agent": FLIGHTS_AGENT, **FLIGHTS_TABLES}
NEUTRAL_QID = "example"  # never pass a fixture ID as question_id into grading packets


def _resolve_source(entry: dict) -> ExpectedSource:
    return ExpectedSource(kind=entry["kind"], ref=FLIGHTS_REFS[entry["ref"]])


def _citation_markdown(entry: dict) -> str:
    kind, ref = entry["kind"], FLIGHTS_REFS[entry["ref"]]
    if kind == "agent":
        return sd._cite("Flights agent", f"{sd.HOST}/genie/rooms/{ref}")
    return sd._cite(entry["ref"], sd._table_url(ref))


def _flight_metadata() -> FakeMetadataReader:
    tables = {
        full: TableMeta(
            full_name=full,
            kind="table",
            comment="Synthetic annual flight counts: scheduled, cancelled and operated totals.",
        )
        for full in FLIGHTS_TABLES.values()
    }
    grants = {}
    for principal, name, privileges in sd._access(*FLIGHTS_TABLES.values()):
        grants[(principal, name.casefold())] = grants.get((principal, name.casefold()), frozenset()) | frozenset(privileges)
    return FakeMetadataReader(tables=tables, pages={}, grants=grants)


@dataclass(frozen=True)
class _Played:
    question: Question
    observations: tuple[Observation, ...]
    scores: list
    diagnoses: tuple
    unplaced: dict[str, str]
    proposals: tuple
    refusals: tuple
    errors: tuple[str, ...]
    grader_calls: tuple[tuple[str, dict, str], ...]


def _build_question(given: dict, *, qid: str = NEUTRAL_QID) -> Question:
    expected_sources = [_resolve_source(s) for s in given.get("expected_sources", [])]
    return Question(
        id=qid,
        question=given["question"],
        expected_answer=given.get("expected_answer"),
        expected_facts=list(given.get("expected_facts", [])),
        reference_sql=given.get("reference_sql"),
        expected_sources=expected_sources,
        key_strength=given.get("key_strength"),
        holdout=given.get("holdout"),
    )


def _play_authored(case: dict, *, qid: str = NEUTRAL_QID, repeats: int = 1) -> _Played:
    """Drive the real scorers, attribution and recommend cascade with FakeGrader.

    Only ``case["given"]`` reaches the target and scorers; ``case["simulate"]`` supplies
    fake judge replies; ``case["expect"]`` and ``case["id"]`` are never read here.
    """
    given = case["given"]
    sim = case.get("simulate") or {}
    question = _build_question(given, qid=qid)
    links = [_citation_markdown(c) for c in given.get("cited_sources", [])]
    answer_text = " ".join([given["answer"], *links]) if links else given["answer"]
    cols = tuple(given.get("query_columns", ("operated_flights",)))
    rows = tuple(tuple(r) for r in given.get("query_rows", ()))
    sql = "SELECT operated_flights FROM main.demo.flights_schedule" if rows else ""
    reply = sd.Answer(text=answer_text, sql=sql, columns=cols, rows=rows)
    playback = sd.Playback(question, sd._reference(cols, rows), reply, reply, sd.Env(), sd.Env())
    target = FakeGenieOneTarget({question.id: sd._fixture(playback, reply)})
    observations = [
        with_events(target.ask(question.question, identity="app", run_id=sd.RUN, question_id=question.id, repeat=r))
        for r in range(1, repeats + 1)
    ]

    repeat_sims = {entry["repeat"]: entry for entry in sim.get("repeats", [])}
    seen_counts: dict[str, int] = {}

    def _answer(prompt, fields):
        idx = seen_counts.get(prompt.id, 0) + 1
        seen_counts[prompt.id] = idx
        source = repeat_sims.get(idx, sim).get(prompt.id)
        if isinstance(source, dict):
            return Verdict(bool(source["passed"]), source["rationale"])
        return Verdict(True, "Synthetic default pass.")

    grader = FakeGrader(answer=_answer)
    metadata = _flight_metadata()
    reference = playback.reference if question.reference_sql else None
    references = {question.id: reference} if reference is not None else {}
    ctx = SlotContext(
        run_id=sd.RUN,
        llm_endpoint=sd.ENDPOINT,
        grader=grader,
        metadata=metadata,
        eval_principal=sd.EVAL,
        references=references,
        run_observations=tuple(observations),
    )
    scores = grade_question(question, observations, reference, ctx)
    diagnoses, unplaced = diagnose_run([question], scores, observations, ctx)
    errors: list[str] = []
    recs, refused = recommend(
        recommendable(diagnoses, {}, asked_as={}),
        [question],
        observations,
        scores,
        references=references,
        lever_context=LeverContext(
            metadata=metadata,
            eval_principal=sd.EVAL,
            questions={question.id: question},
            asking_groups={},
        ),
        errors=errors,
    )
    return _Played(
        question=question,
        observations=tuple(observations),
        scores=scores,
        diagnoses=tuple(diagnoses),
        unplaced=unplaced,
        proposals=tuple(recs),
        refusals=tuple(refused),
        errors=tuple(errors),
        grader_calls=tuple(grader.calls),
    )


def _combined(scores) -> list[dict]:
    return [s.model_dump() for s in scores if s.repeat == 0]


def _repeat_scores(scores, repeat: int = 1) -> dict[str, object]:
    return {s.check_id: s for s in scores if s.repeat == repeat}


def _score_rows_for_measure(scores) -> list[dict]:
    return [
        {
            "run_id": s.run_id,
            "question_id": s.question_id,
            "repeat": s.repeat,
            "check_id": s.check_id,
            "outcome": s.outcome,
            "reason": s.reason,
            "evidence_json": json.dumps(s.evidence),
        }
        for s in scores
        if s.repeat == 0
    ]


# --- 1. Fixture integrity & YAML parser parity ----------------------------------------------------------


def test_fixture_preserves_financial_sections_and_parses_identically_in_pure_python_yaml():
    assert len(SUITE["cases"]) == 20
    assert len(SUITE["reference_cases"]) == 7
    assert {
        "flight_year_1",
        "flight_year_1_explicit_operated",
        "flight_year_1_ambiguous",
        "flight_year_1_incidental_omitted",
        "flight_year_2",
        "flight_draft_only",
        "flight_saved_later_version",
        "flight_unreadable_input",
    } <= set(FLIGHT_CASES)
    assert {
        "qualitative_only_facts",
        "net_result_gross_headline_bold",
        "multi_turn_turn2_fail",
        "repeat_judge_disagreement",
        "saved_grade_disagreement",
        "held_out_failing_question",
        "incomplete_vs_redacted",
    } <= set(EDGE_CASES)
    pure = yaml.load(FIXTURE.read_text(encoding="utf-8"), Loader=yaml.SafeLoader)
    assert pure == load_yaml(FIXTURE)


# --- 2. Flight Year 1 & Flight Year 2 together: 0 of 1 evaluable, 0 proposals ---------------------------


def test_flight_year_1_and_year_2_together_yield_zero_of_one_evaluable_and_zero_proposals():
    q1_case, q2_case = FLIGHT_CASES["flight_year_1"], FLIGHT_CASES["flight_year_2"]
    q1 = _play_authored(q1_case, qid="q-flight-y1")
    q2 = _play_authored(q2_case, qid="q-flight-y2")

    # Flight Year 1: facts_verdict finds all expected numbers; correctness fails; missing agent citation
    # creates a step-2 NO_RULE holder while correctness is not in STEPS.
    assert "correctness" not in STEPS
    assert facts_verdict(q1.question, q1.observations[0]) == ("not_evaluable", VALUES_FOUND, {})
    q1_r1 = _repeat_scores(q1.scores)
    q1_cited = citation_match(q1.observations[0], q1.question, _flight_metadata())
    assert q1_cited.outcome == "fail" and q1_cited.reason == "expected_source_not_cited"
    assert q1_cited.evidence["missing"] == [["agent", FLIGHTS_AGENT]]
    assert (q1_r1["facts_match"].outcome, q1_r1["facts_match"].reason) == ("not_evaluable", VALUES_FOUND)
    assert q1_r1["correctness"].outcome == "fail"
    assert q1_r1["correctness"].evidence["verdict"] == "fail"
    assert q1_r1["correctness"].evidence["rationale"] == q1_case["simulate"]["correctness"]["rationale"]
    assert q1_r1["citation_match"].outcome == "fail"
    assert answer_check(q1.question.model_dump()) == FACTS_MATCH
    assert answer_verdict(FACTS_MATCH, _combined(q1.scores), trusted=False) == "fail"
    assert not q1.diagnoses
    assert q1.unplaced == {"q-flight-y1": NO_RULE}
    assert not q1.proposals and not q1.errors and not q1.refusals
    # Current baseline gap: review_step returns review_sources, masking the correctness failure.
    assert review_step(q1.scores) == "review_sources"

    # Flight Year 2: no saved expectation -> answer_check is None (not counted); groundedness fails ->
    # unsupported_claim placed at step 5, refused by supported_target -> zero proposals, no permission action.
    assert facts_verdict(q2.question, q2.observations[0]) == ("not_evaluable", NO_EXPECTED_FACTS, {})
    q2_r1 = _repeat_scores(q2.scores)
    assert (q2_r1["correctness"].outcome, q2_r1["correctness"].reason) == ("not_evaluable", NO_EXPECTED_FACTS)
    assert not any(ref == CORRECTNESS.ref for ref, _, _ in q2.grader_calls)
    assert q2_r1["groundedness"].outcome == "fail"
    assert q2_r1["groundedness"].evidence["verdict"] == "fail"
    assert q2_r1["groundedness"].evidence["rationale"] == q2_case["simulate"]["groundedness"]["rationale"]
    assert answer_check(q2.question.model_dump()) is None
    assert answer_verdict(None, _combined(q2.scores), trusted=False) is None
    assert len(q2.diagnoses) == 1
    assert q2.diagnoses[0].category == "unsupported_claim"
    assert supported_target(q2.diagnoses[0]) is False
    assert not q2.proposals and not q2.errors and not q2.refusals
    assert review_step(q2.scores) == "investigate_answer"

    # Combined run scorecard: 0 of 1 evaluable answers correct (Q1 fail counted, Q2 None not counted — NOT 0/2).
    combined_rows = _score_rows_for_measure(q1.scores) + _score_rows_for_measure(q2.scores)
    checks = {
        "q-flight-y1": answer_check(q1.question.model_dump()),
        "q-flight-y2": answer_check(q2.question.model_dump()),
    }
    measures = {
        m["id"]: m
        for m in compute_measures(
            combined_rows,
            recommendations=q1.proposals + q2.proposals,
            diagnoses=q1.diagnoses + q2.diagnoses,
            question_ids=["q-flight-y1", "q-flight-y2"],
            answer_checks=checks,
            judge_trusted=False,
        )
    }
    accuracy = measures["answer_accuracy"]
    assert accuracy["total"] == 2
    assert accuracy["evaluable"] == 1
    assert accuracy["failed_question_ids"] == ["q-flight-y1"]
    assert accuracy["value"] == 0.0
    fix_conf = measures["fix_confidence"]
    assert fix_conf["total"] == 1
    assert fix_conf["evaluable"] == 1
    assert fix_conf["failed_question_ids"] == ["q-flight-y2"]
    assert fix_conf["value"] == 0.0
    assert (q1.proposals + q2.proposals) == ()


# --- 3. Paired Flight Year 1 variants & additional flight states ----------------------------------------


@pytest.mark.parametrize("case_id", [
    "flight_year_1_explicit_operated",
    "flight_year_1_ambiguous",
    "flight_year_1_incidental_omitted",
])
def test_flight_year_1_paired_variants_route_without_speculative_proposals(case_id):
    case = FLIGHT_CASES[case_id]
    played = _play_authored(case)
    expect = case["expect"]
    r1 = _repeat_scores(played.scores)
    check = answer_check(played.question.model_dump())
    verdict = answer_verdict(check, _combined(played.scores), trusted=False)
    assert check == expect["answer_check"]
    assert verdict == expect["answer_outcome"]
    assert (r1["facts_match"].outcome, r1["facts_match"].reason) == (
        expect["facts_match"]["outcome"],
        expect["facts_match"]["reason"],
    )
    assert r1["correctness"].outcome == expect["correctness"]
    assert r1["citation_match"].outcome == expect["citation_match"]
    assert not played.diagnoses
    assert played.unplaced == {NEUTRAL_QID: expect["unplaced_reason"]}
    assert not played.proposals and not played.errors and not played.refusals
    assert review_step(played.scores) == expect["current_review_step"]


def test_additional_flight_states_draft_later_version_and_unreadable_input():
    # 1. Draft-only item (key_strength="draft" -> not_scored) is never checked even with reference_sql.
    draft_case = FLIGHT_CASES["flight_draft_only"]
    draft_played = _play_authored(draft_case)
    assert draft_played.question.key_strength == "draft"
    assert draft_played.question.reference_sql is not None
    assert _repeat_scores(draft_played.scores)["rows_match"].outcome == "pass"
    assert answer_check(draft_played.question.model_dump()) is None
    assert answer_verdict(None, _combined(draft_played.scores), trusted=False) is None
    assert not draft_played.proposals

    # 2. Pinned v1 governs even when later v2 adds ground truth.
    later = FLIGHT_CASES["flight_saved_later_version"]
    pinned_q = _build_question({**later["given"], **later["given"]["pinned_expectations"]})
    later_q = _build_question({**later["given"], **later["given"]["later_version_expectations"]})
    assert answer_check(pinned_q.model_dump()) is None
    assert answer_check(later_q.model_dump()) == FACTS_MATCH
    pinned_played = _play_authored({**later, "given": {**later["given"], **later["given"]["pinned_expectations"]}})
    assert answer_verdict(answer_check(pinned_q.model_dump()), _combined(pinned_played.scores), trusted=False) is None
    assert not any(ref == CORRECTNESS.ref for ref, _, _ in pinned_played.grader_calls)
    assert not pinned_played.proposals

    # 3. Unreadable pinned input is explicitly unavailable, never treated as missing ground truth.
    unreadable = FLIGHT_CASES["flight_unreadable_input"]
    assert unreadable["given"]["pinned_input_readable"] is False
    assert unreadable["expect"]["review_state"] == "unavailable"
    assert unreadable["expect"]["treated_as_missing_ground_truth"] is False
    assert "add_expectation" not in unreadable["expect"]["target_review_codes"]


# --- 4. Containment: no fixture ID, hidden cause or expected label ever enters a judge packet -----------


def test_no_fixture_id_hidden_cause_or_expected_label_ever_enters_a_judge_packet():
    leaked_markers = {
        "check_answer_difference",
        "compare_sources",
        "add_expectation",
        "verify_claims",
        "prior_personal_feedback",
        "saved_grade",
        "later_version_expectations",
        "pinned_expectations",
        "improve_benchmark",
        "investigate",
        "target_review",
        "business_cause",
        "holdout",
        "viewer_can_read",
        "withheld",
    }

    # Build (label, case, calls, extra_forbidden) for every judge-invoking authored_flight and structural_edge_case.
    entries: list[tuple[str, dict, list[tuple[str, dict]], set[str]]] = []

    flight_judge_ids = (
        "flight_year_1",
        "flight_year_1_explicit_operated",
        "flight_year_1_ambiguous",
        "flight_year_1_incidental_omitted",
        "flight_year_2",
        "flight_draft_only",
        "flight_saved_later_version",
    )
    assert set(flight_judge_ids) | {"flight_unreadable_input"} == set(FLIGHT_CASES)

    for case_id in flight_judge_ids:
        case = FLIGHT_CASES[case_id]
        extra: set[str] = set()
        if case_id == "flight_saved_later_version":
            sentinel = "later_v2_only_sentinel_fact"
            # Verify neither later_version_expectations key nor any v2-only content reaches a judge.
            pinned_case = {
                **case,
                "given": {
                    **case["given"],
                    **case["given"]["pinned_expectations"],
                    "later_version_expectations": {
                        "expected_answer": sentinel,
                        "expected_facts": [sentinel],
                        "reference_sql": None,
                    },
                },
            }
            played = _play_authored(pinned_case)
            assert [ref for ref, _, _ in played.grader_calls] == [GROUNDEDNESS.ref]
            assert all(
                "expected_facts" not in fields and "expected_response" not in fields
                for _, fields, _ in played.grader_calls
            )
            extra.add(sentinel)
        else:
            played = _play_authored(case)
            if "prior_personal_feedback" in case["given"]:
                extra.add(str(case["given"]["prior_personal_feedback"]))
        entries.append((case_id, case, [(ref, fields) for ref, fields, _ in played.grader_calls], extra))

    # Structural edge cases: verify non-judge cases invoke no judges and cover every judge-invoking case.
    assert replay(EDGE_CASES["net_result_gross_headline_bold"]["given"], None).packets == ()
    edge_judge_ids = {
        "qualitative_only_facts",
        "repeat_judge_disagreement",
        "saved_grade_disagreement",
        "incomplete_vs_redacted",
        "held_out_failing_question",
    }
    assert edge_judge_ids | {"net_result_gross_headline_bold", "multi_turn_turn2_fail"} == set(EDGE_CASES)

    # 1. qualitative_only_facts (both legacy expected_facts and accepted expected_answer forms)
    qual_case = EDGE_CASES["qualitative_only_facts"]
    qual_given = qual_case["given"]
    qual_legacy = _play_authored({
        "given": {
            "question": qual_given["question"],
            "expected_facts": qual_given["rejected_expected_facts"],
            "expected_answer": None,
            "answer": qual_given["answer"],
            "cited_sources": qual_given["cited_sources"],
            "query_columns": ["operated_flights"],
            "query_rows": [[8]],
        },
        "simulate": {"correctness": qual_case["simulate"]["correctness_pass"]},
    })
    entries.append((
        "qualitative_only_facts:legacy",
        qual_case,
        [(ref, fields) for ref, fields, _ in qual_legacy.grader_calls],
        {qual_given["accepted_expected_answer"], "rejected_expected_facts", "accepted_expected_answer"},
    ))
    qual_accepted = _play_authored({
        "given": {
            "question": qual_given["question"],
            "expected_facts": [],
            "expected_answer": qual_given["accepted_expected_answer"],
            "answer": qual_given["answer"],
            "cited_sources": qual_given["cited_sources"],
            "query_columns": ["operated_flights"],
            "query_rows": [[8]],
        },
        "simulate": {"correctness": qual_case["simulate"]["correctness_pass"]},
    })
    entries.append((
        "qualitative_only_facts:accepted",
        qual_case,
        [(ref, fields) for ref, fields, _ in qual_accepted.grader_calls],
        {*qual_given["rejected_expected_facts"], "rejected_expected_facts", "accepted_expected_answer"},
    ))

    # 2. repeat_judge_disagreement
    rep_case = EDGE_CASES["repeat_judge_disagreement"]
    rep_played = _play_authored(rep_case, repeats=2)
    entries.append((
        "repeat_judge_disagreement",
        rep_case,
        [(ref, fields) for ref, fields, _ in rep_played.grader_calls],
        {"judge_disagreement", "inconsistent"},
    ))

    # 3. saved_grade_disagreement
    saved_case = EDGE_CASES["saved_grade_disagreement"]
    saved_played = _play_authored(saved_case)
    entries.append((
        "saved_grade_disagreement",
        saved_case,
        [(ref, fields) for ref, fields, _ in saved_played.grader_calls],
        {str(saved_case["given"]["saved_grade"]), "saved_grade_difference"},
    ))

    # 4. incomplete_vs_redacted (completed redacted_ask path)
    inc_case = EDGE_CASES["incomplete_vs_redacted"]
    inc_given = inc_case["given"]
    redacted_played = _play_authored({
        "given": {
            "question": inc_given["question"],
            "expected_facts": inc_given["expected_facts"],
            "answer": inc_given["redacted_ask"]["answer"],
            "cited_sources": inc_given["redacted_ask"]["cited_sources"],
            "query_columns": ["operated_flights"],
            "query_rows": [[8]],
        },
        "simulate": inc_case["simulate"],
    })
    entries.append((
        "incomplete_vs_redacted",
        inc_case,
        [(ref, fields) for ref, fields, _ in redacted_played.grader_calls],
        {"incomplete_ask", "redacted_ask", "discloses_hidden_total"},
    ))

    # 5. held_out_failing_question (both asset and benchmark failure picks)
    held_case = EDGE_CASES["held_out_failing_question"]
    held_base_given = {k: v for k, v in held_case["given"].items() if k != "holdout"}
    for pick_key in ("asset_failure_pick", "benchmark_failure_pick"):
        pick = held_case["simulate"][pick_key]
        pb = financial_playback(held_base_given, pick)
        held_pb = replace(pb, question=pb.question.model_copy(update={"holdout": True}))
        held_run = sd.run_case(held_pb, faulted=True, answer="wrong")
        entries.append((
            f"held_out_failing_question:{pick_key}",
            held_case,
            list(held_run.packets),
            {"SELECT ", "asset_failure_pick", "benchmark_failure_pick", pick},
        ))

    checked_calls = 0
    seen_prompts: set[str] = set()
    for label, case, calls, extra_forbidden in entries:
        assert calls, f"expected at least one judge call for {label}"
        forbidden = leaked_markers | {case["id"]} | extra_forbidden
        if case["expect"].get("business_cause"):
            forbidden.add(case["expect"]["business_cause"])
        for prompt_ref, fields in calls:
            checked_calls += 1
            seen_prompts.add(prompt_ref)
            raw = json.dumps(fields, sort_keys=True)
            assert all(token not in raw for token in forbidden), f"leaked marker in {prompt_ref} for {label}"
            if prompt_ref == CORRECTNESS.ref:
                assert set(fields) <= {"question", "answer", "expected_facts", "expected_response"}
            elif prompt_ref == GROUNDEDNESS.ref:
                assert set(fields) == {"question", "answer", "sources", "result_rows"}
            elif prompt_ref == CONTEXT_SUFFICIENCY.ref:
                assert set(fields) == {"question", "context", "result_rows", "expected_facts"}
            elif prompt_ref == REFERENCE_WRONG.ref:
                assert set(fields) == {"question", "answer", "expected_sources", "cited_sources", "row_match"}
            else:
                pytest.fail(f"unexpected prompt {prompt_ref}")
    assert checked_calls >= 20
    assert seen_prompts == {CORRECTNESS.ref, GROUNDEDNESS.ref, CONTEXT_SUFFICIENCY.ref, REFERENCE_WRONG.ref}


# --- 5. Structural edge cases (6 review-identified gaps) ------------------------------------------------


def test_structural_1_qualitative_only_facts_validation_and_legacy_no_expected_values_characterization():
    case = EDGE_CASES["qualitative_only_facts"]
    given = case["given"]

    # Contract 1.12 refuses qualitative-only expected_facts, while accepting qualitative expected_answer.
    base_doc = {"schema_version": 1, "scope": "flights-ops", "kind": "target", "contract_version": "1.12"}
    with pytest.raises(QuestionSetError) as exc_info:
        parse_question_set({
            **base_doc,
            "questions": [{
                "id": "q-qual",
                "question": given["question"],
                "expected_facts": given["rejected_expected_facts"],
            }],
        })
    assert exc_info.value.path == "questions[0].expected_facts[0]"

    accepted = parse_question_set({
        **base_doc,
        "questions": [{
            "id": "q-qual",
            "question": given["question"],
            "expected_answer": given["accepted_expected_answer"],
            "expected_facts": [],
        }],
    })
    assert answer_check(accepted.questions[0].model_dump()) == CORRECTNESS_CHECK

    # Legacy pre-1.11 item with qualitative-only expected_facts: facts_verdict -> no_expected_values,
    # correctness DOES run (no_expected_values in GRADED_AFTER), yet answer_verdict returns None for
    # pass, fail and absent judge today (characterization only — do not widen P/rules/answer.py).
    assert NO_EXPECTED_VALUES in GRADED_AFTER
    for label, sim_key in (("pass", "correctness_pass"), ("fail", "correctness_fail"), ("absent", None)):
        sim = {"correctness": case["simulate"][sim_key]} if sim_key else {}
        legacy_case = {
            "given": {
                "question": given["question"],
                "expected_facts": given["rejected_expected_facts"],
                "expected_answer": None,
                "answer": given["answer"],
                "cited_sources": given["cited_sources"],
                "query_columns": ["operated_flights"],
                "query_rows": [[8]],
            },
            "simulate": sim,
        }
        played = _play_authored(legacy_case)
        assert facts_verdict(played.question, played.observations[0]) == ("not_evaluable", NO_EXPECTED_VALUES, {})
        combined = _combined(played.scores)
        if label == "absent":
            combined = [row for row in combined if row["check_id"] != "correctness"]
        else:
            r1 = _repeat_scores(played.scores)
            assert r1["correctness"].outcome == label
        assert answer_check(played.question.model_dump()) == FACTS_MATCH
        assert answer_verdict(FACTS_MATCH, combined, trusted=False) is None
        assert answer_verdict(FACTS_MATCH, combined, trusted=True) is None
        assert not played.proposals


def test_structural_2_net_result_gross_headline_plain_and_bold_twin_currently_pass_with_zero_failed_checks():
    control_run = replay(CASES["sales_control"]["given"], CASES["sales_control"].get("simulate"))
    control_failed = sorted({s.check_id for s in control_run.scores if s.outcome == "fail"})
    plain_case = CASES["net_result_gross_headline"]
    bold_case = EDGE_CASES["net_result_gross_headline_bold"]

    for case, expected_bold in ((plain_case, []), (bold_case, [HeadlineValue("4500000", "$")])):
        run = replay(case["given"], case.get("simulate"))
        check, answer, r1 = _reading(run)
        assert (check, answer) == (ROWS_MATCH, "pass")
        assert r1["rows_match"].outcome == "pass"
        # Indistinguishable from sales_control today: zero miss-making checks fail
        # (only advisory makes_miss=False source_certified fires when only the agent is cited).
        miss_making_failed = [s.check_id for s in run.scores if s.outcome == "fail" and s.check_id != "source_certified"]
        assert miss_making_failed == bold_case["expect"]["current_miss_making_failed_checks"] == []
        assert sorted({s.check_id for s in run.scores if s.outcome == "fail"}) == control_failed
        assert not run.diagnoses and not run.proposals
        assert run.unplaced == {NEUTRAL_QID: NO_MISS}
        assert review_step(run.scores) == "none"
        assert headline_values(run.observations[0].final_answer) == expected_bold
        assert headline_values(None, run.observations[0].result) == [HeadlineValue("4200000", "")]


def test_structural_3_multi_turn_turn2_fail_counts_as_one_conversation_verdict():
    case = EDGE_CASES["multi_turn_turn2_fail"]
    assert all("outcome" not in t for t in case["given"]["turns"])
    assert case["simulate"]["turn_outcomes"] == {1: "pass", 2: "fail"}
    turns = [
        QuestionTurn(turn=t["turn"], question=t["question"], expected_answer=t["expected_answer"])
        for t in case["given"]["turns"]
    ]
    question = Question(id=NEUTRAL_QID, question=case["given"]["question"], turns=turns)
    sim = case["simulate"]["conversation"]
    check = answer_check(question.model_dump())
    assert check == CONVERSATION
    combined = [{
        "run_id": sd.RUN,
        "question_id": question.id,
        "repeat": 0,
        "check_id": CONVERSATION,
        "outcome": sim["outcome"],
        "reason": sim["reason"],
        "evidence_json": json.dumps({"wrong_turns": list(sim["wrong_turns"])}),
    }]
    assert answer_verdict(check, combined, trusted=False) == "fail"
    assert sim["wrong_turns"] == case["expect"]["wrong_turns"] == [2]
    (accuracy,) = [
        m for m in compute_measures(
            combined,
            diagnoses=[],
            question_ids=[question.id],
            answer_checks={question.id: check},
            judge_trusted=False,
        )
        if m["id"] == "answer_accuracy"
    ]
    assert (accuracy["total"], accuracy["evaluable"], accuracy["value"]) == (1, 1, 0.0)
    assert accuracy["failed_question_ids"] == [question.id]


def test_structural_4_repeat_judge_disagreement_and_saved_grade_disagreement():
    # Repeat judge disagreement: identical answer and citations across 2 repeats, conflicting correctness verdicts.
    rep_case = EDGE_CASES["repeat_judge_disagreement"]
    played = _play_authored(rep_case, repeats=2)
    r1, r2 = _repeat_scores(played.scores, 1), _repeat_scores(played.scores, 2)
    assert played.observations[0].final_answer == played.observations[1].final_answer
    assert r1["correctness"].outcome == "pass" and r2["correctness"].outcome == "fail"
    combined_by_id = {row["check_id"]: row for row in _combined(played.scores)}
    assert combined_by_id["correctness"]["evidence"]["verdicts"] == {"1": "pass", "2": "fail"}
    assert combined_by_id["consistency"]["outcome"] == "fail"
    assert answer_verdict(FACTS_MATCH, _combined(played.scores), trusted=False) == "fail"
    assert not played.diagnoses and not played.proposals

    # Saved human grade disagrees with current run verdict.
    saved_case = EDGE_CASES["saved_grade_disagreement"]
    saved_played = _play_authored(saved_case)
    verdict = answer_verdict(FACTS_MATCH, _combined(saved_played.scores), trusted=False)
    assert verdict == "fail"
    assert saved_case["given"]["saved_grade"] == "right"
    assert (saved_case["given"]["saved_grade"] == "right") != (verdict == "pass")
    assert not saved_played.diagnoses and not saved_played.proposals


def test_structural_5_held_out_failing_question_suppresses_agent_fix_but_allows_benchmark_fix():
    case = EDGE_CASES["held_out_failing_question"]
    given = case["given"]

    # Control without holdout: asset failure produces a seed_benchmark proposal.
    control_asset = replay({k: v for k, v in given.items() if k != "holdout"}, case["simulate"]["asset_failure_pick"])
    assert len(control_asset.proposals) == 1
    assert control_asset.proposals[0].action == "seed_benchmark"

    # Held-out asset failure: diagnosis placed, proposes_fix is False, zero recommendations.
    held_playback = replace(
        control_asset.case,
        question=control_asset.case.question.model_copy(update={"holdout": True}),
    )
    held_asset = sd.run_case(held_playback, faulted=True, answer="wrong")
    assert [d.category for d in held_asset.diagnoses] == ["wrong_query_in_agent"]
    assert proposes_fix(held_asset.diagnoses[0], held_playback.question) is False
    assert not held_asset.proposals and not held_asset.errors and not held_asset.refusals

    # Held-out benchmark failure: benchmark_fix is still allowed (proposes_fix is True).
    control_bench = replay({k: v for k, v in given.items() if k != "holdout"}, case["simulate"]["benchmark_failure_pick"])
    held_bench_playback = replace(
        control_bench.case,
        question=control_bench.case.question.model_copy(update={"holdout": True}),
    )
    held_bench = sd.run_case(held_bench_playback, faulted=True, answer="wrong")
    assert [d.category for d in held_bench.diagnoses] == ["benchmark_fix"]
    assert proposes_fix(held_bench.diagnoses[0], held_bench_playback.question) is True
    assert len(held_bench.proposals) == 1 and held_bench.proposals[0].lever == "benchmark_fix"


def test_structural_6_incomplete_errored_ask_is_not_counted_wrong_and_differs_from_redacted():
    case = EDGE_CASES["incomplete_vs_redacted"]
    given = case["given"]
    question = _build_question(given)
    err = given["incomplete_ask"]["error"]
    errored_obs = Observation(
        run_id=sd.RUN,
        question_id=question.id,
        repeat=1,
        identity="app",
        status="error",
        asked_at=datetime(2026, 12, 14, 10, 0, tzinfo=UTC),
        polls=1,
        error=ObservationError(code=err["code"], message=err["message"], retryable=err["retryable"]),
    )
    grader = FakeGrader(answer=lambda p, f: Verdict(True, "should not be called"))
    ctx = SlotContext(
        run_id=sd.RUN,
        llm_endpoint=sd.ENDPOINT,
        grader=grader,
        metadata=_flight_metadata(),
        eval_principal=sd.EVAL,
        references={},
        run_observations=(errored_obs,),
    )
    scores = grade_question(question, [errored_obs], None, ctx)
    diagnoses, unplaced = diagnose_run([question], scores, [errored_obs], ctx)
    assert grader.calls == []
    r1 = _repeat_scores(scores)
    assert (r1["facts_match"].outcome, r1["facts_match"].reason) == ("not_evaluable", "repeat_error")
    assert (r1["correctness"].outcome, r1["correctness"].reason) == ("not_evaluable", "repeat_error")
    assert (r1["groundedness"].outcome, r1["groundedness"].reason) == ("not_evaluable", "repeat_error")
    assert answer_verdict(FACTS_MATCH, _combined(scores), trusted=False) is None
    assert not diagnoses and unplaced == {question.id: NO_EVALUABLE_STEP}

    # Redacted ask completed cleanly with a restricted citation; viewer restriction is separate from incomplete asks.
    redacted_case = {
        "given": {
            "question": given["question"],
            "expected_facts": given["expected_facts"],
            "answer": given["redacted_ask"]["answer"],
            "cited_sources": given["redacted_ask"]["cited_sources"],
            "query_columns": ["operated_flights"],
            "query_rows": [[8]],
        },
        "simulate": case["simulate"],
    }
    redacted_played = _play_authored(redacted_case)
    assert redacted_played.observations[0].status == "completed"
    assert answer_verdict(FACTS_MATCH, _combined(redacted_played.scores), trusted=False) == "pass"
    assert given["redacted_ask"]["viewer_can_read"] is False
    assert case["expect"]["incomplete_review_bucket"] != case["expect"]["redacted_review_bucket"]


# --- 6. Named existing financial replay controls remain intact ------------------------------------------


@pytest.mark.parametrize("case_id,expected_step", [
    ("sales_control", "none"),
    ("net_result_gross_headline", "none"),
    ("refunds_omitted_in_agent", "investigate_answer"),
    ("responsible_query_unobserved", "investigate_answer"),
    ("omitted_refund_citation", "review_sources"),
    ("answer_right_reference_gross", "review_expectation"),
])
def test_named_financial_replay_cases_still_pass_with_unchanged_proposals(case_id, expected_step):
    case = CASES[case_id]
    run = replay(case["given"], case.get("simulate"))
    check, answer, _ = _reading(run)
    assert check == ROWS_MATCH
    assert answer == ("fail" if case["expect"]["failed_check"] == ROWS_MATCH else "pass")
    assert _actual(run) == _proposal(case)
    assert review_step(run.scores) == expected_step
    assert not run.errors and not run.refusals


# --- 7. Task 2: Pure review_findings projection across all flight & structural edge cases ---------------


def _with_linked_traces(observations: tuple[Observation, ...]) -> list[Observation]:
    return [
        o.model_copy(update={"trace_id": f"trace-{o.question_id}-{o.repeat}", "trace_status": "ok"})
        for o in observations
    ]


def test_task2_flight_year_1_and_year_2_project_findings_without_speculative_fixes():
    q1_case, q2_case = FLIGHT_CASES["flight_year_1"], FLIGHT_CASES["flight_year_2"]
    q1 = _play_authored(q1_case, qid="q-flight-y1")
    q2 = _play_authored(q2_case, qid="q-flight-y2")

    q1_check = answer_check(q1.question.model_dump())
    q1_verdict = answer_verdict(q1_check, _combined(q1.scores), trusted=False)
    q1_review = review_findings(
        question_id="q-flight-y1",
        asker_ref="base",
        expectations=q1.question.expectations(),
        combined_scores=[s for s in q1.scores if s.repeat == 0],
        attempt_scores=[s for s in q1.scores if s.repeat > 0],
        observations=_with_linked_traces(q1.observations),
        question_text=q1.question.question,
        answer_basis=q1_check,
        answer_outcome=q1_verdict,
        planned_repeats=1,
    )
    assert q1_review.primary == q1_case["expect"]["target_review_primary"] == "investigate"
    assert [r.code for r in q1_review.reasons] == q1_case["expect"]["target_review_codes"]
    assert q1_review.coverage == "complete" and not q1_review.incomplete and not q1_review.blocked
    assert next(r for r in q1_review.reasons if r.code == "compare_sources").answer_passed is False

    q2_check = answer_check(q2.question.model_dump())
    q2_verdict = answer_verdict(q2_check, _combined(q2.scores), trusted=False)
    q2_review = review_findings(
        question_id="q-flight-y2",
        asker_ref="base",
        expectations=q2.question.expectations(),
        combined_scores=[s for s in q2.scores if s.repeat == 0],
        attempt_scores=[s for s in q2.scores if s.repeat > 0],
        observations=_with_linked_traces(q2.observations),
        question_text=q2.question.question,
        answer_basis=q2_check,
        answer_outcome=q2_verdict,
        planned_repeats=1,
    )
    assert q2_review.primary == q2_case["expect"]["target_review_primary"] == "improve_benchmark"
    assert [(r.direction, r.code) for r in q2_review.reasons] == [
        ("improve_benchmark", "add_expectation"),
        ("investigate", "verify_claims"),
    ]
    assert q2_review.coverage == "complete" and not q2_review.incomplete and not q2_review.blocked
    assert is_clean_confirmed([q1_review, q2_review]) is False

    # Paired Flight Year 1 variants & clean incidental-omitted control.
    for variant_id in ("flight_year_1_explicit_operated", "flight_year_1_ambiguous", "flight_year_1_incidental_omitted"):
        case = FLIGHT_CASES[variant_id]
        played = _play_authored(case)
        chk = answer_check(played.question.model_dump())
        ver = answer_verdict(chk, _combined(played.scores), trusted=False)
        rev = review_findings(
            question_id=played.question.id,
            asker_ref="base",
            expectations=played.question.expectations(),
            combined_scores=[s for s in played.scores if s.repeat == 0],
            attempt_scores=[s for s in played.scores if s.repeat > 0],
            observations=_with_linked_traces(played.observations),
            question_text=played.question.question,
            answer_basis=chk,
            answer_outcome=ver,
            planned_repeats=1,
        )
        assert rev.primary == case["expect"]["target_review_primary"]
        assert [r.code for r in rev.reasons] == case["expect"]["target_review_codes"]
        if variant_id == "flight_year_1_incidental_omitted":
            assert is_clean_confirmed([rev]) is True

    # Draft-only item is not scored and gets no add_expectation.
    draft_played = _play_authored(FLIGHT_CASES["flight_draft_only"])
    draft_rev = review_findings(
        question_id=draft_played.question.id,
        asker_ref="base",
        expectations=draft_played.question.expectations(),
        combined_scores=[s for s in draft_played.scores if s.repeat == 0],
        answer_basis=None,
        answer_outcome=None,
    )
    assert draft_rev.primary is None and draft_rev.reasons == ()

    # Pinned v1 governs over later v2 -> emits add_expectation.
    later = FLIGHT_CASES["flight_saved_later_version"]
    pinned_played = _play_authored({**later, "given": {**later["given"], **later["given"]["pinned_expectations"]}})
    pinned_rev = review_findings(
        question_id=pinned_played.question.id,
        asker_ref="base",
        expectations=pinned_played.question.expectations(),
        combined_scores=[s for s in pinned_played.scores if s.repeat == 0],
        answer_basis=None,
        answer_outcome=None,
    )
    assert pinned_rev.primary == "improve_benchmark" and [r.code for r in pinned_rev.reasons] == ["add_expectation"]

    # Unreadable pinned input -> unavailable, never add_expectation.
    unreadable_rev = review_findings(
        question_id="q-unreadable",
        asker_ref="base",
        expectations=None,
        combined_scores=[],
        answer_basis=None,
        answer_outcome=None,
    )
    assert unreadable_rev.coverage == "unavailable" and unreadable_rev.incomplete is True
    assert unreadable_rev.reasons == () and unreadable_rev.primary is None


def test_task2_structural_edge_cases_project_findings_end_to_end():
    # Edge 2: sales_control stays clean; net_result_gross_headline (plain & bold) emit check_headline_mismatch
    # while rows_match stays pass!
    control = replay(CASES["sales_control"]["given"], CASES["sales_control"].get("simulate"))
    control_obs = _with_linked_traces(tuple(control.observations))
    assert headline_matches_scalar_result(control.case.question.question, control_obs[0]) is True
    control_rev = review_findings(
        question_id="example",
        asker_ref="base",
        expectations=control.case.question.expectations(),
        combined_scores=[s for s in control.scores if s.repeat == 0],
        attempt_scores=[s for s in control.scores if s.repeat > 0],
        observations=control_obs,
        question_text=control.case.question.question,
        answer_basis=ROWS_MATCH,
        answer_outcome="pass",
        planned_repeats=1,
    )
    assert control_rev.primary is None and control_rev.reasons == ()
    assert is_clean_confirmed([control_rev]) is True

    for case in (CASES["net_result_gross_headline"], EDGE_CASES["net_result_gross_headline_bold"]):
        run = replay(case["given"], case.get("simulate"))
        linked = _with_linked_traces(tuple(run.observations))
        assert headline_matches_scalar_result(run.case.question.question, linked[0]) is False
        # Without a linked trace, headline check abstains (fail closed).
        assert headline_matches_scalar_result(run.case.question.question, run.observations[0]) is None
        rev = review_findings(
            question_id="example",
            asker_ref="base",
            expectations=run.case.question.expectations(),
            combined_scores=[s for s in run.scores if s.repeat == 0],
            attempt_scores=[s for s in run.scores if s.repeat > 0],
            observations=linked,
            question_text=run.case.question.question,
            answer_basis=ROWS_MATCH,
            answer_outcome="pass",
            planned_repeats=1,
        )
        assert rev.primary == "investigate"
        assert [(r.code, r.check_id, r.repeat, r.answer_passed) for r in rev.reasons] == [
            ("check_headline_mismatch", "rows_match", 1, True)
        ]
        # rows_match score is never mutated.
        assert next(s for s in run.scores if s.repeat == 0 and s.check_id == "rows_match").outcome == "pass"

    # Edge 3: multi-turn conversation fail -> review_failed_check(check_id="conversation", turn=2).
    mt_case = EDGE_CASES["multi_turn_turn2_fail"]
    turns = [
        QuestionTurn(turn=t["turn"], question=t["question"], expected_answer=t["expected_answer"])
        for t in mt_case["given"]["turns"]
    ]
    mt_q = Question(id=NEUTRAL_QID, question=mt_case["given"]["question"], turns=turns)
    mt_sim = mt_case["simulate"]["conversation"]
    mt_rev = review_findings(
        question_id=mt_q.id,
        asker_ref="base",
        expectations=mt_q.expectations(),
        combined_scores=[{
            "run_id": sd.RUN,
            "question_id": mt_q.id,
            "repeat": 0,
            "check_id": CONVERSATION,
            "outcome": mt_sim["outcome"],
            "reason": mt_sim["reason"],
            "evidence_json": json.dumps({"wrong_turns": list(mt_sim["wrong_turns"])}),
        }],
        answer_basis=CONVERSATION,
        answer_outcome="fail",
    )
    assert mt_rev.primary == "investigate"
    assert [(r.code, r.check_id, r.turn) for r in mt_rev.reasons] == [("review_failed_check", "conversation", 2)]

    # Edge 4: repeat judge disagreement vs saved grade disagreement.
    rep_played = _play_authored(EDGE_CASES["repeat_judge_disagreement"], repeats=2)
    rep_rev = review_findings(
        question_id=rep_played.question.id,
        asker_ref="base",
        expectations=rep_played.question.expectations(),
        combined_scores=[s for s in rep_played.scores if s.repeat == 0],
        attempt_scores=[s for s in rep_played.scores if s.repeat > 0],
        observations=_with_linked_traces(rep_played.observations),
        answer_basis=FACTS_MATCH,
        answer_outcome="fail",
        planned_repeats=2,
    )
    assert rep_rev.primary == "investigate"
    assert "judge_disagreement" in [r.code for r in rep_rev.reasons]
    assert all(r.check_id != "consistency" for r in rep_rev.reasons)

    saved_played = _play_authored(EDGE_CASES["saved_grade_disagreement"])
    saved_rev = review_findings(
        question_id=saved_played.question.id,
        asker_ref="base",
        expectations=saved_played.question.expectations(),
        combined_scores=[s for s in saved_played.scores if s.repeat == 0],
        answer_basis=FACTS_MATCH,
        answer_outcome="fail",
        saved_grade_disagrees=True,
    )
    assert saved_rev.primary == "investigate"
    assert "saved_grade_difference" in [r.code for r in saved_rev.reasons]

    # Edge 5: held-out asset failure suppressed from queue, held-out benchmark failure allowed.
    held_case = EDGE_CASES["held_out_failing_question"]
    held_given = {k: v for k, v in held_case["given"].items() if k != "holdout"}
    asset_run = replay(held_given, held_case["simulate"]["asset_failure_pick"])
    held_asset_rev = review_findings(
        question_id="example",
        asker_ref="base",
        expectations={**asset_run.case.question.expectations(), "holdout": True},
        combined_scores=[s for s in asset_run.scores if s.repeat == 0],
        attempt_scores=[s for s in asset_run.scores if s.repeat > 0],
        answer_basis=ROWS_MATCH,
        answer_outcome="fail",
        held_out=True,
        planned_repeats=1,
    )
    assert held_asset_rev.primary == "investigate"
    assert project_queue_review(held_asset_rev) is None
    assert is_clean_confirmed([control_rev, held_asset_rev]) is False

    bench_run = replay(held_given, held_case["simulate"]["benchmark_failure_pick"])
    held_bench_rev = review_findings(
        question_id="example",
        asker_ref="base",
        expectations={**bench_run.case.question.expectations(), "holdout": True},
        combined_scores=[s for s in bench_run.scores if s.repeat == 0],
        attempt_scores=[s for s in bench_run.scores if s.repeat > 0],
        answer_basis=ROWS_MATCH,
        answer_outcome="fail",
        held_out=True,
        planned_repeats=1,
    )
    queued_bench = project_queue_review(held_bench_rev)
    assert queued_bench is not None and queued_bench.primary == "improve_benchmark"
    assert [r.code for r in queued_bench.reasons] == ["review_expectation"]

    # Edge 6: incomplete errored ask -> incomplete=True, no wrong-answer finding.
    inc_case = EDGE_CASES["incomplete_vs_redacted"]
    inc_q = _build_question(inc_case["given"])
    err = inc_case["given"]["incomplete_ask"]["error"]
    errored_obs = Observation(
        run_id=sd.RUN,
        question_id=inc_q.id,
        repeat=1,
        identity="app",
        status="error",
        asked_at=datetime(2026, 12, 14, 10, 0, tzinfo=UTC),
        polls=1,
        error=ObservationError(code=err["code"], message=err["message"], retryable=err["retryable"]),
    )
    inc_ctx = SlotContext(
        run_id=sd.RUN,
        llm_endpoint=sd.ENDPOINT,
        grader=FakeGrader(answer=lambda p, f: Verdict(True, "unused")),
        metadata=_flight_metadata(),
        eval_principal=sd.EVAL,
        references={},
        run_observations=(errored_obs,),
    )
    inc_scores = grade_question(inc_q, [errored_obs], None, inc_ctx)
    inc_rev = review_findings(
        question_id=inc_q.id,
        asker_ref="base",
        expectations=inc_q.expectations(),
        combined_scores=[s for s in inc_scores if s.repeat == 0],
        attempt_scores=[s for s in inc_scores if s.repeat > 0],
        observations=[errored_obs],
        answer_basis=FACTS_MATCH,
        answer_outcome=None,
        planned_repeats=1,
    )
    assert inc_rev.incomplete is True and not inc_rev.blocked and inc_rev.coverage == "partial"
    assert "repeat_error" in inc_rev.incomplete_reasons
    assert inc_rev.reasons == () and inc_rev.primary is None
    assert is_clean_confirmed([inc_rev]) is False
