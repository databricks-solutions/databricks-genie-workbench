"""The "is the reference wrong?" check (§6.5 step 4).

Synthetic data only. No test calls a model: the check runs on FakeGrader, and its judge on the
recording ``make_judge`` stand-in from the WI-M2-06 tests.
"""

import dataclasses
from datetime import datetime, timezone

from types import SimpleNamespace

import pytest
from mlflow.entities import Feedback

from genie_one_eval.contracts.observation import Citation, Column, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, GraderError, Judge, Verdict, judge_verdict
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.prompts import PICK_PROMPTS, REFERENCE_WRONG, REFERENCE_WRONG_CHOICES, REFERENCE_WRONG_V2
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.scorers.reference_wrong import reference_wrong

from .test_wi_m2_06_prompts import drift
from .test_wi_m2_06_sources_and_graders import _W, made  # noqa: F401 (made is a fixture)

RUN = "77777777-2222-4333-8444-555555555555"
REVENUE = "main.finance.revenue"
MV_REVENUE = "main.finance.mv_revenue"
PAGE = "00000000-0000-4000-8000-000000000107"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
UPDATED = datetime(2026, 10, 1, 8, 30, tzinfo=timezone.utc)
PAGE_CHANGED = datetime(2026, 9, 12, 14, 0, tzinfo=timezone.utc)
COLUMNS = [{"name": "net_revenue", "type_text": "DECIMAL(12,2)"}]

# v2 (architect): the sixth pick reference_right; none_of_these is only "can't tell".
PINNED = {("reference_wrong", 2): "7b72e2213a9c65add23e421a60f064d5d7c1f10c2d84fa2e3d74a33d86053f26",
          # v3: the judge's text, with make_judge's {{ inputs }} field; calibration reopens.
          ("reference_wrong", 3): "0f5f88cf715344e0f793975b22411fcbb0cf49792712d2c59b23b9af62b03914",
          # v4 (JR-1 P1-6): the judge's text with the untrusted-data frame before {{ inputs }}.
          ("reference_wrong", 4): "3c6fcf49d6806c530cc520e2aa6c0f9f7fda25bbee9f06ee7f3a5e2819e531cc",
          # v5 (JR-2 fence): the judge's text with its own frame (<answer>, <cited_sources>, <row_match>).
          ("reference_wrong", 5): "c0f77650c4bab95ca4ce48b179623164bf53788375367dbcdbc858ac91a0c53b"}


def _obs(value="3900000.00", repeat=1, status="completed", sql="SELECT sum(net) FROM main.finance.revenue"):
    items = [QueryItem(item_id="i1", sql=sql)] if sql else []
    result = [QueryResult(item_id="i1", columns=[Column(name="net", type_text="DECIMAL(12,2)")], row_count=1,
                          rows_sample=[[value]], rows_hash="h")] if sql else []
    return Observation(
        run_id=RUN, question_id="q1", repeat=repeat, identity="app", status=status, asked_at=AT, polls=3,
        final_answer=f"Net revenue last quarter was **${value}**.", query_items=items, result=result,
        citations=[Citation(kind=k, ref=r, label=r, url=f"https://workspace.example.com/x/{r}")
                   for k, r in (("table_or_metric_view", REVENUE), ("page", PAGE), ("query_result", "918374"))],
    )


def _q(**kw):
    kw.setdefault("reference_sql", "SELECT sum(net) FROM main.finance.mv_revenue")
    kw.setdefault("expected_sources", [{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    return Question(id="q1", question="What was net revenue last quarter?", **kw)


class _Audit:
    def __init__(self, changed=PAGE_CHANGED, raises=None):
        self.changed, self.raises, self.calls = changed, raises, []

    def page_changed_at(self, page_id):
        self.calls.append(page_id)
        if self.raises:
            raise self.raises
        return self.changed


def _ctx(grader=None, reference=ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]]), endpoint="databricks-x",
         audit=None):
    metadata = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", "Orders net of refunds", UPDATED)})
    return SlotContext(run_id=RUN, llm_endpoint=endpoint, grader=grader, metadata=metadata,
                       references={"q1": reference}, page_audit=audit if audit is not None else _Audit())


def _pick(choice, rationale="the reference sums gross sales"):
    return FakeGrader(answer=lambda prompt, fields: Verdict(False, rationale, pick=choice))


# --- AC-WI-M2-07.1: it runs only when rows_match fails -----------------------------------


def test_wi_m2_07_matching_rows_make_no_grader_call_and_write_not_evaluable():
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q(), [_obs("3900000.00")], _ctx(grader))
    assert grader.calls == []
    assert (s.outcome, s.reason, s.check_id, s.grader_ref) == ("not_evaluable", "rows_matched", "reference_wrong",
                                                               "reference_wrong@5")


@pytest.mark.parametrize("obs, reason", [(_obs(status="error"), "repeat_error")])
def test_wi_m2_07_a_row_check_that_cant_decide_makes_no_grader_call(obs, reason):
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q(), [obs], _ctx(grader))
    assert grader.calls == [] and (s.outcome, s.reason) == ("not_evaluable", reason)


def test_wi_m2_07_a_no_sql_fail_has_no_answer_rows_to_judge_and_makes_no_grader_call():
    """Diagnosis 1.8: rows_match fails no_sql, but there's no answer SQL to set against the reference."""
    grader = _pick("reference_wrong")
    (s,) = reference_wrong(_q(), [_obs(sql=None)], _ctx(grader))
    assert grader.calls == []
    assert (s.outcome, s.reason, s.evidence.get("rows_match")) == ("not_evaluable", "no_answer_sql", "no_sql")


# --- AC-WI-M2-07.2: one call, structured fields only, exactly one pick ---------------------


def test_wi_m2_07_disagreeing_rows_make_one_call_with_the_structured_fields_only():
    grader = _pick("genie_one_correct")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(grader))
    ((ref, fields, run_id),) = grader.calls
    assert (ref, run_id) == ("reference_wrong@5", RUN)
    assert set(fields) == {"question", "answer", "cited_sources", "expected_sources", "row_match"}
    assert fields["question"] == "What was net revenue last quarter?"
    assert fields["answer"] == "Net revenue last quarter was **$4100000.00**."
    # Each cited source with its update time; the answer's own query result isn't a source.
    assert fields["cited_sources"] == [
        {"kind": "table_or_metric_view", "ref": REVENUE, "updated_at": UPDATED.isoformat()},
        {"kind": "page", "ref": PAGE, "updated_at": PAGE_CHANGED.isoformat()},
    ]
    assert fields["expected_sources"] == [{"kind": "table_or_metric_view", "ref": MV_REVENUE}]
    assert (fields["row_match"]["outcome"], fields["row_match"]["reason"]) == ("fail", "rows_differ")
    assert s.outcome == "pass"  # JUDGE-1: genie_one_correct isn't a reference_wrong pick


def test_wi_m2_07_no_free_text_from_the_question_set_reaches_any_field():
    # The question carries free text the grader must never see: its expected facts and
    # key terms. The question field is the question alone, and no field carries that text.
    q = _q(expected_facts=["Net revenue was $3.9M (FACT-MARKER-1)"], key_terms=["TERM-MARKER-2"])
    grader = _pick("genie_one_correct")
    reference_wrong(q, [_obs("4100000.00")], _ctx(grader))
    ((_, fields, _),) = grader.calls
    assert fields["question"] == "What was net revenue last quarter?"
    assert "MARKER" not in repr(fields)


def test_wi_m2_07_an_unreadable_source_time_is_null_not_a_failure():
    grader = _pick("neither")
    ctx = dataclasses.replace(_ctx(grader, audit=_Audit(raises=PermissionError("system.access.audit"))),
                              metadata=FakeMetadataReader(no_browse=True))
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], ctx)
    assert [c["updated_at"] for c in grader.calls[0][1]["cited_sources"]] == [None, None]
    assert s.outcome == "pass"  # JUDGE-1: a neither pick isn't a reference_wrong one


@pytest.mark.parametrize("pick", [None, "maybe", "reference_wrong, neither", "REFERENCE-WRONG"])
def test_wi_m2_07_any_pick_outside_the_six_is_a_grader_error(pick):
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick(pick)))
    assert (s.outcome, s.reason, s.evidence["prompt"]) == ("not_evaluable", "grader_error", "reference_wrong@5")
    assert "pick" not in s.evidence


@pytest.mark.parametrize("choice", REFERENCE_WRONG_CHOICES)
def test_wi_m2_07_each_of_the_six_picks_is_a_verdict(choice):
    assert len(REFERENCE_WRONG_CHOICES) == 6
    v = judge_verdict(REFERENCE_WRONG, Feedback(name="reference_wrong", value=choice, rationale="r"))
    assert (v.pick, v.rationale) == (choice, "r")


@pytest.mark.parametrize("value", ["", "maybe", ["reference_wrong", "neither"], "reference_wrong neither", "yes", 1])
def test_wi_m2_07_an_answer_that_isnt_exactly_one_pick_is_a_grader_error(value):
    with pytest.raises(GraderError):
        judge_verdict(REFERENCE_WRONG, SimpleNamespace(value=value, rationale="r", error=None))


def test_wi_m2_07_the_judge_answers_a_pick_through_the_same_route(made):  # noqa: F811
    made.reply = Feedback(name="reference_wrong", value="both_right", rationale="the question allows either grouping")
    v, _ = Judge(_W, "databricks-claude-sonnet-4-5", fake_registry()).ask(REFERENCE_WRONG, {"q": 1}, run_id=RUN)
    assert v == Verdict(False, "the question allows either grouping", pick="both_right")
    assert made.builds[0]["instructions"] == REFERENCE_WRONG.text and "{{ inputs }}" in REFERENCE_WRONG.text


def test_wi_m2_07_a_judge_error_is_a_grader_error(made):  # noqa: F811
    made.reply = Feedback(name="reference_wrong", error=Exception("provider text"))
    with pytest.raises(GraderError) as e:
        Judge(_W, "databricks-x", fake_registry()).ask(REFERENCE_WRONG, {}, run_id=RUN)
    assert "provider text" not in str(e.value)


# --- AC-WI-M2-07.3: stored with the pick (JUDGE-1: a reference_wrong pick fails, any other passes) -----------


def test_wi_m2_07_a_reference_wrong_pick_is_stored_as_a_fail_with_the_pick_in_the_evidence():
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick("reference_wrong")))
    assert (s.outcome, s.reason, s.grader_kind, s.grader_ref) == ("fail", None, "ai", "reference_wrong@5")
    assert s.evidence["pick"] == "reference_wrong"
    assert s.evidence["rationale"] == "the reference sums gross sales"
    assert s.evidence["prompt_hash"] == REFERENCE_WRONG.sha256 and s.evidence["rows_match"] == "rows_differ"


def test_wi_m2_07_in_a_full_grade_the_combined_verdict_is_the_picks_outcome():
    rows = grade_question(_q(), [_obs("4100000.00", 1), _obs("4100000.00", 2)], None, _ctx(_pick("neither")))
    mine = {s.repeat: s for s in rows if s.check_id == "reference_wrong"}
    assert {r: s.outcome for r, s in mine.items()} == {1: "pass", 2: "pass", 0: "pass"}
    assert [mine[r].evidence["pick"] for r in (1, 2)] == ["neither", "neither"]


# --- AC-WI-M2-07.4: reference failed, grader error, and the pinned prompt ------------------


def test_wi_m2_07_a_failed_reference_is_not_evaluable_with_the_recorded_error():
    grader = _pick("reference_wrong")
    failed = ReferenceResult(error="[UNRESOLVED_COLUMN] net_rev cannot be resolved")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(grader, reference=failed))
    assert grader.calls == []
    assert (s.outcome, s.reason) == ("not_evaluable", "reference_failed")
    assert s.evidence == {"error": "[UNRESOLVED_COLUMN] net_rev cannot be resolved"}


def test_wi_m2_07_a_reference_that_never_ran_or_cant_read_is_not_evaluable():
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick("neither"), reference=None))
    assert (s.reason, s.evidence["error"]) == ("reference_failed", "reference query was not run")
    no_access = ReferenceResult(error="denied", no_access=True, object="main.finance")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick("neither"), reference=no_access))
    assert (s.outcome, s.reason, s.evidence["object"]) == ("not_evaluable", "reference_no_access", "main.finance")


def test_wi_m2_07_a_grader_error_or_no_endpoint_is_not_evaluable_with_the_reason():
    def fails(prompt, fields):
        raise GraderError("TimeoutError: no verdict after 2 attempts")

    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(FakeGrader(answer=fails)))
    assert (s.outcome, s.reason, s.evidence["error"]) == ("not_evaluable", "grader_error",
                                                          "TimeoutError: no verdict after 2 attempts")
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick("neither"), endpoint=None))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_llm_endpoint")


def test_wi_m2_07_the_reference_wrong_prompt_matches_its_pinned_hash():
    assert drift(PICK_PROMPTS, PINNED) == []
    assert REFERENCE_WRONG.ref == "reference_wrong@5" and REFERENCE_WRONG_V2.ref == "reference_wrong@2"
    assert REFERENCE_WRONG.choices == REFERENCE_WRONG_V2.choices == (
        "genie_one_correct", "reference_wrong", "reference_right", "both_right", "neither", "none_of_these")
    # none_of_these means only "can't tell": the reference-right case has its own pick.
    assert "- none_of_these: the fields can't decide.\n" in REFERENCE_WRONG.text
    assert REFERENCE_WRONG.text.split("- reference_right:")[1].split("\n")[0] == (
        " the reference is right for the question and the answer is wrong.")
    edited = dataclasses.replace(REFERENCE_WRONG, text=REFERENCE_WRONG.text + " Be strict.")
    assert drift((edited,), PINNED) == ["reference_wrong@5: the text changed without a version bump"]


def test_wi_m2_07_a_reference_right_pick_is_stored_as_a_pass_and_isnt_a_reference_wrong():
    (s,) = reference_wrong(_q(), [_obs("4100000.00")], _ctx(_pick("reference_right")))
    assert (s.outcome, s.grader_ref) == ("pass", "reference_wrong@5")
    assert s.evidence["pick"] == "reference_right"
