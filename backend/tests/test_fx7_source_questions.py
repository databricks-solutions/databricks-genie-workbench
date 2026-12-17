"""FX-7 (api, Recommendation.source_questions): a fix carries its source questions' own text and their run's ID and
start; a withheld fix carries none, and keeps its question IDs. Stubs stand in for the recommendation: the functions read
expected_effect, run_id, source_questions and model_copy. Synthetic data only."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

from backend.models import SourceQuestion
from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_results as results

START = datetime(2026, 12, 6, 14, 2, tzinfo=timezone.utc)


class Rec(SimpleNamespace):
    def model_copy(self, update: dict) -> "Rec":
        return Rec(**{**vars(self), **update})


def _rec(question_ids: list[str], run_id: str = "run-1") -> Rec:
    return Rec(run_id=run_id, expected_effect={"schema_version": 1, "question_ids": question_ids},
               source_questions=[], verification=None)


QUESTIONS = [{"question_id": "q-1", "question": "Which region sold the most in Q3?"},
             {"question_id": "q-2", "question": "What was refund volume last month?"}]


def test_each_source_question_carries_its_own_text_and_its_run():
    [rec] = results.with_source_questions([_rec(["q-1", "q-2"])], QUESTIONS, START)
    assert rec.source_questions == [
        SourceQuestion(question_id="q-1", text="Which region sold the most in Q3?", run_id="run-1", run_started_at=START),
        SourceQuestion(question_id="q-2", text="What was refund volume last month?", run_id="run-1", run_started_at=START),
    ]
    assert rec.expected_effect["question_ids"] == ["q-1", "q-2"]


def test_a_question_the_run_no_longer_has_is_absent_and_an_unknown_start_is_null():
    [rec] = results.with_source_questions([_rec(["q-1", "q-gone"])], QUESTIONS, None)
    assert [q.question_id for q in rec.source_questions] == ["q-1"]
    assert rec.source_questions[0].run_started_at is None


def test_a_withheld_fix_carries_no_question_text_and_keeps_its_ids():
    rec = results.with_source_questions([_rec(["q-1", "q-2"])], QUESTIONS, START)[0]
    shown = redaction._shown_recommendation(rec, {"q-2"})
    assert shown.source_questions == []
    assert shown.expected_effect["question_ids"] == ["q-1", "q-2"]
    assert shown.proposed_content == redaction.WITHHELD_ARTIFACT


def test_a_fix_whose_questions_are_all_visible_keeps_its_texts():
    rec = results.with_source_questions([_rec(["q-1"])], QUESTIONS, START)[0]
    assert redaction._shown_recommendation(rec, {"q-1"}) is rec
    # A partial read with no confirmed visible question is not an all-clear.
    assert redaction._shown_recommendation(rec, set()).source_questions == []
