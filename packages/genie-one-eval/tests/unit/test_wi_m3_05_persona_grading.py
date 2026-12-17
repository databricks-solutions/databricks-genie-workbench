"""WI-M3-05 at 5.2, step 2 (uc 1.41): grading and diagnosis read each persona as its own group.

``grade_by_persona`` grades a question's observations once per persona and stamps each row with its persona, so a
combined verdict never mixes a persona's repeats with the base's. ``diagnose_run`` makes one diagnosis per question and
persona, from that persona's rows only. A null persona is base's. Synthetic data only.
"""

from datetime import UTC, datetime

from genie_one_eval import scorers
from genie_one_eval.attribution import rules
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score

RUN = "00000000-0000-4000-8000-0000000000d4"
NOW = datetime(2026, 12, 3, 9, 0, tzinfo=UTC)
QUESTION = Question.model_validate({"id": "q-synthetic-1", "question": "Synthetic question?"})  # no expected assets here


def _obs(persona, repeat=1):
    return Observation(run_id=RUN, question_id="q-synthetic-1", repeat=repeat, identity="app", status="completed",
                       final_answer="a", asked_at=NOW, completed_at=NOW, polls=1, persona=persona)


def test_uc_1_41_grade_by_persona_grades_each_persona_alone_and_stamps_its_rows(monkeypatch):
    seen = []

    def fake_grade_question(question, observations, reference, ctx=None, slots=None):
        seen.append(sorted({o.persona or "base" for o in observations}))
        return [Score(run_id=RUN, question_id="q-synthetic-1", repeat=o.repeat, check_id="rows_match", outcome="pass",
                      grader_ref="exact.rows_match@1") for o in observations]

    monkeypatch.setattr(scorers, "grade_question", fake_grade_question)
    rows = scorers.grade_by_persona(QUESTION, [_obs(None), _obs("analyst"), _obs("base", 2)], None)
    assert seen == [["base"], ["analyst"]]  # each persona is its own group, a null persona is base
    checks = [r for r in rows if r.check_id != "persona_outcome"]
    assert sorted((r.persona, r.repeat) for r in checks) == [("analyst", 1), ("base", 1), ("base", 2)]
    # L5 (benchmark 1.68): a persona with no access record gets no expectation: its outcome is not evaluable, never a guess
    (outcome,) = [r for r in rows if r.check_id == "persona_outcome"]
    assert (outcome.persona, outcome.outcome, outcome.reason) == ("analyst", "not_evaluable", "access_unknown")


def test_uc_1_41_diagnose_run_makes_one_diagnosis_per_persona_from_its_own_rows(monkeypatch):
    def fake_diagnose(question, scores, observations, ctx=None, *, unchecked_facts):
        assert not unchecked_facts
        assert {o.persona for o in observations} == {s.persona for s in scores}
        return Diagnosis.model_validate({
            "run_id": RUN, "question_id": question.id, "step": 2, "category": "missing_context",
            "owner_role": "curator", "asset_ref": None, "reason": "A synthetic reason.", "confidence": "exact",
            "provisional": True, "inconsistent": False, "secondary": []})

    monkeypatch.setattr(rules, "diagnose", fake_diagnose)
    scores = [Score(run_id=RUN, question_id="q-synthetic-1", repeat=0, check_id="rows_match", outcome="fail",
                    grader_ref="exact.rows_match@1", persona=p) for p in ("base", "analyst")]
    diagnoses, unplaced = rules.diagnose_run([QUESTION], scores, [_obs("base"), _obs("analyst")], None)
    assert unplaced == {}
    assert sorted(d.persona for d in diagnoses) == ["analyst", "base"]
    assert {(d.question_id, d.persona) for d in diagnoses} == {("q-synthetic-1", "base"), ("q-synthetic-1", "analyst")}


def test_uc_1_41_recommendations_are_base_only_by_contract():
    # recommendations keep recommendation_id as their key and derive from base diagnoses only (pipeline._read_the_run);
    # the contract's row for recommendations has no persona column.
    from genie_one_eval.store.ddl import RECOMMENDATIONS

    assert "persona" not in {c.name for c in RECOMMENDATIONS.columns}
    assert RECOMMENDATIONS.primary_key == ("recommendation_id",)
