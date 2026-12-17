"""Lane V (api 1.92): a person's Right or Wrong on an answer, as an MLflow assessment, kept per person.

Two people's verdicts on one trace are two assessments: each person's verdict overrides only their own earlier one,
the same verdict again writes nothing, and the read-back returns the caller's own current verdict. Fakes only: no
MLflow server, no network.
"""

import pytest

from genie_one_eval.tracing import verdict as verdict_mod

VIEWER = "42"
OTHER = "43"


class _Assessment:
    def __init__(self, assessment_id, name, value, source_id, valid=True):
        self.assessment_id = assessment_id
        self.name = name
        self.value = value
        self.source = type("S", (), {"source_type": "HUMAN", "source_id": source_id})()
        self.valid = valid


class _Mlflow:
    """get_trace lists the trace's assessments; log_feedback adds one; override_feedback marks the named one invalid and
    adds the new one under the source it was given (so a plant that mixes sources shows up in the listing)."""

    def __init__(self):
        self.assessments: list[_Assessment] = []
        self.calls: list[tuple[str, dict]] = []

    def get_trace(self, trace_id, **kw):
        return type("T", (), {"info": type("I", (), {"assessments": list(self.assessments)})()})()

    def log_feedback(self, **kw):
        self.calls.append(("log_feedback", kw))
        a = _Assessment(f"a-{len(self.calls)}", kw["name"], kw["value"], kw["source"].source_id)
        self.assessments.append(a)
        return a

    def override_feedback(self, **kw):
        self.calls.append(("override_feedback", kw))
        for a in self.assessments:
            if a.assessment_id == kw["assessment_id"]:
                a.valid = False
        new = _Assessment(f"a-{len(self.calls)}", "g1e.human_verdict", kw["value"], kw["source"].source_id)
        self.assessments.append(new)
        return new


def test_v1_two_people_verdicts_on_one_trace_are_two_valid_assessments_each_under_its_own_source():
    fake = _Mlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=OTHER, mlflow_api=fake)
    assert [c[0] for c in fake.calls] == ["log_feedback", "log_feedback"]  # neither overrode the other
    assert [(a.value, a.source.source_id, a.valid) for a in fake.assessments] == [
        ("right", VIEWER, True), ("wrong", OTHER, True)]


def test_v2_the_same_verdict_again_by_the_same_person_writes_nothing_and_another_persons_same_verdict_is_their_own():
    fake = _Mlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    again = verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    assert again.recorded is False and len(fake.calls) == 1
    other = verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=OTHER, mlflow_api=fake)
    assert other.recorded is True and len(fake.calls) == 2


def test_v3_a_changed_verdict_overrides_only_the_same_persons_earlier_one():
    fake = _Mlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=OTHER, mlflow_api=fake)
    changed = verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=VIEWER, mlflow_api=fake)
    assert changed.recorded is True
    assert [c[0] for c in fake.calls] == ["log_feedback", "log_feedback", "override_feedback"]
    assert fake.calls[2][1]["assessment_id"] == "a-1"  # the viewer's own, not the other person's a-2
    assert [(a.value, a.source.source_id, a.valid) for a in fake.assessments] == [
        ("right", VIEWER, False), ("wrong", OTHER, True), ("wrong", VIEWER, True)]


def test_v4_the_read_back_returns_each_persons_own_current_verdict_and_none_for_a_person_with_no_verdict():
    fake = _Mlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=OTHER, mlflow_api=fake)
    mine = verdict_mod.current_verdict(trace_id="tr-1", source_id=VIEWER, mlflow_api=fake)
    theirs = verdict_mod.current_verdict(trace_id="tr-1", source_id=OTHER, mlflow_api=fake)
    nobody = verdict_mod.current_verdict(trace_id="tr-1", source_id="44", mlflow_api=fake)
    assert (mine.verdict, mine.assessment_id) == ("right", "a-1")
    assert (theirs.verdict, theirs.assessment_id) == ("wrong", "a-2")
    assert (nobody.verdict, nobody.assessment_id) == (None, None)


def test_v5_the_read_back_follows_an_override_and_writes_nothing():
    fake = _Mlflow()
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=VIEWER, mlflow_api=fake)
    before = len(fake.calls)
    now = verdict_mod.current_verdict(trace_id="tr-1", source_id=VIEWER, mlflow_api=fake)
    assert now.verdict == "wrong" and now.assessment_id == "a-2"
    assert len(fake.calls) == before


def test_v6_the_read_back_never_returns_the_ai_score_or_an_overridden_verdict():
    ai = _Assessment("ai-1", "Correctness", "fail", "judge-model")
    fake = _Mlflow()
    fake.assessments.append(ai)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="right", source_id=VIEWER, mlflow_api=fake)
    verdict_mod.record_verdict(trace_id="tr-1", verdict="wrong", source_id=VIEWER, mlflow_api=fake)
    now = verdict_mod.current_verdict(trace_id="tr-1", source_id=VIEWER, mlflow_api=fake)
    assert now.verdict == "wrong"
    assert ai.valid is True and ai.value == "fail"


def test_v7_the_source_id_is_still_a_user_id_for_the_read_back_too():
    with pytest.raises(ValueError):
        verdict_mod.current_verdict(trace_id="tr-1", source_id="someone@example.com", mlflow_api=_Mlflow())
