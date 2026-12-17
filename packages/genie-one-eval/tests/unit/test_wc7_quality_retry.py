"""Wave C fix 7 (yield investigation cause 14): the quality judge's call is retried once when the completer raises, and a
failure that survives the retry keeps its error class as the check's cause. 21 items of one scope's first version were
undecidable completer_error in one run, a call-path fault rather than a judgement. Synthetic data only."""

from types import SimpleNamespace

from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import ModelCalls
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_g2_quality_completer import PARAMS, WORKSPACE, _builder, _quality_check


def _counting(outcomes):
    """Each call takes the next outcome: an exception to raise, or a judge's answer (a pick)."""
    calls = []

    def behaviour(inputs):
        calls.append(inputs)
        outcome = outcomes[len(calls) - 1]
        if isinstance(outcome, BaseException):
            raise outcome
        return SimpleNamespace(value=outcome, rationale="ok", error=None)

    return behaviour, calls


def test_wc7_a_quality_call_that_fails_once_is_retried_and_its_answer_counts(monkeypatch):
    behaviour, calls = _counting([TimeoutError("first call timed out"), "pass"])
    build, _ = _builder(behaviour)
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert (got.outcome, got.reason) == ("pass", None)
    assert len(calls) == 2  # one retry, no more


def test_wc7_a_quality_call_that_answers_first_time_is_not_retried(monkeypatch):
    behaviour, calls = _counting(["pass"])
    build, _ = _builder(behaviour)
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    assert _quality_check(built).outcome == "pass"
    assert len(calls) == 1


def test_wc7_a_quality_call_that_fails_twice_keeps_the_last_error_class(monkeypatch):
    behaviour, calls = _counting([TimeoutError("first"), TimeoutError("second, the same")])
    build, _ = _builder(behaviour)
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert (got.outcome, got.reason) == ("fail", "undecidable")
    assert got.detail["undecidable"] == "completer_error" and got.detail["cause"] == "TimeoutError"
    assert len(calls) == 2
    assert "timed out" not in str(got.detail) and "second" not in str(got.detail)  # the class only, never the text


def test_wc7_the_retry_is_the_only_retry_so_a_third_call_never_happens(monkeypatch):
    behaviour, calls = _counting([ValueError("a"), ValueError("b"), "pass"])
    build, _ = _builder(behaviour)
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert got.detail["undecidable"] == "completer_error" and len(calls) == 2
