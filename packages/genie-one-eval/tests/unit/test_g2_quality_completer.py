"""G2 (dev): every keyed item's quality check was ``undecidable: completer_error`` with no cause, so no item
qualified and the store said ``none_qualified``. These tests drive the generate job's own quality completer (the one
``build_completers`` makes, the only production builder) through the judge's build and its ask, and the quality check
itself, with a fake judge builder (no gateway, no model). They check that the job hands the quality judge its own
endpoint and client, and that a judge failure reaches the check with its class as the cause, never its text.
Synthetic data only."""

from types import SimpleNamespace

from genie_one_eval.generate import qualify as Q
from genie_one_eval.generate.qualify import QUALITY as QUALITY_V2  # the quality prompt in force (v4)
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import GraderError, ModelCalls
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_wi_m3g_08_checks_deterministic import MV, candidate

ENDPOINT = "databricks-claude-opus-5-5"
WORKSPACE = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com",
                                                   authenticate=lambda: {"Authorization": "Bearer test"}))
PARAMS = SimpleNamespace(llm_endpoint=ENDPOINT, round_trip_endpoint="databricks-gpt-5", generate_run_id="run-g2",
                         scope_id="walk-scope")
METADATA = {MV: {"name": MV, "kind": "metric_view", "columns": [{"name": "region", "type_text": "STRING"}],
                 "measures": ["net_revenue"]}}


def _builder(behaviour):
    """A fake ``ai._judge``: records how it was called, then makes a judge that does ``behaviour(inputs)``."""
    seen = []

    def build(w, endpoint, prompt, text, *, run_id, scope=None, kind="ai"):
        seen.append({"w": w, "endpoint": endpoint, "prompt": prompt.ref, "kind": kind, "scope": scope})
        if isinstance(behaviour, BaseException):
            raise behaviour
        return lambda inputs: behaviour(inputs)

    return build, seen


def _quality_check(built, c=None):
    return Q._quality(c or candidate(), metadata=METADATA, completer=built.quality)


def test_the_job_quality_judge_is_built_on_the_job_endpoint_and_client(monkeypatch):
    build, seen = _builder(lambda inputs: SimpleNamespace(value="pass", rationale="ok", error=None))
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    assert built.quality is not None and built.quality.model == ENDPOINT
    assert _quality_check(built).outcome == "pass"
    assert seen == [{"w": WORKSPACE, "endpoint": ENDPOINT, "prompt": QUALITY_V2.ref, "kind": "generate_quality",
                     "scope": "walk_scope"}]


def test_a_judge_that_cannot_be_built_is_a_quality_failure_named_by_its_class(monkeypatch):
    build, _ = _builder(ValueError("route refused"))
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert (got.outcome, got.reason) == ("fail", "undecidable")
    assert got.detail["undecidable"] == "completer_error" and got.detail["cause"] == "ValueError"
    assert "route refused" not in str(got.detail)  # the class only, never the text


def test_a_judge_that_gives_no_answer_is_named_by_its_grader_error(monkeypatch):
    build, _ = _builder(lambda inputs: SimpleNamespace(value=None, rationale=None, error="model: 400"))
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert got.detail["undecidable"] == "completer_error" and got.detail["cause"] == "other"  # no class head to name
    assert "model: 400" not in str(got.detail)


def test_a_judge_call_that_raises_is_named_by_its_class(monkeypatch):
    def raising(inputs):
        raise TimeoutError("the call timed out")

    build, _ = _builder(raising)
    monkeypatch.setattr(ai, "_judge", build)
    built = rg.build_completers(WORKSPACE, PARAMS, ModelCalls(), fake_registry())
    got = _quality_check(built)
    assert got.detail["undecidable"] == "completer_error" and got.detail["cause"] == "TimeoutError"
    assert "timed out" not in str(got.detail)


def test_a_grader_error_is_read_by_its_class_only():
    assert Q._cause(GraderError("ValueError: the judge could not be built")) == "ValueError"
    assert Q._cause(GraderError("the judge gave no answer")) == "other"
    assert Q._cause(RuntimeError("boom")) == "other"  # a class off the allow-list is "other", never its message
    assert "boom" not in Q._cause(RuntimeError("boom"))
