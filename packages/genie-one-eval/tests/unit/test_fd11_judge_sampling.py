"""FD-11 (the human's decision 2026-12-07): a sampling parameter is sent to a model only where
judges.sampling accepts it. Dev proved Anthropic Claude Opus 5.x refuses temperature (BAD_REQUEST, "does not support the
temperature parameter"), so every quality check failed. These tests drive the generate job's own quality judge
(``build_completers``) for an Opus 5.x endpoint and check it is built without temperature, and that the table is the only
gate a sampling parameter passes. Nothing calls a model: MLflow's make_judge and the route are fakes. Synthetic data only."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import mlflow.genai
import pytest
from genie_one_eval.contracts import mlflow_conventions as mc
from genie_one_eval.generate.qualify import QUALITY_V2
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import ModelCalls
from genie_one_eval.scorers.prompts.registry import fake_registry

import genie_one_eval

WORKSPACE = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com",
                                                   authenticate=lambda: {"Authorization": "Bearer test"}))
OPUS_5 = ("databricks-claude-opus-5-5", "databricks-claude-opus-5", "claude-opus-5")
UNNAMED = ("databricks-claude-sonnet-5", "databricks-claude-opus-4-8", "databricks-gpt-5-4", "gemini-3", "llama-4")


def _params(endpoint):
    return SimpleNamespace(llm_endpoint=endpoint, round_trip_endpoint="databricks-gpt-5", generate_run_id="run-fd11",
                           scope_id="walk-scope")


def _record_judges(monkeypatch):
    """MLflow's make_judge recorded, and a judge that answers ``pass``. Returns the recorded keyword lists."""
    made = []

    def make_judge(**kw):
        made.append(kw)
        return lambda inputs: SimpleNamespace(value="pass", rationale="ok", error=None)

    monkeypatch.setattr(mlflow.genai, "make_judge", make_judge)
    return made


def _route_to_make_judge(monkeypatch):
    """The route is replaced by the real judge builder on a route for the endpoint (no gateway)."""

    def route(w, endpoint, messages, **kw):
        prompt, text = kw["judge"]
        return ai._make_judge(prompt, text, SimpleNamespace(model=endpoint, url="https://gateway.example/v1",
                                                            extra_headers={}), {})

    monkeypatch.setattr(ai, "_route_completion", route)


@pytest.mark.parametrize("endpoint", OPUS_5)
def test_the_quality_judge_for_an_opus_5_model_is_built_without_temperature(monkeypatch, endpoint):
    made = _record_judges(monkeypatch)
    _route_to_make_judge(monkeypatch)
    built = rg.build_completers(WORKSPACE, _params(endpoint), ModelCalls(), fake_registry())
    assert built.quality is not None and built.quality.model == endpoint
    assert built.quality(QUALITY_V2, {"question": "q", "asset": {"name": "a", "columns": []}}) == "pass"
    (kw,) = made
    assert "temperature" not in kw["inference_params"]
    assert kw["inference_params"] == {}  # 1.51: nothing but an accepted sampling param goes in the body


@pytest.mark.parametrize("endpoint", UNNAMED)
def test_a_model_the_table_doesnt_name_gets_no_sampling_parameter(monkeypatch, endpoint):
    made = _record_judges(monkeypatch)
    _route_to_make_judge(monkeypatch)
    built = rg.build_completers(WORKSPACE, _params(endpoint), ModelCalls(), fake_registry())
    built.quality(QUALITY_V2, {"question": "q", "asset": {"name": "a", "columns": []}})
    assert made[0]["inference_params"] == {}


def test_refused_wins_even_where_an_accepted_entry_names_the_parameter(monkeypatch):
    monkeypatch.setattr(mc, "SAMPLING_ACCEPTED", (("anthropic", r"claude-opus-5", ("temperature",)),))
    assert mc.sampling_params("databricks-claude-opus-5-5", {"temperature": 0.0}) == {}


def test_an_accepted_entry_sends_the_parameter_to_the_model_it_names_only(monkeypatch):
    monkeypatch.setattr(mc, "SAMPLING_ACCEPTED", (("openai", r"gpt-5-4", ("temperature",)),))
    assert mc.sampling_params("databricks-gpt-5-4", {"temperature": 0.0, "timeout": 60.0}) == {"temperature": 0.0}
    assert mc.sampling_params("databricks-gpt-5-2", {"temperature": 0.0}) == {}


def test_no_request_bound_goes_in_the_body_and_a_model_no_entry_names_gets_no_sampling():
    # mlflow_conventions 1.51: dev's model refused "timeout: Extra inputs are not permitted"; a bound is the client's
    assert mc.REQUEST_BOUNDS == ()
    assert mc.sampling_params(None, {"timeout": 60.0, "temperature": 0.0}) == {}
    assert mc.sampling_params("databricks-claude-sonnet-5", {"temperature": 0.0}) == {}
    assert mc.sampling_params("databricks-claude-opus-5-5", {"temperature": 0.0}) == {}  # the proven refusal


def test_the_table_proves_only_the_refusal_it_is_given_proof_for():
    assert mc.SAMPLING_ACCEPTED == ()  # nothing is proven accepted: every model's sampling is none until proven
    (family, pattern, params), = mc.SAMPLING_REFUSED
    assert (family, params) == ("anthropic", ("temperature",)) and pattern == r"claude-opus-5(-|$)"


def test_no_engine_module_names_a_sampling_parameter_outside_the_table():
    # Every completion and judge gets sampling through mlflow_conventions.sampling_params; only the table and the
    # judge's wanted constant name temperature. A new call that adds it fails here, not on a model's refusal.
    package = Path(genie_one_eval.__file__).resolve().parent
    named = {str(p.relative_to(package)) for p in package.rglob("*.py") if "temperature" in p.read_text()}
    assert named <= {"contracts/mlflow_conventions.py", "scorers/ai.py"}, named
