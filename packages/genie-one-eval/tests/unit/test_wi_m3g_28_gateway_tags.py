"""What each model call tells the gateway (mlflow_conventions 1.15 gateway_tags).

Every request the engine sends carries ``Databricks-Ai-Gateway-Request-Tags``: Auto-Optimize's
``llm_route.request_tags`` output (application, component, run_id) plus ``job``, ``scope``, ``purpose`` and
``prompt``, built only in ``scorers/ai.py``. A value off the contract's lists is refused before anything is sent.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import genie_one_eval
from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.generate.plan import PLAN_BRIEF_V1
from genie_one_eval.scorers import ai
from genie_one_eval.scorers.ai import (
    GENERATE_CALL_KINDS, GenerateCallError, GenerateCompleter, Judge, LlmDrafter, ModelCalls,
)
from genie_one_eval.scorers.prompts import DRAFT_TEXT, GROUNDEDNESS
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)

RUN = "run_wi_m3g_28"
SCOPE = "sales_mv"
PACKAGE = Path(genie_one_eval.__file__).resolve().parent
MCP = PACKAGE / "targets" / "genie_one_mcp.py"


class _Config(SimpleNamespace):
    def authenticate(self):
        return {"Authorization": "Bearer test-token"}


_W = SimpleNamespace(config=_Config(host="https://workspace.example.com"))


def _reply(content="ok"):
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=None),
                                                    finish_reason="stop")], usage=None)


class _Client:
    def __init__(self):
        self.calls = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 0

    def with_options(self, **options):
        return self

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        return _reply("COMMENT ON TABLE t IS 'Orders.';")


@pytest.fixture
def sent(monkeypatch):
    """The chat client and make_judge recorded; the gateway route (the default)."""
    import mlflow
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    client = _Client()
    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: client)
    builds = []

    def make_judge(**kwargs):
        builds.append(kwargs)
        return lambda *, inputs: SimpleNamespace(error=None, value="yes", rationale="r")

    monkeypatch.setattr(mlflow.genai, "make_judge", make_judge)
    return SimpleNamespace(client=client, builds=builds)


def _tags(headers) -> dict:
    return json.loads(headers[c.GATEWAY_TAG_HEADER])


# --- AC-WI-M3G-28.1: every call's header holds the seven keys, each value an ID or a listed word ----------------

@pytest.mark.parametrize("kind", GENERATE_CALL_KINDS)
def test_wi_m3g_28_each_generate_completer_tags_job_scope_purpose_and_prompt(sent, kind):
    if kind == "generate_quality":
        pytest.skip("the quality judge is a Judge, below")
    calls = ModelCalls()
    GenerateCompleter(_W, "databricks-claude-sonnet-4-5", fake_registry(), kind=kind, calls=calls, run_id=RUN,
                      scope=SCOPE)(PLAN_BRIEF_V1, {"a": 1})
    (call,) = sent.client.calls
    assert _tags(call["extra_headers"]) == {
        "application": "genie-workbench", "component": "genie-one-eval", "run_id": RUN, "job": "generate",
        "scope": SCOPE, "purpose": c.PURPOSE_OF_KIND[kind], "prompt": PLAN_BRIEF_V1.ref}


def test_wi_m3g_28_the_drafter_tags_evaluate_draft_and_its_prompt(sent):
    drafter = LlmDrafter(_W, "databricks-claude-sonnet-4-5", fake_registry(), scope=SCOPE)
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    (call,) = sent.client.calls
    assert _tags(call["extra_headers"]) == {
        "application": "genie-workbench", "component": "genie-one-eval", "run_id": RUN, "job": "evaluate",
        "scope": SCOPE, "purpose": "draft", "prompt": DRAFT_TEXT.ref}


@pytest.mark.parametrize("kind, job, purpose", [("ai", "evaluate", "judge"), ("generate_quality", "generate", "quality")])
def test_wi_m3g_28_a_judge_is_built_with_the_tags_and_a_fresh_token(sent, kind, job, purpose):
    Judge(_W, "databricks-claude-sonnet-4-5", fake_registry(), kind=kind, scope=SCOPE).ask(
        GROUNDEDNESS, {"q": 1}, run_id=RUN)
    (kw,) = sent.builds
    assert _tags(kw["extra_headers"]) == {
        "application": "genie-workbench", "component": "genie-one-eval", "run_id": RUN, "job": job,
        "scope": SCOPE, "purpose": purpose, "prompt": GROUNDEDNESS.ref}
    assert kw["extra_headers"]["Authorization"] == "Bearer test-token"


def test_wi_m3g_28_a_scope_set_after_the_build_is_the_one_sent(sent):
    """The pipeline builds its judge and drafter before a run's scope is read, then sets it per phase."""
    judge = Judge(_W, "databricks-x", fake_registry())
    judge.scope = SCOPE
    judge.ask(GROUNDEDNESS, {}, run_id=RUN)
    assert _tags(sent.builds[0]["extra_headers"]).get("scope") == SCOPE


def test_wi_m3g_28_no_scope_drops_the_key_as_request_tags_drops_an_empty_one(sent):
    GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_phrase", calls=ModelCalls(),
                      run_id=RUN)(PLAN_BRIEF_V1, {})
    assert "scope" not in _tags(sent.client.calls[0]["extra_headers"])


@pytest.mark.parametrize("scope", ["Sales", "sales-mv", "sales mv", "a" * 65, "cat.sch.t", "owner@example"])
def test_wi_m3g_28_a_scope_that_isnt_a_scope_key_is_refused_before_sending(sent, scope):
    with pytest.raises(GenerateCallError) as e:
        GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_phrase", calls=ModelCalls(),
                          run_id=RUN, scope=scope)(PLAN_BRIEF_V1, {})
    assert e.value.args == ("client_unavailable",) and sent.client.calls == []


def test_wi_m3g_28_a_refused_tag_sends_no_judge_and_counts_no_call(sent):
    calls = ModelCalls()
    with pytest.raises(ai.GraderError):
        Judge(_W, "databricks-x", fake_registry(), calls=calls, scope="Not A Key").ask(GROUNDEDNESS, {}, run_id=RUN)
    assert sent.builds == [] and calls.take() == {}


def test_wi_m3g_28_a_kind_with_no_purpose_is_refused(sent, monkeypatch):
    monkeypatch.setattr(ai, "GENERATE_CALL_KINDS", (*GENERATE_CALL_KINDS, "generate_other"))
    with pytest.raises(GenerateCallError):
        GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_other", calls=ModelCalls(),
                          run_id=RUN)(PLAN_BRIEF_V1, {})
    assert sent.client.calls == []


def test_wi_m3g_28_the_header_holds_only_the_contracts_keys_and_words(sent):
    for kind in ("generate_plan", "generate_phrase", "generate_repair"):
        GenerateCompleter(_W, "databricks-x", fake_registry(), kind=kind, calls=ModelCalls(), run_id=RUN,
                          scope=SCOPE)(PLAN_BRIEF_V1, {})
    for call in sent.client.calls:
        tags = _tags(call["extra_headers"])
        assert set(tags) == set(c.GATEWAY_TAG_KEYS)
        assert tags["job"] in c.GATEWAY_JOBS and tags["purpose"] in c.GATEWAY_PURPOSES
        assert tags["prompt"].split("@")[0] in c.PROMPT_IDS


def test_wi_m3g_28_the_classic_route_sends_no_header_as_today(sent, monkeypatch):
    monkeypatch.setenv("GENIE_LLM_ROUTE", "classic")
    GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_phrase", calls=ModelCalls(), run_id=RUN,
                      scope=SCOPE)(PLAN_BRIEF_V1, {})
    assert "extra_headers" not in sent.client.calls[0]


def test_wi_m3g_28_every_purpose_of_kind_is_a_listed_purpose_and_every_kind_has_one():
    assert set(c.PURPOSE_OF_KIND.values()) == set(c.GATEWAY_PURPOSES)
    # 1.50: the scripted conversation's two kinds (the user model and the goal check) map to simulate
    assert set(c.PURPOSE_OF_KIND) == {*GENERATE_CALL_KINDS, ai.GRADER_CALL_KIND, ai.DRAFT_CALL_KIND,
                                      *ai.SIMULATE_CALL_KINDS}


def test_wi_m3g_28_each_later_phase_tags_the_judge_and_drafter_with_the_runs_scope_key(fake_mlflow):
    from genie_one_eval.contracts.run import scope_key
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import RUN_1, _start, _workspace
    from .test_wi_m2_03_datasets_and_experiment import _cfg

    fake_mlflow()
    w = _workspace()
    config = _cfg(repeats=1)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    s.judge, s.drafter = SimpleNamespace(scope=None), SimpleNamespace(scope=None)
    run_phase("ask", RUN_1, config, s)
    (run,) = w.engine.table("runs").rows
    assert run["scope"] and s.judge.scope == s.drafter.scope == scope_key(run["scope"])


def test_wi_m3g_28_generate_builds_every_completer_and_its_judge_with_the_scope_key():
    from genie_one_eval.jobs import generate_entry as rg

    params = SimpleNamespace(llm_endpoint="databricks-claude-sonnet-4-5", round_trip_endpoint="databricks-gpt-5",
                             generate_run_id=RUN, scope_id="sales-mv")
    built = rg.build_completers(_W, params, ModelCalls(), fake_registry())
    completers = [built.phrase, built.repair, built.round_trip, *built.writers]
    assert [x.scope for x in completers] == ["sales_mv"] * 5 and built.quality.judge.scope == "sales_mv"


# --- AC-WI-M3G-28.2: built only in scorers/ai.py, from request_tags; Auto-Optimize's module unchanged ----------

def _names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    return {n.attr if isinstance(n, ast.Attribute) else n.id for n in ast.walk(tree)
            if isinstance(n, (ast.Attribute, ast.Name))}


def test_wi_m3g_28_only_scorers_ai_builds_the_tag_header():
    builders = []
    for path in sorted(PACKAGE.rglob("*.py")):
        if path.parts[-2:] == ("contracts", "mlflow_conventions.py"):
            continue
        text = path.read_text()
        if ("request_tags" in _names(path) or "tag_header" in _names(path) or "GATEWAY_TAG_HEADER" in _names(path)
                or "Databricks-Ai-Gateway-Request-Tags" in text):
            builders.append(path.relative_to(PACKAGE).as_posix())
    assert builders == ["scorers/ai.py"]


def test_wi_m3g_28_the_header_starts_from_request_tags_output(sent, monkeypatch):
    from genie_space_optimizer.optimization import llm_route

    monkeypatch.setattr(llm_route, "request_tags", lambda component, **scope: {"application": "a", "component": component,
                                                                               "run_id": scope["run_id"]})
    GenerateCompleter(_W, "databricks-x", fake_registry(), kind="generate_phrase", calls=ModelCalls(), run_id=RUN,
                      scope=SCOPE)(PLAN_BRIEF_V1, {})
    assert _tags(sent.client.calls[0]["extra_headers"])["application"] == "a"


def test_wi_m3g_28_auto_optimizes_request_tags_is_unchanged():
    from genie_space_optimizer.optimization import llm_route

    assert llm_route.request_tags("x", run_id="r") == {"application": "genie-workbench", "component": "x", "run_id": "r"}


# --- AC-WI-M3G-28.6: a Genie One MCP call is unchanged -----------------------------------------------------------

def test_wi_m3g_28_the_mcp_target_sends_no_gateway_tags():
    names = _names(MCP)
    assert not names & {"request_tags", "tag_header", "GATEWAY_TAG_HEADER", "scorers"}
    assert "Databricks-Ai-Gateway-Request-Tags" not in MCP.read_text()


def _brief_stub():
    from genie_one_eval.recommend.brief import DraftBrief

    fields = {name: None for name in DraftBrief.model_fields}
    return SimpleNamespace(model_dump=lambda mode="json": fields)
