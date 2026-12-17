"""Each model call's tokens, counted and never priced (mlflow_conventions 1.15 token_usage,
uc 1.24 ``runs.cost_json.tokens``).

A response's usage block is the call's tokens: on its span as ``mlflow.chat.tokenUsage`` and into ``cost_json`` by
purpose. No usage block, no response, or a judge's call (``make_judge`` hands its usage only to telemetry) is
``unknown``, never 0, and a purpose with one unknown call is unknown, never a partial sum. Synthetic data only.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from types import SimpleNamespace

import mlflow
import pytest
from mlflow.tracing.constant import SpanAttributeKey

import genie_one_eval
from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.generate.plan import PLAN_BRIEF_V1
from genie_one_eval.report import cost as costs
from genie_one_eval.report import markdown
from genie_one_eval.scorers.ai import GenerateCompleter, Judge, LlmDrafter, ModelCalls
from genie_one_eval.scorers.prompts import DRAFT_TEXT, GROUNDEDNESS
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.tracing.draft import trace_draft

from .test_wi_m2_20_draft_trace import attempt, local_mlflow, spans_by_name, traces_of  # noqa: F401 (the fixture)
from .test_wi_m3g_28_gateway_tags import _W, RUN, _brief_stub

PACKAGE = Path(genie_one_eval.__file__).resolve().parent
USAGE = SimpleNamespace(prompt_tokens=120, completion_tokens=30, total_tokens=150)
COUNTED = {"input_tokens": 120, "output_tokens": 30, "total_tokens": 150}
UNKNOWN = c.TOKENS_UNKNOWN


def _reply(usage=USAGE, content="COMMENT ON TABLE t IS 'Orders.';"):
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=None),
                                                    finish_reason="stop")], usage=usage)


class _Client:
    def __init__(self, replies):
        self.replies = list(replies)
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 0

    def with_options(self, **options):
        return self

    def _create(self, **kwargs):
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture
def replies(monkeypatch):
    import mlflow as _mlflow
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    holder = {}

    def make(*rs):
        holder["c"] = _Client(rs)

    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: holder["c"])
    monkeypatch.setattr(_mlflow.genai, "make_judge",
                        lambda **kw: (lambda *, inputs: SimpleNamespace(error=None, value="yes", rationale="r")))
    return make


# --- AC-WI-M3G-28.3: a call's usage block, by purpose; unknown never 0 -------------------------------------------

def test_wi_m3g_28_a_drafters_usage_block_is_its_tokens_by_purpose(replies):
    replies(_reply())
    calls = ModelCalls()
    drafter = LlmDrafter(_W, "databricks-x", fake_registry(), calls=calls)
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert calls.take_tokens() == {"draft": COUNTED} and drafter.usage == COUNTED
    assert calls.take_tokens() == {}  # taken at the phase's end, like the counts


def test_wi_m3g_28_a_generate_call_records_under_its_purpose(replies):
    replies(_reply(), _reply())
    calls = ModelCalls()
    for kind in ("generate_phrase", "generate_phrase"):
        GenerateCompleter(_W, "databricks-x", fake_registry(), kind=kind, calls=calls, run_id=RUN)(PLAN_BRIEF_V1, {})
    assert calls.take_tokens() == {"phrase": {k: 2 * n for k, n in COUNTED.items()}}


@pytest.mark.parametrize("usage", [None, SimpleNamespace(prompt_tokens=120, completion_tokens=None, total_tokens=150),
                                   SimpleNamespace(prompt_tokens=-1, completion_tokens=30, total_tokens=29),
                                   SimpleNamespace(prompt_tokens=True, completion_tokens=30, total_tokens=31)],
                         ids=["no_usage", "a_count_missing", "negative", "bool"])
def test_wi_m3g_28_no_usable_usage_block_is_unknown_never_0(replies, usage):
    replies(_reply(usage=usage))
    calls = ModelCalls()
    drafter = LlmDrafter(_W, "databricks-x", fake_registry(), calls=calls)
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert calls.take_tokens() == {"draft": UNKNOWN} and drafter.usage is None


def test_wi_m3g_28_an_attempt_with_no_response_makes_the_purpose_unknown(replies):
    replies(TimeoutError("synthetic"), _reply())
    calls = ModelCalls()
    LlmDrafter(_W, "databricks-x", fake_registry(), calls=calls).complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert calls.take_tokens() == {"draft": UNKNOWN}  # never the second attempt's count as the whole


def test_wi_m3g_28_a_draft_whose_earlier_attempt_had_no_response_has_no_span_usage(replies):
    """Review B P1-3: the draft span's usage is every attempt's, so unknown when any attempt's is."""
    replies(TimeoutError("synthetic"), _reply())
    drafter = LlmDrafter(_W, "databricks-x", fake_registry(), calls=ModelCalls())
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert drafter.usage is None


def test_wi_m3g_28_a_drafts_span_usage_sums_every_attempt(replies):
    unread = SimpleNamespace(choices=[], usage=USAGE)  # a reply that doesn't parse is tried again
    replies(unread, _reply())
    calls = ModelCalls()
    drafter = LlmDrafter(_W, "databricks-x", fake_registry(), calls=calls)
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    both = {k: 2 * n for k, n in COUNTED.items()}
    assert drafter.usage == both and calls.take_tokens() == {"draft": both}
    replies(unread, _reply(usage=None))
    drafter.complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert drafter.usage is None  # a draft's usage never carries over to the next


def test_wi_m3g_28_a_refused_reply_still_spent_its_tokens(replies):
    from genie_one_eval.scorers.ai import DraftFailed

    replies(_reply(content="I'm sorry, I can't."))
    calls = ModelCalls()
    with pytest.raises(DraftFailed):
        LlmDrafter(_W, "databricks-x", fake_registry(), calls=calls).complete(DRAFT_TEXT, _brief_stub(), run_id=RUN)
    assert calls.take_tokens() == {"draft": COUNTED}


@pytest.mark.parametrize("kind, purpose", [("ai", "judge"), ("generate_quality", "quality")])
def test_wi_m3g_28_a_judges_tokens_are_always_unknown(replies, kind, purpose):
    calls = ModelCalls()
    Judge(_W, "databricks-x", fake_registry(), calls=calls, kind=kind).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert calls.take_tokens() == {purpose: UNKNOWN} and calls.take() == {kind: 1}


def test_wi_m3g_28_cost_json_sums_tokens_by_purpose_and_unknown_absorbs():
    first = costs.added(None, 1, {"draft": 1}, tokens={"draft": COUNTED})
    second = costs.added(json.dumps(first), 1, {"draft": 1, "ai": 2}, tokens={"draft": COUNTED, "judge": UNKNOWN})
    assert second["tokens"] == {"draft": {k: 2 * n for k, n in COUNTED.items()}, "judge": UNKNOWN}
    third = costs.added(json.dumps(second), 0, {}, tokens={"draft": UNKNOWN})
    assert third["tokens"] == {"draft": UNKNOWN, "judge": UNKNOWN}
    assert costs.added(json.dumps(third), 0, {}, tokens={"draft": COUNTED})["tokens"]["draft"] == UNKNOWN


def test_wi_m3g_28_an_older_row_with_no_tokens_gains_them_and_no_tokens_writes_none():
    older = costs.added(None, 1, {"ai": 1})
    assert "tokens" not in older
    assert costs.added(json.dumps(older), 0, {}, tokens={"draft": COUNTED})["tokens"] == {"draft": COUNTED}


@pytest.mark.parametrize("tokens", [{"draft": {"input_tokens": 1}}, {"draft": 0}, {"draft": {"input_tokens": -1,
                                    "output_tokens": 0, "total_tokens": 0}}, {"pricing": COUNTED}, ["draft"]],
                         ids=["a_count_missing", "zero_for_unknown", "negative", "not_a_purpose", "not_a_map"])
def test_wi_m3g_28_a_stored_cost_with_malformed_tokens_isnt_the_contracts_shape(tokens):
    stored = {**costs.added(None, 1, {}), "tokens": tokens}
    assert costs.parse(json.dumps(stored)) is None


def test_wi_m3g_28_each_phase_and_publish_add_the_runs_tokens(fake_mlflow_and_run):
    s, run_cost_json = fake_mlflow_and_run
    assert run_cost_json()["tokens"] == {"draft": COUNTED, "judge": UNKNOWN}


@pytest.fixture
def fake_mlflow_and_run(fake_mlflow):
    from genie_one_eval.contracts.run import PHASES
    from genie_one_eval.pipeline import run_phase

    from .test_wi_m1_08_job_phases import RUN_1, _start, _workspace
    from .test_wi_m2_03_datasets_and_experiment import _cfg

    fake_mlflow()
    w = _workspace()
    config = _cfg(repeats=1)
    s = _start(w, config=config)
    for phase in PHASES:
        if phase == "ask":
            s.model_calls.sent("draft")
            s.model_calls.used("draft", COUNTED)  # ask's end adds it
        if phase == "publish":
            s.model_calls.sent("ai")
            s.model_calls.used("ai", None)  # publish's own write holds it
        run_phase(phase, RUN_1, config, s)

    def cost():
        (run,) = w.engine.table("runs").rows
        return json.loads(run["cost_json"])

    return s, cost


from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: E402,F401 (the fixture)


# --- the span: mlflow.chat.tokenUsage on draft_text, only when known ----------------------------------------------

def test_wi_m3g_28_the_draft_text_span_holds_the_calls_token_usage(local_mlflow):
    args = attempt(local_mlflow, usage=COUNTED)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    assert spans_by_name(trace)["draft_text"].attributes[SpanAttributeKey.CHAT_USAGE] == COUNTED
    assert c.TOKEN_USAGE_ATTRIBUTE == SpanAttributeKey.CHAT_USAGE


def test_wi_m3g_28_unknown_usage_sets_no_attribute_never_0(local_mlflow):
    args = attempt(local_mlflow, recommendation_id=uuid.uuid4().hex * 2, usage=None)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    assert SpanAttributeKey.CHAT_USAGE not in spans_by_name(trace)["draft_text"].attributes


def test_wi_m3g_28_recommend_passes_the_drafters_usage_to_its_trace():
    from genie_one_eval.scorers.ai import FakeDrafter

    from .test_wi_m2_20_recommend import page_text, run

    calls = []
    drafter = FakeDrafter(answer=page_text)
    drafter.usage = COUNTED
    run(drafter=drafter, trace=lambda **kw: calls.append(kw))
    run(drafter=FakeDrafter(answer=page_text), trace=lambda **kw: calls.append(kw))
    assert [kw["usage"] for kw in calls] == [COUNTED, None]


# --- AC-WI-M3G-28.4: counted, not priced; the report shows tokens beside the counts --------------------------------

def test_wi_m3g_28_no_cost_attribute_is_set_anywhere():
    names = ("LLM_COST", "TraceMetadataKey.COST", *c.COST_NEVER_SET)
    found = [(p.relative_to(PACKAGE).as_posix(), n) for p in sorted(PACKAGE.rglob("*.py"))
             if p.parts[-2:] != ("contracts", "mlflow_conventions.py") for n in names if n in p.read_text()]
    assert found == []


def _cost(**extra):
    base = costs.added(None, 3, {"ai": 4, "draft": 1})
    return {**base, "genie_calls": 2, **extra}


def test_wi_m3g_28_the_report_shows_tokens_by_purpose_beside_the_counts():
    lines = markdown._cost_lines(_cost(tokens={"draft": COUNTED, "judge": UNKNOWN}))
    calls = next(i for i, line in enumerate(lines) if line.startswith("- Grader calls by kind"))
    assert lines[calls + 1] == ("- Model tokens by purpose (counted, not priced): draft 150 (input 120, output 30); "
                                "judge unknown (the gateway's usage rows hold a judge's calls)")


def test_wi_m3g_28_an_older_cost_says_its_tokens_werent_recorded():
    lines = markdown._cost_lines(_cost())
    assert "- Model tokens by purpose (counted, not priced): not recorded" in lines


@pytest.mark.parametrize("kind", ["bogus", "generate_bogus"])
def test_wi_m3g_28_an_unmapped_kind_is_refused_and_never_its_raw_name_as_a_purpose(kind):
    # Review B P3-5: a kind with no purpose recorded its raw name as one, which cost.parse() rejects, so added()
    # restarted every count from 0. Now it is a named refusal, before anything is counted.
    calls = ModelCalls()
    with pytest.raises(ValueError, match="unmapped_kind"):
        calls.used(kind, COUNTED)
    assert calls.take_tokens() == {}
    with calls.about("cell-1"):
        call = calls.open(kind, prompt=None, model="databricks-x")
        with pytest.raises(ValueError, match="unmapped_kind"):
            calls.close(call)
    assert calls.records == []
