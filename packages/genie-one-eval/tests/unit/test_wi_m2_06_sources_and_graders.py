"""Sources, sufficiency and groundedness (AI graders; JUDGE-1: the verdict is the outcome), ADR-028.

Synthetic data only. No test calls a model: the checks run on FakeGrader, and the judges on a
recording stand-in for ``mlflow.genai.make_judge`` over a fake Prompt Registry.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Literal

import pytest
from mlflow.entities import Feedback

from genie_one_eval.contracts.observation import Citation, Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.pipeline import run_phase
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.ai import FakeGrader, GraderError, Judge, ModelCalls, Verdict, ai_score, judge_verdict
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY, GROUNDEDNESS, REFERENCE_WRONG, REFERENCE_WRONG_CHOICES
from genie_one_eval.scorers.prompts.registry import fake_registry
from genie_one_eval.scorers.sources import citation_match, context_sufficiency, defined_term_cited, groundedness

from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

RUN = "11111111-2222-4333-8444-555555555555"
REVENUE = "main.finance.revenue"
MV_REVENUE = "main.finance.mv_revenue"
PAGE = "00000000-0000-4000-8000-000000000101"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)


def _cite(kind, ref):
    return Citation(kind=kind, ref=ref, label=ref, url=f"https://workspace.example.com/x/{ref}")


def _obs(repeat=1, citations=(), answer="Net revenue last quarter was **$3.9M**.", status="completed", results=()):
    return Observation(
        run_id=RUN, question_id="q1", repeat=repeat, identity="app", status=status, asked_at=AT, polls=3,
        final_answer=answer, citations=[_cite(k, r) for k, r in citations], result=list(results),
    )


def _q(**kw):
    return Question(id="q1", question="What was net revenue last quarter?", **kw)


def _reader():
    return FakeMetadataReader(tables={
        REVENUE: TableMeta(REVENUE, "table", "Orders net of refunds, one row per order"),
        MV_REVENUE: TableMeta(MV_REVENUE, "metric_view", "Net revenue: gross sales minus refunds and discounts"),
    })


def _ctx(grader=None, endpoint="databricks-claude-sonnet-4-5", metadata=None):
    return SlotContext(run_id=RUN, llm_endpoint=endpoint, grader=grader, metadata=metadata if metadata is not None else _reader())


# --- AC-WI-M2-06.1: the exact source check resolves table or metric view ---------------


def test_wi_m2_06_citation_match_resolves_each_cited_ref_and_passes_on_a_match():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    obs = _obs(citations=[("table_or_metric_view", REVENUE), ("table_or_metric_view", "MAIN.finance.`mv_revenue`")])
    s = citation_match(obs, q, _reader())
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence["matched"] == {"kind": "table_or_metric_view", "ref": MV_REVENUE, "resolved_kind": "metric_view"}
    assert s.evidence["resolved"] == {REVENUE: "table", "MAIN.finance.`mv_revenue`": "metric_view"}


def test_wi_m2_06_citation_match_fails_with_the_cited_and_expected_refs():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    s = citation_match(_obs(citations=[("table_or_metric_view", REVENUE), ("page", PAGE)]), q, _reader())
    assert (s.outcome, s.reason) == ("fail", "expected_source_not_cited")
    assert s.evidence["cited"] == [["page", PAGE], ["table_or_metric_view", REVENUE]]
    assert s.evidence["expected"] == [["table_or_metric_view", MV_REVENUE]]
    assert s.evidence["resolved"] == {REVENUE: "table"}


def test_wi_m2_06_a_lookup_that_cant_look_leaves_the_kind_as_cited():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": REVENUE}])
    s = citation_match(_obs(citations=[("table_or_metric_view", REVENUE)]), q, FakeMetadataReader(no_browse=True))
    assert s.outcome == "pass" and s.evidence["matched"]["resolved_kind"] == "table_or_metric_view"


def test_wi_m2_06_expected_source_cited_on_one_repeat_fails_the_question_and_is_inconsistent():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    observations = [_obs(1, [("table_or_metric_view", MV_REVENUE)]), _obs(2, [("table_or_metric_view", REVENUE)])]
    rows = grade_question(q, observations, None, _ctx(grader=FakeGrader()))
    (combined,) = [s for s in rows if (s.check_id, s.repeat) == ("citation_match", 0)]
    assert (combined.outcome, combined.reason) == ("fail", "expected_source_not_cited")
    assert combined.evidence["inconsistent"] is True and combined.evidence["outcomes"] == {"1": "pass", "2": "fail"}


# --- AC-WI-M2-06.2: no citation for the defined term, then sufficiency ----------------------


def test_wi_m2_06_a_defined_term_with_no_citation_at_all_fails():
    q = _q(key_terms=["net revenue"], expected_facts=["net revenue last quarter was about 3.9 million"])
    grader = FakeGrader()
    obs = _obs(citations=[("query_result", "918374")])  # a query-result link cites no source
    (s,) = defined_term_cited(q, [obs], _ctx(grader))
    assert (s.outcome, s.reason, s.grader_kind) == ("fail", "no_citation_for_defined_term", "exact")
    (suff,) = context_sufficiency(q, [obs], _ctx(grader))
    assert (suff.outcome, suff.reason) == ("not_evaluable", "no_citations") and grader.calls == []


def test_wi_m2_06_with_a_citation_sufficiency_runs_and_is_stored_as_its_verdict():
    q = _q(key_terms=["net revenue"], expected_facts=["net revenue last quarter was about 3.9 million"])
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(False, "refunds aren't described"))
    obs = _obs(citations=[("table_or_metric_view", MV_REVENUE)])
    (term,) = defined_term_cited(q, [obs], _ctx(grader))
    assert term.outcome == "pass"
    (s,) = context_sufficiency(q, [obs], _ctx(grader))
    assert (s.outcome, s.reason, s.grader_kind, s.grader_ref) == ("fail", None, "ai", "context_sufficiency@4")
    assert s.evidence == {"verdict": "fail", "rationale": "refunds aren't described", "prompt": "context_sufficiency@4",
                          "prompt_hash": CONTEXT_SUFFICIENCY.sha256}
    ((ref, fields, run_id),) = grader.calls
    assert (ref, run_id) == ("context_sufficiency@4", RUN)
    assert fields == {"question": q.question, "expected_facts": q.expected_facts, "result_rows": [],
                      "context": [{"ref": f"metric_view:{MV_REVENUE}", "description": "Net revenue: gross sales minus refunds and discounts"}]}


def _value(v, rows=1):
    return QueryResult(item_id="i1", columns=[Column(name="net_revenue", type_text="DECIMAL(18,2)")], row_count=rows,
                       rows_sample=[[v]] * min(rows, 200), rows_hash="h")


def test_wi_m2_06_sufficiency_gets_the_observed_result_rows_so_different_values_differ():
    # Review r1 #4: answers returning 3900000 and 4100000 must not give the grader the same input.
    q = _q(expected_facts=["net revenue was $3.9M"])
    grader = FakeGrader()
    for v in ("3900000.00", "4100000.00"):
        context_sufficiency(q, [_obs(citations=[("table_or_metric_view", MV_REVENUE)], results=[_value(v)])], _ctx(grader))
    first, second = (fields for _, fields, _ in grader.calls)
    assert first["result_rows"] == [{"item_id": "i1", "columns": ["net_revenue"], "rows": [["3900000.00"]], "row_count": 1}]
    assert second["result_rows"][0]["rows"] == [["4100000.00"]] and first != second


def test_wi_m2_06_result_rows_handed_to_a_grader_are_bounded():
    grader = FakeGrader()
    obs = _obs(citations=[("table_or_metric_view", MV_REVENUE)], results=[_value("1.00", rows=500)])
    context_sufficiency(_q(expected_facts=["x"]), [obs], _ctx(grader))
    groundedness(_q(), [obs], _ctx(grader))
    for _, fields, _ in grader.calls:
        (item,) = fields["result_rows"]
        assert len(item["rows"]) == 20 and item["row_count"] == 500  # a bounded sample, the full count


def test_wi_m2_06_defined_term_and_sufficiency_report_why_they_cant_run():
    obs = _obs(citations=[("table_or_metric_view", MV_REVENUE)])
    (term,) = defined_term_cited(_q(), [obs], _ctx(FakeGrader()))
    assert (term.outcome, term.reason) == ("not_evaluable", "no_key_terms")
    (suff,) = context_sufficiency(_q(key_terms=["x"]), [obs], _ctx(FakeGrader()))
    assert (suff.outcome, suff.reason) == ("not_evaluable", "no_expected_facts")
    errored = _obs(status="error")
    assert [s.reason for s in defined_term_cited(_q(key_terms=["x"]), [errored], _ctx())] == ["repeat_error"]


def test_wi_m2_06_the_repeat_0_verdict_of_an_ai_check_is_the_judges_verdict():
    q = _q(key_terms=["net revenue"], expected_facts=["about 3.9 million"])
    observations = [_obs(r, [("table_or_metric_view", MV_REVENUE)]) for r in (1, 2)]
    rows = grade_question(q, observations, None, _ctx(FakeGrader()))
    by = {(s.check_id, s.repeat): s for s in rows}
    assert by[("context_sufficiency", 0)].outcome == "pass"  # JUDGE-1
    assert by[("groundedness", 0)].outcome == "pass"
    assert by[("defined_term_cited", 0)].outcome == "pass"
    assert by[("route_match", 0)].reason == "not_built"  # still an unbuilt slot


def test_wi_m2_06_the_cascade_writes_each_checks_row_once_per_repeat():
    q = _q(key_terms=["net revenue"], expected_facts=["about 3.9 million"])
    observations = [_obs(r, [("table_or_metric_view", MV_REVENUE)]) for r in (1, 2)]
    rows = grade_question(q, observations, None, _ctx(FakeGrader()))
    keys = [(s.check_id, s.repeat) for s in rows]
    assert len(keys) == len(set(keys))  # an unbuilt slot's repeat 0 is its own, never combined again
    assert {r for c, r in keys if c == "route_match"} == {0, 1, 2}


# --- AC-WI-M2-06.3: groundedness ------------------------------------------------------------


def test_wi_m2_06_groundedness_runs_on_the_descriptions_and_result_rows():
    result = QueryResult(item_id="i1", columns=[Column(name="net_revenue", type_text="DECIMAL(18,2)")], row_count=1,
                         rows_sample=[["3900000.00"]], rows_hash="h")
    obs = _obs(citations=[("table_or_metric_view", MV_REVENUE), ("page", PAGE)], results=[result])
    grader = FakeGrader()
    (s,) = groundedness(_q(), [obs], _ctx(grader))
    assert (s.outcome, s.grader_kind, s.grader_ref) == ("pass", "ai", "groundedness@3")
    assert s.evidence["prompt_hash"] == GROUNDEDNESS.sha256 and s.evidence["verdict"] == "pass"
    ((_, fields, _),) = grader.calls
    assert fields["sources"] == [{"ref": f"metric_view:{MV_REVENUE}", "description": "Net revenue: gross sales minus refunds and discounts"}]
    assert fields["result_rows"] == [{"item_id": "i1", "columns": ["net_revenue"], "rows": [["3900000.00"]], "row_count": 1}]
    assert fields["answer"] == obs.final_answer


@pytest.mark.parametrize("citations", [[("page", PAGE)], [("snippet", "kb-7")], [("page", PAGE), ("snippet", "kb-7")]])
def test_wi_m2_06_only_page_or_snippet_citations_are_source_text_unreadable(citations):
    grader = FakeGrader()
    (s,) = groundedness(_q(), [_obs(citations=citations)], _ctx(grader))
    assert (s.outcome, s.reason) == ("not_evaluable", "source_text_unreadable") and grader.calls == []


def test_wi_m2_06_a_cited_table_with_no_description_is_unreadable_and_no_reader_is_no_access():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", None)})
    (s,) = groundedness(_q(), [_obs(citations=[("table_or_metric_view", REVENUE)])], _ctx(FakeGrader(), metadata=reader))
    assert s.reason == "source_text_unreadable"
    (s,) = groundedness(_q(), [_obs(citations=[("table_or_metric_view", REVENUE)])],
                        _ctx(FakeGrader(), metadata=FakeMetadataReader(no_browse=True)))
    assert s.reason == "no_metadata_access"


# --- AC-WI-M2-06.4: every call goes through scorers/ai.py, the route helper and llm_endpoint ----
# The AI checks are MLflow judges: make_judge on the gateway route, the registry's text.


class _Config(SimpleNamespace):
    def authenticate(self):
        if getattr(self, "no_token", False):
            raise ValueError("Cannot resolve a bearer token")
        return {"Authorization": "Bearer test-token"}


_W = SimpleNamespace(config=_Config(host="https://workspace.example.com"))  # a workspace client stand-in


@pytest.fixture
def made(monkeypatch):
    """``make_judge`` recorded: each call's keyword arguments, and the judge's ``inputs``. ``made.reply`` is what
    the judge returns (a Feedback), or raises."""
    import mlflow

    record = SimpleNamespace(builds=[], inputs=[], reply=Feedback(name="x", value="yes", rationale="r"))

    def make_judge(**kwargs):
        record.builds.append(kwargs)

        def judge(*, inputs):
            record.inputs.append(inputs)
            if isinstance(record.reply, Exception):
                raise record.reply
            return record.reply

        return judge

    monkeypatch.setattr(mlflow.genai, "make_judge", make_judge)
    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    return record


def test_wi_m2_06_a_judge_is_built_on_the_gateway_route_with_the_registered_text(made):
    made.reply = Feedback(name="groundedness", value="yes", rationale="the description defines it")
    registry, calls = fake_registry(), ModelCalls()
    verdict, registered = Judge(_W, "databricks-claude-sonnet-4-5", registry, calls=calls).ask(
        GROUNDEDNESS, {"q": 1}, run_id=RUN)
    assert verdict == Verdict(True, "the description defines it")
    assert registered.uri == "prompts:/cat.sch.groundedness/1" and calls.take() == {"ai": 1}
    (kw,) = made.builds
    assert kw["name"] == "groundedness" and kw["instructions"] == GROUNDEDNESS.text == registry.text(GROUNDEDNESS)
    assert kw["model"] == "openai:/system.ai.claude-sonnet-4-5"  # llm_route.gateway_model_name
    assert kw["base_url"].startswith("https://workspace.example.com/") and kw["feedback_value_type"] == Literal["yes", "no"]
    tags = kw["extra_headers"]["Databricks-Ai-Gateway-Request-Tags"]
    assert '"component": "genie-one-eval"' in tags and RUN in tags
    assert kw["extra_headers"]["Authorization"] == "Bearer test-token"  # read for this call
    assert made.inputs == [{"q": 1}]


def test_wi_m2_06_a_pick_judge_answers_from_its_choices(made):
    made.reply = Feedback(name="reference_wrong", value="reference_right", rationale="r")
    verdict, _ = Judge(_W, "databricks-x", fake_registry()).ask(REFERENCE_WRONG, {}, run_id=RUN)
    assert verdict == Verdict(False, "r", pick="reference_right")
    assert made.builds[0]["feedback_value_type"] == Literal[REFERENCE_WRONG_CHOICES]


def test_wi_m2_06_the_classic_route_is_refused_before_a_judge_is_built(made, monkeypatch):
    monkeypatch.setenv("GENIE_LLM_ROUTE", "classic")
    calls = ModelCalls()
    with pytest.raises(GraderError) as e:
        Judge(_W, "my-endpoint", fake_registry(), calls=calls).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert "judge_needs_gateway" in str(e.value) and e.value.reason == "grader_error"
    assert made.builds == [] and calls.take() == {}


def test_wi_m2_06_a_judge_that_fails_is_a_grader_error_with_the_class_only(made):
    made.reply = TimeoutError("read timed out at https://host.example/ai-gateway")
    calls = ModelCalls()
    with pytest.raises(GraderError) as e:
        Judge(_W, "databricks-x", fake_registry(), calls=calls).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert str(e.value) == "TimeoutError: the judge failed" and calls.take() == {"ai": 1}


def test_wi_m2_06_no_token_is_a_grader_error(made):
    w = SimpleNamespace(config=_Config(host="https://workspace.example.com", no_token=True))
    with pytest.raises(GraderError) as e:
        Judge(w, "databricks-x", fake_registry()).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert "Bearer" not in str(e.value) and made.builds == []


def test_wi_m2_06_a_registry_that_is_off_judges_on_the_pins_own_text(made):
    # PR-1 (mlflow_conventions prompts.registry): off is the pin's text, built into the judge; no uri, status off
    verdict, registered = Judge(_W, "databricks-x", fake_registry(fail=True)).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert (registered.status, registered.reason, registered.uri) == ("off", "prompt_registry_unavailable", None)
    assert made.builds[0]["instructions"] == GROUNDEDNESS.text


def test_wi_m2_06_a_prompt_mismatch_is_still_the_judges_code_and_nothing_is_built(made):
    from genie_one_eval.contracts import mlflow_conventions as c
    from genie_one_eval.scorers.prompts.registry import FakeRegistry, PromptRegistry, Stored

    class _Edited(FakeRegistry):
        def versions(self, name):
            return [Stored(1, "edited", {c.PROMPT_VERSION_TAG: str(GROUNDEDNESS.version), c.PROMPT_SHA256_TAG: "f" * 64})]

    with pytest.raises(GraderError) as e:
        Judge(_W, "databricks-x", PromptRegistry("cat", "sch", backend=_Edited())).ask(GROUNDEDNESS, {}, run_id=RUN)
    assert e.value.reason == "prompt_mismatch" and made.builds == []


@pytest.mark.parametrize("value", ["maybe", "", "yes no", 1, None])
def test_wi_m2_06_a_judge_answer_that_isnt_yes_or_no_is_a_grader_error(value):
    with pytest.raises(GraderError):
        judge_verdict(GROUNDEDNESS, SimpleNamespace(value=value, rationale="r", error=None))


def test_wi_m2_06_no_llm_endpoint_or_a_grader_error_is_not_evaluable_with_the_reason():
    obs = _obs(citations=[("table_or_metric_view", MV_REVENUE)])
    s = ai_score(obs, "groundedness", GROUNDEDNESS, {}, _ctx(grader=FakeGrader(), endpoint=None))
    assert (s.outcome, s.reason, s.grader_kind) == ("not_evaluable", "no_llm_endpoint", "ai")
    s = ai_score(obs, "groundedness", GROUNDEDNESS, {}, _ctx(grader=None))
    assert s.reason == "no_llm_endpoint"

    def fails(prompt, fields):
        raise GraderError("TimeoutError: no verdict after 2 attempts")

    s = ai_score(obs, "groundedness", GROUNDEDNESS, {}, _ctx(grader=FakeGrader(answer=fails)))
    assert (s.outcome, s.reason, s.evidence["prompt"]) == ("not_evaluable", "grader_error", "groundedness@3")


def test_wi_m2_06_without_traces_a_full_grade_judges_nothing_and_the_run_goes_on():
    # The judges run inside evaluate, on the traces. A run with no MLflow has none, so its AI checks
    # are not evaluable no_trace and no judge is built (the two-pass path is test_wi_m3g_21's).
    w = _workspace()
    config = _config(llm_endpoint="databricks-claude-sonnet-4-5")
    s = _start(w, config=config)
    builds = []
    s.judge = Judge(w, config.llm_endpoint, fake_registry(), build=lambda *a, **k: builds.append(a))
    s.metadata = FakeMetadataReader(tables={"demo_catalog.demo_commercial_gold.t100_segment": TableMeta(
        "demo_catalog.demo_commercial_gold.t100_segment", "table", "Segment-level traffic by route")})
    s.eval_principal = "sp-eval"
    for phase in ("prepare", "ask", "grade", "publish"):
        run_phase(phase, RUN_1, config, s)
    rows = w.engine.table("scores").rows
    ai = [r for r in rows if r["check_id"] in ("context_sufficiency", "groundedness") and r["question_id"] == "q13"]
    assert ai and {r["outcome"] for r in ai} <= {"not_evaluable"}
    assert any(r["reason"] == "no_trace" for r in ai)
    assert w.engine.table("runs").rows[0]["status"] == "succeeded"
    assert builds == []


def route_structure(source: str) -> list[str]:
    """What's wrong with scorers/ai.py's route structure (app-backend's fail-closed route contract):
    one unaliased route import, inside the one function that makes both the direct
    llm_route.resolve_chat call and the chat.completions.create call, and no other binding
    of resolve_chat, llm_route or genie_space_optimizer anywhere."""
    import ast

    tree = ast.parse(source)
    problems = []
    gso_imports = [n for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom))
                   and any((getattr(n, "module", None) or a.name).startswith("genie_space_optimizer") for a in n.names)]
    if len(gso_imports) != 1:
        problems.append(f"{len(gso_imports)} Auto-Optimize imports, want 1")
    for imp in gso_imports:
        if any(a.asname for a in imp.names):
            problems.append("an aliased Auto-Optimize import")
        if not any(a.name == "llm_route" for a in imp.names):
            problems.append("the Auto-Optimize import doesn't import llm_route")
    bindings = [n for n in ast.walk(tree)
                if (isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store) and n.id in ("resolve_chat", "llm_route", "genie_space_optimizer"))
                or (isinstance(n, ast.arg) and n.arg in ("resolve_chat", "llm_route"))
                or (isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in ("resolve_chat", "llm_route"))]
    if bindings:
        problems.append("another binding of resolve_chat / llm_route / genie_space_optimizer")
    functions = [f for f in ast.walk(tree) if isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef))]

    def calls(f, dotted):
        return any(isinstance(c, ast.Call) and ast.unparse(c.func).endswith(dotted) for c in ast.walk(f))

    completers = [f for f in functions if calls(f, "chat.completions.create")]
    if len(completers) != 1:
        problems.append(f"{len(completers)} functions make the completion call, want 1")
    for f in completers:
        if not calls(f, "llm_route.resolve_chat"):
            problems.append(f"{f.name} makes the completion but not the llm_route.resolve_chat call")
        if not any(imp in list(ast.walk(f)) for imp in gso_imports):
            problems.append(f"{f.name} makes the completion but the route import isn't inside it")
    return problems


def test_wi_m2_06_the_completion_and_the_route_call_share_one_function():
    import genie_one_eval.scorers.ai as ai

    assert route_structure(open(ai.__file__).read()) == []


@pytest.mark.parametrize(
    "source",
    [
        # the round-4 shape: the route in one function, the completion in another
        "def a():\n    from genie_space_optimizer.optimization import llm_client, llm_route\n    return llm_route.resolve_chat('h', 'e', 'c')\n\n"
        "def b(client):\n    return client.chat.completions.create(model='m')\n",
        # an aliased route import
        "def a(client):\n    from genie_space_optimizer.optimization import llm_route as r\n    r.resolve_chat('h', 'e', 'c')\n    return client.chat.completions.create(model='m')\n",
        # a module-level import beside the lazy one
        "from genie_space_optimizer.optimization import llm_route\n\n"
        "def a(client):\n    from genie_space_optimizer.optimization import llm_route\n    llm_route.resolve_chat('h', 'e', 'c')\n    return client.chat.completions.create(model='m')\n",
        # another binding of the route helper
        "def a(client):\n    from genie_space_optimizer.optimization import llm_route\n    resolve_chat = llm_route.resolve_chat\n"
        "    resolve_chat('h', 'e', 'c')\n    return client.chat.completions.create(model='m')\n",
        # the completion with no route call at all
        "def a(client):\n    from genie_space_optimizer.optimization import llm_route\n    return client.chat.completions.create(model='m')\n",
    ],
)
def test_wi_m2_06_the_route_structure_check_refuses_other_shapes(source):
    assert route_structure(source)


def test_wi_m2_06_scorers_ai_names_no_url():
    import genie_one_eval.scorers.ai as ai

    text = open(ai.__file__).read()
    assert all(m not in text for m in ("/ai-gateway/", "/serving-endpoints", "https://"))
