"""F-079 1.6b (2026-11-13 06:30; benchmark 1.18, mlflow_conventions 1.19): the generate job routes a
hand-off cell. Its question is the agent's own first: its first sample question, else its first benchmark question,
read from its serialized space as the app service principal. Only when it has none, or the space can't be read, one
handoff_question@1 call writes the question from the agent's title and description, and the reason is kept as a
class. The agent is asked as the evaluation identity, and never while an evaluation run of that identity is going."""

import copy
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from databricks.sdk import errors as sdk_errors

from genie_one_eval.contracts.benchmark import Provenance
from genie_one_eval.generate import agent_questions as aq
from genie_one_eval import group_ask
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.qualify import qualify
from genie_one_eval.generate.qualify_checks import Candidate, error_class
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.scorers.ai import ModelCalls
from genie_one_eval.store.ddl import GENERATE_RUNS, RUNS
from genie_one_eval.store.sql import SqlResult

from . import test_wi_m3g_05_agent_route as ar
from . import test_wi_m3g_10_phases as p10
from .test_wi_m3g_08_gate_qualify import Model, answer, helper
from .test_wi_m3g_10_phases import mlf  # noqa: F401 - the fixture

AGENT = ar.AGENT
TITLE, DESCRIPTION = "Open orders", "Answers questions about open orders by region and status."
SECRET = "workspace-text-dont-leak"
# No period named: the hand-off route has no as_of, so a relative period would be refused.
WRITTEN = "Which regions have the most open orders by status?"
CONTEXT = f"{TITLE}\n{DESCRIPTION}"


def serialized(samples=(), benchmarks=(), **over):
    doc = {"version": 2,
           "config": {"sample_questions": [{"id": f"s{i}", "question": q} for i, q in enumerate(samples)]},
           "benchmarks": {"questions": [{"id": f"b{i}", "question": q,
                                         "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}
                                        for i, q in enumerate(benchmarks)]}}
    return json.dumps({**doc, **over})


def space(serialized_space=None, title=TITLE, description=DESCRIPTION):
    return SimpleNamespace(space_id=AGENT, title=title, description=description, serialized_space=serialized_space)


class Reads:
    """The two reads: the app service principal's (with the serialized space) and the evaluation identity's (title
    and description only). An exception answer is raised."""

    def __init__(self, app, eval_space=None):
        self.app, self.eval_space = app, eval_space if eval_space is not None else space()
        self.calls = []

    def read_space(self, agent_id):
        self.calls.append(("app", agent_id))
        if isinstance(self.app, BaseException):
            raise self.app
        return self.app

    def read_text(self, agent_id):
        self.calls.append(("eval", agent_id))
        if isinstance(self.eval_space, BaseException):
            raise self.eval_space
        return self.eval_space


class Writer:
    def __init__(self, raw=None):
        self.raw, self.calls = answer(question=WRITTEN) if raw is None else raw, []

    def __call__(self, prompt, payload):
        self.calls.append((prompt.ref, copy.deepcopy(payload)))
        if isinstance(self.raw, BaseException):
            raise self.raw
        return self.raw


def asked(reads, writer=None):
    return aq.handoff_question(AGENT, read_space=reads.read_space, read_text=reads.read_text, write=writer)


# --- the question: the agent's own first ---------------------------------------------------------------
def test_the_agents_first_sample_question_is_asked_and_no_model_is_called():
    reads, writer = Reads(space(serialized([["Which region has ", "the most open orders?"], ["Second?"]],
                                           [["A benchmark question?"]]))), Writer()
    got = asked(reads, writer)
    assert (got.question, got.source, got.fallback) == ("Which region has the most open orders?", "agent_sample", None)
    assert got.source_ref == f"agent_sample:{AGENT}/s0"
    assert got.context == CONTEXT
    assert reads.calls == [("app", AGENT)] and writer.calls == []


def test_with_no_sample_question_its_first_benchmark_question_is_asked():
    reads, writer = Reads(space(serialized([], [["  "], ["What is the open order count?"]]))), Writer()
    got = asked(reads, writer)
    assert (got.question, got.source, got.fallback) == ("What is the open order count?", "agent_benchmark", None)
    assert got.source_ref == f"agent_benchmark:{AGENT}/b1"
    assert writer.calls == []


@pytest.mark.parametrize("samples", [[["Line one\nline two?"]], [["x" * 2001]], [[" "]], [[]]])
def test_a_sample_that_isnt_one_usable_question_is_passed_over(samples):
    got = asked(Reads(space(serialized(samples + [["The usable one?"]]))), Writer())
    assert (got.question, got.source_ref) == ("The usable one?", f"agent_sample:{AGENT}/s{len(samples)}")


@pytest.mark.parametrize("doc", [serialized(), json.dumps({"version": 2}), json.dumps({"config": {}}),
                                 json.dumps({"config": {"sample_questions": []}, "benchmarks": {}})])
def test_an_agent_with_no_question_gets_one_model_written_question(doc):
    reads, writer = Reads(space(doc)), Writer()
    got = asked(reads, writer)
    assert (got.question, got.source, got.fallback, got.source_ref) == (WRITTEN, "model_written",
                                                                         "no_agent_questions", None)
    assert writer.calls == [("handoff_question@1", {"title": TITLE, "description": DESCRIPTION})]
    assert reads.calls == [("app", AGENT)]  # the title came with the space


@pytest.mark.parametrize("exc", [sdk_errors.PermissionDenied(SECRET), sdk_errors.NotFound(SECRET),
                                 RuntimeError(SECRET)])
def test_a_space_the_app_service_principal_cant_read_falls_back_with_the_errors_class(exc):
    reads, writer = Reads(exc, space(title="Orders (eval view)", description=None)), Writer()
    got = asked(reads, writer)
    assert (got.source, got.fallback) == ("model_written", f"read_error:{error_class(exc)}")
    assert SECRET not in got.fallback
    assert reads.calls == [("app", AGENT), ("eval", AGENT)]  # the evaluation identity can see what it asks
    assert writer.calls == [("handoff_question@1", {"title": "Orders (eval view)", "description": ""})]
    assert got.context == "Orders (eval view)\n"


@pytest.mark.parametrize("doc", [None, 7, "", "{not json", "[]", json.dumps({"config": []}),
                                 json.dumps({"config": {"sample_questions": {}}}),
                                 json.dumps({"config": {"sample_questions": [{"question": ["No id?"]}]}}),
                                 json.dumps({"config": {"sample_questions": [{"id": "s0", "question": "Not a list?"}]}}),
                                 json.dumps({"config": {"sample_questions": [{"id": "s0", "question": [7]}]}}),
                                 json.dumps({"benchmarks": {"questions": ["not an entry"]}})])
def test_a_serialized_space_off_its_shape_falls_back_unreadable(doc):
    reads, writer = Reads(space(doc)), Writer()
    got = asked(reads, writer)
    assert (got.source, got.fallback) == ("model_written", "read_error:SerializedSpaceUnreadable")
    assert reads.calls == [("app", AGENT)] and len(writer.calls) == 1


@pytest.mark.parametrize("writer, eval_space", [
    (None, None),  # no llm_endpoint: no call can write it
    (Writer(RuntimeError(SECRET)), None),
    (Writer("not json"), None), (Writer(answer(question="")), None), (Writer(answer(question="One?\nTwo?")), None),
    (Writer(answer(q="Which?")), None),
    (Writer(), sdk_errors.PermissionDenied(SECRET)),  # nor can its title be read
    (Writer(), space(title="", description=None)),  # nothing to write it from
    (Writer(), space(title=None)),
])
def test_a_question_no_call_can_write_is_unwritten_and_names_no_text(writer, eval_space):
    reads = Reads(sdk_errors.PermissionDenied(SECRET), eval_space)
    with pytest.raises(rt.QuestionUnwritten) as got:
        asked(reads, writer)
    assert SECRET not in str(got.value)


def test_the_prompt_is_registered_with_the_jobs_others_and_holds_no_workspace_text():
    assert aq.HANDOFF_QUESTION_V1.ref == "handoff_question@1"
    assert aq.HANDOFF_QUESTION_V1 in rg.GENERATE_PROMPTS
    assert TITLE not in aq.HANDOFF_QUESTION_V1.text and "{" in aq.HANDOFF_QUESTION_V1.text  # its reply shape only


# --- the route records the source ---------------------------------------------------------------------------
@pytest.mark.parametrize("source, fallback", [("agent_sample", None), ("model_written", "read_error:NotFound")])
def test_the_route_records_where_its_question_came_from(source, fallback):
    out = rt.route_agent(ar.handoff_cell(), question=ar.QUESTION, ask=ar.Ask(), as_of=None, timezone=ar.TZ,
                         source=source, fallback=fallback)
    assert (out.route.agent.question_source, out.route.agent.question_fallback) == (source, fallback)


@pytest.mark.parametrize("source, fallback", [("agent_sample", "no_agent_questions"), ("model_written", None),
                                              ("history", None), ("model_written", f"read_error:{SECRET}")])
def test_a_source_off_the_contract_is_refused_before_any_ask(source, fallback):
    ask = ar.Ask()
    with pytest.raises(ValueError):
        rt.route_agent(ar.handoff_cell(), question=ar.QUESTION, ask=ask, as_of=None, timezone=ar.TZ,
                       source=source, fallback=fallback)
    assert ask.calls == []


# --- qualify: a routing item's checks ------------------------------------------------------------------------
class NoWarehouse:
    def __init__(self):
        self.calls = []

    def __call__(self, sql, *, run_as):
        self.calls.append(sql)
        raise AssertionError("a routing item's SQL is never run at generate")


def routing_candidate(question=ar.QUESTION, rows=None):
    route_key = ar.key() if rows is None else rt.key_from_result(SqlResult(ar.COLS, rows), executed_at=ar.NOW)
    out = rt.route_agent(ar.handoff_cell(), question=question, ask=ar.Ask(rt.AgentReply("conv-1", "msg-1", ar.SQL,
                                                                                          route_key)),
                         as_of=None, timezone=ar.TZ, source="agent_sample", fallback=None)
    return Candidate(item_id="g-ab12cd34ef56ab7a", cell_id="c-ab12cd34ef56ab7b", question=question,
                     restatement="lookup", item_kind="keyed", expect="answer", route=out.route, key=out.key,
                     key_strength="routing", pattern_id=f"agent.{AGENT}.lookup:lookup",
                     provenance=Provenance.model_validate({"schema_version": 1, "origin": "real",
                                                           "source": f"agent_sample:{AGENT}/s0"}),
                     asset_ref=AGENT)


def gate(cand, contexts=None):
    warehouse, model, judge = NoWarehouse(), Model(p10.OTHER, round_trip_sql=answer(sql="SELECT 1")), helper()
    got = qualify([cand], execute=warehouse, contexts={AGENT: CONTEXT} if contexts is None else contexts,
                  metadata={}, phraser_model=p10.PHRASER, round_trip=model, repair=judge, quality=judge)
    assert warehouse.calls == [] and model.calls == [] and judge.calls == []  # no SQL, no model call, no repair
    return got[0]


def checks(q):
    return {c.check: (c.outcome, c.reason) for c in q.qualification.checks}


def test_a_routing_item_runs_non_empty_row_cap_duplicate_and_leaks_context_only():
    q = gate(routing_candidate())
    assert q.qualification.state == "qualified" and q.qualification.reasons == []
    assert checks(q) == {
        "deterministic": ("not_run", "routing_item"), "non_empty": ("pass", None), "row_cap": ("pass", None),
        "literal_values": ("not_run", "routing_item"), "round_trip": ("not_run", "routing_item"),
        "degenerate_key": ("not_run", "routing_item"), "quality": ("not_run", "routing_item"),
        "duplicate": ("pass", None), "leaks_context": ("pass", None)}
    assert q.candidate.key_strength == "routing" and q.qualification.repair.attempted is False


def test_a_routing_question_its_agents_text_holds_is_excluded_and_never_reworded():
    q = gate(routing_candidate(question=DESCRIPTION))
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["leaks_context:question_in_context"])
    assert q.candidate.question == DESCRIPTION


def test_a_routing_item_with_no_rows_or_no_context_is_excluded():
    q = gate(routing_candidate(rows=[]))
    assert q.qualification.reasons == ["non_empty:no_rows"]
    q = gate(routing_candidate(), contexts={})
    assert q.qualification.reasons == ["leaks_context:undecidable"]


# --- the job --------------------------------------------------------------------------------------------------
GROUP = "g1e-asking-group"
GROUP_ID = "4321"
GROUP_CONFIG = json.dumps({"schema_version": 1, "asking_groups": [
    {"group_name": GROUP, "group_id": GROUP_ID, "source": "default"}]}, sort_keys=True)
CTX = group_ask.RunnerContext(child_notebook_path="/Workspace/Shared/g1e/jobs/run_ask_as_group",
                              environments=(), environment_key="ask")


class AppGenie:
    """The app service principal's ``w.genie``: ``get_space`` only; it never asks. A failing answer is raised for the
    serialized read (the one the app's read is for); the plain read answers with the space's title and description."""

    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def get_space(self, space_id, include_serialized_space=None):
        self.calls.append(("get_space", space_id, include_serialized_space))
        if not isinstance(self.answer, BaseException):
            return self.answer
        if include_serialized_space:
            raise self.answer
        return space()


class GroupJobs:
    """The submitter's Jobs calls, run in-process: each submitted asking run's tasks are the child
    (``group_ask.agent_child``) on the group's own client, and each task's output is the child's JSON exit value.
    ``fail`` makes every asking run fail, with its words."""

    def __init__(self, group_client, *, fail=False):
        self.client, self.fail, self.submitted, self.tasks = group_client, fail, [], {}

    def submit(self, body):
        self.submitted.append(body)
        run_id = 9000 + len(self.submitted)
        for n, task in enumerate(body["tasks"]):
            self.tasks[run_id * 10 + n] = task["notebook_task"]["base_parameters"]
        return {"run_id": run_id}

    def get_run(self, run_id):
        body = self.submitted[run_id - 9001]
        result = "FAILED" if self.fail else "SUCCESS"
        tasks = [{"task_key": t["task_key"], "run_id": run_id * 10 + n, "state": {"result_state": result}}
                 for n, t in enumerate(body["tasks"])]
        return {"run_page_url": f"https://workspace.example.com/#job/run/{run_id}", "tasks": tasks,
                "state": {"life_cycle_state": "TERMINATED", "result_state": result,
                          "state_message": "the asking task failed"}}

    def get_output(self, task_run_id):
        if self.fail:
            return {"error": "the asking task failed"}
        out = group_ask.agent_child(self.tasks[task_run_id], workspace_client=self.client)
        return {"notebook_output": {"result": json.dumps(out, sort_keys=True)}}


def agent_asset():
    return {"ref": AGENT, "kind": "genie_agent", "included_because": [{"via": "explicit", "ref": AGENT}],
            "certification": {"status": "unknown", "source": None}, "has_comment": True,
            "use_30d": 12, "status": "ok", "read_as": "app_sp"}


def with_agent_row():
    definition = p10.definition_doc(assets=[{"kind": "metric_view", "ref": p10.MV}, {"kind": "genie_agent", "ref": AGENT}])
    resolution = p10.resolution_doc()
    resolution["assets"].append(agent_asset())
    sem = p10.metric_view_semantics(p10.MV, p10.YAML, column_types=p10.TYPES)
    plan = p10.default_plan(definition, resolution, [sem], created_by="demo-user",
                            created_at="2026-11-04T10:00:00Z", plan_version=2).plan
    return p10.scope_row(definition=definition, resolution=resolution, plan=plan)


class Rig:
    def __init__(self, app_space=None, *, group_genie=None, group=True, writer_answer=None, jobs_fail=False):
        self.engine, self.store = p10._store(row=with_agent_row())
        w = p10.client()
        w.genie = self.app = AppGenie(space(serialized([["Which region has the most open orders?"]]))
                                      if app_space is None else app_space)
        self.genie = group_genie or ar.Genie()  # the asking group's own client: its asks, as the child makes them
        self.jobs = GroupJobs(SimpleNamespace(genie=self.genie), fail=jobs_fail)
        self.phases = rg.GeneratePhases(w, now=lambda: p10.NOW, group_jobs=self.jobs, group_context=CTX)
        phrase = Model(p10.PHRASER, phrase_question=p10.questions(),
                       handoff_question=writer_answer or answer(question=WRITTEN))
        self.completers = p10.completers(phrase=phrase)
        self.run = p10._run(self.store, self.completers)
        if group:  # the start wrote the run's asking group (generate_runs.config_json, ADR-118 AU-4 decision 1)
            self.store.merge(GENERATE_RUNS, [{
                "generate_run_id": p10.RUN_ID, "scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2,
                "benchmark_version": None, "status": "queued", "phase": None, "triggered_by": "demo-user",
                "job_run_id": None, "summary_json": None, "started_at": p10.NOW, "finished_at": None, "error": None,
                "config_json": GROUP_CONFIG}])

    def cell(self):
        return next(c for c in self.run.plan.cells if c.route_type == "agent_handoff")

    def outcome(self):
        return p10.by_cell(self.run.routes)[self.cell().cell_id]

    def asks(self):
        return [c for c in self.genie.calls if c[0] == "start"]

    def asking_runs(self):
        row = self.store.select(GENERATE_RUNS, generate_run_id=p10.RUN_ID)[0]
        return json.loads(row["config_json"]).get("asking_runs", [])

    def running(self, group_id=GROUP_ID, started=None):
        self.store.ensure_tables()
        config = json.dumps({"asking_groups": [{"group_name": "other", "group_id": group_id, "source": "chosen"}]})
        self.store.merge(RUNS, [{"run_id": "r-other", "question_set_ref": "/Volumes/main/genie_one_eval/sets/a.yaml",
                                 "status": "running", "triggered_by": "demo-user", "eval_identity": "group",
                                 "repeats": 2, "started_at": started or p10.NOW - timedelta(minutes=5),
                                 "config_json": config}])


def test_the_job_asks_a_handoff_cell_as_the_asking_group_with_the_agents_own_question():
    r = Rig()
    p10.through(r.phases, r.run, "qualify")
    o = r.outcome()
    assert o.excluded is None and o.key_strength == "routing"
    assert (o.route.kind, o.route.run_as) == ("agent", "eval_sp")  # benchmark 1.18's label for a hand-off cell, kept
    assert (o.route.agent.question_source, o.route.agent.question_fallback) == ("agent_sample", None)
    # the app service principal reads (route's semantics read, then the question's); it never asks
    assert r.app.calls == [("get_space", AGENT, True)] * 2
    assert r.asks() == [("start", AGENT, "Which region has the most open orders?", ar.agent_ask.ASK_TIMEOUT)]
    # one asking run, as the group: one agent-mode task that asks the question; no clearing and no probe
    [body] = r.jobs.submitted
    assert body["run_as"] == {"group_name": GROUP}
    [task] = body["tasks"]
    assert task["notebook_task"]["notebook_path"] == CTX.child_notebook_path
    params = task["notebook_task"]["base_parameters"]
    assert (params["mode"], params["agent_id"], params["group_id"]) == ("agent", AGENT, GROUP_ID)
    assert [(a["group_id"], a["status"], a["question_error"]) for a in r.asking_runs()] == [(GROUP_ID, "succeeded", None)]
    cand = next(c for c in r.run.candidates if c.cell_id == r.cell().cell_id)
    assert cand.question == "Which region has the most open orders?"
    assert (cand.provenance.origin, cand.provenance.source) == ("real", f"agent_sample:{AGENT}/s0")
    assert r.completers.phrase.asked("handoff_question") == []
    q = next(q for q in r.run.qualified if q.candidate.cell_id == r.cell().cell_id)
    assert q.qualification.state == "qualified"


def test_a_model_written_handoff_question_is_asked_and_kept_generated():
    r = Rig(space(serialized()))
    p10.through(r.phases, r.run, "phrase")
    o = r.outcome()
    assert (o.route.agent.question_source, o.route.agent.question_fallback) == ("model_written", "no_agent_questions")
    assert r.asks()[0][2] == WRITTEN
    assert r.completers.phrase.asked("handoff_question") == [{"title": TITLE, "description": DESCRIPTION}]
    cand = next(c for c in r.run.candidates if c.cell_id == r.cell().cell_id)
    assert (cand.question, cand.provenance.origin, cand.provenance.source) == (WRITTEN, "generated", None)


def test_the_model_written_question_is_traced_and_costed_under_its_cell(monkeypatch):
    r = Rig(space(serialized()))
    real, subjects = rg.handoff_question, []

    def handoff_question(agent_id, *, read_space, read_text, write):
        def traced(prompt, payload):
            subjects.append((prompt.ref, r.run.calls.subject))
            return write(prompt, payload)
        return real(agent_id, read_space=read_space, read_text=read_text, write=traced)

    monkeypatch.setattr(rg, "handoff_question", handoff_question)
    p10.through(r.phases, r.run, "route")
    assert subjects == [("handoff_question@1", r.cell().cell_id)]
    assert r.run.calls.subject is None


def test_no_asking_group_excludes_handoff_cells_before_any_read_or_ask():
    r = Rig(group=False)
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded == "route_error:no_eval_identity"
    assert r.app.calls == [("get_space", AGENT, True)]  # route's semantics read only: no question is read
    assert r.genie.calls == [] and r.jobs.submitted == []


def test_an_asking_run_that_fails_excludes_the_cell_by_class_and_records_its_words():
    r = Rig(jobs_fail=True)
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded == "route_error:other"
    [entry] = r.asking_runs()
    assert (entry["status"], entry["asking_run_id"]) == ("failed", 9001)
    assert entry["error"] == "asking run 9001 failed: the asking task failed"
    assert r.genie.calls == []  # nothing was asked


@pytest.mark.parametrize("message, expected", [
    (ar.message(status="FAILED"), ("route_error:AgentUnanswered", "AgentUnanswered")),
    (RuntimeError(SECRET), ("route_error:other", "other")),
])
def test_a_question_the_agent_cant_answer_excludes_its_cell_by_class_and_the_step_goes_on(message, expected):
    r = Rig(group_genie=ar.Genie(msg=message))
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded == expected[0] and SECRET not in r.outcome().excluded
    [entry] = r.asking_runs()  # the asking run itself succeeded: the question is its own answer
    assert (entry["status"], entry["question_error"]) == ("succeeded", expected[1])


def test_a_running_run_asking_as_the_group_stops_the_ask():
    r = Rig()
    r.running()
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded == "route_error:RunInProgress" and r.asks() == [] and r.jobs.submitted == []


@pytest.mark.parametrize("group_id, started", [("9999", None), (GROUP_ID, p10.NOW - timedelta(hours=9))])
def test_a_run_of_another_group_or_past_the_guard_window_doesnt(group_id, started):
    r = Rig()
    r.running(group_id, started)
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded is None and len(r.asks()) == 1


def test_runs_that_cant_be_read_stop_the_ask(monkeypatch):
    r = Rig()
    monkeypatch.setattr(r.store, "runs_in_progress_for_groups", lambda *a, **kw: (_ for _ in ()).throw(OSError(SECRET)))
    p10.through(r.phases, r.run, "route")
    assert r.outcome().excluded == "route_error:RunsUnread" and r.asks() == []


def test_the_other_cells_route_as_before():
    r, before = Rig(), Rig(group=False)
    p10.through(r.phases, r.run, "route")
    p10.through(before.phases, before.run, "route")
    agent = r.cell().cell_id
    assert [(o.cell_id, o.excluded) for o in r.run.routes if o.cell_id != agent] == \
        [(o.cell_id, o.excluded) for o in before.run.routes if o.cell_id != agent]


def test_a_stored_handoff_item_holds_its_source(mlf):
    r = Rig(sdk_errors.PermissionDenied(SECRET))
    assert rg.generate(r.run.params, r.store, r.phases, r.completers, ModelCalls(), now=lambda: p10.NOW) == 0
    rows = [row for row in r.store.select(rg.BENCHMARK_ITEMS, scope_id="finance-revenue")
            if row.get("key_strength") == "routing"]
    assert rows, "the hand-off item is stored"
    route = json.loads(rows[0]["golden_route_json"])
    assert (route["agent"]["question_source"], route["agent"]["question_fallback"]) == (
        "model_written", "read_error:PermissionDenied")
    assert SECRET not in json.dumps(rows[0], default=str)


# --- review B P3-4: the agent's question ID is checked before it reaches Provenance.source ----------------------
def _doc_with_sample_id(question_id):
    return json.dumps({"version": 2,
                       "config": {"sample_questions": [{"id": question_id, "question": ["A bad-ID question?"]}]},
                       "benchmarks": {"questions": [{"id": "b0", "question": ["The benchmark one?"],
                                                     "answer": [{"format": "SQL", "content": ["SELECT 1"]}]}]}})


@pytest.mark.parametrize("bad_id", ["s/0", "s:0", "s 0", "s\n0", "s​0", "s 0", "../s0", "x" * 65])
def test_wi_m3g_05_a_question_id_off_the_allowed_shape_is_passed_over(bad_id):
    # Fail closed: the entry is not a usable question, so the next one (here the benchmark's) is asked, and the bad
    # ID never reaches the provenance string <source>:<agent_id>/<question id>.
    got = asked(Reads(space(_doc_with_sample_id(bad_id))), Writer())
    assert (got.question, got.source, got.source_ref) == ("The benchmark one?", "agent_benchmark", f"agent_benchmark:{AGENT}/b0")


@pytest.mark.parametrize("good_id", ["0123456789abcdef0123456789abcdef", "sample_q-1", "s0"])
def test_wi_m3g_05_a_question_id_of_the_allowed_shape_is_kept(good_id):
    got = asked(Reads(space(_doc_with_sample_id(good_id))), Writer())
    assert got.source_ref == f"agent_sample:{AGENT}/{good_id}"
