"""The MCP route's guardrail (JSON-RPC -32003) is named guardrail_refused, and a run switches once to the Genie One API.

Synthetic throughout: a scripted MCP transport, fake Jobs and store, a fake API target. No Databricks call.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval import ask, group_ask, pipeline
from genie_one_eval.contracts.observation import (
    GUARDRAIL_REFUSED,
    GUARDRAIL_WORDS,
    Observation,
    ObservationError,
    errored_reason,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.run import AskingGroup, RunConfig
from genie_one_eval.group_ask import CHILD_KEYS, AskingError, Item
from genie_one_eval.persona_ask import PersonaRow, Route
from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget, HttpResponse
from genie_one_eval.contracts.target import API, MCP, TargetRecord, refused_words, switched_words
from genie_one_eval.targets.run_target import RunTargetSwitch
RUN = "11111111-2222-4333-8444-555555555555"
ASKED = datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc)
QS = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"
CHOSEN = AskingGroup("analysts-synthetic", "1001", "chosen")
CHILD = "/Workspace/synthetic/jobs/run_ask_as_group"
CTX = group_ask.RunnerContext(child_notebook_path=CHILD, environments=({"environment_key": "default",
                                                                       "spec": {"environment_version": "4"}},),
                              environment_key="default")
POLICY_TEXT = "POLICY TEXT THAT MUST NEVER BE RECORDED"


# --- the MCP mapping: exactly -32003 is guardrail_refused ------------------------------------------------------------

class ScriptedMcp:
    """Answers initialize and the notification, and refuses genie_ask with one JSON-RPC error code."""

    def __init__(self, code):
        self.code = code

    def post(self, url, headers, body, timeout):
        msg = json.loads(body)
        if "id" not in msg:  # the initialized notification
            return HttpResponse(202, {}, "")
        if msg["method"] == "initialize":
            out = {"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18", "capabilities": {}}}
        else:  # tools/call genie_ask
            out = {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": self.code, "message": POLICY_TEXT}}
        return HttpResponse(200, {"content-type": "application/json"}, json.dumps(out))


def _mcp_ask(code):
    target = GenieOneMcpTarget(host="https://synthetic.example", workspace_id="1", token_provider=lambda force: "t",
                               transport=ScriptedMcp(code), sleep=lambda s: None, poll_interval=0)
    return target.ask("Which route is busiest?", identity="1001", run_id=RUN, question_id="q0", repeat=1)


def test_minus_32003_is_guardrail_refused_with_the_fixed_words_and_the_policy_text_is_never_kept():
    obs = _mcp_ask(-32003)
    assert obs.status == "error"
    assert obs.error.code == GUARDRAIL_REFUSED
    assert obs.error.message == GUARDRAIL_WORDS
    assert obs.error.retryable is False
    assert POLICY_TEXT not in obs.model_dump_json()
    assert obs.target == MCP


@pytest.mark.parametrize("code", [-32602, -32000, -32603, "-32003", 32003, None])
def test_no_other_code_is_guardrail_refused(code):
    obs = _mcp_ask(code)
    assert obs.error.code == "tool_error"
    assert obs.error.message != GUARDRAIL_WORDS


def test_errored_reason_tells_the_guardrail_from_any_other_error():
    refused = Observation(run_id=RUN, question_id="q0", repeat=1, identity="1001", status="error",
                          error=ObservationError(code=GUARDRAIL_REFUSED, message=GUARDRAIL_WORDS, retryable=False),
                          asked_at=ASKED, polls=0)
    timed = refused.model_copy(update={"error": ObservationError(code="timeout", message="t", retryable=True)})
    assert errored_reason(refused) == "guardrail_refused"
    assert errored_reason(timed) == "repeat_error"


# --- the one switch decision ------------------------------------------------------------------------------------------

def test_the_first_refusal_switches_once_when_the_api_is_available_and_records_where():
    calls = []
    record = TargetRecord()
    switch = RunTargetSwitch(record, available=lambda: calls.append(1) or True)
    assert record.current() == MCP
    assert switch.refused(question_id="q3", repeat=2) is True
    assert switch.refused(question_id="q4", repeat=1) is False  # already on the API: no second switch
    assert record.current() == API
    assert record.at == {"question_id": "q3", "repeat": 2}
    assert record.reason == GUARDRAIL_REFUSED
    assert len(calls) == 1  # the check is made once, at the first refusal


def test_no_switch_when_the_api_is_not_available_and_the_run_stays_on_mcp():
    record = TargetRecord()
    switch = RunTargetSwitch(record, available=lambda: False)
    assert switch.refused(question_id="q0", repeat=1) is False
    assert switch.refused(question_id="q1", repeat=1) is False
    assert record.as_doc() == {"initial": "mcp", "switched_to": None, "at": None, "reason": None}


def test_a_run_from_before_the_target_reads_as_initial_mcp_and_round_trips():
    assert TargetRecord.from_doc(None).as_doc() == {"initial": "mcp", "switched_to": None, "at": None, "reason": None}
    switched = TargetRecord.from_doc({"initial": "mcp", "switched_to": "api", "at": {"question_id": "q3", "repeat": 2},
                                      "reason": "guardrail_refused"})
    assert switched.current() == API
    assert switched.as_doc()["at"] == {"question_id": "q3", "repeat": 2}


def test_the_words_come_from_one_place():
    assert switched_words(3) == "Asked through the Genie One API after the MCP route's policy refused (3 asks)"
    assert refused_words() == GUARDRAIL_WORDS
    assert "data-exfiltration guardrail" in GUARDRAIL_WORDS and "owner" in GUARDRAIL_WORDS


# --- the in-process path: ask_question re-asks the refused repeat through the API -------------------------------------

class ScriptedTarget:
    def __init__(self, obs_fn):
        self.obs_fn = obs_fn
        self.asked = []

    def ask(self, question, *, identity, run_id, question_id, repeat, **kw):
        self.asked.append((question_id, repeat))
        return self.obs_fn(question_id, repeat).model_copy(update={"target": self.name})


class _Store:
    def __init__(self):
        self.obs = []

    def upsert_observation(self, obs, created_at=None):
        self.obs.append(obs)


def _refused(question_id, repeat):
    return Observation(run_id=RUN, question_id=question_id, repeat=repeat, identity="1001", status="error",
                       error=ObservationError(code=GUARDRAIL_REFUSED, message=GUARDRAIL_WORDS, retryable=False),
                       asked_at=ASKED, error_at=ASKED, polls=0)


def _answered(question_id, repeat):
    return Observation(run_id=RUN, question_id=question_id, repeat=repeat, identity="1001", status="completed",
                       asked_at=ASKED, completed_at=ASKED, polls=1, final_answer="synthetic")


def _in_process(switch, mcp, api):
    store = _Store()
    obs = ask.ask_question("Which route is busiest?", run_id=RUN, identity="1001", question_id="q0", repeat=1,
                           route=Route(persona="base", run_as=None, target=mcp), store=store, now=ASKED,
                           switch=switch, api_target=api)
    return obs, store


def test_in_process_the_refused_repeat_is_asked_again_through_the_api_once_and_recorded():
    mcp, api = ScriptedTarget(_refused), ScriptedTarget(_answered)
    mcp.name, api.name = MCP, API
    record = TargetRecord()
    obs, store = _in_process(RunTargetSwitch(record, available=lambda: True), mcp, api)
    assert obs.status == "completed" and obs.target == API
    assert api.asked == [("q0", 1)] and mcp.asked == [("q0", 1)]
    assert store.obs == [obs]  # the refused MCP repeat is not stored: the API's answer replaces it
    assert record.switched_to == API and record.at == {"question_id": "q0", "repeat": 1}


def test_in_process_without_an_available_api_the_refusal_is_the_repeats_observation():
    mcp, api = ScriptedTarget(_refused), ScriptedTarget(_answered)
    mcp.name, api.name = MCP, API
    record = TargetRecord()
    obs, _ = _in_process(RunTargetSwitch(record, available=lambda: False), mcp, api)
    assert obs.error.code == GUARDRAIL_REFUSED and obs.target == MCP
    assert api.asked == []
    assert record.switched_to is None


# --- the child: the target is handed down, never decided ------------------------------------------------------------

class ChildTarget:
    name = MCP

    def __init__(self, name=MCP):
        self.name = name
        self.asked = []

    def probe(self, *, run_id="-"):
        return {"status": "ok", "http_status": 200, "tools": ["genie_ask"]}

    def ask(self, question, *, identity, run_id, question_id, repeat, order_sensitive=False, raw_sink=None, spec=None,
            conversation_id=None):
        self.asked.append((question_id, repeat))
        return _answered(question_id, repeat).model_copy(update={"target": self.name})


def _child_params(target):
    return group_ask.child_params(mode="ask", run_id=RUN, group=CHOSEN, warehouse_id="wh-synthetic", guard_at=ASKED.isoformat(),
                                  concurrency=1, items=[Item(question_id="q0", question="Q?", repeat=1,
                                                             order_sensitive=False, persona="base", alone=False)],
                                  target=target)


def test_the_target_is_a_child_notebook_key_and_the_child_asks_through_the_one_handed_down():
    assert "target" in CHILD_KEYS
    mcp, api = ChildTarget(MCP), ChildTarget(API)
    out = group_ask.run_child(_child_params(API), workspace_client=None, workspace_id="1", target=mcp, ask_api=api)
    assert api.asked == [("q0", 1)] and mcp.asked == []
    assert out["observations"][0]["target"] == API
    out = group_ask.run_child(_child_params(MCP), workspace_client=None, workspace_id="1", target=mcp, ask_api=api)
    assert mcp.asked == [("q0", 1)] and api.asked == [("q0", 1)]
    assert out["observations"][0]["target"] == MCP


def test_a_child_given_no_valid_target_refuses_it_and_the_submitter_refuses_to_build_one():
    with pytest.raises(AskingError, match="target must be mcp or api"):
        group_ask.run_child(dict(_child_params(MCP), target="bogus"), workspace_client=None, workspace_id="1",
                            target=ChildTarget(MCP))
    with pytest.raises(ValueError, match="target"):
        group_ask.child_params(mode="ask", run_id=RUN, group=CHOSEN, warehouse_id="w", guard_at="", concurrency=1,
                               target="bogus")


# --- the group path: the submitter switches once and re-asks the refused repeat through the child as the API ------

class RoundsJobs:
    """Each submit is one round: its task outputs, by the task run ID the submitter reads (round * 1000 + task index)."""

    def __init__(self, rounds):
        self.rounds = rounds
        self.bodies: list[dict] = []

    def submit(self, body):
        self.bodies.append(body)
        return {"run_id": len(self.bodies)}

    def get_run(self, run_id):
        body = self.bodies[run_id - 1]
        tasks = [{"task_key": t["task_key"], "run_id": run_id * 1000 + n, "state": {"result_state": "SUCCESS"}}
                 for n, t in enumerate(body["tasks"])]
        return {"run_id": run_id, "run_page_url": "https://synthetic.example/run", "tasks": tasks,
                "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}}

    def get_output(self, task_run_id):
        round_no, n = divmod(task_run_id, 1000)
        return self.rounds[round_no - 1][n]


class GroupStore:
    def __init__(self, questions):
        self.row = {"run_id": RUN, "config_json": "{}"}
        self.questions_rows = questions
        self.obs = []

    def get_run(self, run_id):
        return self.row

    def update_run(self, run_id, **fields):
        if "config_json" in fields:
            self.row["config_json"] = fields["config_json"]

    def questions(self, run_id):
        return self.questions_rows

    def observations(self, run_id):
        return []

    def scripted_turns(self, run_id):
        return []

    def runs_in_progress_for_groups(self, group_ids, *, since, exclude_run_id):
        return []

    def upsert_observation(self, obs, created_at=None):
        self.obs.append(obs)

    def write_raw(self, run_id, question_id, repeat, payload):
        pass


def _exit(doc):
    return {"notebook_output": {"result": json.dumps(doc), "truncated": False}}


def _clear_exit():
    return _exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0, "kept_recent": 0}})


def _ask_exit(*obs):
    return _exit({"mode": "ask", "observations": [o.model_dump(mode="json") for o in obs], "raw": []})


def _group_config():
    return RunConfig(question_set_ref=QS, catalog="main", warehouse_id="wh-synthetic", repeats=1, asking_groups=(CHOSEN,))


def _run_group(monkeypatch, rounds, *, available, questions=None, config=None, group_for=None, registry=None):
    questions = questions or [Question(id="q0", question="Q0?", persona="base"),
                              Question(id="q1", question="Q1?", persona="base")]
    store = GroupStore(questions)
    checks = []
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: dict(registry or {}))
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)
    monkeypatch.setattr(pipeline, "_api_available", lambda run_id, s: checks.append(1) or available)
    if group_for is not None:
        monkeypatch.setattr(group_ask, "group_for", group_for)
    jobs = RoundsJobs(rounds)
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=jobs, group_context=CTX)
    writes = []
    update_run = store.update_run
    store.update_run = lambda run_id, **fields: (writes.append(json.loads(fields["config_json"]).get("target"))
                                                 if "config_json" in fields else None, update_run(run_id, **fields))
    pipeline._ask_as_groups(RUN, config or _group_config(), s)
    store.target_writes, store.checks = writes, checks
    return jobs, store


def _record(store):
    return json.loads(store.row["config_json"])["target"]


def _targets(jobs):
    return [b["tasks"][1]["notebook_task"]["base_parameters"]["target"] for b in jobs.bodies]


def _asked_items(body):
    """The (question_id, repeat) an asking run's ask tasks were handed, in task order."""
    out = []
    for task in body["tasks"][1:]:
        out += [(i["question_id"], i["repeat"]) for i in json.loads(task["notebook_task"]["base_parameters"]["items"])]
    return out


def _switched_at(question_id, repeat=1):
    return {"initial": "mcp", "switched_to": "api", "at": {"question_id": question_id, "repeat": repeat},
            "reason": "guardrail_refused"}


def _mcp(obs):
    return obs.model_copy(update={"target": MCP})


def _api(obs):
    return obs.model_copy(update={"target": API})


def test_the_group_path_switches_once_and_re_asks_the_refused_repeat_through_the_api(monkeypatch):
    mcp_round = {0: _clear_exit(), 1: _ask_exit(_mcp(_refused("q0", 1)), _mcp(_answered("q1", 1)))}
    api_round = {0: _clear_exit(), 1: _ask_exit(_api(_answered("q0", 1)))}
    jobs, store = _run_group(monkeypatch, [mcp_round, api_round], available=True)
    assert _targets(jobs) == [MCP, API]  # the parent hands the target down; the second asking run asks through the API
    assert _asked_items(jobs.bodies[1]) == [("q0", 1)]
    # q1 was answered through MCP in the same asking run (in flight at the refusal): kept, never asked again
    assert sorted((o.question_id, o.target) for o in store.obs) == [("q0", API), ("q1", MCP)]
    assert _record(store) == _switched_at("q0")


def test_a_group_run_whose_second_ask_is_refused_switches_the_rest_and_records_the_target_once(monkeypatch):
    questions = [Question(id=f"q{n}", question=f"Q{n}?", persona="base") for n in range(3)]
    mcp_round = {0: _clear_exit(), 1: _ask_exit(_mcp(_answered("q0", 1)), _mcp(_refused("q1", 1)),
                                                _mcp(_refused("q2", 1)))}
    api_round = {0: _clear_exit(), 1: _ask_exit(_api(_answered("q1", 1)), _api(_answered("q2", 1)))}
    jobs, store = _run_group(monkeypatch, [mcp_round, api_round], available=True, questions=questions)
    assert _targets(jobs) == [MCP, API]
    assert _asked_items(jobs.bodies[1]) == [("q1", 1), ("q2", 1)]  # every refused repeat, through the API
    assert sorted((o.question_id, o.target, o.status) for o in store.obs) == [
        ("q0", MCP, "completed"), ("q1", API, "completed"), ("q2", API, "completed")]
    assert _record(store) == _switched_at("q1")  # at: the first refused repeat, the second ask
    seen = [w for n, w in enumerate(store.target_writes) if w is not None and (n == 0 or w != store.target_writes[n - 1])]
    assert seen == [{"initial": "mcp", "switched_to": None, "at": None, "reason": None}, _switched_at("q1")]  # once
    assert store.checks == [1]  # listing_check read once, at the first refusal


def test_a_group_run_with_no_refusal_never_switches_and_never_checks_the_api(monkeypatch):
    rounds = [{0: _clear_exit(), 1: _ask_exit(_mcp(_answered("q0", 1)), _mcp(_answered("q1", 1)))}]
    jobs, store = _run_group(monkeypatch, rounds, available=True)
    assert _targets(jobs) == [MCP]
    assert {o.target for o in store.obs} == {MCP}
    assert _record(store) == {"initial": "mcp", "switched_to": None, "at": None, "reason": None}
    assert store.checks == []


def test_parallel_tasks_the_first_refusal_in_the_plans_order_is_at_and_in_flight_answers_stay(monkeypatch):
    # 12 questions: two asking tasks (slices of 10 and 2), run in parallel by the asking run. Task 1 reports its
    # observations in reverse; task 2 holds a refusal too. at is the first refused repeat in the plan's order (q5), not
    # the first reported (q8); each refused repeat is asked again through the API, every answered one is kept as mcp.
    questions = [Question(id=f"q{n}", question=f"Q{n}?", persona="base") for n in range(12)]
    refused = {"q5", "q8", "q10"}

    def first(n):
        qid = f"q{n}"
        return _mcp(_refused(qid, 1) if qid in refused else _answered(qid, 1))

    mcp_round = {0: _clear_exit(), 1: _ask_exit(*[first(n) for n in reversed(range(10))]),
                 2: _ask_exit(first(10), first(11))}
    api_round = {0: _clear_exit(), 1: _ask_exit(*[_api(_answered(q, 1)) for q in ("q5", "q8", "q10")])}
    jobs, store = _run_group(monkeypatch, [mcp_round, api_round], available=True, questions=questions)
    assert len(jobs.bodies[0]["tasks"]) == 3  # the clearing task and two ask tasks
    assert _targets(jobs) == [MCP, API]
    assert _asked_items(jobs.bodies[1]) == [("q5", 1), ("q8", 1), ("q10", 1)]
    by_q = {o.question_id: o.target for o in store.obs}
    assert len(store.obs) == 12
    assert by_q == {f"q{n}": (API if f"q{n}" in refused else MCP) for n in range(12)}
    assert _record(store) == _switched_at("q5")


def test_a_switch_in_one_groups_asking_run_starts_every_later_groups_asking_run_on_the_api(monkeypatch):
    other = AskingGroup("other-synthetic", "1002", "persona")
    config = RunConfig(question_set_ref=QS, catalog="main", warehouse_id="wh-synthetic", repeats=1,
                       asking_groups=(CHOSEN, other))
    # L5 (benchmark 1.68): each question is asked as base and once per registered persona; the persona's group is the other
    questions = [Question(id="q0", question="Q0?", persona="base")]
    rounds = [{0: _clear_exit(), 1: _ask_exit(_mcp(_refused("q0", 1)))},  # the chosen group, on MCP: refused
              {0: _clear_exit(), 1: _ask_exit(_api(_answered("q0", 1)))},  # its re-ask, on the API
              {0: _clear_exit(), 1: _ask_exit(_api(_answered("q0", 1)))}]  # the persona's group: starts on the API
    jobs, store = _run_group(monkeypatch, rounds, available=True, questions=questions, config=config,
                             registry={"p1": PersonaRow("other-synthetic", True)},
                             group_for=lambda key, cfg, reg: CHOSEN if key == "base" else other)
    assert _targets(jobs) == [MCP, API, API]
    assert sorted((o.question_id, o.target) for o in store.obs) == [("q0", API), ("q0", API)]
    assert _record(store) == _switched_at("q0")


def test_a_conversation_with_a_refused_turn_switches_the_run_and_is_asked_again_whole(monkeypatch):
    from genie_one_eval.contracts.question_set import QuestionTurn

    questions = [Question(id="c0", question="Open?", persona="base",
                          turns=[QuestionTurn(turn=1, question="Open?"), QuestionTurn(turn=2, question="Then?")]),
                 Question(id="q1", question="Q1?", persona="base")]
    finished = []
    monkeypatch.setattr(pipeline, "_finish_group_session",
                        lambda run_id, q, sess, **kw: finished.append((q.id, sess["target"])))
    monkeypatch.setattr(pipeline, "_session_judge", lambda s: None)
    monkeypatch.setattr(pipeline, "_session_tracer", lambda run_id, config, s: None)

    def session(target, second):
        turn_one = _answered("c0", 1).model_copy(update={"target": target, "turn": 1})
        turn_two = second.model_copy(update={"target": target, "turn": 2})
        return {"question_id": "c0", "persona": "base", "repeat": 1, "session_id": "s", "target": target,
                "ended": "max_turns", "messages": ["Open?", "Then?"],
                "observations": [turn_one.model_dump(mode="json"), turn_two.model_dump(mode="json")]}

    def exit_with(obs, sessions):
        return _exit({"mode": "ask", "observations": [o.model_dump(mode="json") for o in obs], "sessions": sessions,
                      "raw": []})

    rounds = [{0: _clear_exit(), 1: exit_with([_mcp(_answered("q1", 1))], [session(MCP, _refused("c0", 1))])},
              {0: _clear_exit(), 1: exit_with([], [session(API, _answered("c0", 1))])}]
    jobs, store = _run_group(monkeypatch, rounds, available=True, questions=questions)
    assert _targets(jobs) == [MCP, API]
    assert _asked_items(jobs.bodies[1]) == [("c0", 1)]
    assert finished == [("c0", API)]  # the MCP conversation is not kept; the API one is judged
    assert _record(store) == _switched_at("c0")


def test_in_process_a_refusal_after_the_switch_is_asked_through_the_api_too():
    mcp, api = ScriptedTarget(_refused), ScriptedTarget(_answered)
    mcp.name, api.name = MCP, API
    record = TargetRecord(switched_to=API, at={"question_id": "q9", "repeat": 1}, reason=GUARDRAIL_REFUSED)
    obs, _ = _in_process(RunTargetSwitch(record, available=lambda: True), mcp, api)
    assert obs.target == API and api.asked == [("q0", 1)]
    assert record.at == {"question_id": "q9", "repeat": 1}  # the first switch's at stays


def test_settle_is_the_one_rule_for_the_group_path():
    record = TargetRecord()
    switch = RunTargetSwitch(record, available=lambda: True)
    assert switch.settle([]) == [] and record.switched_to is None
    assert switch.settle([("q2", 1), ("q4", 1)]) == [("q2", 1), ("q4", 1)]
    assert record.at == {"question_id": "q2", "repeat": 1}
    assert switch.settle([("q7", 2)]) == [("q7", 2)] and record.at == {"question_id": "q2", "repeat": 1}
    stays = RunTargetSwitch(TargetRecord(), available=lambda: False)
    assert stays.settle([("q2", 1)]) == [] and stays.record.switched_to is None


def test_the_group_path_without_an_available_api_records_the_refusal_and_never_switches(monkeypatch):
    rounds = [{0: _clear_exit(), 1: _ask_exit(_refused("q0", 1).model_copy(update={"target": MCP}),
                                              _answered("q1", 1).model_copy(update={"target": MCP}))}]
    jobs, store = _run_group(monkeypatch, rounds, available=False)
    assert len(jobs.bodies) == 1
    assert sorted((o.question_id, o.target, o.status) for o in store.obs) == [("q0", MCP, "error"), ("q1", MCP, "completed")]
    assert store.obs[0].error.code == GUARDRAIL_REFUSED
    assert _record(store) == {"initial": "mcp", "switched_to": None, "at": None, "reason": None}


def test_the_checks_read_guardrail_refused_for_a_refused_repeat_and_repeat_error_for_any_other():
    from genie_one_eval.contracts.question_set import Question as Q
    from genie_one_eval.scorers.exact import row_match
    from genie_one_eval.scorers.facts import facts_verdict

    question = Q(id="q0", question="Q0?", persona="base")
    refused = _refused("q0", 1)
    timed = refused.model_copy(update={"error": ObservationError(code="timeout", message="t", retryable=True)})
    assert facts_verdict(question, refused)[:2] == ("not_evaluable", "guardrail_refused")
    assert row_match(refused, question, None).reason == "guardrail_refused"
    assert facts_verdict(question, timed)[:2] == ("not_evaluable", "repeat_error")
    assert row_match(timed, question, None).reason == "repeat_error"
