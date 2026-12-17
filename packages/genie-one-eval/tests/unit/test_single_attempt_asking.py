"""The bounded wheel's asking path, entirely offline. The normal path has its own ADR-118 and FD-17 tests."""

import json
import sys
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from genie_one_eval import group_ask, history, pipeline
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.run import AskingGroup
from genie_one_eval.errors import PreflightError
from genie_one_eval.jobs import execution_limits
from genie_one_eval.targets import genie_one_mcp as mcp
from genie_one_eval.tracing import build

from . import test_fd17_guardrail_switch as fd
from . import test_lane_b28p_group_ask as g
from . import test_wi_m1_05_genie_one_mcp as wire


@pytest.fixture(autouse=True)
def bounded(monkeypatch):
    record = {"workspace_id": 1, "job_id": 17, "kind": "runner", "issued_at": 900, "expires_at": 1161}
    monkeypatch.setattr(execution_limits, "time", lambda: 1000)
    monkeypatch.setattr(execution_limits, "monotonic", lambda: 0)

    def install(window):
        execution_limits._window.cache_clear()  # a cold child in a separate wheel
        monkeypatch.setattr(execution_limits, "_resource", lambda: None if window is None else json.dumps(window).encode())

    install(record)
    yield install, record
    execution_limits._window.cache_clear()


@pytest.mark.parametrize("days", [-1, 1])
def test_even_recent_history_blocks_before_constructing_a_deleter(monkeypatch, days):
    old_or_recent = {"conversation_id": "x", "update_time": (g.ASKED + timedelta(days=days)).isoformat()}
    api = Mock()
    api.list_page.side_effect = [([], "next"), ([old_or_recent], None)]
    monkeypatch.setattr(history, "_deleter", lambda *a, **kw: pytest.fail("constructed a deleter"))
    with pytest.raises(history.HistoryNotCleared) as stopped:
        history.clear_as_group(api, g.RUN, g.ASKED)
    assert stopped.value.record["status"] == "not_cleared" and stopped.value.record["deleted"] == 0
    assert api.list_page.call_count == 2


def test_empty_history_still_requires_a_completed_listing():
    api = Mock()
    api.list_page.return_value = ([], None)
    result = history.clear_as_group(api, g.RUN, g.ASKED)
    assert result["status"] == "cleared" and result["before"] == result["deleted"] == 0
    assert api.list_page.call_args.kwargs["time_left"]() == 161
    api.list_page.side_effect = [([], "next"), ConnectionError()]
    with pytest.raises(history.HistoryNotCleared):
        history.clear_as_group(api, g.RUN, g.ASKED)
    api.send_raw.assert_not_called()


def _target(failure):
    sends = []

    def post(url, headers, body, timeout):
        msg = json.loads(body)
        if msg.get("params", {}).get("name") == "genie_ask":
            sends.append(timeout)
            if failure is None:
                raise mcp.TransportError()
            return mcp.HttpResponse(failure, {}, "")
        return mcp.HttpResponse(200, {}, '{"result": {}}')

    target = mcp.GenieOneMcpTarget(host="synthetic.example", workspace_id="1", token_provider=Mock(return_value="t"),
                                   transport=SimpleNamespace(post=post), sleep=Mock())
    return target, sends


def _ask(target, **kwargs):
    return target.ask("Q?", run_id=g.RUN, identity=g.CHOSEN.group_id, question_id="q0", **kwargs)


@pytest.mark.parametrize("failure", [401, 429, 503, None])
def test_one_mcp_send_no_refresh_no_backoff_and_no_replay(monkeypatch, failure):
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: 31)
    target, sends = _target(failure)
    assert _ask(target, repeat=1).status == "error"
    assert sends == [31]
    assert all(not call.args[0] for call in target.token_provider.call_args_list)
    target.sleep.assert_not_called()
    with pytest.raises(PreflightError):
        _ask(target, repeat=1)
    assert sends == [31]


@pytest.mark.parametrize("kwargs", [{"repeat": 2}, {"repeat": 1, "conversation_id": "previous"}])
def test_target_refuses_repeats_and_turns(kwargs):
    target, sends = _target(400)
    with pytest.raises(PreflightError):
        _ask(target, **kwargs)
    assert not sends


@pytest.mark.parametrize("cause", ["lost_poll", "time_reserve", "timeout"])
def test_unfinished_turn_is_cancelled_once_and_settled_without_a_second_ask(monkeypatch, cause):
    def interrupt(msg, attempt, _headers):
        if (msg.get("params") or {}).get("name") == "genie_poll_response" and attempt == 1 and cause == "lost_poll":
            return wire._json({}, status=503)
        return None

    transport = wire.Wrapping(wire.Synthetic(polls_to_finish=2), interrupt)
    if cause == "time_reserve":
        monkeypatch.setattr(execution_limits, "remaining_seconds",
                            lambda: 15 if wire._calls(transport, "genie_ask") else 120)
    result = _ask(wire._target(transport, max_polls=1), repeat=1)
    assert result.status != "completed"
    assert len(wire._calls(transport, "genie_ask")) == 1
    cancel, = wire._calls(transport, "genie_cancel_response")
    assert cancel["body"]["params"]["arguments"] == {"conversation_id": result.conversation_id}
    assert result.settled_at is not None


def _params(mode="ask", items=None):
    return group_ask.child_params(mode=mode, run_id=g.RUN, group=g.CHOSEN, warehouse_id="w",
                                  guard_at=g.GUARD, concurrency=1, alone=mode == "ask",
                                  items=items if items is not None else g._items(1))


@pytest.mark.parametrize("change", [{"target": "api"}, {"alone": "false"}, {"concurrency": "2"},
                                    {"items": _params(items=g._items(2))["items"]},
                                    *[{"items": _params(items=[replace(g._items(1)[0], **update)])["items"]}
                                      for update in ({"repeat": 2}, {"persona": "other"}, {"turns": ("q", "r")})]])
def test_child_refuses_ineligible_work_before_probe(change):
    target = g.FakeTarget()
    target.probe = Mock(side_effect=lambda **kw: pytest.fail("probed ineligible child"))
    with pytest.raises(group_ask.AskingError):
        group_ask.run_child({**_params(), **change}, workspace_client=None, workspace_id="1",
                             target=target, ask_api=target)
    assert not target.asked and not target.probes


@pytest.mark.parametrize("outcome", ["unknown", "exception", "refusal"])
def test_failed_ask_or_unconfirmed_probe_fails_the_task(outcome):
    target = g.FakeTarget(probe_status="unknown" if outcome == "unknown" else "ok")
    target.ask = Mock(side_effect=TimeoutError() if outcome == "exception" else None, return_value=fd._refused("q0", 1))
    with pytest.raises(group_ask.AskingError):
        group_ask.run_child(_params(), workspace_client=None, workspace_id="1", target=target)
    assert target.ask.call_count == int(outcome != "unknown")


def test_no_generation_submit():
    jobs = g.FakeJobs()
    asker = group_ask.GroupAgentAsker(run_id=g.RUN, group=g.CHOSEN, ctx=g.CTX, jobs=jobs, record=Mock(), now=lambda: g.ASKED)
    with pytest.raises(group_ask.AskingError):
        asker("a", "Q?")
    assert not jobs.bodies


def test_no_agent_child():
    agent = Mock()
    with pytest.raises(group_ask.AskingError):
        group_ask.agent_child({"agent_id": "a", "question": "Q?"}, workspace_client=None, asker=agent)
    agent.assert_not_called()


def _run(monkeypatch):
    questions = [Question(id=f"q{i}", question=f"Q{i}?") for i in range(2)]
    store = g.FakeStore(questions)
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda *a: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda *a: set())
    outputs = {100: g._exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0,
                                                          "failed": 0, "kept_recent": 0}})}
    for i, q in enumerate(questions):
        obs = g._obs(g.RUN, q.id, 1, g.CHOSEN.group_id).model_copy(update={"asked_alone": True, "target": "mcp",
                                                                          "persona": "base", "run_as": g.CHOSEN.group_name})
        outputs[101 + i] = fd._ask_exit(obs)
    s = SimpleNamespace(store=store, now=lambda: g.ASKED, group_jobs=g.FakeJobs(outputs=outputs), group_context=g.CTX)
    return replace(g._config(g.CHOSEN), concurrency=1), s


def _submitted(monkeypatch, task):
    config, s = _run(monkeypatch)
    pipeline._ask_as_groups(g.RUN, config, s)
    return s.group_jobs.bodies[0]["tasks"][task]["notebook_task"]["base_parameters"]


@pytest.mark.parametrize("task", [0, 1])
@pytest.mark.parametrize("child", [None, {"job_id": 18}, {"issued_at": 901}, {"expires_at": 1162},
                                   {"kind": "generate"}, {"workspace_id": 2}, {"expires_at": 1000}])
def test_mixed_child_never_probes_lists_deletes_or_asks(monkeypatch, bounded, task, child):
    install, record = bounded
    params = _submitted(monkeypatch, task)
    install(None if child is None else record | child)
    target = g.FakeTarget()
    api = g.FakeHistory([{"conversation_id": "old", "update_time": (g.ASKED - timedelta(days=1)).isoformat()}])
    api.list_page = Mock(side_effect=[(api.pages, None), ([], None)])
    with pytest.raises(execution_limits.ExecutionStopped):
        group_ask.run_child(params, workspace_client=None, workspace_id="1", target=target, api=api)
    assert not target.probes and not target.asked and not api.deleted
    api.list_page.assert_not_called()


@pytest.mark.parametrize(("task", "ordinary"), [(0, "clear"), (1, "ask")])
def test_cold_child_needs_the_exact_bounded_mode(monkeypatch, bounded, task, ordinary):
    install, record = bounded
    params = _submitted(monkeypatch, task)
    # Old wheels ignore extra flags but dispatch only these three modes.
    assert params["mode"] not in ("clear", "ask", "agent")
    install(record)
    target, api = g.FakeTarget(), g.FakeHistory([])
    for invalid in (ordinary, params["mode"] + "x"):
        with pytest.raises(execution_limits.ExecutionStopped):
            group_ask.run_child(params | {"mode": invalid}, workspace_client=None, workspace_id="1", target=target, api=api)
    assert not target.probes
    out = group_ask.run_child(params, workspace_client=None, workspace_id="1", target=target, api=api)
    assert out["mode"] == ordinary and target.probes == 1 and len(target.asked) == task
    assert not api.deleted


@pytest.mark.parametrize("task", [0, 1])
@pytest.mark.parametrize("case", ["ordinary", "wrong_window", "missing_mode", "matching"])
def test_notebook_checks_binding_before_client_construction(monkeypatch, bounded, task, case):
    from databricks import sdk
    from genie_one_eval.jobs import group_child

    install, record = bounded
    params = _submitted(monkeypatch, task)
    if case == "missing_mode":
        params.pop("mode")
    if case == "wrong_window":
        record = record | {"job_id": 18}
    install(None if case == "ordinary" else record)
    dbutils = Mock()
    dbutils.widgets.get.side_effect = params.__getitem__
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().workspaceId().get.return_value = 1
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", SimpleNamespace(dbutils=dbutils))
    client = Mock()
    monkeypatch.setattr(sdk, "WorkspaceClient", client)
    run = Mock(return_value={})
    monkeypatch.setattr(group_ask, "run_child", run)
    if case == "matching":
        group_child.child_main()
        client.assert_called_once_with()
        run.assert_called_once_with({**params, "question": "", "agent_id": ""}, workspace_client=client.return_value,
                                    workspace_id="1")
        return
    with pytest.raises(execution_limits.ExecutionStopped):
        group_child.child_main()
    run.assert_not_called()
    client.assert_not_called()


@pytest.mark.parametrize(("remaining", "expected"), [(780, 720), (161, 141), (21, 1)])
def test_one_typed_chained_child_isolated_from_first_ask(monkeypatch, remaining, expected):
    config, s = _run(monkeypatch)
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: remaining)
    monkeypatch.setattr("genie_one_eval.tracing.handoff.cited_agent", lambda obs: True)
    pipeline._ask_as_groups(g.RUN, config, s)
    body, = s.group_jobs.bodies
    assert body["idempotency_token"] == group_ask.idempotency_token(g.RUN, g.CHOSEN.group_id, 1)
    assert len(s.store.obs) == 2
    client = Mock()
    client.jobs.submit.return_value = SimpleNamespace(run_id=42)
    group_ask.WorkspaceJobs(client).submit(body)
    kwargs = client.jobs.submit.call_args.kwargs
    assert kwargs["queue"].enabled is False and kwargs["timeout_seconds"] == expected
    tasks = [t.as_dict() for t in kwargs["tasks"]]
    assert tasks == body["tasks"]
    assert [t["task_key"] for t in tasks] == ["clear", "ask_1", "ask_2"]
    for n, task in enumerate(tasks):
        assert task["timeout_seconds"] == expected and task["max_retries"] == 0
        assert task["retry_on_timeout"] is False and task["disable_auto_optimization"] is True
        params = task["notebook_task"]["base_parameters"]
        assert params["target"] == "mcp" and params["concurrency"] == "1"
        assert params["alone"] == ("true" if n else "false")
        assert len(json.loads(params["items"])) == int(n > 0)
        if n:
            assert task["depends_on"] == [{"task_key": tasks[n - 1]["task_key"]}]


def test_no_submit_inside_reserve(monkeypatch):
    config, s = _run(monkeypatch)
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: 20)
    with pytest.raises(group_ask.AskingError):
        pipeline._ask_as_groups(g.RUN, config, s)
    assert not s.group_jobs.bodies


def test_typed_boundary_does_not_submit_an_aged_request(monkeypatch):
    config, s = _run(monkeypatch)
    pipeline._ask_as_groups(g.RUN, config, s)
    client = Mock()
    client.jobs.submit.return_value = SimpleNamespace(run_id=42)
    monkeypatch.setattr(execution_limits, "remaining_seconds", lambda: 20)
    with pytest.raises(group_ask.AskingError):
        group_ask.WorkspaceJobs(client).submit(s.group_jobs.bodies[0])
    client.jobs.submit.assert_not_called()


def test_first_ask_phase_drives_real_child_code_with_offline_transport(monkeypatch):
    config, s = _run(monkeypatch)
    s.store.rows[g.RUN].update(phase="prepare", status="running")
    tools = [{"name": name} for name in mcp.GENIE_ONE_TOOLS]
    transport = wire.Wrapping(wire.Synthetic(), lambda msg, *_: wire._json({"result": {"tools": tools}})
                              if msg["method"] == "tools/list" else None)
    api = g.FakeHistory([])

    def task_output(task_run_id):
        task = s.group_jobs.bodies[0]["tasks"][task_run_id - 100]
        params = task["notebook_task"]["base_parameters"]
        return g._exit(group_ask.run_child(params, workspace_client=None, workspace_id="1",
                                           target=wire._target(transport), api=api))

    s.group_jobs.get_output = task_output
    services = pipeline.Services(store=s.store, files=None, group_jobs=s.group_jobs, group_context=g.CTX)
    pipeline.run_phase("ask", g.RUN, config, services)
    assert len(wire._calls(transport, "genie_ask")) == len(s.store.obs) == 2
    assert not api.deleted


def test_submit_ambiguity_is_unknown_and_a_repair_cannot_resubmit(monkeypatch):
    config, s = _run(monkeypatch)
    s.group_jobs = g.FakeJobs(submit_failures=1)
    with pytest.raises(group_ask.AskingError, match="unknown"):
        pipeline._ask_as_groups(g.RUN, config, s)
    with pytest.raises(group_ask.AskingError):
        pipeline._ask_as_groups(g.RUN, config, s)
    assert len(s.group_jobs.bodies) == 1


@pytest.mark.parametrize("case", ["repeat", "groups", "registry", "stored", "submitted", "finished",
                                  "target", "turns", "duplicates", "fanout", "opt_out", "concurrency"])
def test_ineligible_run_stops_before_submit(monkeypatch, case):
    config, s = _run(monkeypatch)
    if case == "repeat":
        config = replace(config, repeats=2)
    elif case == "groups":
        config = replace(config, asking_groups=(g.CHOSEN, AskingGroup("other", "2", "persona")))
    elif case == "registry":
        monkeypatch.setattr(pipeline, "_persona_registry", lambda *a: {"persona": SimpleNamespace(role_group=g.CHOSEN.group_name)})
    elif case == "stored":
        s.store.observations = lambda run_id: [fd._refused("q0", 1)]
    elif case in ("submitted", "finished"):
        doc = {"asking_runs": [{"group_id": g.CHOSEN.group_id, "asking_run_id": 42, "status": case}]}
        s.store.update_run(g.RUN, config_json=json.dumps(doc))
        s.group_jobs.get_run = Mock(side_effect=lambda *a: pytest.fail("resumed an earlier child"))
    elif case == "target":
        s.store.update_run(g.RUN, config_json=json.dumps({"target": fd._switched_at("q0")}))
    elif case == "turns":
        q = s.store.questions_rows[0]
        s.store.questions_rows[0] = q.model_copy(update={"turns": [q, q]})
    elif case == "duplicates":
        s.store.questions_rows[1] = s.store.questions_rows[0]
    elif case == "fanout":
        s.store.questions_rows.extend(Question(id=f"q{i}", question="Q?") for i in (2, 3))
    elif case == "opt_out":
        config = replace(config, clear_history=False)
    else:
        config = replace(config, concurrency=2)
    with pytest.raises(group_ask.AskingError):
        pipeline._ask_as_groups(g.RUN, config, s)
    assert not s.group_jobs.bodies


@pytest.mark.parametrize("phase", ["prepare", "ask", "grade", "publish"])
def test_no_phase_repair(monkeypatch, phase):
    config, s = _run(monkeypatch)
    s.store.rows[g.RUN].update(phase=phase, status="running")
    s.store.ensure_tables = Mock()
    s.store.update_run = Mock()
    monkeypatch.setitem(pipeline._PHASES, phase, lambda *a: pytest.fail("replayed phase"))
    monkeypatch.setattr(pipeline, "_publish", lambda *a, **kw: pytest.fail("replayed publish"))
    with pytest.raises(PreflightError, match="repair"):
        pipeline.run_phase(phase, g.RUN, config, pipeline.Services(store=s.store, files=None))
    s.store.update_run.assert_not_called()


@pytest.mark.parametrize("case", ["empty", "deleted", "missing_answer", "replayed_answer", "wrong_run"])
def test_unconfirmed_or_replayed_child_results_are_not_success(monkeypatch, case):
    config, s = _run(monkeypatch)
    if case == "empty":
        s.group_jobs.outputs[100] = g._exit({"history": {"status": "cleared"}})
    elif case == "deleted":
        s.group_jobs.outputs[100] = g._good_outputs()[100]
    elif case == "missing_answer":
        s.group_jobs.outputs[102] = g._exit({})
    elif case == "wrong_run":
        doc = json.loads(s.group_jobs.outputs[102]["notebook_output"]["result"])
        doc["observations"][0]["run_id"] = "other"
        s.group_jobs.outputs[102] = g._exit(doc)
    else:
        s.group_jobs.outputs[102] = s.group_jobs.outputs[101]
    with pytest.raises(group_ask.AskingError):
        pipeline._ask_as_groups(g.RUN, config, s)
    assert g._recorded(s.store)[0]["status"] == "failed"


@pytest.mark.parametrize("scope", ["scope", None])
def test_unreadable_personas_are_not_assumed_empty(scope):
    store = g.FakeStore()
    store.rows[g.RUN]["scope_id"] = scope
    store.select = Mock(side_effect=TimeoutError())
    with pytest.raises(PreflightError):
        pipeline._persona_registry(g.RUN, SimpleNamespace(store=store))


def test_refusal_stops_before_any_switch_or_second_child(monkeypatch):
    config, s = _run(monkeypatch)
    monkeypatch.setattr(pipeline, "_api_available", lambda *a: pytest.fail("checked fallback"))
    s.group_jobs.outputs[101] = fd._ask_exit(fd._mcp(fd._refused("q0", 1)))
    with pytest.raises(group_ask.AskingError):
        pipeline._ask_as_groups(g.RUN, config, s)
    assert len(s.group_jobs.bodies) == 1


def test_no_trace_repair_or_retirement(monkeypatch):
    _, s = _run(monkeypatch)
    q = s.store.questions_rows[0]
    obs = fd._answered(q.id, 1).model_copy(update={"trace_id": "existing", "trace_status": "ok"})
    monkeypatch.setattr(build, "load_traces", lambda ids: {})
    monkeypatch.setattr(build, "replace_trace", lambda *a: pytest.fail("attempted repair"))
    with pytest.raises(PreflightError):
        pipeline._synced(g.RUN, {q.id: q}, {q.id: [obs]}, None, s)
