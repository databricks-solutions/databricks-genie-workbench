"""ADR-118, ID-5 step A: a run's asks as its asking groups (group_ask.py, jobs/group_child.py, pipeline._ask_as_groups).

Everything here is synthetic: fake Jobs, fake store, fake MCP target, fake history client. No Databricks call.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval import group_ask, pipeline
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.run import AskingGroup, RunConfig
from genie_one_eval.errors import PreflightError
from genie_one_eval.group_ask import AskingError, Item, RunnerContext
from genie_one_eval.store.reader import StoreReader
from genie_one_eval.targets.genie_one_api import DELETE_FAILED, api_error

QS = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"
RUN = "11111111-2222-4333-8444-555555555555"
ASKED = datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc)
CHILD = "/Workspace/synthetic/jobs/run_ask_as_group"
CTX = RunnerContext(child_notebook_path=CHILD, environments=({"environment_key": "default",
                                                              "spec": {"environment_version": "4"}},),
                    environment_key="default")
CHOSEN = AskingGroup("analysts-synthetic", "1001", "chosen")


def _config(*groups: AskingGroup, repeats: int = 1) -> RunConfig:
    return RunConfig(question_set_ref=QS, catalog="main", warehouse_id="wh-synthetic", repeats=repeats,
                     asking_groups=tuple(groups) or ())


def _obs(run_id: str, qid: str, repeat: int, identity: str) -> Observation:
    return Observation(run_id=run_id, question_id=qid, repeat=repeat, identity=identity, status="completed",
                       asked_at=ASKED, completed_at=ASKED + timedelta(seconds=2), polls=1, final_answer="synthetic")


class FakeJobs:
    """Submits record their body; each task run's output comes from ``outputs``; the run's result is ``result``."""

    def __init__(self, *, submit_failures: int = 0, result: str = "SUCCESS", outputs: dict | None = None,
                 run_id: int = 42):
        self.bodies: list[dict] = []
        self._fail = submit_failures
        self.result = result
        self.outputs = outputs or {}
        self.run_id = run_id

    def submit(self, body: dict) -> dict:
        self.bodies.append(body)
        if self._fail:
            self._fail -= 1
            raise ConnectionError("synthetic transient")
        return {"run_id": self.run_id}

    def get_run(self, run_id: int) -> dict:
        tasks = self.bodies[-1]["tasks"] if self.bodies else []
        task_runs = [{"task_key": t["task_key"], "run_id": 100 + n,
                      "state": {"result_state": "SUCCESS" if self.result == "SUCCESS" or n > 0 else "FAILED"}}
                     for n, t in enumerate(tasks)]
        return {"run_id": run_id, "run_page_url": "https://synthetic.example/run/42",
                "state": {"life_cycle_state": "TERMINATED", "result_state": self.result},
                "tasks": task_runs}

    def get_output(self, task_run_id: int) -> dict:
        return self.outputs.get(task_run_id, {})


def _exit(doc: dict, truncated: bool = False) -> dict:
    return {"notebook_output": {"result": json.dumps(doc), "truncated": truncated}}


class FakeStore:
    def __init__(self, questions=()):
        self.rows = {RUN: {"run_id": RUN, "config_json": "{}"}}
        self.questions_rows = list(questions)
        self.obs: list[Observation] = []
        self.raw: list[tuple] = []

    def get_run(self, run_id):
        return self.rows.get(run_id)

    def update_run(self, run_id, **fields):
        if "config_json" in fields:
            self.rows[run_id]["config_json"] = fields["config_json"]

    def questions(self, run_id):
        return self.questions_rows

    def observations(self, run_id):
        return []

    def scripted_turns(self, run_id):
        return []

    def upsert_observation(self, obs, created_at=None):
        self.obs.append(obs)

    def write_raw(self, run_id, question_id, repeat, payload):
        self.raw.append((question_id, repeat, payload))

    def runs_in_progress_for_groups(self, group_ids, *, since, exclude_run_id):
        return []


def _recorded(store: FakeStore) -> list[dict]:
    return json.loads(store.rows[RUN]["config_json"]).get("asking_runs", [])


# --- planning and tokens -----------------------------------------------------------------------------------------------

def _items(n: int, *, alone_ids=()) -> list[Item]:
    return [Item(question_id=f"q{i}", question=f"Question {i}?", repeat=1, order_sensitive=False, persona="base",
                 alone=f"q{i}" in alone_ids) for i in range(n)]


def test_slices_are_ten_questions_and_hand_off_prone_ones_alone_at_the_end():
    slices = group_ask.plan_slices(_items(23, alone_ids={"q3"}))
    ordinary = [len(items) for alone, items in slices if not alone]
    assert ordinary == [10, 10, 2]  # 22 ordinary questions in 10, 10, 2
    assert [(alone, [i.question_id for i in items]) for alone, items in slices[-1:]] == [(True, ["q3"])]


def test_a_conversation_is_one_unit_and_is_never_split_across_slices():
    """ADR-113 on the group path: one item per conversation, its turns in one session, so slicing counts it once."""
    turns = ("Turn 1?", "Turn 2?")
    conversations = [Item(question_id=f"c{i}", question=turns[0], repeat=1, order_sensitive=False, persona="base",
                          alone=False, turns=turns, goal="", session_id=f"s{i}") for i in range(12)]
    slices = group_ask.plan_slices(conversations)
    assert [len(items) for _, items in slices] == [10, 2]
    assert [i.question_id for _, items in slices for i in items] == [f"c{i}" for i in range(12)]
    doc = json.loads(group_ask.child_params(mode="ask", run_id=RUN, group=CHOSEN, warehouse_id="wh", guard_at="g",
                                            concurrency=2, items=conversations[:1])["items"])[0]
    assert doc["turns"] == list(turns) and doc["session_id"] == "s0"


def test_a_run_never_exceeds_one_hundred_tasks_including_clearing():
    slices = group_ask.plan_slices(_items(2000))
    assert 1 + len(slices) <= group_ask.MAX_TASKS
    assert sum(len(items) for _, items in slices) == 2000


def test_no_items_no_slices():
    assert group_ask.plan_slices([]) == []


def test_a_token_is_stable_under_64_characters_and_changes_with_group_and_attempt():
    token = group_ask.idempotency_token(RUN, "1001", 1)
    assert token == group_ask.idempotency_token(RUN, "1001", 1)
    assert len(token) <= 64 and token.startswith("g1e-")
    assert token != group_ask.idempotency_token(RUN, "1001", 2)
    assert token != group_ask.idempotency_token(RUN, "1002", 1)


def test_the_child_gets_question_texts_and_repeats_never_a_key():
    params = group_ask.child_params(mode="ask", run_id=RUN, group=CHOSEN, warehouse_id="wh", guard_at="g",
                                    concurrency=2, items=_items(1))
    # the run's children carry the question keys; the hand-off mode's two keys are its own (AU-4 decision 2)
    assert set(params) == set(group_ask.CHILD_KEYS) - {"agent_id", "question"}
    assert json.loads(params["items"])[0] == {"question_id": "q0", "question": "Question 0?", "repeat": 1,
                                              "order_sensitive": False, "persona": "base"}
    assert not {"expected", "reference_sql", "spec", "facts"} & set(params["items"].lower().split())


def test_the_run_as_the_chosen_group_and_chained_tasks():
    body = group_ask.submit_body(run_id=RUN, group=CHOSEN, token="t", ctx=CTX,
                                 tasks=[("clear", {"mode": "clear"}), ("ask_1", {"mode": "ask"})])
    assert body["run_as"] == {"group_name": "analysts-synthetic"}
    assert body["idempotency_token"] == "t"
    assert body["environments"] == list(CTX.environments)
    clear, ask_1 = body["tasks"]
    assert "depends_on" not in clear and ask_1["depends_on"] == [{"task_key": "clear"}]
    assert ask_1["notebook_task"]["notebook_path"] == CHILD


def test_the_asking_run_gives_can_view_to_the_group_and_to_the_person_who_started_the_run():
    """ADR-118 step C: CAN_VIEW for the group and for ``runs.triggered_by``, and for no one else."""
    body = group_ask.submit_body(run_id=RUN, group=CHOSEN, token="t", ctx=CTX,
                                 tasks=[("clear", {"mode": "clear"})], viewer="starter-synthetic")
    assert body["access_control_list"] == [
        {"group_name": "analysts-synthetic", "permission_level": "CAN_VIEW"},
        {"user_name": "starter-synthetic", "permission_level": "CAN_VIEW"}]
    alone = group_ask.submit_body(run_id=RUN, group=CHOSEN, token="t", ctx=CTX, tasks=[("clear", {"mode": "clear"})])
    assert alone["access_control_list"] == [{"group_name": "analysts-synthetic", "permission_level": "CAN_VIEW"}]


def test_start_fields_name_the_group_kind_and_the_chosen_group():
    fields = group_ask.start_fields(_config(CHOSEN))
    assert fields == {"eval_identity": "group", "eval_principal": "1001", "eval_principal_name": "analysts-synthetic"}
    assert group_ask.start_fields(_config())["eval_identity"] == "app"  # a run with no groups: the app's kind, unchanged


# --- which group asks which question ---------------------------------------------------------------------------------

def test_a_base_question_asks_as_the_one_chosen_group():
    assert group_ask.group_for("base", _config(CHOSEN), {}) == CHOSEN


def test_a_base_question_with_two_base_groups_is_refused():
    config = _config(CHOSEN, AskingGroup("other", "1002", "default"))
    with pytest.raises(AskingError, match="one chosen or default group"):
        group_ask.group_for("base", config, {})


def test_a_persona_asks_as_the_group_named_by_its_role_group():
    persona_group = AskingGroup("finance-synthetic", "1003", "persona")
    row = SimpleNamespace(role_group="finance-synthetic")
    assert group_ask.group_for("analyst", _config(CHOSEN, persona_group), {"analyst": row}) == persona_group


def test_a_persona_with_no_group_in_the_run_is_refused():
    row = SimpleNamespace(role_group="finance-synthetic")
    with pytest.raises(AskingError, match="not among the run's asking groups"):
        group_ask.group_for("analyst", _config(CHOSEN), {"analyst": row})


# --- submitting and reading the asking run -------------------------------------------------------------------------

def _slices_for(n: int = 2):
    return group_ask.plan_slices(_items(n))


def _run(jobs: FakeJobs, slices, store: FakeStore, sleep=lambda s: None):
    return group_ask.ask_as_group(run_id=RUN, group=CHOSEN, slices=slices, config=_config(CHOSEN), store=store,
                                  jobs=jobs, ctx=CTX, guard_at=ASKED.isoformat(), now=lambda: ASKED,
                                  sleep=sleep, poll_s=0)


def _good_outputs(run_id_obs: str = RUN) -> dict:
    obs = [_obs(run_id_obs, f"q{i}", 1, "1001").model_dump(mode="json") for i in range(2)]
    return {100: _exit({"mode": "clear", "history": {"status": "cleared", "before": 3, "deleted": 3,
                                                     "kept_recent": 0}}),
            101: _exit({"mode": "ask", "observations": obs, "raw": [{"question_id": "q0", "repeat": 1,
                                                                    "raw": {"rows": 1}}]})}


def test_a_group_run_submits_reads_and_records_its_observations():
    store = FakeStore()
    jobs = FakeJobs(outputs=_good_outputs())
    got = _run(jobs, _slices_for(2), store)
    asked, history, raws, sessions = got.asked, got.history, got.raws, got.sessions
    assert sessions == [] and got.failure is None  # no scripted conversation, and every ask was made
    assert len(jobs.bodies) == 1 and jobs.bodies[0]["run_as"] == {"group_name": "analysts-synthetic"}
    assert [item.question_id for item, _ in asked] == ["q0", "q1"]
    assert history["status"] == "cleared" and raws[0]["question_id"] == "q0"
    (entry,) = _recorded(store)
    assert entry["status"] == "succeeded" and entry["asking_run_id"] == 42
    assert entry["group_id"] == "1001" and entry["run_page_url"] == "https://synthetic.example/run/42"


def test_a_transient_submit_is_retried_with_the_same_token():
    jobs = FakeJobs(submit_failures=2, outputs=_good_outputs())
    _run(jobs, _slices_for(2), FakeStore())
    tokens = {body["idempotency_token"] for body in jobs.bodies}
    assert len(jobs.bodies) == 3 and len(tokens) == 1


def test_a_submit_that_keeps_failing_stops_with_the_class_only():
    jobs = FakeJobs(submit_failures=99)
    with pytest.raises(AskingError, match="submit failed after 3 tries") as info:
        _run(jobs, _slices_for(1), FakeStore())
    assert isinstance(info.value, PreflightError)


def test_a_failed_asking_run_names_its_words_as_the_failure_and_records_it():
    """A failed task stops the asking run; the step's failure is its words (the caller writes the asks made, then fails)."""
    outputs = {100: {"error": "Genie One refused the question (status 403)."}}
    store = FakeStore()
    got = _run(FakeJobs(result="FAILED", outputs=outputs), _slices_for(1), store)
    assert got.failure == "asking run 42 failed: Genie One refused the question (status 403)."
    assert got.asked == [] and _recorded(store)[0]["status"] == "failed"


def test_a_truncated_output_fails_the_step():
    outputs = _good_outputs()
    outputs[101] = _exit({"mode": "ask", "observations": []}, truncated=True)
    with pytest.raises(AskingError, match="truncated"):
        _run(FakeJobs(outputs=outputs), _slices_for(2), FakeStore())


def test_a_repaired_ask_task_reads_the_run_it_made_and_never_submits_again():
    store = FakeStore()
    store.rows[RUN]["config_json"] = json.dumps({"asking_runs": [
        {"group_name": "analysts-synthetic", "group_id": "1001", "asking_run_id": 42, "status": "submitted",
         "run_page_url": None, "error": None, "submitted_at": ASKED.isoformat()}]})
    jobs = FakeJobs(outputs=_good_outputs())
    _run(jobs, _slices_for(2), store)
    assert jobs.bodies == []  # read, not submitted again
    assert _recorded(store)[0]["status"] == "succeeded"


# --- the child: as the group, never asking who it is ---------------------------------------------------------------

class NoScim:
    """A group identity: any scim/Me call or workspace-ID lookup from the child fails the test."""

    class _Config:
        host = "https://synthetic.example"

    config = _Config()

    @property
    def current_user(self):
        raise AssertionError("the asking run called current_user.me()")

    def get_workspace_id(self):
        raise AssertionError("the asking run called get_workspace_id()")


class FakeHistory:
    def __init__(self, pages):
        self.pages = pages
        self.deleted: list[str] = []

    def list_page(self, *, run_id, page_token, time_left=None):
        return self.pages, None

    def send_raw(self, verb, path, *, run_id):
        self.deleted.append(path.rsplit("/", 1)[-1])


class FakeTarget:
    def __init__(self, fail_on: str | None = None, probe_status: str = "ok"):
        self.asked: list[tuple[str, int, str]] = []
        self.fail_on = fail_on
        self.probe_status = probe_status
        self.probes = 0

    def probe(self, *, run_id: str = "-") -> dict:
        self.probes += 1
        return {"status": self.probe_status, "http_status": 200, "tools": ["genie_ask"]}

    def ask(self, question, *, identity, run_id, question_id, repeat, order_sensitive=False, raw_sink=None,
            spec=None, conversation_id=None):
        self.asked.append((question_id, repeat, identity))
        if raw_sink is not None:
            raw_sink({"rows": 1})
        return _obs(run_id, question_id, repeat, identity)


GUARD = (ASKED + timedelta(hours=1)).isoformat()


def test_the_clearing_task_deletes_only_chats_before_the_guard_and_never_asks_who_it_is():
    pages = [{"conversation_id": "old", "update_time": (ASKED - timedelta(days=1)).isoformat()},
             {"conversation_id": "new", "update_time": (ASKED + timedelta(hours=2)).isoformat()}]  # after GUARD
    class _Settles(FakeHistory):  # the listing shows a deleted chat gone at once (no verification wait)
        def list_page(self, *, run_id, page_token, time_left=None):
            return [p for p in self.pages if p["conversation_id"] not in self.deleted], None

    history = _Settles(pages)
    params = {"mode": "clear", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001",
              "guard_at": GUARD}
    out = group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=FakeTarget(), api=history)
    assert history.deleted == ["old"]
    record = out["history"]
    assert {k: record[k] for k in ("status", "before", "deleted", "kept_recent")} == {
        "status": "cleared", "before": 2, "deleted": 1, "kept_recent": 1}


def test_a_stopped_clearing_is_the_asking_runs_history_with_its_reason_and_counts():
    """The asking run's own history (asking_runs[].history, uc): the child's clearing words name the reason and the
    counts, the submitter writes them on the run's entry, and the step fails with the words."""
    class StoppingHistory(FakeHistory):
        def send_raw(self, verb, path, *, run_id):
            raise api_error(DELETE_FAILED)  # the first delete is refused: nothing deleted, all three still listed

    pages = [{"conversation_id": f"old{i}", "update_time": (ASKED - timedelta(days=1)).isoformat()} for i in range(3)]
    params = {"mode": "clear", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001", "guard_at": GUARD}
    with pytest.raises(AskingError) as stopped:
        group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=FakeTarget(),
                            api=StoppingHistory(pages))
    assert str(stopped.value) == "genie_one_history delete_failed deleted=0 failed=3"
    outputs = {100: {"error": str(stopped.value)}}
    store = FakeStore()
    got = _run(FakeJobs(result="FAILED", outputs=outputs), _slices_for(1), store)
    assert got.history == {"status": "not_cleared", "deleted": 0, "failed": 3, "reason": "delete_failed"}
    assert _recorded(store)[0]["history"] == got.history and _recorded(store)[0]["status"] == "failed"


def test_a_cleared_asking_run_records_its_own_clearing_on_its_entry():
    store = FakeStore()
    _run(FakeJobs(outputs=_good_outputs()), _slices_for(2), store)
    assert _recorded(store)[0]["history"] == {"status": "cleared", "deleted": 3, "failed": 0, "reason": None}


def test_clearing_without_a_history_client_fails_closed():
    params = {"mode": "clear", "run_id": RUN, "group_name": "g", "group_id": "1", "guard_at": GUARD}
    with pytest.raises(Exception, match="forbidden"):
        group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=SimpleNamespace(
            history_api=lambda: None, probe=lambda run_id="-": {"status": "ok", "http_status": 200, "tools": []}))


def test_every_task_probes_mcp_as_the_group_and_a_missing_probe_stops_it_before_any_ask():
    """The probe is the group's, in each task, before clearing or asking. A probe that says missing
    fails the task with the words, and nothing is cleared or asked."""
    target = FakeTarget(probe_status="missing")
    items = [{"question_id": "q0", "question": "Q?", "repeat": 1, "order_sensitive": False, "persona": "base"}]
    params = {"mode": "ask", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001",
              "items": json.dumps(items), "alone": "false", "concurrency": "2"}
    with pytest.raises(AskingError, match="genie_one_mcp missing"):
        group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=target)
    assert target.asked == [] and target.probes == 1
    with pytest.raises(AskingError, match="genie_one_mcp missing"):
        group_ask.run_child({**params, "mode": "clear", "guard_at": GUARD}, workspace_client=NoScim(),
                            workspace_id="7", target=target)


def test_the_child_returns_its_probe_with_its_output():
    target = FakeTarget()
    items = [{"question_id": "q0", "question": "Q?", "repeat": 1, "order_sensitive": False, "persona": "base"}]
    params = {"mode": "ask", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001",
              "items": json.dumps(items), "alone": "false", "concurrency": "1"}
    out = group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=target)
    assert out["genie_one_mcp"] == {"status": "ok", "http_status": 200, "tools": ["genie_ask"]}


def test_the_asking_task_asks_as_the_group_and_labels_the_run_as_the_group():
    target = FakeTarget()
    items = [{"question_id": "q0", "question": "Q?", "repeat": 1, "order_sensitive": False, "persona": "base"}]
    params = {"mode": "ask", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001",
              "items": json.dumps(items), "alone": "false", "concurrency": "2"}
    out = group_ask.run_child(params, workspace_client=NoScim(), workspace_id="7", target=target)
    assert target.asked == [("q0", 1, "1001")]  # identity is the group's ID
    obs = Observation.model_validate(out["observations"][0])
    assert obs.run_as == "analysts-synthetic" and obs.persona == "base"
    assert out["raw"] == [{"question_id": "q0", "repeat": 1, "raw": {"rows": 1}}]


class RaisingTarget(FakeTarget):
    """Asks for the questions in ``raise_on`` raise ``error`` (after being counted as asked); the others answer."""

    def __init__(self, raise_on, error):
        super().__init__()
        self.raise_on = set(raise_on)
        self.error = error

    def ask(self, question, *, identity, run_id, question_id, repeat, order_sensitive=False, raw_sink=None,
            spec=None, conversation_id=None):
        if question_id in self.raise_on:
            self.asked.append((question_id, repeat, identity))
            raise self.error
        return super().ask(question, identity=identity, run_id=run_id, question_id=question_id, repeat=repeat,
                           order_sensitive=order_sensitive, raw_sink=raw_sink, spec=spec,
                           conversation_id=conversation_id)


def _ask_params(n: int, *, concurrency: int = 1) -> dict:
    items = [{"question_id": f"q{i}", "question": f"Question {i}?", "repeat": 1, "order_sensitive": False,
              "persona": "base"} for i in range(n)]
    return {"mode": "ask", "run_id": RUN, "group_name": "analysts-synthetic", "group_id": "1001",
            "items": json.dumps(items), "alone": "false", "concurrency": str(concurrency)}


def test_a_question_that_cant_be_asked_is_its_own_error_and_the_others_are_still_asked():
    """ADR-118 (the per-question failure): the child exits normally with every observation; the failed question's
    observation is status error with a fixed code and words, and its error's own text is never recorded."""
    secret = "https://dbc-0000.cloud.databricks.com/api/2.0/synthetic?token=dapi-SYNTHETIC"
    target = RaisingTarget({"q1"}, TimeoutError(secret))
    out = group_ask.run_child(_ask_params(3), workspace_client=NoScim(), workspace_id="7", target=target)
    by_id = {o["question_id"]: Observation.model_validate(o) for o in out["observations"]}
    assert sorted(by_id) == ["q0", "q1", "q2"]
    assert by_id["q0"].status == "completed" and by_id["q2"].status == "completed"
    bad = by_id["q1"]
    assert bad.status == "error" and bad.error.code == "timeout" and bad.error.retryable is True
    assert bad.error.message == group_ask.ASK_ERROR_WORDS["timeout"] and bad.polls == 0
    assert bad.run_as == "analysts-synthetic" and bad.persona == "base" and bad.identity == "1001"
    assert secret not in json.dumps(out)
    assert [q for q, _, _ in target.asked] == ["q0", "q1", "q2"]  # the question after the failure was asked


def test_a_question_that_cant_be_asked_on_a_concurrent_task_does_not_stop_the_others():
    target = RaisingTarget({"q0", "q3"}, ValueError("synthetic"))
    out = group_ask.run_child(_ask_params(5, concurrency=3), workspace_client=NoScim(), workspace_id="7", target=target)
    status = {o["question_id"]: (o["status"], (o.get("error") or {}).get("code")) for o in out["observations"]}
    assert status == {"q0": ("error", "ask_raised"), "q1": ("completed", None), "q2": ("completed", None),
                      "q3": ("error", "ask_raised"), "q4": ("completed", None)}


@pytest.mark.parametrize("exc, code, retryable", [
    (TimeoutError("synthetic"), "timeout", True),
    (ConnectionResetError("synthetic"), "transport", True),
    (OSError("synthetic"), "transport", True),
    (ValueError("synthetic"), "ask_raised", False),
    (RuntimeError("synthetic"), "ask_raised", False),
])
def test_a_failed_ask_records_an_allow_listed_code_and_fixed_words(exc, code, retryable):
    assert set(group_ask.ASK_ERROR_WORDS) == set(group_ask.ASK_ERROR_CODES)
    obs = group_ask.failed_ask(exc, run_id=RUN, question_id="q0", repeat=1, identity="1001", now=ASKED)
    assert obs.error.code == code and code in group_ask.ASK_ERROR_CODES
    assert obs.error.message == group_ask.ASK_ERROR_WORDS[code] and obs.error.retryable is retryable
    assert obs.status == "error" and obs.polls == 0 and obs.error_at == ASKED


def test_a_child_with_no_mode_or_group_names_the_missing_parameter():
    with pytest.raises(AskingError, match="group_id"):
        group_ask.run_child({"mode": "ask", "run_id": RUN, "group_name": "g"}, workspace_client=NoScim(),
                            workspace_id="7", target=FakeTarget())


# --- the runner's own settings, read from the job ------------------------------------------------------------------

def test_the_child_notebook_sits_beside_the_task_and_the_environment_is_the_jobs():
    env = SimpleNamespace(as_dict=lambda: {"environment_key": "default", "spec": {"environment_version": "4"}})
    task = SimpleNamespace(task_key="ask", environment_key="default")
    job = SimpleNamespace(settings=SimpleNamespace(environments=[env], tasks=[task]))
    client = SimpleNamespace(jobs=SimpleNamespace(get=lambda job_id: job))
    ctx = group_ask.runner_context(client, job_id="9", notebook_path="/Workspace/x/jobs/run_ask")
    assert ctx.child_notebook_path == "/Workspace/x/jobs/run_ask_as_group"
    assert ctx.environments == ({"environment_key": "default", "spec": {"environment_version": "4"}},)


def test_a_job_with_no_environment_refuses_to_submit():
    job = SimpleNamespace(settings=SimpleNamespace(environments=[], tasks=[]))
    client = SimpleNamespace(jobs=SimpleNamespace(get=lambda job_id: job))
    with pytest.raises(AskingError, match="no environment spec"):
        group_ask.runner_context(client, job_id="9", notebook_path="/Workspace/x/jobs/run_ask")


# --- the store's guard and the pipeline's ask task -----------------------------------------------------------------

def test_the_guard_matches_a_running_row_that_asks_as_the_group_only():
    rows = [
        {"run_id": "r-other", "status": "running", "started_at": ASKED,
         "config_json": json.dumps({"asking_groups": [{"group_id": "1001", "group_name": "a", "source": "chosen"}]})},
        {"run_id": "r-elsewhere", "status": "running", "started_at": ASKED,
         "config_json": json.dumps({"asking_groups": [{"group_id": "9999", "group_name": "b", "source": "chosen"}]})},
        {"run_id": "r-old", "status": "running", "started_at": ASKED - timedelta(days=2),
         "config_json": json.dumps({"asking_groups": [{"group_id": "1001", "group_name": "a", "source": "chosen"}]})},
        {"run_id": RUN, "status": "running", "started_at": ASKED,
         "config_json": json.dumps({"asking_groups": [{"group_id": "1001", "group_name": "a", "source": "chosen"}]})},
    ]
    stub = SimpleNamespace(select=lambda table, **where: rows)
    found = StoreReader.runs_in_progress_for_groups(stub, ["1001"], since=ASKED - timedelta(hours=1),
                                                    exclude_run_id=RUN)
    assert [r["run_id"] for r in found] == ["r-other"]


def test_an_alone_group_guard_stops_on_another_run_and_fails_closed_on_an_unreadable_store():
    class Busy(FakeStore):
        def runs_in_progress_for_groups(self, group_ids, *, since, exclude_run_id):
            return [{"run_id": "r-other"}]

    class Broken(FakeStore):
        def runs_in_progress_for_groups(self, group_ids, *, since, exclude_run_id):
            raise OSError("synthetic")

    config = _config(CHOSEN)
    s = SimpleNamespace(store=Busy(), now=lambda: ASKED)
    with pytest.raises(PreflightError, match="run_in_progress"):
        pipeline._alone_groups(RUN, config, s)
    s = SimpleNamespace(store=Broken(), now=lambda: ASKED)
    with pytest.raises(PreflightError, match="runs_unread"):
        pipeline._alone_groups(RUN, config, s)


def test_the_ask_task_submits_for_each_question_and_writes_observations(monkeypatch):
    questions = [Question(id="q0", question="Q0?", persona="base"), Question(id="q1", question="Q1?", persona="base")]
    store = FakeStore(questions)
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)
    jobs = FakeJobs(outputs=_good_outputs())
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=jobs, group_context=CTX)
    pipeline._ask_as_groups(RUN, _config(CHOSEN, repeats=1), s)
    assert len(jobs.bodies) == 1
    assert sorted(o.question_id for o in store.obs) == ["q0", "q1"]
    assert all(o.trace_id is None for o in store.obs)  # The ask builds no trace; grade builds it from the final observation
    assert store.raw == [("q0", 1, {"rows": 1})]


def test_the_ask_task_writes_each_error_its_child_returned_and_the_step_succeeds(monkeypatch):
    """The child records a question it couldn't ask as that question's error; the submitter writes it with the others,
    and the asking run succeeds (no failed task, no failed step)."""
    questions = [Question(id="q0", question="Q0?", persona="base"), Question(id="q1", question="Q1?", persona="base")]
    store = FakeStore(questions)
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)
    failed = group_ask.failed_ask(TimeoutError("synthetic"), run_id=RUN, question_id="q0", repeat=1,
                                  identity="1001", now=ASKED).model_copy(update={"persona": "base",
                                                                                  "run_as": "analysts-synthetic"})
    outputs = {100: _exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0,
                                                       "kept_recent": 0}}),
               101: _exit({"mode": "ask", "raw": [], "observations": [
                   failed.model_dump(mode="json"), _obs(RUN, "q1", 1, "1001").model_dump(mode="json")]})}
    jobs = FakeJobs(outputs=outputs)
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=jobs, group_context=CTX)
    pipeline._ask_as_groups(RUN, _config(CHOSEN, repeats=1), s)  # returns: the step didn't fail
    by_question = {o.question_id: o for o in store.obs}
    assert by_question["q0"].status == "error" and by_question["q0"].error.code == "timeout"
    assert by_question["q1"].status == "completed"
    (entry,) = _recorded(store)
    assert entry["status"] == "succeeded" and entry["error"] is None


def test_the_ask_task_gives_can_view_to_the_run_starter_it_reads_from_the_run(monkeypatch):
    store = FakeStore([Question(id="q0", question="Q0?", persona="base")])
    store.rows[RUN]["triggered_by"] = "starter-synthetic"
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)
    outputs = {100: _exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0,
                                                       "kept_recent": 0}}),
               101: _exit({"mode": "ask", "raw": [], "observations": [_obs(RUN, "q0", 1, "1001").model_dump(
                   mode="json")]})}
    jobs = FakeJobs(outputs=outputs)
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=jobs, group_context=CTX)
    pipeline._ask_as_groups(RUN, _config(CHOSEN, repeats=1), s)
    assert {"user_name": "starter-synthetic", "permission_level": "CAN_VIEW"} in jobs.bodies[0]["access_control_list"]


def test_the_ask_task_refuses_without_a_submitter():
    s = SimpleNamespace(store=FakeStore(), now=lambda: ASKED, group_jobs=None, group_context=None, bind_groups=None)
    with pytest.raises(RuntimeError, match="isn't bound"):
        pipeline._ask_as_groups(RUN, _config(CHOSEN), s)


# --- step B: personas are asking groups on the same path ---------------------------------------------------------------

class PerGroupJobs:
    """Each submit gets its own asking run; its outputs come from the group it asked as."""

    def __init__(self, outputs_by_group: dict[str, dict]):
        self.outputs_by_group = outputs_by_group
        self.bodies: list[dict] = []
        self._runs: dict[int, dict] = {}

    def submit(self, body: dict) -> dict:
        run_id = 500 + len(self.bodies)
        self.bodies.append(body)
        self._runs[run_id] = body
        return {"run_id": run_id}

    def get_run(self, run_id: int) -> dict:
        body = self._runs[run_id]
        tasks = [{"task_key": t["task_key"], "run_id": run_id * 10 + n,
                  "state": {"result_state": "SUCCESS"}} for n, t in enumerate(body["tasks"])]
        return {"run_id": run_id, "run_page_url": f"https://synthetic.example/run/{run_id}",
                "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}, "tasks": tasks}

    def get_output(self, task_run_id: int) -> dict:
        run_id = task_run_id // 10
        group = self._runs[run_id]["run_as"]["group_name"]
        return self.outputs_by_group[group].get(task_run_id % 10, {})


def test_a_persona_question_asks_as_its_own_group_and_the_base_question_as_the_chosen_one(monkeypatch):
    base_group = CHOSEN
    persona_group = AskingGroup("finance-synthetic", "1003", "persona")
    questions = [Question(id="q0", question="Base?", persona="base"),
                 Question(id="q1", question="Finance?", persona="analyst")]
    store = FakeStore(questions)
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry",
                        lambda run_id, s: {"analyst": SimpleNamespace(role_group="finance-synthetic")})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    monkeypatch.setattr(pipeline, "_trace_run", lambda run_id, phase, s: None)

    def block(group, qid, persona, identity):
        obs = _obs(RUN, qid, 1, group.group_id).model_copy(update={"persona": persona, "run_as": group.group_name})
        return {"notebook_output": {"result": json.dumps({"mode": "ask", "raw": [], "observations": [
            obs.model_dump(mode="json")]}), "truncated": False}}

    outputs = {
        # task index 0 is the clearing task, index 1 the one slice
        base_group.group_name: {0: {"notebook_output": {"result": json.dumps({"mode": "clear", "history": {
            "status": "cleared"}}), "truncated": False}}, 1: block(base_group, "q0", "base", None)},
        persona_group.group_name: {0: {"notebook_output": {"result": json.dumps({"mode": "clear", "history": {
            "status": "cleared"}}), "truncated": False}}, 1: block(persona_group, "q1", "analyst", None)},
    }
    jobs = PerGroupJobs(outputs)
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=jobs, group_context=CTX)
    pipeline._ask_as_groups(RUN, _config(base_group, persona_group), s)

    # one asking run per group, each as its own group, one after another
    assert [b["run_as"]["group_name"] for b in jobs.bodies] == ["analysts-synthetic", "finance-synthetic"]
    by_question = {o.question_id: (o.persona, o.run_as, o.identity) for o in store.obs}
    assert by_question == {"q0": ("base", "analysts-synthetic", "1001"),
                           "q1": ("analyst", "finance-synthetic", "1003")}
    assert len(_recorded(store)) == 2


def test_a_persona_is_never_asked_as_the_base_group(monkeypatch):
    """A persona whose role group isn't one of the run's asking groups is refused, never asked as base."""
    store = FakeStore([Question(id="q1", question="Finance?", persona="analyst")])
    monkeypatch.setattr(pipeline, "_question_from_row", lambda row: row)
    monkeypatch.setattr(pipeline, "_persona_registry",
                        lambda run_id, s: {"analyst": SimpleNamespace(role_group="finance-synthetic")})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    s = SimpleNamespace(store=store, now=lambda: ASKED, group_jobs=FakeJobs(), group_context=CTX)
    with pytest.raises(AskingError, match="not among the run's asking groups"):
        pipeline._ask_as_groups(RUN, _config(CHOSEN), s)
    assert store.obs == []
