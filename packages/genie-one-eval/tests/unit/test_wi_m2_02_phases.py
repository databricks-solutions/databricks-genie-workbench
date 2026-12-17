"""Ask's two phases (G-ASK-09).

Questions not hand-off-prone are asked concurrently; then every hand-off-prone repeat alone, one at a
time, every first repeat before any second, and only once every concurrent ask has ended (the target's
ask returns after its answer, or after its settle wait). The fixtures' q02 cites a Genie Agent; q01 and
q13 cite none.
"""

import json
import threading
import time

import pytest

from genie_one_eval import run_eval
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.pipeline import run_phase

from .test_wi_m1_08_job_phases import RUN_1, RUN_2, _config, _start, _target, _workspace

QUESTIONS = ("q01", "q02", "q13")
HOLD_S = 0.02  # each ask's length: long enough that asks in a pool of two overlap


class Recording:
    """The fake target, recording each ask's start and end and how many ran at once. ``barrier``
    makes the named questions' asks wait for each other in pairs: asked one at a time, they fail."""

    def __init__(self, inner, *, strip_agents=False, barrier_ids=frozenset()):
        self.inner, self.strip_agents, self.barrier_ids = inner, strip_agents, set(barrier_ids)
        self.events: list[tuple[str, str, int, int]] = []  # (start|end, question, repeat, asks running)
        self._lock = threading.Lock()
        self._running = 0
        self._barrier = threading.Barrier(2, timeout=5)

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def ask(self, question, *, question_id, repeat, **kw) -> Observation:
        with self._lock:
            self._running += 1
            self.events.append(("start", question_id, repeat, self._running))
        try:
            if question_id in self.barrier_ids:
                self._barrier.wait()
            obs = self.inner.ask(question, question_id=question_id, repeat=repeat, **kw)
            time.sleep(HOLD_S)
        finally:
            with self._lock:
                self._running -= 1
                self.events.append(("end", question_id, repeat, self._running))
        if self.strip_agents:
            obs = obs.model_copy(update={"citations": [c for c in obs.citations if c.kind != "agent"]})
        return obs

    def starts(self):
        return [(q, r) for kind, q, r, _ in self.events if kind == "start"]


def _stored(w):
    return {(r["question_id"], int(r["repeat"])): Observation.from_json(r["observation"])
            for r in w.engine.table("observations").rows if r["run_id"] == RUN_1}


def _previous(w, **target_kw):
    """RUN_2: a finished run of the same question set version, by the same identity, before RUN_1."""
    target = Recording(_target(**{k: v for k, v in target_kw.items() if k != "strip_agents"}),
                       strip_agents=target_kw.get("strip_agents", False))
    run_eval(_config(), workspace_client=w, target=target, run_id=RUN_2, triggered_by="admin")
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_2]
    assert row["status"] in ("succeeded", "partial")
    return row


def _ask_run_1(w, target, config=None):
    config = config or _config(concurrency=2)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    s.target = target
    run_phase("ask", RUN_1, config, s)
    return _stored(w)


def test_wi_m2_02_with_no_previous_run_every_repeat_is_asked_alone_firsts_before_seconds():
    w = _workspace()
    target = Recording(_target())
    stored = _ask_run_1(w, target)
    assert target.starts() == [(q, 1) for q in QUESTIONS] + [(q, 2) for q in QUESTIONS]
    assert max(n for _, _, _, n in target.events) == 1  # never two at once
    assert {k: o.asked_alone for k, o in stored.items()} == {(q, r): True for q in QUESTIONS for r in (1, 2)}


def test_wi_m2_02_prone_questions_wait_for_every_concurrent_ask_then_go_one_at_a_time():
    w = _workspace()
    _previous(w)  # q02 cited an agent there; q01 and q13 cited none
    target = Recording(_target(), barrier_ids={"q01", "q13"})  # the barrier proves they ran together
    stored = _ask_run_1(w, target)
    starts = target.starts()
    assert set(starts[:4]) == {(q, r) for q in ("q01", "q13") for r in (1, 2)}
    assert starts[4:] == [("q02", 1), ("q02", 2)]
    # The phase boundary, item (a): the first alone ask starts after every concurrent ask has ended.
    first_alone = target.events.index(("start", "q02", 1, 1))
    assert sum(1 for kind, *_ in target.events[:first_alone] if kind == "end") == 4
    assert all(n == 1 for kind, q, _, n in target.events if kind == "start" and q == "q02")
    assert {k: o.asked_alone for k, o in stored.items()} == {
        **{(q, r): False for q in ("q01", "q13") for r in (1, 2)}, ("q02", 1): True, ("q02", 2): True}


def test_wi_m2_02_a_concurrent_repeat_that_cited_an_agent_is_asked_again_alone():
    w = _workspace()
    _previous(w, strip_agents=True)  # nothing cited an agent before, so nothing is prone
    target = Recording(_target())
    stored = _ask_run_1(w, target)
    starts = target.starts()
    assert set(starts[:6]) == {(q, r) for q in QUESTIONS for r in (1, 2)}
    assert starts[6:] == [("q02", 1), ("q02", 2)]  # q02 cited one in the concurrent phase
    assert stored[("q02", 1)].asked_alone is True and stored[("q02", 2)].asked_alone is True
    assert stored[("q01", 1)].asked_alone is False and stored[("q13", 2)].asked_alone is False
    assert len(stored) == 6  # replaced, never duplicated


def test_wi_m2_02_a_previous_repeat_with_no_answer_leaves_its_question_prone():
    w = _workspace()
    _previous(w, strip_agents=True, timeout_ids={"q01"})  # q01 stopped: whether it hands off isn't shown
    target = Recording(_target(), strip_agents=True)
    stored = _ask_run_1(w, target)
    assert target.starts()[4:] == [("q01", 1), ("q01", 2)]
    assert [k for k, o in stored.items() if o.asked_alone] == [("q01", 1), ("q01", 2)]


@pytest.mark.parametrize("change", ["version", "identity", "retest", "failed", "later"])
def test_wi_m2_02_only_the_identitys_earlier_finished_run_of_the_same_version_counts(change):
    w = _workspace()
    row = _previous(w, strip_agents=True)
    if change == "version":
        row["question_set_version"] = "0" * 64
    elif change == "identity":
        row["eval_identity"] = "eval_sp"
    elif change == "retest":
        row["config_json"] = json.dumps({**json.loads(row["config_json"]), "retest": {"recommendation_id": "r"}})
    elif change == "failed":
        row["status"] = "failed"
    target = Recording(_target())
    config = _config(concurrency=2)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    if change == "later":
        (run_1,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
        row["started_at"] = run_1["started_at"]  # not earlier
    s.target = target
    run_phase("ask", RUN_1, config, s)
    assert max(n for _, _, _, n in target.events) == 1  # no previous run: every question is prone
    assert target.starts() == [(q, 1) for q in QUESTIONS] + [(q, 2) for q in QUESTIONS]
