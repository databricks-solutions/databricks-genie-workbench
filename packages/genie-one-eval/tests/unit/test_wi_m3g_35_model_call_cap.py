"""WI-M3G-35 (A): generate stops at the scope's ``cost_cap.model_calls`` while it runs.

A call that would pass the cap is never sent: ``ModelCalls`` raises ``ModelCallCapReached`` in ``sent``, before the
gateway request, and the job ends the run at that phase with what qualified so far stored (benchmark 1.24
``model_call_cap``). The gateway here is a fake that counts every send; nothing is sent past the cap."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from genie_one_eval.generate.phrase import PHRASE_V1
from genie_one_eval.generate.qualify import QUALITY
from genie_one_eval.scorers.ai import (
    GenerateCompleter,
    GenerateJudge,
    Judge,
    ModelCallCapReached,
    ModelCalls,
)
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_wi_m3g_08_gate_qualify import OTHER, RT_SQL, Model, answer, candidate
from .test_wi_m3g_08_gate_qualify import run as qualify_run
from .test_wi_m3g_10_entry import (
    FakePhases,
    _main,
    _qualified,
    _row,
    _store,
    _summary_of,
    mlf,  # noqa: F401 (fixture)
)
from .test_wi_m3g_10_phases import PHRASER, _run, definition_doc, phases, scope_row
from .test_wi_m3g_10_phases import _store as _phase_store

RUN = "run_wi_m3g_35"
MODEL = "databricks-claude-sonnet-4-5"
W = SimpleNamespace(config=SimpleNamespace(host="https://workspace.example.com",
                                           authenticate=lambda: {"Authorization": "Bearer test-token"}))


class Gateway:
    """The chat client the completers reach. Every ``create`` is a send, recorded; ``fail`` answers the nth send
    with an error instead of a reply."""

    def __init__(self, fail=None):
        self.sent, self.fail = [], fail or {}
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.max_retries = 0

    def with_options(self, **options):
        return self

    def _create(self, **kwargs):
        self.sent.append(kwargs)
        n = len(self.sent)
        if n in self.fail:
            raise self.fail[n]
        content = f"answer {n}"
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content, refusal=None),
                                                        finish_reason="stop")], usage=None)


@pytest.fixture
def gateway(monkeypatch):
    from genie_space_optimizer.optimization import llm_client

    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    fake = Gateway()
    monkeypatch.setattr(llm_client, "get_openai_client", lambda w: fake)
    return fake


def _completer(calls, kind, **over):
    return GenerateCompleter(W, MODEL, fake_registry(), kind=kind, calls=calls, run_id=RUN, **over)


def _ask(complete, n=1):
    return complete(PHRASE_V1, {"measure": f"net_revenue_{n}"})


# --- AC-WI-M3G-35.1: the call past the cap is never sent ------------------------------------------------------

def test_wi_m3g_35_the_call_past_the_cap_is_never_sent(gateway):
    calls = ModelCalls(limit=2)
    complete = _completer(calls, "generate_phrase")
    assert _ask(complete, 1) == "answer 1"
    assert _ask(complete, 2) == "answer 2"
    with pytest.raises(ModelCallCapReached) as stop:
        _ask(complete, 3)
    assert stop.value.limit == 2
    assert len(gateway.sent) == 2  # the third call never reached the gateway
    assert calls.take() == {"generate_phrase": 2}  # the tally counts the sent calls, nothing more


def test_wi_m3g_35_a_retry_is_a_call_and_is_not_sent_past_the_cap(gateway):
    gateway.fail = {1: TimeoutError("slow")}  # the first attempt fails; its retry is the second call
    calls = ModelCalls(limit=1)
    with pytest.raises(ModelCallCapReached):
        _ask(_completer(calls, "generate_round_trip"))
    assert len(gateway.sent) == 1  # the one sent attempt, and no retry past the cap
    assert calls.take() == {"generate_round_trip": 1}


@pytest.mark.parametrize("kind", ["generate_phrase", "generate_corroborate", "generate_round_trip", "generate_repair"])
def test_wi_m3g_35_each_completer_purpose_stops_at_the_cap_the_same_way(gateway, kind):
    calls = ModelCalls(limit=1)
    complete = _completer(calls, kind)
    assert _ask(complete, 1) == "answer 1"
    with pytest.raises(ModelCallCapReached):
        _ask(complete, 2)
    assert len(gateway.sent) == 1
    assert calls.take() == {kind: 1}


def test_wi_m3g_35_the_quality_judge_stops_at_the_cap_before_its_call():
    judged = []

    def build(w, model, prompt, text, *, run_id):
        def judge(*, inputs):
            judged.append(inputs)
            return SimpleNamespace(value="pass", rationale="r", error=None)
        return judge

    calls = ModelCalls(limit=1)
    quality = GenerateJudge(Judge(W, MODEL, fake_registry(), calls=calls, kind="generate_quality", build=build),
                            run_id=RUN)
    assert quality(QUALITY, {"question": "one"}) == "pass"
    with pytest.raises(ModelCallCapReached):
        quality(QUALITY, {"question": "two"})
    assert judged == [{"question": "one"}]  # the refused judge is never asked
    assert calls.take() == {"generate_quality": 1}


def test_wi_m3g_35_a_stopped_call_leaves_no_open_call_behind(gateway):
    calls = ModelCalls(limit=1)
    complete = _completer(calls, "generate_phrase")
    _ask(complete)
    with pytest.raises(ModelCallCapReached):
        _ask(complete, 2)
    assert calls._open() is None  # the thread's own call was closed, so the next one starts clean


# --- AC-WI-M3G-35.2: a null cap, and a run under the cap, are unchanged ----------------------------------------

def test_wi_m3g_35_a_null_cap_sends_every_call(gateway):
    calls = ModelCalls()
    complete = _completer(calls, "generate_phrase")
    for n in range(1, 6):
        assert _ask(complete, n) == f"answer {n}"
    assert len(gateway.sent) == 5
    assert calls.take() == {"generate_phrase": 5}


def test_wi_m3g_35_under_the_cap_the_calls_and_their_tally_are_unchanged(gateway):
    calls = ModelCalls(limit=3)
    complete = _completer(calls, "generate_phrase")
    assert [_ask(complete, n) for n in (1, 2)] == ["answer 1", "answer 2"]
    assert len(gateway.sent) == 2
    assert calls.take() == {"generate_phrase": 2}
    assert calls.take() == {}  # taken: a phase's end empties the tally, as before the cap


def test_wi_m3g_35_the_cap_counts_across_phases_not_per_tally(gateway):
    """``take`` empties the per-kind tally at a phase's end; the cap counts every send of the run."""
    calls = ModelCalls(limit=2)
    _ask(_completer(calls, "generate_phrase"))
    assert calls.take() == {"generate_phrase": 1}
    _ask(_completer(calls, "generate_round_trip"), 2)  # the run's second send, under the cap
    with pytest.raises(ModelCallCapReached):
        _ask(_completer(calls, "generate_round_trip"), 3)  # the third, over it
    assert len(gateway.sent) == 2


# --- qualify: what the gate decided before the cap is kept; the rest is not qualified --------------------------

def test_wi_m3g_35_qualify_keeps_the_items_decided_before_the_cap():
    first, second, third = candidate(1), candidate(2), candidate(3)
    round_trip = Model(OTHER, round_trip_sql=[answer(sql=RT_SQL), ModelCallCapReached(2)])
    with pytest.raises(ModelCallCapReached) as stop:
        qualify_run([first, second, third], rt=round_trip)
    kept = stop.value.partial
    assert [q.candidate.item_id for q in kept] == [first.item_id]  # the second and third never got a verdict
    assert kept[0].qualification.state == "qualified"


def test_wi_m3g_35_a_cap_during_repair_keeps_every_first_pass_verdict():
    first, second = candidate(1), candidate(2)
    # the first item fails quality, so the repair pass asks for its reword, and the cap stops that call
    repair = Model(PHRASER, question_quality=["judged_unrealistic", "pass"], repair_question=ModelCallCapReached(2))
    with pytest.raises(ModelCallCapReached) as stop:
        qualify_run([first, second], repair=repair, quality=repair)
    kept = stop.value.partial
    assert [q.candidate.item_id for q in kept] == [first.item_id, second.item_id]
    assert kept[0].qualification.state != "qualified"  # the first pass stands: still failing, never repaired
    assert kept[0].qualification.repair.attempted is False
    assert kept[1].qualification.state == "qualified"


# --- the job: a stop at a phase keeps what qualified, and the run ends as AC-WI-M3G-35.1 says ------------------

class CappedPhases(FakePhases):
    """The seam's double, with one phase stopped by the cap; ``partial`` is what it had decided by then."""

    def __init__(self, store, *, at, partial=(), **over):
        super().__init__(store, **over)
        self.at, self.partial = at, list(partial)

    def route(self, run):
        run.rejected = frozenset()  # GeneratePhases.route reads the scope's decisions before any model call
        return super().route(run)

    def _enter(self, phase, run):
        super()._enter(phase, run)
        if phase == self.at:
            stop = ModelCallCapReached(2)
            stop.partial = self.partial  # as a phase does before raising it again
            raise stop


@pytest.mark.usefixtures("mlf")
def test_wi_m3g_35_a_cap_during_qualify_stores_what_qualified_and_ends_partial():
    _, store = _store()
    phases = CappedPhases(store, at="qualify", partial=[_qualified(1)])
    assert _main(store, phases) == 0  # partial is a finished run
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("partial", "qualify: model_call_cap", 1)
    summary = _summary_of(store)
    assert (summary.status, summary.qualified) == ("partial", 1)
    assert phases.calls == ["resolve", "plan", "route", "phrase", "qualify"]  # the store step is the entry point's


@pytest.mark.usefixtures("mlf")
@pytest.mark.parametrize("at", ["route", "phrase"])
def test_wi_m3g_35_a_cap_before_anything_qualifies_ends_failed_with_none_qualified(at):
    _, store = _store()
    phases = CappedPhases(store, at=at)
    assert _main(store, phases) == 1
    row = _row(store)
    assert (row["status"], row["error"]) == ("failed", "store: none_qualified")
    assert "qualify" not in phases.calls  # nothing after the stop is run
    assert _summary_of(store).qualified == 0


@pytest.mark.usefixtures("mlf")
def test_wi_m3g_35_a_run_under_the_cap_ends_succeeded_as_before():
    _, store = _store()
    assert _main(store, FakePhases(store)) == 0
    assert (_row(store)["status"], _row(store)["error"]) == ("succeeded", None)


def test_wi_m3g_35_the_cap_is_the_scope_definitions_cost_cap_model_calls():
    _, store = _phase_store(row=scope_row(definition=definition_doc(cost_cap={"asks": None, "model_calls": 7})))
    run = _run(store)
    phases().resolve(run)
    assert run.calls.limit == 7


def test_wi_m3g_35_a_null_model_calls_cap_is_no_limit():
    _, store = _phase_store(row=scope_row(definition=definition_doc(cost_cap={"asks": None, "model_calls": None})))
    run = _run(store)
    phases().resolve(run)
    assert run.calls.limit is None
