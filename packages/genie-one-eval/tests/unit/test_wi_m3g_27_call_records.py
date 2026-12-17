"""Each model call the generate job makes is recorded under the cell it was made for, so the
item's trace is built from the job's own records after the item's outcome is known (mlflow_conventions 1.16
generate_trace.subject). A record holds the call's purpose, prompt ref, model, attempts, whether it answered, and
its tokens only when every attempt reported them; never a prompt's text, a reply or a value. Synthetic data only.
"""

from __future__ import annotations

import threading

import pytest

from genie_one_eval.contracts import mlflow_conventions as c
from genie_one_eval.generate.plan import PLAN_BRIEF_V1
from genie_one_eval.scorers.ai import MAX_ATTEMPTS, GenerateCallError, GenerateCompleter, Judge, ModelCalls
from genie_one_eval.scorers.prompts import GROUNDEDNESS
from genie_one_eval.scorers.prompts.registry import fake_registry

from .test_wi_m3g_10_phases import _run, _store, completers, phases, through
from .test_wi_m3g_28_gateway_tags import _W, RUN
from .test_wi_m3g_28_tokens import COUNTED, _reply, replies  # noqa: F401 (the fixture)

CELL = "c-a1b2c3d4e5f6a7b8"


def _completer(calls, kind="generate_phrase"):
    return GenerateCompleter(_W, "databricks-x", fake_registry(), kind=kind, calls=calls, run_id=RUN)


def test_wi_m3g_27_a_completer_call_is_recorded_under_its_cell(replies):
    replies(_reply())
    calls = ModelCalls()
    with calls.about(CELL):
        _completer(calls)(PLAN_BRIEF_V1, {})
    (r,) = calls.records
    assert (r.subject, r.kind, r.purpose, r.prompt, r.model) == (
        CELL, "generate_phrase", "phrase", PLAN_BRIEF_V1.ref, "databricks-x")
    assert (r.attempts, r.answered, r.usage) == (1, True, COUNTED)
    assert 0 < r.started_ns <= r.ended_ns


def test_wi_m3g_27_a_retried_call_sums_its_tokens_only_when_every_attempt_had_them(replies):
    replies(_reply(content=""), _reply())  # the first reply is unusable and retried
    calls = ModelCalls()
    with calls.about(CELL):
        _completer(calls)(PLAN_BRIEF_V1, {})
    (r,) = calls.records
    assert (r.attempts, r.answered, r.usage) == (2, True, {k: 2 * v for k, v in COUNTED.items()})

    replies(RuntimeError("transport"), _reply())
    with calls.about(CELL):
        _completer(calls)(PLAN_BRIEF_V1, {})
    assert (calls.records[1].attempts, calls.records[1].usage) == (2, None)  # unknown, never a partial sum


def test_wi_m3g_27_a_call_that_never_answered_is_recorded_failed(replies):
    replies(*[RuntimeError("transport")] * MAX_ATTEMPTS)
    calls = ModelCalls()
    with calls.about(CELL), pytest.raises(GenerateCallError):
        _completer(calls)(PLAN_BRIEF_V1, {})
    assert [(r.subject, r.answered, r.usage, r.attempts) for r in calls.records] == [(CELL, False, None, MAX_ATTEMPTS)]


def test_wi_m3g_27_no_call_is_recorded_outside_a_cell(replies):
    replies(_reply())
    calls = ModelCalls()
    _completer(calls)(PLAN_BRIEF_V1, {})
    assert calls.records == [] and calls.take() == {"generate_phrase": 1}  # counted as before


def test_wi_m3g_27_the_cell_is_the_threads_own(replies):
    calls, seen = ModelCalls(), []
    with calls.about(CELL):
        t = threading.Thread(target=lambda: seen.append(calls.subject))
        t.start()
        t.join()
        assert calls.subject == CELL
    assert seen == [None] and calls.subject is None


def test_wi_m3g_27_a_quality_judge_call_is_recorded_with_its_tokens_unknown(replies):
    calls = ModelCalls()
    judge = Judge(_W, "databricks-x", fake_registry(), calls=calls, kind="generate_quality")
    with calls.about(CELL):
        judge.ask(GROUNDEDNESS, {}, run_id=RUN)
    assert [(r.subject, r.purpose, r.prompt, r.model, r.attempts, r.answered, r.usage) for r in calls.records] == [
        (CELL, "quality", GROUNDEDNESS.ref, "databricks-x", 1, True, None)]


def test_wi_m3g_27_a_record_holds_no_text_or_value(replies):
    replies(_reply(content="How did Zanzibar-sector revenue move?"))
    calls = ModelCalls()
    with calls.about(CELL):
        _completer(calls)(PLAN_BRIEF_V1, {"value": "Zanzibar-sector"})
    text = repr(calls.records)
    assert "Zanzibar" not in text and PLAN_BRIEF_V1.text[:40] not in text


# --- each phase's calls are made under the cell they were made for ---------------------------------------------

class _Seen:
    """A fake completer that notes which cell its calls were made under."""

    def __init__(self, inner, calls, log, name):
        self.inner, self.calls, self.log, self.name = inner, calls, log, name
        self.model = inner.model

    def __call__(self, prompt, fields):
        self.log.append((self.name, self.calls.subject))
        return self.inner(prompt, fields)


def test_wi_m3g_27_phrase_and_qualify_calls_are_made_under_the_candidates_cell():
    _, store = _store()
    run = _run(store)
    base, log = completers(), []
    seen = {k: _Seen(getattr(base, k), run.calls, log, k) for k in ("phrase", "round_trip", "repair", "quality")}
    run.completers = base.__class__(writers=base.writers, **seen)
    run = through(phases(), run, "qualify")
    cells = {q.candidate.cell_id for q in run.qualified}
    assert log and {name for name, _ in log} >= {"phrase", "round_trip", "quality"}
    assert all(subject in cells for _, subject in log), log
    phrased = [s for name, s in log if name == "phrase"]
    # one phrase call per candidate, under its cell, and one per later turn of a follow_up (benchmark 1.44)
    per_turn = [cand.cell_id for cand in run.candidates for _ in range(1 + len(cand.turns))]
    assert phrased == per_turn
    checked = sorted(s for name, s in log if name == "round_trip")
    # and one round trip each (each turn's), under its own; the bounded repair pass checks a reworded question again
    by_cell = {cand.cell_id: cand for cand in run.candidates}
    reworded = [q.candidate.cell_id for q in run.qualified
                if q.candidate.question != by_cell[q.candidate.cell_id].question]
    assert checked == sorted(per_turn + reworded)
    assert run.calls.subject is None  # nothing left set after the phases


def test_wi_m3g_27_routes_writers_are_called_under_the_cell_being_routed(monkeypatch):
    from genie_one_eval.jobs import generate_entry as rg

    _, store = _store()
    run = _run(store)
    log = []

    def route_cell(cell, **kw):
        log.append((cell.cell_id, run.calls.subject))
        return rg.excluded(cell, rg.KindNotBuilt())

    monkeypatch.setattr(rg, "route_cell", route_cell)
    through(phases(), run, "route")
    assert log and all(cell == subject for cell, subject in log)
    assert run.calls.subject is None


def test_wi_m3g_27_purposes_are_the_contracts():
    calls = ModelCalls()
    for kind in ("generate_corroborate", "generate_phrase", "generate_round_trip", "generate_repair",
                 "generate_quality"):
        with calls.about(CELL):
            call = calls.open(kind, prompt="p@1", model="m")
            calls.sent(kind)
            calls.close(call, answered=True)
    assert [r.purpose for r in calls.records] == [c.PURPOSE_OF_KIND[k] for k in (
        "generate_corroborate", "generate_phrase", "generate_round_trip", "generate_repair", "generate_quality")]
    assert calls.open("generate_phrase", prompt="p@1", model="m") is None  # outside a cell: nothing is opened

