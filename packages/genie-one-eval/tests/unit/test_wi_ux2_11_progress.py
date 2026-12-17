"""AC-WI-UX2-11.8's backend half (1.7j): the generate job's progress (benchmark 1.16 GenerateProgress)."""

from __future__ import annotations

from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

from genie_one_eval.contracts import benchmark as bm

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
needs_contracts = pytest.mark.skipif(not CONTRACT.exists(), reason="the contracts aren't in this tree")

PROGRESS = {"schema_version": 1, "planned": 10, "generated": 6, "ready": 4, "set_aside": 2, "seconds_left": 30,
            "stop_reason": None, "updated_at": "2026-11-14T08:00:00Z"}


@needs_contracts
def test_wi_ux2_11_progress_example_validates():
    example = load_yaml(CONTRACT)["examples"]["GenerateProgress"]
    assert bm.GenerateProgress.model_validate(example).generated == 64


@pytest.mark.parametrize("change, match", [
    ({"generated": 5}, "ready \\+ set_aside"),
    ({"generated": 11, "ready": 9}, "at most planned"),
    ({"seconds_left": -1}, "greater than or equal"),
    ({"ready": -1, "set_aside": 7}, "greater than or equal"),
    ({"note": "x"}, "Extra inputs"),
    ({"updated_at": "2026-11-14T08:00:00"}, "UTC offset"),
])
def test_wi_ux2_11_progress_rules_fail_closed(change, match):
    with pytest.raises(ValidationError, match=match):
        bm.GenerateProgress.model_validate({**PROGRESS, **change})


def test_wi_ux2_11_progress_seconds_left_and_stop_reason_may_be_null():
    p = bm.GenerateProgress.model_validate({**PROGRESS, "seconds_left": None, "stop_reason": "none_qualified"})
    assert (p.seconds_left, p.stop_reason) == (None, "none_qualified")


# --- qualify tells the job when each candidate's state is final ---------------------------------------
def _four():
    from .test_wi_m3g_08_gate_qualify import CONTEXTS, METADATA, PHRASER, GOOD, REPAIRED, UNREALISTIC, Model, \
        Warehouse, answer, candidate, round_tripper

    cands = [candidate(1), candidate(2), candidate(3), candidate(1)]  # the last is a later duplicate of the first
    helper = Model(PHRASER, question_quality=[GOOD, UNREALISTIC, UNREALISTIC, GOOD],
                   repair_question=[answer(question=REPAIRED), TimeoutError("x")])
    return dict(candidates=cands, execute=Warehouse(), contexts=CONTEXTS, metadata=METADATA, phraser_model=PHRASER,
                round_trip=round_tripper(), repair=helper, quality=helper)


def _results(qualified):
    return [(q.candidate, q.qualification.model_dump()) for q in qualified]


def test_wi_ux2_11_qualify_tells_each_candidates_final_state_once_and_none_while_a_repair_is_to_come():
    from genie_one_eval.generate import qualify as gate

    told = []
    out = gate.qualify(**_four(), checked=lambda c, state: told.append((c.item_id, state)))
    assert [q.qualification.state for q in out] == ["qualified", "qualified", "excluded", "excluded"]
    g = [f"g-{n:016x}" for n in (1, 2, 3)]
    assert told == [(g[0], "qualified"), (g[1], None), (g[2], None), (g[0], "excluded"),
                    (g[1], "qualified"), (g[2], "excluded")]


def test_wi_ux2_11_qualify_returns_the_same_with_or_without_a_listener_even_one_that_raises():
    from genie_one_eval.generate import qualify as gate

    def boom(c, state):
        raise RuntimeError("listener")

    plain = _results(gate.qualify(**_four()))
    assert _results(gate.qualify(**_four(), checked=lambda c, s: None)) == plain
    assert _results(gate.qualify(**_four(), checked=boom)) == plain


# --- the job writes it as it goes ------------------------------------------------------------------
import json  # noqa: E402
from types import SimpleNamespace  # noqa: E402

from genie_one_eval.jobs import generate_entry as rg  # noqa: E402
from genie_one_eval.jobs.generate_progress import EVERY_S, ProgressWriter  # noqa: E402

from .test_wi_m3g_10_entry import (  # noqa: E402
    RUN_ID, FakePhases, _cell, _main, _plan, _qualified, _row, _store, mlf,  # noqa: F401 - mlf: the fixture
)


def _writes(store, monkeypatch, *, fail=False):
    seen, real = [], store.merge

    def merge(table, rows):
        if table.name == "generate_progress":
            if fail:
                raise RuntimeError("progress table unwritable")
            seen.extend(json.loads(r["progress_json"]) for r in rows)
        return real(table, rows)

    monkeypatch.setattr(store, "merge", merge)
    return seen


def _counts(p):
    return p["planned"], p["ready"], p["set_aside"], p["generated"], p["seconds_left"], p["stop_reason"]


def _ten(store):  # the summary test's run: 10 planned, a cell lost at route, one_per_cell extras, 3 ready
    routes = [_cell(0), _cell(1, "route_error:SqlError"), _cell(2), _cell(3), _cell(4)]
    qualified = [_qualified(0), _qualified(2, strength="trusted"), _qualified(3, "ambiguity_test"),
                 _qualified(4, "excluded")]
    return FakePhases(store, routes=routes, qualified=qualified, plan=_plan((4, 3, 1, 1, 1)))


def _stored_progress(engine):
    return [(r["generate_run_id"], json.loads(r["progress_json"])) for r in engine.table("generate_progress").rows]


def test_wi_ux2_11_the_job_writes_progress_at_each_phase_and_when_it_finishes(mlf, monkeypatch):
    engine, store = _store()
    seen = _writes(store, monkeypatch)
    assert _main(store, _ten(store)) == 0
    assert [_counts(p) for p in seen] == [
        (0, 0, 0, 0, None, None),  # resolve
        (0, 0, 0, 0, None, None),  # plan
        (10, 0, 0, 0, None, None),  # route
        (10, 0, 6, 6, None, None),  # phrase: 3 lost at route, 3 one_per_cell
        (10, 0, 6, 6, None, None),  # qualify
        (10, 3, 7, 10, None, None),  # store: 3 ready, one excluded at qualify
        (10, 3, 7, 10, None, None),  # finished: ready is the summary's qualified, generated is planned
    ]
    ((run_id, last),) = _stored_progress(engine)  # one row per run, the last write
    assert run_id == RUN_ID and _counts(last) == _counts(seen[-1])
    assert json.loads(_row(store)["summary_json"])["qualified"] == last["ready"]


@pytest.mark.parametrize("phases, stop, planned", [
    (lambda s: FakePhases(s, plan=_plan(over_cap=True)), "over_cost_cap", 5),
    (lambda s: FakePhases(s, raises={"route": RuntimeError("boom")}), "phase_error", 5),
])
def test_wi_ux2_11_a_stopped_run_writes_its_reason_code(mlf, monkeypatch, phases, stop, planned):
    _, store = _store()
    seen = _writes(store, monkeypatch)
    assert _main(store, phases(store)) == 1
    assert _row(store)["status"] == "failed"
    assert _counts(seen[-1]) == (planned, 0, 0, 0, None, stop)


def test_wi_ux2_11_progress_writes_that_fail_never_change_the_run(mlf, monkeypatch):
    def outcome(fail):
        engine, store = _store()
        seen = _writes(store, monkeypatch, fail=fail)
        code = _main(store, _ten(store))
        row = {k: v for k, v in _row(store).items() if k != "finished_at"}
        items = engine.table("benchmark_items").rows
        return code, row, sorted(json.dumps({k: v for k, v in i.items() if k != "created_at"}, sort_keys=True,
                                            default=str) for i in items), seen

    code, row, items, seen = outcome(fail=False)
    assert seen and code == 0
    assert outcome(fail=True)[:3] == (code, row, items)


class _Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_wi_ux2_11_during_qualify_it_writes_at_most_every_10_seconds_with_the_time_left(mlf, monkeypatch):
    _, store = _store()
    seen = _writes(store, monkeypatch)
    clock = _Clock()
    plan, _ = _plan((2, 2, 1))
    cands = [SimpleNamespace(cell_id=c.cell_id) for c in plan.cells]
    run = SimpleNamespace(plan=plan, routes=[_cell(0), _cell(1), _cell(2)], candidates=cands, qualified=None)
    progress = rg._Progress(run, ProgressWriter(store, RUN_ID, now=lambda: rg._utc_now(), clock=clock))
    progress.phase("qualify")  # t 0: 2 one_per_cell extras set aside
    clock.t = 4
    progress.checked(cands[0], None)  # a repair is to come: not final, and not due
    clock.t = EVERY_S + 2
    progress.checked(cands[1], "qualified")  # due: 12 s for 2 told, 2 candidates not final -> 12 s left
    clock.t = EVERY_S + 3
    progress.checked(cands[2], "excluded")  # not due
    assert [_counts(p) for p in seen] == [(5, 0, 2, 2, None, None), (5, 1, 2, 3, 12, None)]
    clock.t = 2 * EVERY_S + 3
    progress.checked(cands[0], "qualified")  # due: every candidate final, so no time left
    assert _counts(seen[-1]) == (5, 2, 3, 5, 0, None)


def test_wi_ux2_11_a_finished_runs_progress_is_its_summarys_with_over_target_items_set_aside(mlf, monkeypatch):
    _, store = _store()
    seen = _writes(store, monkeypatch)
    assert _main(store, FakePhases(store, qualified=[_qualified(n) for n in (1, 2, 3)], plan=_plan((2,)))) == 0
    # 3 ready before the store step is more than the 2 planned: that write is refused, not stored
    assert [_counts(p)[:3] for p in seen] == [(0, 0, 0), (0, 0, 0), (2, 0, 0), (2, 0, 0), (2, 0, 0), (2, 2, 0)]
    assert json.loads(_row(store)["summary_json"])["qualified"] == seen[-1]["ready"] == seen[-1]["generated"]
