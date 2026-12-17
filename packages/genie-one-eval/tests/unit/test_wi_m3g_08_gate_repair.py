"""WI-M3G-08 W-03: the gate's one repair pass (AC-08.5 of lanes/qualify/requirements.md, R-08, and the
lead's rulings R8 and R9 of 2026-11-08), and the port it runs on (``generate/ported/repair.py``)."""

from __future__ import annotations

from pathlib import Path

import pytest

from genie_one_eval.contracts.benchmark import Check, Repair
from genie_one_eval.generate import phrase as phrase_mod
from genie_one_eval.generate import qualify as gate
from genie_one_eval.generate.ported import repair as port

from .test_wi_m3g_08_gate_qualify import (
    CONTEXTS,
    GOOD,
    HASH,
    MISS,
    REPAIRED,
    RT_SQL,
    UNREALISTIC,
    Model,
    Warehouse,
    answer,
    candidate,
    checks,
    helper,
    item,
    key,
    keyless,
    round_tripper,
    route,
    run,
)

RT_SQL_2 = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"


def repair_record(q) -> tuple:
    r = q.qualification.repair
    return r.attempted, r.failed_before, r.outcome


# --- one pass, then excluded ----------------------------------------------------------------

FIRST = candidate().question
BAD_REPAIRS = {
    "raises": TimeoutError("gateway timed out"),
    "not_json": "How much net revenue did each region book?",
    "extra_keys": answer(question=REPAIRED, rationale="clearer"),
    "not_a_string": answer(question=5),
    "empty": answer(question="  "),
    "two_lines": answer(question="How much net revenue?\nBy region?"),
    "too_long": answer(question="How much net revenue " + "and more " * 50 + "?"),
    "unchanged": answer(question=FIRST),
    "unchanged_once_folded": answer(question="  " + FIRST.upper() + " "),
    "key_cell": answer(question="Was net revenue 120.5 for each region in 2026-Q2?"),
    "rows_hash": answer(question=f"What was net revenue by region for {HASH}?"),
}


@pytest.mark.parametrize("case", list(BAD_REPAIRS))
def test_wi_m3g_08_gate_one_repair_pass_then_excluded_with_every_failed_check(case):
    rt_model, h = round_tripper(), helper(quality=UNREALISTIC, repair=BAD_REPAIRS[case])
    (q,) = run(rt=rt_model, repair=h)
    assert len(h.asked("repair_question")) == 1
    assert repair_record(q) == (True, ["quality"], "still_failing")
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["quality:judged_unrealistic"])
    assert q.candidate.question == FIRST  # the first pass is kept
    assert [p["question"] for p in h.asked("question_quality")] == [FIRST]  # no recheck of a refused rewrite
    assert len(rt_model.calls) == 1


def test_wi_m3g_08_gate_a_repair_with_every_failed_check_is_still_failing_with_each_reason():
    h = helper(quality=UNREALISTIC, repair=TimeoutError("x"))
    (q,) = run(repair=h, warehouse=Warehouse(answers={RT_SQL: MISS}), contexts={"main.demo.mv_revenue": FIRST})
    assert repair_record(q) == (True, ["round_trip", "quality", "leaks_context"], "still_failing")
    assert q.qualification.reasons == ["round_trip:key_not_reproduced", "quality:judged_unrealistic",
                                       "leaks_context:question_in_context"]
    assert q.qualification.state == "excluded"


# --- a repaired item is rechecked ---------------------------------------------------------

def test_wi_m3g_08_gate_a_repaired_item_reruns_its_question_checks():
    rt_model, h = round_tripper(), helper(quality=[UNREALISTIC, GOOD])
    (q,) = run(rt=rt_model, repair=h)
    assert repair_record(q) == (True, ["quality"], "repaired")
    assert (q.qualification.state, q.qualification.reasons) == ("qualified", [])
    assert q.candidate.question == REPAIRED
    assert [p["question"] for p in rt_model.asked("round_trip_sql")] == [FIRST, REPAIRED]
    assert [p["question"] for p in h.asked("question_quality")] == [FIRST, REPAIRED]
    assert all(c.outcome == "pass" for c in q.qualification.checks)
    assert item(q).question == REPAIRED


def test_wi_m3g_08_gate_a_repaired_round_trip_miss_can_pass():
    rt_model = round_tripper(answer(sql=RT_SQL), answer(sql=RT_SQL_2))
    (q,) = run(rt=rt_model, warehouse=Warehouse(answers={RT_SQL: MISS}))
    assert repair_record(q) == (True, ["round_trip"], "repaired")
    assert q.qualification.state == "qualified" and q.candidate.question == REPAIRED


def test_wi_m3g_08_gate_a_repaired_round_trip_that_still_misses_is_an_ambiguity_test():
    (q,) = run(warehouse=Warehouse(answers={RT_SQL: MISS}))
    assert repair_record(q) == (True, ["round_trip"], "still_failing")
    assert (q.qualification.state, q.qualification.reasons) == ("ambiguity_test", ["round_trip:key_not_reproduced"])
    assert (q.candidate.question, q.candidate.item_kind, q.candidate.expect) == (REPAIRED, "ambiguous", "clarify")


def test_wi_m3g_08_gate_a_repaired_question_found_in_the_context_fails_leaks_context():
    h = helper(quality=[UNREALISTIC, GOOD])
    (q,) = run(repair=h, contexts={"main.demo.mv_revenue": f"Analysts ask: {REPAIRED}"})
    got = checks(q)
    assert (got["leaks_context"].outcome, got["leaks_context"].reason) == ("fail", "question_in_context")
    assert repair_record(q) == (True, ["quality"], "still_failing")
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["leaks_context:question_in_context"])
    assert q.candidate.question == REPAIRED  # the rechecked question and its checks are what ship


def test_wi_m3g_08_gate_a_repaired_question_still_judged_unrealistic_is_still_failing():
    h = helper(quality=[UNREALISTIC, UNREALISTIC])
    (q,) = run(repair=h)
    assert repair_record(q) == (True, ["quality"], "still_failing")
    assert q.qualification.reasons == ["quality:judged_unrealistic"]
    assert len(h.asked("repair_question")) == 1


def test_wi_m3g_08_gate_a_keyless_item_is_repaired_against_no_key():
    h = helper(quality=[UNREALISTIC, GOOD])
    (q,) = run([keyless()], repair=h)
    assert repair_record(q) == (True, ["quality"], "repaired")
    assert q.qualification.state == "qualified" and q.candidate.question == REPAIRED
    assert checks(q)["round_trip"].reason == "no_key"


# --- the phrase gate is the one gate ------------------------------------------------------

def test_wi_m3g_08_gate_a_repaired_question_is_gated_like_a_phrased_one(monkeypatch):
    seen = []
    real = gate.gate_question

    def spy(raw, r, *, key, history=()):
        seen.append((raw, r, key, tuple(history)))
        return real(raw, r, key=key, history=history)

    monkeypatch.setattr(gate, "gate_question", spy)
    c = candidate()
    run([c], repair=helper(quality=[UNREALISTIC, GOOD]))
    assert seen == [(answer(question=REPAIRED), c.route, c.key, ())]


def test_wi_m3g_08_gate_phrase_runs_the_same_gate(monkeypatch):
    seen = []
    real = phrase_mod.gate_question

    def spy(raw, r, *, key, history=()):
        seen.append(raw)
        return real(raw, r, key=key, history=history)

    monkeypatch.setattr(phrase_mod, "gate_question", spy)
    raw = answer(question=REPAIRED)
    got = phrase_mod.phrase(route(), key=key(), scope_timezone="America/New_York", complete=lambda p, i: raw)
    assert (seen, got.question) == ([raw], REPAIRED)


# --- bounded at one -----------------------------------------------------------------------

def test_wi_m3g_08_gate_the_repair_pass_is_bounded_at_one():
    h = helper(quality=UNREALISTIC)
    (q,) = run(repair=h)
    assert len(h.asked("repair_question")) == 1 and len(h.asked("question_quality")) == 2
    assert repair_record(q) == (True, ["quality"], "still_failing")
    assert port.MAX_REPAIRS == 1


@pytest.mark.parametrize("bound", [0, 2, 3, -1, True, False, 1.0, None, "1"])
def test_wi_m3g_08_gate_a_repair_bound_other_than_one_is_refused_before_any_call(bound):
    wh, rt_model, h = Warehouse(), round_tripper(), helper()
    with pytest.raises(ValueError) as e:
        run(warehouse=wh, rt=rt_model, repair=h, max_repairs=bound)
    assert e.value.args == ("max_repairs: the repair pass is bounded at 1",)
    assert wh.calls == [] and rt_model.calls == [] and h.calls == []


# --- what a repair can't fix --------------------------------------------------------------

UNFIXABLE = {
    "results_differ": dict(warehouse=lambda: Warehouse(again=MISS)),
    "no_rows": dict(cands=lambda: [candidate(k=key(rows=[]))]),
    "row_cap": dict(cands=lambda: [candidate(k=key(row_count=201))]),
    "literal_not_found": dict(warehouse=lambda: Warehouse(literals=key(
        rows=[], columns=[{"name": "fiscal_quarter", "type_text": "STRING"}]))),
    "null_group_only": dict(cands=lambda: [candidate(k=key(rows=[[None, 120.5], [None, 98.0]]))]),
    "route_error": dict(warehouse=lambda: Warehouse(again=TimeoutError("x"))),
    "undecidable_leaks": dict(contexts=dict),
    "undecidable_round_trip": dict(rt=lambda: round_tripper(ConnectionError("x"))),
    "undecidable_quality": dict(quality="not json"),
    "no_round_trip_model": dict(rt=lambda: None),
}


@pytest.mark.parametrize("case", list(UNFIXABLE))
def test_wi_m3g_08_gate_a_route_level_failure_is_excluded_without_a_repair_call(case):
    """Each case also fails quality definitely (unrealistic), which alone would be repaired."""
    kw = {k: (v() if callable(v) else v) for k, v in UNFIXABLE[case].items()}
    quality = kw.pop("quality", UNREALISTIC)
    cands = kw.pop("cands", None)
    h = helper(quality=quality)
    (q,) = run(cands, repair=h, **kw)
    assert h.asked("repair_question") == []
    failed = [c.check for c in q.qualification.checks if c.outcome == "fail"]
    assert repair_record(q) == (False, failed, None)
    assert q.qualification.state == "excluded" and q.qualification.reasons
    assert not gate.repairable(q.qualification.checks)


def test_wi_m3g_08_gate_a_pattern_duplicate_is_excluded_without_a_repair_call():
    first, second = candidate(1), candidate(2, pattern="revenue.m1:aggregation")
    h = helper(quality=[GOOD, UNREALISTIC])
    out = run([first, second], repair=h)
    assert h.asked("repair_question") == []
    assert [q.qualification.state for q in out] == ["qualified", "excluded"]
    assert out[1].qualification.reasons == ["quality:judged_unrealistic", "duplicate:duplicate_of"]  # contract order
    assert repair_record(out[1]) == (False, ["quality", "duplicate"], None)


def test_wi_m3g_08_gate_route_error_reasons_name_the_error_class():
    (q,) = run(warehouse=Warehouse(again=TimeoutError("x")), quality=helper())
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["route_error:TimeoutError"])
    assert repair_record(q) == (False, [], None)


def test_wi_m3g_08_gate_no_repair_completer_means_no_repair_attempt():
    (q,) = run(repair=None, quality=helper(quality=UNREALISTIC))
    assert repair_record(q) == (False, ["quality"], None)
    assert q.qualification.state == "excluded"


def _c(check, outcome="pass", reason=None, **detail):
    return Check(check=check, outcome=outcome, reason=reason, detail=detail)


PASSING = [_c(name) for name in ("deterministic", "non_empty", "row_cap", "literal_values", "degenerate_key",
                                 "duplicate")]


@pytest.mark.parametrize("extra,expected", [
    ([_c("round_trip", "fail", "key_not_reproduced")], True),
    ([_c("round_trip", "fail", "round_trip_sql_failed")], True),
    ([_c("quality", "fail", "hints_answer")], True),
    ([_c("leaks_context", "fail", "question_in_context")], True),
    ([_c("round_trip", "fail", "key_not_reproduced"), _c("quality", "fail", "judged_ambiguous")], True),
    ([], False),  # nothing to repair
    ([_c("round_trip", "fail", "undecidable", undecidable="completer_error")], False),
    ([_c("quality", "fail", "undecidable", undecidable="unusable_answer")], False),
    ([_c("quality", "fail", "hints_answer"), _c("non_empty", "fail", "no_rows")], False),
    ([_c("quality", "fail", "hints_answer"), _c("literal_values", "not_run", "route_error",
                                                 error_class="TimeoutError")], False),
    ([_c("quality", "fail", "hints_answer"), _c("round_trip", "not_run", "no_key")], True),
    ([_c("quality", "fail", "hints_answer"), _c("round_trip", "not_run", "duplicate_of")], False),
])
def test_wi_m3g_08_gate_only_a_definite_question_failure_is_repairable(extra, expected):
    assert gate.repairable(PASSING + extra) is expected


# --- the port -----------------------------------------------------------------------------

def test_wi_m3g_08_gate_the_port_sweeps_once_and_revalidates_each_rewrite():
    good, bad = [_c("quality")], [_c("quality", "fail", "judged_ambiguous")]
    a, b, c, d = (candidate(n) for n in (1, 2, 3, 4))
    rewrites = {a.item_id: None, b.item_id: candidate(12), c.item_id: candidate(13)}
    asked = []

    def reword(cand, checks):
        asked.append(cand.item_id)
        return rewrites[cand.item_id]

    def recheck(cand, checks):
        return good if cand.cell_id == "cell-12" else bad

    out = port.run_bounded_repair([(a, bad), (b, bad), (c, bad), (d, good)], eligible=lambda checks: True,
                                  reword=reword, recheck=recheck)
    assert asked == [a.item_id, b.item_id, c.item_id]  # the passing item isn't attempted
    assert [(s.candidate.cell_id, s.checks, s.repair) for s in out] == [
        ("cell-1", bad, Repair(attempted=True, failed_before=["quality"], outcome="still_failing")),
        ("cell-12", good, Repair(attempted=True, failed_before=["quality"], outcome="repaired")),
        ("cell-13", bad, Repair(attempted=True, failed_before=["quality"], outcome="still_failing")),
        ("cell-4", good, Repair(attempted=False, failed_before=[], outcome=None)),
    ]


def test_wi_m3g_08_gate_the_port_skips_an_ineligible_item():
    bad = [_c("quality", "fail", "judged_ambiguous")]
    out = port.run_bounded_repair([(candidate(), bad)], eligible=lambda checks: False,
                                  reword=lambda *a: pytest.fail("reworded"), recheck=lambda *a: pytest.fail("x"))
    assert out[0].repair == Repair(attempted=False, failed_before=["quality"], outcome=None)


def test_wi_m3g_08_gate_the_port_names_its_source():
    text = Path(port.__file__).read_text()
    assert "packages/genie-space-optimizer/src/genie_space_optimizer/optimization/benchmark_repair.py" in text
    assert "ae8c4367" in text and "run_bounded_benchmark_repair" in text
    assert "import genie_space_optimizer" not in text and "from genie_space_optimizer" not in text


def test_wi_m3g_08_gate_holds_counts_only_a_pass_or_a_missing_key():
    assert port.holds([_c("quality"), _c("round_trip", "not_run", "no_key")])
    assert not port.holds([_c("round_trip", "not_run", "route_error")])
    assert not port.holds([_c("round_trip", "not_run", "duplicate_of")])
    assert not port.holds([_c("quality", "fail", "hints_answer")])


def test_wi_m3g_08_gate_holds_is_an_allow_list_with_no_default():
    """No checks is nothing checked, never a pass."""
    assert not port.holds([])
    assert port.HOLDING.states == (("pass", None), ("not_run", "no_key"), ("not_run", "routing_item"))


@pytest.mark.parametrize("drop", [None, "quality", "duplicate"])
def test_wi_m3g_08_gate_a_state_is_read_only_from_every_check_in_order(drop):
    every = [_c(name) for name in gate.QUALIFICATION_CHECKS]
    assert gate._state(every) == ("qualified", [])
    partial = [] if drop is None else [c for c in every if c.check != drop]
    with pytest.raises(ValueError, match="every qualification check"):
        gate._state(partial)
    with pytest.raises(ValueError, match="every qualification check"):
        gate._state(list(reversed(every)))
    with pytest.raises(ValueError, match="every qualification check"):
        gate._state([*every, _c("quality")])


def test_wi_m3g_08_gate_an_unused_model_is_never_called():
    unused = Model("databricks-gemini-2-5-pro", question_quality=GOOD, repair_question=answer(question=REPAIRED))
    (q,) = run(repair=helper(), quality=unused, contexts=CONTEXTS)
    assert q.qualification.state == "qualified" and len(unused.calls) == 1  # quality only; nothing to repair
