"""RT-1 part B (uc 1.62, the human's ruling 2026-12-06): the verdict against a control set, the control and held-out
questions a retest asks, and the verdict's detail. Synthetic readings and rows only; no model, no workspace.

Verified needs the fix's questions to recover clearly more than the control; Worse covers a guard break, a fix that
recovers clearly less than its control, and a fix whose own questions went wrong more than right. Inferred keys are
the caller's to keep out (control.inferred); held-out questions are reported, never decisive.
"""

from __future__ import annotations

import json
from fractions import Fraction
from types import SimpleNamespace

from genie_one_eval.verify import control as ctl_mod
from genie_one_eval.verify import verdict as v
from genie_one_eval.verify.retest import Fix

from .test_wi_ux2_19_verify import CTL4, FIX4, RUN_1, RUN_3, T0, _Store, _qs, _run, _verify_retest

# ── the verdict ──────────────────────────────────────────────────────────────


def _fail_then(fix_now: dict[str, str], control_now: dict[str, str], n_fix=6, n_ctl=6):
    """A before run where every fix and control question fails, and the readings now."""
    fix = [f"f{i}" for i in range(n_fix)]
    ctl = [f"c{i}" for i in range(n_ctl)]
    before = dict.fromkeys(fix + ctl, "fail")
    now = {**{q: "fail" for q in fix + ctl}, **fix_now, **control_now}
    return fix, ctl, before, now


def test_rt1_fisher_exact_matches_the_hand_computed_values():
    assert v.fisher_greater(4, 0, 0, 4) == Fraction(1, 70)  # 4 of 4 against none of 4
    assert v.fisher_greater(5, 1, 0, 4) == Fraction(1, 42)
    assert v.fisher_less(0, 4, 4, 0) == Fraction(1, 70)  # 0 of 4 against all of 4
    # the two one-sided tests of a balanced table are never both small
    assert v.fisher_greater(2, 2, 2, 2) > Fraction(1, 2) and v.fisher_less(2, 2, 2, 2) > Fraction(1, 2)


def test_rt1_verified_needs_the_fix_to_recover_clearly_more_than_its_control():
    fix, ctl, before, now = _fail_then({f"f{i}": "pass" for i in range(6)}, {})
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), ctl)
    assert (got.result, got.control_read, got.control_recovered) == (v.VERIFIED, 6, 0)


def test_rt1_a_fix_that_recovers_no_more_than_its_control_is_not_verified():
    # the control recovers as much as the fix: nothing clearly better, and nothing worse
    fix, ctl, before, now = _fail_then({f"f{i}": "pass" for i in range(6)}, {f"c{i}": "pass" for i in range(6)})
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), ctl)
    assert got.result == v.NOT_ENOUGH_EVIDENCE and got.control_recovered == 6


def test_rt1_worse_when_the_fix_recovers_clearly_less_than_its_control():
    fix, ctl, before, now = _fail_then({}, {f"c{i}": "pass" for i in range(5)} | {"c5": "fail"}, n_fix=6, n_ctl=6)
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), ctl)
    assert (got.result, got.control_recovered, got.p_worse <= v.ALPHA) == (v.REGRESSED, 5, True)


def test_rt1_worse_when_more_of_the_fix_questions_went_wrong_than_right():
    fix, ctl, before, now = _fail_then({}, {})
    before = {**before, **{f"f{i}": "pass" for i in range(6)}}
    now = {**now, **{f"f{i}": "fail" for i in range(6)}}  # all six pass -> fail
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), ctl)
    assert got.result == v.REGRESSED and got.regressed == 6


def test_rt1_no_control_means_nothing_can_be_verified():
    fix = [f"f{i}" for i in range(6)]
    before = dict.fromkeys(fix, "fail")
    now = dict.fromkeys(fix, "pass")
    assert v.decide(fix, before, now, v.Guard(v.CHECKED)).result == v.NOT_ENOUGH_EVIDENCE


def test_rt1_a_control_read_fewer_than_min_read_is_not_enough_to_verify():
    fix, ctl, before, now = _fail_then({f"f{i}": "pass" for i in range(6)}, {})
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), ctl[:3])
    assert got.control_read == 3 and got.result == v.NOT_ENOUGH_EVIDENCE


def test_rt1_a_fix_read_fewer_than_min_read_is_not_verified_even_when_all_improved():
    fix = ["f0", "f1", "f2"]
    ctl = ["c0", "c1", "c2", "c3", "c4"]
    before = dict.fromkeys(fix + ctl, "fail")
    now = {**dict.fromkeys(fix, "pass"), **dict.fromkeys(ctl, "fail")}
    assert v.decide(fix, before, now, v.Guard(v.CHECKED), ctl).result == v.NOT_ENOUGH_EVIDENCE


def test_rt1_a_control_id_that_is_also_a_fix_question_is_not_a_control():
    fix, ctl, before, now = _fail_then({f"f{i}": "pass" for i in range(6)}, {})
    got = v.decide(fix, before, now, v.Guard(v.CHECKED), fix)  # the fix offered as its own control
    assert (got.control_read, got.result) == (0, v.NOT_ENOUGH_EVIDENCE)


def test_rt1_a_must_never_break_break_is_worse_whatever_the_control_says():
    fix, ctl, before, now = _fail_then({f"f{i}": "pass" for i in range(6)}, {})
    got = v.decide(fix, before, now, v.Guard(v.CHECKED, ("g1",)), ctl)
    assert got.result == v.REGRESSED


# ── the control and held-out questions ───────────────────────────────────────

RUN_OLD = "7f80a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b"


def _row(qid, expectations=None):
    return {"question_id": qid, "kind": "target", "question": f"Synthetic {qid}?",
            "expectations_json": json.dumps({"schema_version": 1, "reference_sql": "SELECT 1", **(expectations or {})})}


def _before_store(rows, readings, diagnoses=(), version="v1"):
    """A store over one before run: its questions, its failing or passing readings, and its diagnoses."""
    runs = [_run(RUN_OLD, at=T0, version=version)]
    scores = {RUN_OLD: readings}
    store = _Store(runs, {RUN_OLD: rows}, scores, [])
    store.diagnoses = lambda run_id: list(diagnoses)  # the fake's diagnoses (RT-1 reads them for held-out causes)
    return store


def _readings_of(store):
    from genie_one_eval.verify.publish import run_readings

    return lambda run_id: run_readings(store, run_id)


def _fix(qids, rec="a" * 64):
    return Fix(rec, tuple(sorted(qids)), RUN_OLD, T0)


def test_rt1_the_control_is_the_failing_questions_not_the_fix_sorted_and_as_many_as_the_fix():
    rows = [_row(q) for q in ["f0", "f1", "f2", "f3", "z1", "b2", "a1", "a2", "a3", "a4", "a5", "passing"]]
    readings = {**dict.fromkeys(["f0", "f1", "f2", "f3", "z1", "b2", "a1", "a2", "a3", "a4", "a5"], "fail"),
                "passing": "pass"}
    store = _before_store(rows, readings)
    chosen = ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1", "f2", "f3"])], "v1", ["g1"])
    assert chosen.control["a" * 64] == ("a1", "a2", "a3", "a4")  # 4 counted fix questions, the first 4 by ID
    assert ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1", "f2", "f3"])], "v1", ["g1"]) == chosen


def test_rt1_the_control_leaves_out_held_out_inferred_and_must_never_break_questions():
    rows = [_row(q) for q in ["f0", "f1", "f2", "f3", "held", "weak", "guard", "ok1", "ok2", "ok3", "ok4"]]
    rows[4] = _row("held", {"holdout": True})
    rows[5] = _row("weak", {"key_strength": "corroborated"})
    readings = dict.fromkeys(["f0", "f1", "f2", "f3", "held", "weak", "guard", "ok1", "ok2", "ok3", "ok4"], "fail")
    store = _before_store(rows, readings)
    chosen = ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1", "f2", "f3"])], "v1", ["guard"])
    assert chosen.control["a" * 64] == ("ok1", "ok2", "ok3", "ok4")


def test_rt1_fewer_control_questions_when_fewer_fail_and_none_across_a_version_change():
    rows = [_row(q) for q in ["f0", "f1", "f2", "f3", "ok1"]]
    readings = {**dict.fromkeys(["f0", "f1", "f2", "f3"], "fail"), "ok1": "fail"}
    store = _before_store(rows, readings)
    chosen = ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1", "f2", "f3"])], "v1", [])
    assert chosen.control["a" * 64] == ("ok1",)
    other = ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1", "f2", "f3"])], "v2", [])
    assert other.control["a" * 64] == () and other.held_out["a" * 64] == ()


def test_rt1_the_held_out_line_is_the_held_out_questions_with_the_fixs_own_cause():
    rows = [_row(q) for q in ["f0", "f1", "h1", "h2", "h3"]]
    rows[2] = _row("h1", {"holdout": True})
    rows[3] = _row("h2", {"holdout": True})
    rows[4] = _row("h3", {"holdout": True})
    readings = dict.fromkeys(["f0", "f1", "h1", "h2", "h3"], "fail")
    diagnoses = [SimpleNamespace(question_id="f0", category="wrong_query_in_agent", asset_ref="agent:01ef", persona=None),
                 SimpleNamespace(question_id="h1", category="wrong_query_in_agent", asset_ref="agent:01ef", persona=None),
                 SimpleNamespace(question_id="h2", category="wrong_query_in_agent", asset_ref="agent:01ef", persona=None),
                 SimpleNamespace(question_id="h3", category="stale_context", asset_ref="table:main.a.b", persona=None)]
    store = _before_store(rows, readings, diagnoses)
    chosen = ctl_mod.plan(store, _readings_of(store), [_fix(["f0", "f1"])], "v1", [])
    assert chosen.held_out["a" * 64] == ("h1", "h2")  # h3 has another cause; the fix's questions are not held out


def test_rt1_companions_are_the_control_and_held_out_questions_of_the_pinned_set_each_once():
    store = _Store([_run(RUN_1, at=T0)], {RUN_1: _qs(list(FIX4) + list(CTL4))},
                   {RUN_1: {**dict.fromkeys(FIX4, "fail"), **dict.fromkeys(CTL4, "fail")}}, [])
    retest = SimpleNamespace(question_ids=tuple(FIX4), target_version="v1",
                             fixes=[Fix("a" * 64, tuple(FIX4), RUN_1, T0)])
    target = SimpleNamespace(questions=[SimpleNamespace(id=q) for q in [*FIX4, *CTL4, "unrelated"]])
    got = ctl_mod.companions(retest, target, None, store)  # readings from verify.publish's run readings
    assert [q.id for q in got] == list(CTL4)
    assert ctl_mod.companions(retest, target, None, store) == got  # deterministic


# ── the verdict's detail (uc 1.64 verifications.detail_json) ─────────────────


def test_rt1_the_detail_names_the_control_and_is_written_with_the_row():
    row, _ = _verify_retest()
    detail = json.loads(row["detail_json"])
    assert detail["control"]["question_ids"] == list(CTL4)
    assert (detail["control"]["read"], detail["control"]["recovered"]) == (4, 0)
    assert detail["repeatability"] == {"question_ids": []}
    assert row["result"] == v.VERIFIED


def test_rt1_a_control_question_that_flips_with_nothing_changed_is_repeatability_not_the_fixs_effect():
    flipped = {"c0": "pass", "c1": "fail", "c2": "fail", "c3": "fail"}  # c0 changed with no fix on it
    row, _ = _verify_retest(control_now=flipped)
    detail = json.loads(row["detail_json"])
    assert detail["repeatability"] == {"question_ids": ["c0"]}
    # the control's flip is baseline noise inside the comparison, named as repeatability; the fix still recovers clearly more
    assert row["result"] == v.VERIFIED
