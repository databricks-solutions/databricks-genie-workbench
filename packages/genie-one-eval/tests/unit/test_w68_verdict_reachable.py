"""W68 (the lead's walk on dev; api 1.188): what a retest can reach is the engine's own rule. The dialog
said "This retest can't give a verdict" for a fix with one counted question, then the retest recorded "No effect · 0
of 1 changed": decide reaches No effect with one question, and MIN_READ bounds Verified only.
verdict.reachable asks decide itself over every count, so the plan and the verdict never disagree."""

from __future__ import annotations

from genie_one_eval.verify import verdict as v


def test_w68_one_counted_fix_question_can_show_no_effect_but_never_verified():
    assert v.reachable(1, 0, guarded=False) == (v.NO_EFFECT,)


def test_w68_with_a_must_never_break_run_a_break_is_worse_even_with_no_counted_fix_question():
    assert v.reachable(0, 0, guarded=True) == (v.REGRESSED,)
    assert v.reachable(0, 0, guarded=False) == ()


def test_w68_verified_needs_min_read_in_each_group():
    assert v.VERIFIED not in v.reachable(v.MIN_READ - 1, 20, guarded=False)
    assert v.VERIFIED not in v.reachable(20, v.MIN_READ - 1, guarded=False)
    assert v.reachable(v.MIN_READ, v.MIN_READ, guarded=True) == (v.VERIFIED, v.NO_EFFECT, v.REGRESSED)


def test_w68_four_of_the_fixs_own_questions_going_wrong_is_worse_without_a_control():
    """The sign test alone reaches ALPHA at four of four regressed (1/16), so Worse needs no control or guard."""
    assert v.reachable(4, 0, guarded=False) == (v.NO_EFFECT, v.REGRESSED)
    assert v.reachable(3, 0, guarded=False) == (v.NO_EFFECT,)


def test_w68_reachable_never_names_not_enough_evidence():
    assert v.NOT_ENOUGH_EVIDENCE not in v.reachable(5, 5, guarded=True)


def _every_count(fix_read: int, control_read: int, guarded: bool) -> tuple[str, ...]:
    found = set()
    for improved in range(fix_read + 1):
        for regressed in range(fix_read - improved + 1):
            for recovered in range(control_read + 1):
                fix, control, before, now = v.readings(fix_read, control_read, improved, regressed, recovered)
                found.update(v.decide(fix, before, now, g, control).result for g in v.guards(guarded))
    return tuple(r for r in (v.VERIFIED, v.NO_EFFECT, v.REGRESSED) if r in found)


def test_w68_the_corners_reach_what_every_count_reaches():
    """reachable reads decide at its count corners only; this proves, over every count, that nothing is reached between
    them, for each size up to 12 in each group, with and without a must-never-break set. A change to decide that
    breaks its monotonicity fails here."""
    for fix_read in range(13):
        for control_read in range(13):
            for guarded in (False, True):
                assert v.reachable(fix_read, control_read, guarded=guarded) == _every_count(
                    fix_read, control_read, guarded), (fix_read, control_read, guarded)


def test_w68_reachable_is_fast_at_any_size():
    import time

    start = time.perf_counter()
    assert v.reachable(500, 500, guarded=True) == (v.VERIFIED, v.NO_EFFECT, v.REGRESSED)
    assert time.perf_counter() - start < 1.0
