"""A fix's verdict (19.4; uc 1.20 verifications, uc 1.64).

Right and wrong are each question's combined verdict of the one answer check its expectations name
(rules/answer.py, lane N's CD2f: rows_match with reference SQL, else facts_match), ``pass`` or ``fail``; a
question without one in a run isn't read there.

RT-1 (the human's ruling 2026-12-06): the fix's questions are compared with a control set, the equal-sized set of
questions that failed in the same before run and that the fix doesn't touch, read at the same time. Inferred keys
are shown apart and never counted (the caller removes them). In this order:

- **regressed** (the state Worse) when a must-never-break question right at its newest earlier reading is wrong now,
  or when the fix's questions recover clearly less than its control (one-sided Fisher exact, p <= ALPHA), or when
  more of the fix's own questions went wrong than right (one-sided sign test, p <= ALPHA);
- **not_enough_evidence** when none of the fix's questions is read in both runs, since nothing compared isn't "no
  effect";
- **verified** when the fix's questions recover clearly more than the control (one-sided Fisher exact, p <= ALPHA),
  both groups are read in both runs at least MIN_READ times, more improved than regressed, and the must-never-break
  check is ``checked`` or ``no_set``;
- **no_effect** when none of the fix's questions changed and that check is ``checked`` or ``no_set``: a break it
  can't rule out (``unproven``, ``not_read``) would be regressed, which outranks it;
- otherwise **not_enough_evidence**.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from fractions import Fraction
from math import comb

VERIFIED, NO_EFFECT, REGRESSED, NOT_ENOUGH_EVIDENCE = "verified", "no_effect", "regressed", "not_enough_evidence"
RESULTS = (VERIFIED, NO_EFFECT, REGRESSED, NOT_ENOUGH_EVIDENCE)  # REGRESSED is the state Worse (uc 1.64)
# must_never_break_breaks.status (uc 1.20, the human's ruling 2026-11-10)
CHECKED, NO_SET, NOT_READ, UNPROVEN = "checked", "no_set", "not_read", "unproven"
GUARD_STATUSES = (CHECKED, NO_SET, NOT_READ, UNPROVEN)
ALPHA = Fraction(1, 10)
# The fewest questions each group (the fix's, its control) must have read in both runs for a comparison.
MIN_READ = 4
_READ = ("pass", "fail")


def sign_test(improved: int, changed: int) -> Fraction | None:
    """P(X >= improved) for X ~ Binomial(changed, 1/2), exact; None when nothing changed."""
    if changed == 0:
        return None
    if not 0 <= improved <= changed:
        raise ValueError("improved: must be between 0 and changed")
    return Fraction(sum(comb(changed, k) for k in range(improved, changed + 1)), 2**changed)


def fisher_greater(a: int, b: int, c: int, d: int) -> Fraction:
    """One-sided Fisher exact test on the table [[a, b], [c, d]]: P(X >= a), X the top-left cell with the margins
    fixed (hypergeometric). The first row is the fix's group (a recovered, b not), the second the control's (c, d)."""
    n_total, recovered, row = a + b + c + d, a + c, a + b
    if n_total == 0:
        raise ValueError("a table with no questions")
    denominator = comb(n_total, row)
    return Fraction(sum(comb(recovered, k) * comb(n_total - recovered, row - k)
                        for k in range(a, min(row, recovered) + 1)), denominator)


def fisher_less(a: int, b: int, c: int, d: int) -> Fraction:
    """One-sided Fisher exact test: P(X <= a), the fix recovering clearly less than its control."""
    n_total, recovered, row = a + b + c + d, a + c, a + b
    denominator = comb(n_total, row)
    return Fraction(sum(comb(recovered, k) * comb(n_total - recovered, row - k)
                        for k in range(max(0, row - (n_total - recovered)), a + 1)), denominator)


@dataclass(frozen=True)
class Guard:
    """The must-never-break check of one verdict."""

    status: str
    breaks: tuple[str, ...] = ()
    unproven: tuple[str, ...] = ()

    def __post_init__(self):
        if self.status not in GUARD_STATUSES:
            raise ValueError(f"status: must be one of {', '.join(GUARD_STATUSES)}")


def guard(asked: Iterable[str], now: Mapping[str, str], earlier: Mapping[str, str]) -> Guard:
    """``asked``: the must-never-break questions the verifying run asked; ``now``: their readings
    there; ``earlier``: each one's newest earlier reading. Wrong now and right then is a break.
    Unproven, since it can't be shown held: wrong now with no earlier reading, or right then and
    not read now (a break it may hide). One read in neither run can't have broken."""
    breaks, unproven = [], []
    for q in sorted(set(asked)):
        then, current = earlier.get(q), now.get(q)
        if current == "fail" and then == "pass":
            breaks.append(q)
        elif (current == "fail" and then not in _READ) or (current not in _READ and then == "pass"):
            unproven.append(q)
    return Guard(UNPROVEN if unproven else CHECKED, tuple(breaks), tuple(unproven))


@dataclass(frozen=True)
class Verdict:
    improved: int  # the fix's questions fail -> pass
    regressed: int  # the fix's questions pass -> fail
    changed: int
    read_in_both: int  # the fix's questions read in both runs
    p_value: Fraction | None  # the one-sided sign test on the fix's changed questions (improved against regressed)
    guard: Guard
    result: str
    control_read: int = 0  # the control's questions read in both runs
    control_recovered: int = 0  # the control's questions fail -> pass
    p_better: Fraction | None = None  # Fisher, the fix recovers more than its control
    p_worse: Fraction | None = None  # Fisher, the fix recovers less than its control
    # Why a Worse (regressed) verdict is Worse, the first rule that held; None when not Worse.
    worse_reason: str | None = None


# The reasons a verdict is Worse, as verification detail's worse_reason names them (openapi X.next).
WORSE_MUST_NEVER_BREAK = "must_never_break"
WORSE_RECOVERED_LESS = "recovered_less_than_control"
WORSE_MORE_REGRESSED = "more_regressed_than_improved"


def decide(question_ids: Iterable[str], before: Mapping[str, str], now: Mapping[str, str],
           must_never_break: Guard, control_ids: Iterable[str] = ()) -> Verdict:
    """The fix's verdict over ``question_ids`` against ``control_ids``, from each run's readings (question_id -> pass |
    fail). Both groups are read from the same two runs; the control is never the fix's own questions."""
    fix = set(question_ids)
    control = set(control_ids) - fix
    both = sorted(q for q in fix if before.get(q) in _READ and now.get(q) in _READ)
    improved = sum((before[q], now[q]) == ("fail", "pass") for q in both)
    regressed = sum((before[q], now[q]) == ("pass", "fail") for q in both)
    changed = improved + regressed
    p = sign_test(improved, changed)
    held = must_never_break.status in (CHECKED, NO_SET)
    ctl_both = sorted(q for q in control if before.get(q) in _READ and now.get(q) in _READ)
    ctl_recovered = sum((before[q], now[q]) == ("fail", "pass") for q in ctl_both)
    ctl_ok = len(ctl_both) >= MIN_READ
    p_better = p_worse = None
    if both and ctl_both:
        a, b = improved, len(both) - improved
        c, d = ctl_recovered, len(ctl_both) - ctl_recovered
        p_better, p_worse = fisher_greater(a, b, c, d), fisher_less(a, b, c, d)
    fix_ok = len(both) >= MIN_READ
    worse = None
    if must_never_break.breaks:
        result, worse = REGRESSED, WORSE_MUST_NEVER_BREAK
    elif not both:
        result = NOT_ENOUGH_EVIDENCE
    elif ctl_ok and p_worse is not None and improved < ctl_recovered and p_worse <= ALPHA:
        result, worse = REGRESSED, WORSE_RECOVERED_LESS  # the fix recovers clearly less than its control
    elif p is not None and regressed > improved and sign_test(regressed, changed) <= ALPHA:
        result, worse = REGRESSED, WORSE_MORE_REGRESSED  # more of the fix's own questions went wrong than right
    elif (ctl_ok and fix_ok and p_better is not None and improved > ctl_recovered and p_better <= ALPHA
          and improved > regressed and held):
        result = VERIFIED
    elif changed == 0 and held:
        result = NO_EFFECT
    else:
        result = NOT_ENOUGH_EVIDENCE
    return Verdict(improved, regressed, changed, len(both), p, must_never_break, result,
                   control_read=len(ctl_both), control_recovered=ctl_recovered, p_better=p_better, p_worse=p_worse,
                   worse_reason=worse)


# W68 (api 1.188): the verdicts a retest can reach, in this order (not_enough_evidence is never a verdict to reach).
_REACHABLE_ORDER = (VERIFIED, NO_EFFECT, REGRESSED)


def readings(fix_read: int, control_read: int, improved: int, regressed: int,
             recovered: int) -> tuple[list[str], list[str], dict[str, str], dict[str, str]]:
    """(fix ids, control ids, before, now) for these counts: the fix's ``improved`` go fail -> pass, its ``regressed``
    pass -> fail and the rest stay failed; the control's ``recovered`` go fail -> pass and the rest stay failed. Counts
    alone decide a verdict, so one reading per count stands for every reading with those counts."""
    fix = [f"fix-{i}" for i in range(fix_read)]
    control = [f"control-{i}" for i in range(control_read)]
    before = {q: "pass" if improved <= i < improved + regressed else "fail" for i, q in enumerate(fix)}
    now = {q: "pass" if i < improved else "fail" for i, q in enumerate(fix)}
    before.update({q: "fail" for q in control})
    now.update({q: "pass" if i < recovered else "fail" for i, q in enumerate(control)})
    return fix, control, before, now


def guards(guarded: bool) -> tuple[Guard, ...]:
    """Every must-never-break check a retest can meet: held, broken or unproven when a set is asked, else no_set."""
    return ((Guard(CHECKED), Guard(CHECKED, breaks=("guard",)), Guard(UNPROVEN, unproven=("guard",)))
            if guarded else (Guard(NO_SET),))


def reachable(fix_read: int, control_read: int, *, guarded: bool) -> tuple[str, ...]:
    """The verdicts ``decide`` can return when ``fix_read`` of the fix's questions and ``control_read`` of its control's
    are read in both runs; ``guarded``: a must-never-break set is asked. It asks decide itself, so a plan's claim never
    drifts from the verdict. decide is monotone in each count, so every verdict it can reach it reaches at a corner:
    improved none or all, regressed none or the rest, the control's recovered none or all. The unit test
    test_w68_verdict_reachable proves the corners equal every count, for every size up to its bound."""
    found: set[str] = set()
    for improved in {0, fix_read}:
        for regressed in {0, fix_read - improved}:
            for recovered in {0, control_read}:
                fix, control, before, now = readings(fix_read, control_read, improved, regressed, recovered)
                found.update(decide(fix, before, now, check, control).result for check in guards(guarded))
    return tuple(r for r in _REACHABLE_ORDER if r in found)
