"""Correctness judges calibrated against value-level exact checks (package/benchmark.yaml
calibration_strengths).

JUDGE-1: no run is gated by this. A judge's verdict counts on every run; this module is the
agreement arithmetic a release-time judge test may use. A correctness judge is calibrated when, for one scope, it
agrees with an exact check it can't see: the value check. For each governed, trusted or certified item with a correctness verdict, the value
check says whether every value of the item's key appears in the answer or its result (shape ignored: columns and
row order don't matter). Planted wrong answers (the key's numbers perturbed) are added to the pairs, so a judge that
says yes to everything gets a kappa of 0 and fails the bar. Cohen's kappa is computed exactly (Fractions), so a run
replays to the same verdict.

Pure: no model call, no MLflow, no store. The caller builds the items from the run's rows.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any

from genie_one_eval.contracts.benchmark import (
    CALIBRATION_BAR,
    CALIBRATION_MIN_PAIRS,
    CALIBRATION_REASONS,
    CALIBRATION_STRENGTHS,
)
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.exact import parse_numbers

MIN_PAIRS = CALIBRATION_MIN_PAIRS  # benchmark.yaml 1.25 calibration.min_pairs
CORRECTNESS = "correctness"
BELOW_BAR, FEWER_PAIRS, NO_VARIATION, CALIBRATION_FAILED = CALIBRATION_REASONS  # 1.25, 1.33 calibration.reasons
CALIBRATED = "calibrated"
UNCALIBRATED = "uncalibrated"
PLANTED_SUFFIX = "#planted"


@dataclass(frozen=True)
class Item:
    """One item's calibration inputs: its key's reference rows, the answer and its result rows, and the judge's pass
    (True), fail (False), or None when the item has no correctness verdict."""

    item_id: str
    key_strength: str | None
    key_rows: list[list[Any]]
    answer: str | None
    result_rows: list[list[Any]]
    judge_pass: bool | None


@dataclass(frozen=True)
class Pair:
    item_id: str
    judge: bool  # the correctness judge's pass
    value: bool  # the value-level exact check's pass


@dataclass(frozen=True)
class Calibration:
    judge: str
    scope: str
    status: str  # calibrated | uncalibrated
    reason: str | None
    pairs: int
    kappa: float | None
    evidence: dict = field(default_factory=dict)


def _number(cell: Any) -> Decimal | None:
    """A cell as a canonical decimal, or None when it isn't a number."""
    if isinstance(cell, bool) or cell is None:
        return None
    if isinstance(cell, (int, float, Decimal)):
        text = str(cell)
    elif isinstance(cell, str):
        text = cell.strip().replace(",", "")
    else:
        return None
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None
    return value if value.is_finite() else None


def _canon(value: Decimal) -> str:
    """Shape ignored: 3900000.00, 3.9E+6 and 3900000 are one value."""
    return format(value.normalize(), "f")


def _key_tokens(rows: list[list[Any]]) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for row in rows:
        for cell in row:
            if cell is None:
                continue
            number = _number(cell)
            if number is not None:
                out.add(("n", _canon(number)))
            elif isinstance(cell, str) and cell.strip():
                out.add(("s", cell.strip().casefold()))
    return out


def _seen_tokens(answer: str | None, rows: list[list[Any]]) -> tuple[set[str], set[str], str]:
    """(numbers, strings, folded answer text) found in the answer and the result."""
    numbers = {_canon(p.value) for p in parse_numbers(answer or "")}
    strings: set[str] = set()
    for row in rows:
        for cell in row:
            number = _number(cell)
            if number is not None:
                numbers.add(_canon(number))
            elif isinstance(cell, str) and cell.strip():
                strings.add(cell.strip().casefold())
    return numbers, strings, (answer or "").casefold()


def value_check(key_rows: list[list[Any]], answer: str | None, result_rows: list[list[Any]]) -> bool | None:
    """The value-level exact check: every value of the key appears in the answer or the result, shape ignored.
    None when the key holds no value to look for (not decidable)."""
    wanted = _key_tokens(key_rows)
    if not wanted:
        return None
    numbers, strings, folded = _seen_tokens(answer, result_rows)
    for kind, text in wanted:
        if kind == "n" and text not in numbers:
            return False
        if kind == "s" and text not in strings and text not in folded:
            return False
    return True


def planted(item: Item) -> Item | None:
    """A planted wrong answer for ``item``: its numeric key values each plus one, stated as the answer and returned as
    the result. The key stays the item's own, so the value check fails it. None when the key has no number."""
    perturbed: list[list[Any]] = []
    changed = False
    for row in item.key_rows:
        out = []
        for cell in row:
            number = _number(cell)
            if number is None:
                out.append(cell)
                continue
            changed = True
            bumped = number + 1
            if isinstance(cell, str):
                out.append(_canon(bumped))
            elif isinstance(cell, int) and not isinstance(cell, bool):
                out.append(int(bumped))
            else:
                out.append(float(bumped))
        perturbed.append(out)
    if not changed:
        return None
    stated = ", ".join(str(c) for row in perturbed for c in row if c is not None)
    return Item(item_id=item.item_id + PLANTED_SUFFIX, key_strength=item.key_strength, key_rows=item.key_rows,
                answer=f"The answer is {stated}.", result_rows=perturbed, judge_pass=None)


def judge_verdict_of(score: Score) -> bool | None:
    """The correctness judge's pass (True) or fail (False) from a judged correctness score; None otherwise. JUDGE-1:
    a judge's verdict is its outcome (an older run's ``uncalibrated`` row is read as its verdict by Score)."""
    if score.check_id != CORRECTNESS or score.grader_kind != "ai" or score.outcome not in ("pass", "fail"):
        return None
    return score.outcome == "pass"


def items_pairs(items: list[Item]) -> list[Pair]:
    """One pair per item the calibration reads: a calibrated strength, a correctness verdict, and a key with a value."""
    pairs = []
    for item in items:
        if item.key_strength not in CALIBRATION_STRENGTHS or item.judge_pass is None:
            continue
        value = value_check(item.key_rows, item.answer, item.result_rows)
        if value is None:
            continue
        pairs.append(Pair(item.item_id, item.judge_pass, value))
    return pairs


def kappa(pairs: list[Pair]) -> Fraction | None:
    """Cohen's kappa of the judge against the value check, exact. None with no pairs, or when chance agreement is 1."""
    n = len(pairs)
    if n == 0:
        return None
    both = sum(1 for p in pairs if p.judge and p.value)
    neither = sum(1 for p in pairs if not p.judge and not p.value)
    judge_yes = sum(1 for p in pairs if p.judge)
    value_yes = sum(1 for p in pairs if p.value)
    observed = Fraction(both + neither, n)
    p_judge, p_value = Fraction(judge_yes, n), Fraction(value_yes, n)
    expected = p_judge * p_value + (1 - p_judge) * (1 - p_value)
    if expected == 1:
        return None
    return (observed - expected) / (1 - expected)


def calibrate(judge: str, scope: str, pairs: list[Pair], *, bar: Fraction = CALIBRATION_BAR,
              minimum: int = MIN_PAIRS) -> Calibration:
    """The judge's calibration for this run's pairs. Each run decides afresh, so a later run whose kappa is below the
    bar returns the judge to uncalibrated."""
    k = kappa(pairs)
    shown = None if k is None else round(float(k), 6)
    if len(pairs) < minimum:
        return Calibration(judge, scope, UNCALIBRATED, FEWER_PAIRS, len(pairs), shown)
    if k is None:
        return Calibration(judge, scope, UNCALIBRATED, NO_VARIATION, len(pairs), shown)
    if k < bar:
        return Calibration(judge, scope, UNCALIBRATED, BELOW_BAR, len(pairs), shown)
    return Calibration(judge, scope, CALIBRATED, None, len(pairs), shown)


def items_from_run(items: list[Item], scores: list[Score]) -> list[Item]:
    """The calibration items of one graded run: each calibrated-strength item's per-repeat correctness
    verdict, as its ``<question_id>@<repeat>`` item with the judge's pass. Items are keyed by repeat, so repeat 0 (the
    combined verdict of the repeats, not a judge's answer) has no item and isn't paired."""
    by_id = {item.item_id: item for item in items}
    out: list[Item] = []
    for score in scores:
        verdict = judge_verdict_of(score)
        item = by_id.get(f"{score.question_id}@{score.repeat}")
        if verdict is None or item is None or item.key_strength not in CALIBRATION_STRENGTHS:
            continue
        out.append(replace(item, judge_pass=verdict))
    return out


def calibrate_judge(judge: str, scope: str, items: list[Item], *, planted_verdicts: dict[str, bool],
                    bar: Fraction = CALIBRATION_BAR, minimum: int = MIN_PAIRS) -> Calibration:
    """The judge's calibration over a scope's items: each item is paired with the value
    check, and each item's planted wrong answer, judged by ``planted_verdicts`` (the judge's pass on that planted
    answer, keyed by the planted item's id), is paired with the value check too. A planted answer without a verdict is
    refused (ValueError): a judge is never calibrated on answers it wasn't asked about."""
    pairs = items_pairs(items)
    for item in items:
        wrong = planted(item)
        if wrong is None or item.key_strength not in CALIBRATION_STRENGTHS:
            continue
        if wrong.item_id not in planted_verdicts:
            raise ValueError(f"no planted verdict for {wrong.item_id}")
        pairs += items_pairs([replace(wrong, key_strength=item.key_strength, judge_pass=planted_verdicts[wrong.item_id])])
    return calibrate(judge, scope, pairs, bar=bar, minimum=minimum)
