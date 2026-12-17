"""A count or rate a person reads: `Known(n)` or `Unknown(reason)` (the slices file's "Make the bug classes
impossible").

An Unknown is never a number, and neither is a Known. Neither adds, compares, orders, formats, serializes or tests
true; each such use raises TypeError, so "unknown shown as 0" can't be written and a mishandled count fails its
first test, whichever kind it holds. The ways out are `match` (`case Known(n)`, `case Unknown(reason)`),
`count_of` (a value read off the wire), `total`, `shown_count` (the text a screen shows) and `known_value` (a
contract field that is a number or null). The frontend's port, `frontend/src/lib/g1e-known.ts`, is proven
against `known_fixture`, written by `fixture_text`:
`uv run python -c 'from genie_one_eval.rules.known import fixture_text as t; print(t(), end="")' > frontend/src/lib/g1e-known.fixture.json`.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

REASON = re.compile(r"[a-z][a-z0-9_]*")
# The largest integer a JavaScript number holds exactly: a count past it can't reach a screen intact.
SAFE_INTEGER = 2**53 - 1
NOT_COUNTED = "not_counted"


def _refuse(*_: Any) -> Any:
    raise TypeError("a count is read with match, count_of, total, shown_count or known_value")


class _Count:
    """What Known and Unknown share. Arithmetic, ordering, int() and round() raise because neither defines
    them; truth, text and equality with anything but a count raise here."""

    def __bool__(self) -> bool:
        return _refuse()

    def __str__(self) -> str:
        return _refuse()

    def __format__(self, spec: str) -> str:
        return _refuse()

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _Count):
            _refuse()
        return repr(self) == repr(other)

    def __hash__(self) -> int:
        return hash(repr(self))


@dataclass(frozen=True, eq=False, repr=False)
class Known(_Count):
    """A number that was counted or measured: an int or a finite float, never a bool."""

    value: int | float

    def __post_init__(self) -> None:
        value = self.value
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise TypeError(f"Known holds an int or a finite float, not {value!r}")

    def __repr__(self) -> str:
        return f"Known({self.value!r})"


@dataclass(frozen=True, eq=False, repr=False)
class Unknown(_Count):
    """A number that wasn't counted, with the reason code why."""

    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.reason, str):
            raise TypeError(f"Unknown's reason is a reason code, not {self.reason!r}")
        if not REASON.fullmatch(self.reason):
            raise ValueError(f"Unknown's reason is a lower_snake reason code, not {self.reason!r}")

    def __repr__(self) -> str:
        return f"Unknown({self.reason!r})"


Count = Known | Unknown


def _count(value: Any) -> Count:
    if not isinstance(value, (Known, Unknown)):
        raise TypeError(f"not a Known or an Unknown: {value!r}")
    return value


def count_of(value: Any, *, reason: str = NOT_COUNTED) -> Count:
    """A count read off the wire: Known for a non-negative int a screen can hold exactly, else Unknown(reason).
    A bool, a float (1.0 included), text and null are never counts."""
    if type(value) is int and 0 <= value <= SAFE_INTEGER:
        return Known(value)
    return Unknown(reason)


def total(parts: Iterable[Count]) -> Count:
    """The sum, or the first Unknown part: a total missing a part is unknown, never the sum of the rest. No parts
    is a caller's decision (nothing to count, or a count that failed), so it raises."""
    parts = [_count(p) for p in parts]
    if not parts:
        raise ValueError("total of no parts: say whether that is Known(0) or Unknown")
    unknown = next((p for p in parts if isinstance(p, Unknown)), None)
    return unknown if unknown is not None else Known(sum(p.value for p in parts))


def shown_count(count: Count, *, unknown: str) -> str:
    """A count's text: its digits, or the screen's `unknown` text. A rate is formatted by its screen."""
    match _count(count):
        case Known(int() as n):
            return str(n)
        case Known():
            raise TypeError("shown_count shows a count; a rate is formatted by its screen")
        case Unknown():
            return unknown


def known_value(count: Count) -> int | float | None:
    """A contract field that is a number or null (`amount: null`): the value, or None for an Unknown."""
    match _count(count):
        case Known(n):
            return n
        case Unknown():
            return None


def _wire(count: Count) -> dict:
    match count:
        case Known(n):
            return {"known": n}
        case Unknown(reason):
            return {"unknown": reason}


def known_fixture() -> dict:
    """AD-5's fixture: inputs and these rules' outputs, which the frontend's port must reproduce. JSON can't keep
    1.0 apart from 1 on the way to JavaScript, so a whole float is pinned in Python's tests only, and the
    SAFE_INTEGER bound in each side's tests by name."""
    wire = [0, 1, 12, -1, 1.5, True, False, "3", None, [], {}]
    counts = [count_of(v) for v in wire]
    totals = [[0, 1, 2], [3, None], [None, "x"], [7, 0]]
    return {
        "unknown_text": "Not counted",
        "count_of": [{"wire": v, "count": _wire(c), "shown": shown_count(c, unknown="Not counted"),
                      "value": known_value(c)} for v, c in zip(wire, counts)],
        "total": [{"wire": t, "total": _wire(total([count_of(v) for v in t]))} for t in totals],
    }


def fixture_text() -> str:
    """The fixture file's exact text."""
    return json.dumps(known_fixture(), indent=2) + "\n"
