"""A certifying check is an allow-list by construction (the slices file's "Make the bug classes impossible").

`allow_list(*states)` is built from the complete states a check accepts. Called with a state, it is `PASS` for an
accepted one, compared by type as well as value (True is not 1), and `not_evaluable(reason)` for anything else,
unforeseen states included. It has no default and can't be widened once built, so a check that defaults to pass
can't be written through it. `every` certifies a collection the same way, and no states is nothing checked:
not_evaluable, never a pass. A definite failure is the caller's to name before it asks; this only certifies.
"""

from __future__ import annotations

import re
from collections.abc import Hashable, Iterable
from dataclasses import dataclass
from typing import Any, Literal

REASON = re.compile(r"[a-z][a-z0-9_]*")
NOTHING_CHECKED = "nothing_checked"


@dataclass(frozen=True)
class Verdict:
    """`pass`, or `not_evaluable` with a reason code. Read by `passed` or `outcome`, never by truth."""

    outcome: Literal["pass", "not_evaluable"]
    reason: str | None

    def __post_init__(self) -> None:
        if self.outcome not in ("pass", "not_evaluable"):
            raise ValueError(f"a certifying check passes or is not_evaluable, not {self.outcome!r}")
        if self.outcome == "pass" and self.reason is not None:
            raise ValueError("a pass has no reason")
        if self.outcome == "not_evaluable" and not (isinstance(self.reason, str) and REASON.fullmatch(self.reason)):
            raise ValueError(f"not_evaluable needs a lower_snake reason code, not {self.reason!r}")

    @property
    def passed(self) -> bool:
        return self.outcome == "pass"

    def __bool__(self) -> bool:
        raise TypeError("a Verdict is read by .passed or .outcome, not by its truth")


PASS = Verdict("pass", None)


def not_evaluable(reason: str) -> Verdict:
    if not isinstance(reason, str):
        raise TypeError(f"not_evaluable's reason is a reason code, not {reason!r}")
    return Verdict("not_evaluable", reason)


def _same(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, tuple):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    return a == b


@dataclass(frozen=True)
class AllowList:
    """The complete states one certifying check accepts; immutable once built. Build it with `allow_list`."""

    states: tuple[Hashable, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.states, tuple) or not self.states:
            raise ValueError("an allow-list accepts at least one state")
        for state in self.states:
            hash(state)

    def __call__(self, state: Any, *, reason: str) -> Verdict:
        return PASS if any(_same(state, s) for s in self.states) else not_evaluable(reason)

    def every(self, states: Iterable[Any], *, reason: str) -> Verdict:
        """PASS when there is at least one state and each is accepted; else the first not_evaluable."""
        seen = False
        for state in states:
            seen = True
            verdict = self(state, reason=reason)
            if not verdict.passed:
                return verdict
        return PASS if seen else not_evaluable(NOTHING_CHECKED)


def allow_list(*states: Hashable) -> AllowList:
    """The certifying check that accepts exactly `states`, each listed once."""
    return AllowList(tuple(dict.fromkeys(states)))
