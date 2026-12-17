"""Known(n) or Unknown(reason): a count a person reads is never a bare number (the slices file's "Make the bug
classes impossible"; ADR-059 AD-1)."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest
from genie_one_eval.rules.known import (
    Known,
    Unknown,
    count_of,
    fixture_text,
    known_value,
    shown_count,
    total,
)

FIXTURE = Path(__file__).resolve().parents[4] / "frontend" / "src" / "lib" / "g1e-known.fixture.json"


def test_rules_known_holds_a_finite_number_and_unknown_a_reason_code():
    assert Known(3).value == 3 and Known(0.5).value == 0.5 and Unknown("not_counted").reason == "not_counted"
    for bad in (True, None, "3", math.nan, math.inf, [1]):
        with pytest.raises(TypeError):
            Known(bad)
    for bad in ("", "Not counted", "0", "not-counted", None, 3):
        with pytest.raises((TypeError, ValueError)):
            Unknown(bad)


@pytest.mark.parametrize("count", [Known(0), Known(7), Unknown("not_counted")])
def test_rules_known_neither_adds_compares_formats_nor_tests_true(count):
    """Each way "unknown shown as 0" gets written fails, on Known too, so the code that would mishandle an Unknown
    fails its first test with any count."""
    uses = [lambda: count + 1, lambda: 1 + count, lambda: sum([count]), lambda: count < 1, lambda: count >= 0,
            lambda: count == 0, lambda: count != 0, lambda: bool(count), lambda: int(count), lambda: float(count),
            lambda: f"{count}", lambda: str(count), lambda: "%s" % (count,),  # noqa: UP031
            lambda: json.dumps(count),
            lambda: round(count), lambda: -count]
    for use in uses:
        with pytest.raises(TypeError):
            use()


def test_rules_known_equal_by_kind_and_value_and_hashable():
    assert Known(2) == Known(2) and Known(2) != Known(3) and Unknown("a") == Unknown("a")
    assert Known(0) != Unknown("not_counted") and len({Known(1), Known(1), Unknown("a")}) == 2
    assert repr(Known(2)) == "Known(2)" and repr(Unknown("a")) == "Unknown('a')"


def test_rules_known_count_of_reads_only_a_non_negative_safe_integer():
    assert count_of(0) == Known(0) and count_of(12) == Known(12) and count_of(2**53 - 1) == Known(2**53 - 1)
    for value in (None, -1, 1.0, 1.5, True, False, "3", 2**53, math.nan, [], {}):
        assert count_of(value) == Unknown("not_counted"), value
    assert count_of(None, reason="no_estimate") == Unknown("no_estimate")


def test_rules_known_total_is_unknown_when_any_part_is():
    assert total([Known(1), Known(2)]) == Known(3)
    assert total([Known(1), Unknown("a"), Unknown("b")]) == Unknown("a")
    with pytest.raises(ValueError):
        total([])
    with pytest.raises(TypeError):
        total([Known(1), 2])


def test_rules_known_shown_count_and_known_value_are_the_ways_out():
    assert shown_count(Known(4), unknown="Not counted") == "4"
    assert shown_count(Unknown("a"), unknown="Not counted") == "Not counted"
    with pytest.raises(TypeError):
        shown_count(Known(0.5), unknown="Not counted")  # a rate is formatted by its screen
    with pytest.raises(TypeError):
        shown_count(4, unknown="Not counted")
    assert known_value(Known(4)) == 4 and known_value(Unknown("a")) is None
    with pytest.raises(TypeError):
        known_value(None)


def test_rules_known_the_frontend_fixture_is_the_rules_output():
    """`frontend/src/lib/g1e-known.ts` is proven against this file, never against another port."""
    assert FIXTURE.read_text() == fixture_text(), "regenerate it with the command in genie_one_eval.rules.known"
