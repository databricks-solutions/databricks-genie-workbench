"""qa's pin rule itself (contracts/README.md: consumers pin majors).

Each `test_pins_*` passes while a contract's major is the one qa pins and its version is at least
the one qa's tests were written for (`_contracts.PINS`). Planted versions show both directions: an
additive minor bump holds, a major bump or an older file doesn't. Every pinned file is covered, so
a new contract can't join PINS without a major pin in consumers.yaml or its own `consumers`.
"""

from __future__ import annotations

import pytest

from ._contracts import PINS, contract_version, load_contract, parse_version, pin_problems, pinned_major


@pytest.mark.parametrize("value,want", [
    (1, (1, 0)), ("1", (1, 0)), ("1.4", (1, 4)), ("1.10", (1, 10)), (" 2.0 ", (2, 0)),
])
def test_parse_version(value, want):
    assert parse_version(value) == want


@pytest.mark.parametrize("value", ["v1", "1.x", "", "1.2.3", None])
def test_parse_version_rejects(value):
    with pytest.raises(AssertionError):
        parse_version(value)


@pytest.mark.parametrize("rel", sorted(PINS))
def test_the_real_file_holds_the_pin(rel):
    assert pin_problems(rel, contract_version(rel, load_contract(rel))) == []


@pytest.mark.parametrize("rel", sorted(PINS))
def test_written_for_matches_the_pinned_major(rel):
    assert parse_version(PINS[rel])[0] == pinned_major(rel)


def _bump(rel: str, major: int = 0, minor: int = 0) -> str:
    ma, mi = parse_version(PINS[rel])
    return f"{ma + major}.{0 if major else mi + minor}"


@pytest.mark.parametrize("rel", sorted(PINS))
@pytest.mark.parametrize("planted,holds", [
    ("same", True),           # the version the tests were written for
    ("minor+1", True),        # an additive bump: 1.5 -> 1.6 stays green
    ("minor+5", True),
    ("major+1", False),       # a major bump: 1.5 -> 2.0 must go red until qa adapts
    ("major+1 minor", False),  # 2.3 is still major 2
])
def test_planted_versions(rel, planted, holds):
    version = {
        "same": PINS[rel],
        "minor+1": _bump(rel, minor=1),
        "minor+5": _bump(rel, minor=5),
        "major+1": _bump(rel, major=1),
        "major+1 minor": f"{parse_version(PINS[rel])[0] + 1}.3",
    }[planted]
    problems = pin_problems(rel, version)
    assert (problems == []) is holds, f"{rel} at {version}: {problems}"


@pytest.mark.parametrize("rel", sorted(r for r in PINS if parse_version(PINS[r])[1] > 0))
def test_a_file_older_than_the_tests_fails(rel):
    ma, mi = parse_version(PINS[rel])
    assert pin_problems(rel, f"{ma}.{mi - 1}"), f"{rel} at {ma}.{mi - 1} should be older than {PINS[rel]}"


def test_the_two_directions_named_in_the_brief():
    # A later minor than qa's floor holds, a 2.0 doesn't, and an older minor doesn't either. The floors move as qa's
    # tests read newer content (api 1.15, uc 1.16), so "later" is the floor plus one minor.
    for rel in ("api/openapi.yaml", "uc/genie_one_eval.yaml"):
        major, minor = parse_version(PINS[rel])
        assert pin_problems(rel, f"{major}.{minor + 1}") == []
        assert any("major 2" in p for p in pin_problems(rel, "2.0"))
        assert any("older than" in p for p in pin_problems(rel, f"{major}.{minor - 1}"))
