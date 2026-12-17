"""A certifying check is an allow-list by construction (the slices file's "Make the bug classes impossible")."""

from __future__ import annotations

import pytest
from genie_one_eval.rules.certify import (
    PASS,
    AllowList,
    Verdict,
    allow_list,
    not_evaluable,
)

HOLDS = allow_list(("pass", None), ("not_run", "no_key"))


def test_rules_certify_passes_only_an_accepted_state():
    assert HOLDS(("pass", None), reason="check_not_held") == PASS
    assert HOLDS(("not_run", "no_key"), reason="check_not_held") == PASS
    for state in (("fail", "x"), ("not_run", "route_error"), ("pass", "x"), "pass", None, ("pass",), ()):
        assert HOLDS(state, reason="check_not_held") == not_evaluable("check_not_held"), state


def test_rules_certify_compares_by_type_as_well_as_value():
    """True == 1 and 1.0 == 1 in Python: neither is the state 1."""
    one = allow_list(1, ("n", 1))
    assert one(1, reason="r") == PASS and one(("n", 1), reason="r") == PASS
    for state in (True, 1.0, ("n", True), ("n", 1.0), [1]):
        assert one(state, reason="r") == not_evaluable("r"), state


def test_rules_certify_has_no_default_and_no_way_to_widen():
    with pytest.raises(ValueError):
        allow_list()
    with pytest.raises(ValueError):
        AllowList(())
    with pytest.raises(TypeError):
        allow_list(["unhashable"])
    with pytest.raises(AttributeError):
        HOLDS.states = (object(),)
    with pytest.raises(AttributeError):
        HOLDS.extra = 1


def test_rules_certify_every_needs_one_state_and_every_state_accepted():
    assert HOLDS.every([("pass", None), ("not_run", "no_key")], reason="check_not_held") == PASS
    assert HOLDS.every([("pass", None), ("fail", "x")], reason="check_not_held") == not_evaluable("check_not_held")
    assert HOLDS.every([], reason="check_not_held") == not_evaluable("nothing_checked")
    assert HOLDS.every(iter([("pass", None)]), reason="check_not_held") == PASS


def test_rules_certify_a_verdict_is_read_by_its_outcome_not_its_truth():
    assert PASS.passed and not not_evaluable("r").passed
    assert (PASS.outcome, PASS.reason) == ("pass", None)
    assert (not_evaluable("r").outcome, not_evaluable("r").reason) == ("not_evaluable", "r")
    with pytest.raises(TypeError):
        bool(not_evaluable("r"))
    for bad in ("", "Not Held", None):
        with pytest.raises((TypeError, ValueError)):
            not_evaluable(bad)
    with pytest.raises((TypeError, ValueError)):
        Verdict("fail", None)
    with pytest.raises((TypeError, ValueError)):
        Verdict("pass", "r")
