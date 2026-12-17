"""api 1.210: the review's set aside names a ``<check>:undecidable`` reason's word, the one its
check's ``detail.undecidable`` holds (the 12 round_trip:undecidable items of a dashboard generate showed only the
class), read from the stored qualification by the engine's one function. Synthetic rows only."""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401
from backend.tests.test_wi_m3g_17_review import (  # noqa: F401 - the fixtures and the row builders
    API,
    REVENUE,
    _qualified,
    _row,
    _seed,
    _set_aside,
    merging,
)


def _undecidable(n, word, *, check="round_trip"):
    row = _row(n, REVENUE, state="excluded", question=f"Undecidable {n}?")
    checks = json.loads(row["qualification_json"])["checks"]
    checks = [{**c, "outcome": "fail", "reason": "undecidable", "detail": {"undecidable": word}} if c["check"] == check
              else c for c in checks]
    return _qualified(row, reasons=[f"{check}:undecidable"], checks=checks)


def test_jl2_3_the_set_aside_names_a_round_trips_undecidable_word(rig, merging):  # noqa: F811
    _seed(rig, _undecidable(1, "no_metadata"), _row(2, REVENUE, state="excluded", question="Missed?"))
    body = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1}).json()
    assert body["set_aside"] == [
        {**_set_aside(1, "Undecidable 1?", reason="round_trip:undecidable"), "undecidable": "no_metadata"},
        _set_aside(2, "Missed?"),  # any other reason: no word, the entry as before
    ]
    validate_against(contract(API), "PatternList", body)


def test_jl2_3_a_word_that_isnt_one_closed_code_is_never_sent(rig, merging):  # noqa: F811
    _seed(rig, _undecidable(1, "Table main.x.y: not found"))
    (entry,) = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1}).json()["set_aside"]
    assert "undecidable" not in entry
