"""JL-2 (benchmark 1.73): an excluded item's ``<check>:undecidable`` reason carries its check's word into the generate
summary's excluded_detail (``qualification.checks[round_trip].detail.undecidable`` held the exact word, and the
summary and the app showed only the class). One function, ``contracts.benchmark.undecidable_of``, which the app's set
aside reads too. Synthetic items through the real gate, with no model."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.benchmark import Check, ExcludedDetail, GenerateSummary, undecidable_of
from genie_one_eval.jobs import generate_entry as rg

from .test_wi_m3g_08_gate_qualify import candidate, run


def _check(check, reason, **detail):
    return Check(check=check, outcome="fail", reason=reason, detail=detail)


def test_jl2_3_undecidable_of_reads_the_reasons_check_word():
    checks = [_check("round_trip", "undecidable", undecidable="no_metadata"),
              _check("quality", "undecidable", undecidable="completer_error", cause="TimeoutError")]
    assert undecidable_of("round_trip:undecidable", checks) == "no_metadata"
    assert undecidable_of("quality:undecidable", checks) == "completer_error"
    assert undecidable_of("quality:undecidable", [c.model_dump() for c in checks]) == "completer_error"  # stored rows


@pytest.mark.parametrize("reason, checks", [
    ("round_trip:key_not_reproduced", [_check("round_trip", "key_not_reproduced")]),
    ("route_error:SqlError", []),
    ("round_trip:undecidable", [_check("round_trip", "undecidable", undecidable="Table main.x: NOT FOUND")]),
    ("round_trip:undecidable", [_check("quality", "undecidable", undecidable="no_metadata")]),  # another check's
    ("round_trip:undecidable", None),
])
def test_jl2_3_no_word_for_any_other_reason_or_a_word_that_isnt_closed(reason, checks):
    assert undecidable_of(reason, checks) is None


def test_jl2_3_the_summary_splits_an_undecidable_class_by_its_word():
    no_meta = run([candidate(1), candidate(2)], metadata={})  # no metadata: round_trip undecidable no_metadata
    assert [q.qualification.reasons[0] for q in no_meta] == ["round_trip:undecidable"] * 2
    phases = SimpleNamespace(plan=None, routes=[], qualified=no_meta)
    rows = rg._excluded_detail(phases)
    assert rows == [{"reason": "round_trip:undecidable", "undecidable": "no_metadata", "count": 2}]
    detail = [ExcludedDetail.model_validate(r) for r in rows]
    assert detail[0].model_dump()["undecidable"] == "no_metadata"


def test_jl2_3_a_detail_with_no_word_is_stored_as_before():
    """Additive: a row without the word serializes with no undecidable key, so a summary reads as it did."""
    row = ExcludedDetail(reason="round_trip:key_not_reproduced", count=3)
    assert "undecidable" not in row.model_dump()
    summary = {"schema_version": 1, "status": "succeeded", "planned": 3, "qualified": 0,
               "excluded_by_reason": {"round_trip:undecidable": 3}, "strength_split": {}, "holdout_count": 0,
               "retired_count": 0, "holdout_seed": 1, "holdout_share": 0.2,
               "excluded_detail": [{"reason": "round_trip:undecidable", "undecidable": "no_metadata", "count": 3}]}
    assert GenerateSummary.model_validate(summary).excluded_detail[0].undecidable == "no_metadata"
