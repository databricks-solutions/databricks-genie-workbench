"""G7 (the lead's judging error, diagnosis 1.24): stale context needs a meaningful gap. A cited asset is stale against an expected
source only when that source is newer by more than STALE_GAP (24 hours). Two times one load apart (a write, a refresh) never
fail freshness and never place stale_context; a stale-only same-load fail holds no step, so a wrong answer is placed by the
repeat or route cause, not by stale context. Synthetic timestamps and names only."""

from __future__ import annotations

from datetime import timedelta

from genie_one_eval.attribution.rules import NO_MISS, NotPlaced
from genie_one_eval.scorers.freshness import STALE_GAP

from . import test_wi_m2_08_freshness_consistency as f8
from . import test_wi_m2_09_rules as r9

SAME_LOAD = timedelta(seconds=1)


def _expected_stale_entry(cited_at, expected_at) -> dict:
    return {"ref": r9.TBL, "kind": "table_or_metric_view", "against": "expected_source",
            "updated_at": cited_at.isoformat(), "expected_ref": r9.MV, "expected_updated_at": expected_at.isoformat()}


def test_g7_the_gap_threshold_is_a_day():
    assert STALE_GAP == timedelta(hours=24)


def test_g7_times_one_second_apart_are_no_stale_source_and_fail_no_freshness():
    q = f8._q(expected_sources=[{"kind": "table_or_metric_view", "ref": f8.MV_REVENUE}])
    (s,) = f8.freshness(q, [f8._obs()], f8._ctx(f8._reader(revenue_at=f8.BEFORE, mv_at=f8.BEFORE + SAME_LOAD)))
    assert s.outcome != "fail" and s.reason != "stale"


def test_g7_exactly_the_gap_is_not_stale_and_past_it_is():
    q = f8._q(expected_sources=[{"kind": "table_or_metric_view", "ref": f8.MV_REVENUE}])
    (at_gap,) = f8.freshness(q, [f8._obs()], f8._ctx(f8._reader(revenue_at=f8.BEFORE,
                                                               mv_at=f8.BEFORE + STALE_GAP)))
    (past,) = f8.freshness(q, [f8._obs()], f8._ctx(f8._reader(revenue_at=f8.BEFORE,
                                                             mv_at=f8.BEFORE + STALE_GAP + SAME_LOAD)))
    assert at_gap.reason != "stale"
    assert (past.outcome, past.reason) == ("fail", "stale")


def test_g7_a_same_load_stale_entry_places_no_stale_context_and_holds_no_step():
    cited = r9.with_rows(r9.passing(), r9.row("freshness", "fail", "stale", stale=[
        _expected_stale_entry(f8.BEFORE, f8.BEFORE + SAME_LOAD)]))
    result = r9.run(cited)
    assert isinstance(result, NotPlaced) and result.reason == NO_MISS


def test_g7_a_stale_entry_a_real_gap_apart_still_places_stale_context():
    cited = r9.with_rows(r9.passing(), r9.row("freshness", "fail", "stale", stale=[
        _expected_stale_entry(f8.BEFORE, f8.BEFORE + timedelta(days=3))]))
    assert r9.run(cited).category == "stale_context"


def test_g7_a_same_load_entry_beside_a_real_one_is_skipped_and_the_real_one_places():
    same = _expected_stale_entry(f8.BEFORE, f8.BEFORE + SAME_LOAD)
    real = _expected_stale_entry(f8.BEFORE, f8.BEFORE + timedelta(days=3))
    cited = r9.with_rows(r9.passing(), r9.row("freshness", "fail", "stale", stale=[same, real]))
    diagnosis = r9.run(cited)
    assert diagnosis.category == "stale_context" and diagnosis.asset_ref == f"table:{r9.TBL}"


def test_g7_a_wrong_answer_whose_repeats_disagree_is_repeatable_not_stale_context():
    # repeat 1 is wrong with a same-load stale row; repeat 2 is right: the repeats disagree, so the cause is repeatability
    repeat_1 = r9.with_rows(r9.passing(1), r9.row("freshness", "fail", "stale", repeat=1, stale=[
        _expected_stale_entry(f8.BEFORE, f8.BEFORE + SAME_LOAD)]), r9.row("rows_match", "fail", "rows_differ", repeat=1))
    repeat_2 = r9.passing(2)
    observations = [r9.obs(1, [r9.cite("agent", r9.AGENT)]), r9.obs(2, [r9.cite("agent", r9.AGENT)])]
    diagnosis = r9.run(repeat_1 + repeat_2, observations)
    assert diagnosis.category == "ambiguous_repeatable"
