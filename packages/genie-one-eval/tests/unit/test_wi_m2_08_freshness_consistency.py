"""Freshness, consistency and definition agreement (§6.5 step 2,
ADR-012). Synthetic data only; no Unity Catalog, audit table or model is reached."""

import dataclasses
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.observation import Citation, Column, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import BUILT, grade_question
from genie_one_eval.scorers.context import Baseline, FakeMetadataReader, SdkMetadataReader, SlotContext, TableMeta
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.freshness import baseline_from, definition_agreement, freshness

RUN = "88888888-2222-4333-8444-555555555555"
BASE_RUN = "66666666-2222-4333-8444-555555555555"
REVENUE = "main.finance.revenue"
MV_REVENUE = "main.finance.mv_revenue"
PAGE = "00000000-0000-4000-8000-000000000108"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
BASE_START = datetime(2026, 10, 20, 9, 0, tzinfo=timezone.utc)
BEFORE = BASE_START - timedelta(days=3)
AFTER = BASE_START + timedelta(days=2)
DESC = "Orders net of refunds, one row per order"


def _cite(kind, ref):
    return Citation(kind=kind, ref=ref, label=ref, url=f"https://workspace.example.com/x/{ref}")


def _obs(repeat=1, citations=(("table_or_metric_view", REVENUE),), answer="Net revenue was **$3.9M**.",
         status="completed", value="3900000.00"):
    return Observation(
        run_id=RUN, question_id="q1", repeat=repeat, identity="app", status=status, asked_at=AT, polls=3,
        final_answer=answer, citations=[_cite(k, r) for k, r in citations],
        query_items=[QueryItem(item_id=f"i{repeat}", sql="SELECT sum(net) FROM main.finance.revenue")],
        result=[QueryResult(item_id=f"i{repeat}", columns=[Column(name="net", type_text="DECIMAL(12,2)")],
                            row_count=1, rows_sample=[[value]], rows_hash="h")],
    )


def _q(**kw):
    return Question(id="q1", question="What was net revenue last quarter?", **kw)


class _Audit:
    def __init__(self, changed=None, raises=None):
        self.changed, self.raises, self.calls = changed or {}, raises, []

    def page_changed_at(self, page_id):
        self.calls.append(page_id)
        if self.raises:
            raise self.raises
        return self.changed.get(page_id)


def _reader(revenue_at=BEFORE, mv_at=BEFORE, desc=DESC):
    return FakeMetadataReader(tables={
        REVENUE: TableMeta(REVENUE, "table", desc, revenue_at),
        MV_REVENUE: TableMeta(MV_REVENUE, "metric_view", "Net revenue: gross minus refunds", mv_at),
    })


def _baseline(descriptions=None):
    return Baseline(run_id=BASE_RUN, started_at=BASE_START,
                    descriptions={REVENUE: DESC} if descriptions is None else descriptions)


def _ctx(metadata=None, baseline="default", audit=None, **kw):
    return SlotContext(run_id=RUN, metadata=metadata if metadata is not None else _reader(),
                       baseline=_baseline() if baseline == "default" else baseline,
                       page_audit=audit if audit is not None else _Audit(), **kw)


# --- AC-WI-M2-08.1: stale against the baseline or the expected source, both times as evidence ---


def test_wi_m2_08_a_cited_table_updated_after_the_baseline_start_is_stale():
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(revenue_at=AFTER)))
    assert (s.outcome, s.reason, s.check_id, s.grader_kind) == ("fail", "stale", "freshness", "exact")
    assert s.evidence["stale"] == [{"ref": REVENUE, "kind": "table", "against": "baseline",
                                    "updated_at": AFTER.isoformat(), "baseline_started_at": BASE_START.isoformat(),
                                    "baseline_run_id": BASE_RUN}]


def test_wi_m2_08_a_cited_table_older_than_the_expected_source_is_stale():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    newer = BEFORE + timedelta(days=2)  # G7 (diagnosis 1.24): stale needs more than a 24-hour gap, so two days
    (s,) = freshness(q, [_obs()], _ctx(_reader(revenue_at=BEFORE, mv_at=newer)))
    assert (s.outcome, s.reason) == ("fail", "stale")
    assert s.evidence["stale"] == [{"ref": REVENUE, "kind": "table", "against": "expected_source",
                                    "updated_at": BEFORE.isoformat(), "expected_ref": MV_REVENUE,
                                    "expected_updated_at": newer.isoformat()}]


def test_wi_m2_08_a_fresh_cited_table_passes_with_its_time_and_description():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    (s,) = freshness(q, [_obs()], _ctx(_reader(revenue_at=BEFORE, mv_at=BEFORE - timedelta(days=1))))
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence["assets"] == [{"ref": REVENUE, "kind": "table", "updated_at": BEFORE.isoformat(),
                                     "description": DESC}]


def test_wi_m2_08_a_cited_table_updated_exactly_at_the_baseline_start_is_not_stale():
    # "Changed after the baseline run started" is strict: an equal time isn't after it.
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(revenue_at=BASE_START)))
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence["assets"][0]["updated_at"] == BASE_START.isoformat()


def test_wi_m2_08_a_cited_table_as_new_as_the_expected_source_is_not_stale():
    # "Older than an uncited expected source" is strict too: equal times are equally fresh.
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    (s,) = freshness(q, [_obs()], _ctx(_reader(revenue_at=BEFORE, mv_at=BEFORE)))
    assert (s.outcome, s.reason) == ("pass", None)
    assert "stale" not in s.evidence


def test_wi_m2_08_citing_the_expected_source_itself_is_not_compared_with_itself():
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": REVENUE}])
    (s,) = freshness(q, [_obs(citations=[("table_or_metric_view", "MAIN.finance.`revenue`")])], _ctx())
    assert s.outcome == "pass"


def test_wi_m2_08_an_unreadable_cited_or_expected_source_is_not_evaluable_never_pass():
    (s,) = freshness(_q(), [_obs()], _ctx(FakeMetadataReader(no_browse=True)))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.gone"}])
    (s,) = freshness(q, [_obs()], _ctx())
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    (s,) = freshness(_q(), [_obs(citations=[("snippet", "s-1"), ("query_result", "9")])], _ctx())
    assert (s.outcome, s.reason) == ("not_evaluable", "no_citations")
    (s,) = freshness(_q(), [_obs(status="error")], _ctx())
    assert (s.outcome, s.reason) == ("not_evaluable", "repeat_error")


# --- AC-WI-M2-08.2: a description diff only when the text changed --------------------------


def test_wi_m2_08_a_moved_updated_at_with_the_same_description_records_no_change():
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(revenue_at=AFTER)))
    assert s.reason == "stale" and "description_changes" not in s.evidence


def test_wi_m2_08_a_changed_description_puts_the_diff_in_the_evidence():
    new = "Orders net of refunds and discounts, one row per order"
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(revenue_at=AFTER, desc=new)))
    (change,) = s.evidence["description_changes"]
    assert (change["ref"], change["before"], change["after"]) == (REVENUE, DESC, new)
    assert f"-{DESC}" in change["diff"] and f"+{new}" in change["diff"]


def test_wi_m2_08_descriptions_are_capped_in_the_evidence():
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(desc="x" * 5000)))
    assert len(s.evidence["assets"][0]["description"]) == 4000


# --- AC-WI-M2-08.3: consistency over headline values and stable citation sets -------------------


def _grade(one, two=None, q=None):
    q = q or _q(reference_sql="SELECT 1")
    reference = ReferenceResult(columns=[{"name": "net", "type_text": "DECIMAL(12,2)"}], rows=[["3900000.00"]])
    rows = grade_question(q, [o for o in (one, two) if o is not None], reference, _ctx(references={"q1": reference}))
    return {(s.check_id, s.repeat): s for s in rows}


def test_wi_m2_08_equal_headline_values_and_citation_sets_pass_consistency():
    by = _grade(_obs(1, answer="Net revenue was **$3.9M**."), _obs(2, answer="It came to **$3,900,000**."))
    c = by[("consistency", 0)]
    assert (c.outcome, c.reason, c.grader_ref) == ("pass", None, "exact.consistency@1")
    # The bold figure and the single-cell result, each normalized.
    assert c.evidence["headline_values"] == {"1": ["$:3900000", ":3900000"], "2": ["$:3900000", ":3900000"]}
    assert ("consistency", 1) not in by  # repeat 0 only
    assert by[("rows_match", 0)].evidence["inconsistent"] is False


def test_wi_m2_08_the_same_citations_in_another_order_are_one_citation_set():
    # Citation sets, not lists: the same assets cited in another order agree.
    both = [("table_or_metric_view", REVENUE), ("table_or_metric_view", MV_REVENUE)]
    by = _grade(_obs(1, citations=both), _obs(2, citations=list(reversed(both))))
    c = by[("consistency", 0)]
    assert (c.outcome, c.reason) == ("pass", None)
    assert by[("rows_match", 0)].evidence["inconsistent"] is False


def test_wi_m2_08_different_citations_with_the_same_answer_keep_the_answer_checks_but_are_inconsistent():
    by = _grade(_obs(1), _obs(2, citations=[("table_or_metric_view", MV_REVENUE)]))
    assert by[("rows_match", 0)].outcome == "pass"  # the answer check is left as it is
    assert by[("rows_match", 0)].evidence["inconsistent"] is True
    c = by[("consistency", 0)]
    assert (c.outcome, c.reason) == ("fail", "citations_differ")
    assert c.evidence["conflicting"] is False and c.evidence["citations_differ"] is True


def test_wi_m2_08_different_citations_and_a_different_answer_fail_as_conflicting():
    by = _grade(_obs(1), _obs(2, citations=[("table_or_metric_view", MV_REVENUE)],
                              answer="Net revenue was **$4.1M**.", value="4100000.00"))
    c = by[("consistency", 0)]
    assert (c.outcome, c.reason) == ("fail", "answer_and_citations_differ")
    assert c.evidence["conflicting"] is True and c.evidence["headline_values_differ"] is True
    assert c.evidence["checks_differ"] == ["rows_match"]
    assert c.evidence["citation_sets"] == {"1": [["table_or_metric_view", REVENUE]],
                                           "2": [["table_or_metric_view", MV_REVENUE]]}


def test_wi_m2_08_different_headline_values_alone_fail_consistency():
    by = _grade(_obs(1), _obs(2, answer="Net revenue was **$3.8M**."))
    assert (by[("consistency", 0)].outcome, by[("consistency", 0)].reason) == ("fail", "headline_values_differ")
    assert by[("rows_match", 0)].evidence["inconsistent"] is True


def test_wi_m2_08_snippets_and_query_results_dont_make_repeats_disagree():
    by = _grade(_obs(1, citations=[("table_or_metric_view", REVENUE), ("snippet", "s-1")]),
                _obs(2, citations=[("table_or_metric_view", REVENUE), ("snippet", "s-2"), ("query_result", "7")]))
    assert by[("consistency", 0)].outcome == "pass"


def test_wi_m2_08_fewer_than_two_good_repeats_is_not_evaluable():
    by = _grade(_obs(1), _obs(2, status="error"))
    assert (by[("consistency", 0)].outcome, by[("consistency", 0)].reason) == ("not_evaluable", "repeat_error")


def test_wi_m2_08_a_one_repeat_run_is_single_repeat_and_an_errored_one_stays_repeat_error():
    by = _grade(_obs(1))  # repeats = 1: nothing to compare
    assert (by[("consistency", 0)].outcome, by[("consistency", 0)].reason) == ("not_evaluable", "single_repeat")
    by = _grade(_obs(1, status="error"))  # one repeat, and it errored: the error is the reason
    assert (by[("consistency", 0)].outcome, by[("consistency", 0)].reason) == ("not_evaluable", "repeat_error")


# --- AC-WI-M2-08.4: Pages through pages audit events --------------------------------------------


def test_wi_m2_08_a_cited_page_uses_pages_audit_events():
    audit = _Audit(changed={PAGE: AFTER})
    (s,) = freshness(_q(), [_obs(citations=[("page", PAGE)])], _ctx(audit=audit))
    assert audit.calls == [PAGE]
    assert (s.outcome, s.reason) == ("fail", "stale")
    assert s.evidence["stale"][0]["updated_at"] == AFTER.isoformat() and s.evidence["stale"][0]["kind"] == "page"
    (s,) = freshness(_q(), [_obs(citations=[("page", PAGE)])], _ctx(audit=_Audit(changed={PAGE: BEFORE})))
    assert s.outcome == "pass"


def test_wi_m2_08_an_unreadable_audit_table_makes_page_freshness_not_evaluable():
    audit = _Audit(raises=PermissionError("system.access.audit"))
    (s,) = freshness(_q(), [_obs(citations=[("page", PAGE)])], _ctx(audit=audit))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_access:app_sp.system_access_audit.select")
    (s,) = freshness(_q(), [_obs(citations=[("page", PAGE)])], _ctx(audit=_Audit(raises=OSError("timeout"))))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    no_reader = dataclasses.replace(_ctx(), page_audit=None)
    (s,) = freshness(_q(), [_obs(citations=[("page", PAGE)])], no_reader)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")


def test_wi_m2_08_an_unreadable_page_beside_a_fresh_table_still_isnt_a_pass():
    audit = _Audit(raises=PermissionError("system.access.audit"))
    (s,) = freshness(_q(), [_obs(citations=[("table_or_metric_view", REVENUE), ("page", PAGE)])], _ctx(audit=audit))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_access:app_sp.system_access_audit.select")


# --- AC-WI-M2-08.5: no baseline, and definition agreement -------------------------------------


def test_wi_m2_08_no_baseline_is_not_evaluable_and_the_expected_source_comparison_still_runs():
    (s,) = freshness(_q(), [_obs()], _ctx(baseline=None))
    assert (s.outcome, s.reason, s.evidence["baseline"]) == ("not_evaluable", "no_baseline", None)
    q = _q(expected_sources=[{"kind": "table_or_metric_view", "ref": MV_REVENUE}])
    (s,) = freshness(q, [_obs()], _ctx(_reader(revenue_at=BEFORE, mv_at=AFTER), baseline=None))
    assert (s.outcome, s.reason) == ("fail", "stale") and s.evidence["stale"][0]["against"] == "expected_source"


def test_wi_m2_08_definition_agreement_is_not_evaluable_until_the_quick_verdict():
    rows = definition_agreement(_q(), [_obs(1), _obs(2)], _ctx())
    assert [(s.repeat, s.outcome, s.reason, s.grader_kind) for s in rows] == [
        (1, "not_evaluable", "quick_verdict_m3", "decision"), (2, "not_evaluable", "quick_verdict_m3", "decision")]


def test_wi_m2_08_the_four_checks_fill_their_slots_in_a_full_grade():
    assert {"reference_wrong", "freshness", "consistency", "definition_agreement"} <= set(BUILT)
    by = _grade(_obs(1), _obs(2))
    assert by[("freshness", 0)].outcome == "pass" and by[("freshness", 1)].outcome == "pass"
    assert by[("definition_agreement", 0)].reason == "quick_verdict_m3"
    assert all(s.reason != "not_built" for k, s in by.items()
               if k[0] in ("reference_wrong", "freshness", "consistency", "definition_agreement"))


# --- baseline_from, and the metadata reader's updated_at -------------------------------------


def test_wi_m2_08_the_next_runs_baseline_reads_this_runs_freshness_evidence_back():
    new = "Orders net of refunds and discounts"
    (s,) = freshness(_q(), [_obs()], _ctx(_reader(desc=new)))
    rows = [{"check_id": "freshness", "repeat": "1", "evidence_json": s.evidence_json()},
            {"check_id": "freshness", "repeat": "0", "evidence_json": json.dumps({"assets": [{"ref": "x", "kind": "table"}]})},
            {"check_id": "rows_match", "repeat": "1", "evidence_json": "{}"}]
    base = baseline_from({"run_id": RUN, "started_at": "2026-11-05T10:00:00"}, rows)
    assert base == Baseline(run_id=RUN, started_at=AT, descriptions={REVENUE: new})
    assert baseline_from({"run_id": RUN, "started_at": AT}, rows[2:]) is None


def test_wi_m2_08_the_sdk_reader_fills_updated_at_from_table_info():
    from databricks.sdk.service.catalog import TableType

    info = SimpleNamespace(full_name=REVENUE, table_type=TableType.MANAGED, comment=DESC,
                           updated_at=int(AFTER.timestamp() * 1000))
    w = SimpleNamespace(tables=SimpleNamespace(get=lambda name, include_browse: info))
    assert SdkMetadataReader(w).table(REVENUE) == TableMeta(REVENUE, "table", DESC, AFTER)
    info.updated_at = None
    assert SdkMetadataReader(w).table(REVENUE).updated_at is None
