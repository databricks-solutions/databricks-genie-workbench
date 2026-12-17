"""Route_match, source_certified and deprecated_cited run inside grade_question, the cascade
that grade calls, with the certification tags read through the grading context's tag slot.

Synthetic data only. The tag reader is a dict over rows, or the table-tags reader over a rows source; nothing
reaches the workspace."""

from __future__ import annotations

import pytest

from genie_one_eval.contracts.observation import Citation
from genie_one_eval.scorers import BUILT, grade_question
from genie_one_eval.scorers.context import FakeMetadataReader, SlotContext, TableMeta, TableTagReader
from genie_one_eval.scorers.slots import ALL_SLOTS

from .test_wi_m3g_12_route_source import (
    AGENT, CERTIFIED, DEPRECATED, MV, QID, RUN, TBL, Tags, cite, obs, path, question,
)

M3G12_CHECKS = ("route_match", "source_certified", "deprecated_cited")


def ctx(tags=None) -> SlotContext:
    return SlotContext(run_id=RUN, metadata=FakeMetadataReader(tables={
        MV: TableMeta(MV, "metric_view"), TBL: TableMeta(TBL, "table")}), tags=tags)


def rows(scores, check):
    return {(s.repeat, s.outcome, s.reason) for s in scores if s.check_id == check}


ACCEPTED_PATH = path(("sql_table", f"table:{MV}"), ("citation", f"table_or_metric_view:{MV}"))
OFF_ROUTE_PATH = path(("handoff", f"agent:{AGENT}"), ("citation", f"agent:{AGENT}"))


def test_wi_m3g_12_the_three_checks_are_bound_and_in_the_slot_model():
    assert set(M3G12_CHECKS) <= set(BUILT)
    assert {"source_certified", "deprecated_cited"} <= {s.check_id for s in ALL_SLOTS}


def test_wi_m3g_12_a_path_to_the_accepted_source_passes_route_match_in_the_cascade():
    observations = [obs([cite("table_or_metric_view", MV)], ACCEPTED_PATH, repeat=r) for r in (1, 2)]
    scores = grade_question(question(), observations, None, ctx(Tags({MV: CERTIFIED})))
    assert rows(scores, "route_match") == {(1, "pass", None), (2, "pass", None), (0, "pass", None)}


def test_wi_m3g_12_a_correct_answer_through_another_source_is_off_route_not_a_pass():
    observations = [obs([cite("agent", AGENT)], OFF_ROUTE_PATH, repeat=r) for r in (1, 2)]
    scores = grade_question(question(accepted=[{"kind": "metric_view", "ref": MV}]), observations, None, ctx())
    route = [s for s in scores if s.check_id == "route_match" and s.repeat == 1]
    assert (route[0].outcome, route[0].reason) == ("fail", "off_route")
    assert route[0].evidence["off_route"]["accepted"] == [f"metric_view:{MV}"]


def test_wi_m3g_12_a_certified_cited_asset_passes_source_certified_in_the_cascade():
    observations = [obs([cite("table_or_metric_view", MV)], ACCEPTED_PATH, repeat=r) for r in (1, 2)]
    scores = grade_question(question(), observations, None, ctx(Tags({MV: CERTIFIED})))
    assert rows(scores, "source_certified") == {(1, "pass", None), (2, "pass", None), (0, "pass", None)}
    assert rows(scores, "deprecated_cited") == {(1, "pass", None), (2, "pass", None), (0, "pass", None)}


def test_wi_m3g_12_a_deprecated_cited_asset_fails_deprecated_cited_in_the_cascade():
    observations = [obs([cite("table_or_metric_view", TBL)], path(("citation", f"table_or_metric_view:{TBL}")), repeat=1)]
    scores = grade_question(question(), observations, None, ctx(Tags({TBL: DEPRECATED})))
    (fail,) = [s for s in scores if s.check_id == "deprecated_cited" and s.repeat == 1]
    assert (fail.outcome, fail.reason) == ("fail", "deprecated_cited")
    assert fail.evidence["deprecated_cited"]["assets"] == [f"table:{TBL}"]


def test_wi_m3g_12_unreadable_tags_are_certification_unknown_never_a_fail():
    observations = [obs([cite("table_or_metric_view", MV)], ACCEPTED_PATH, repeat=1)]
    scores = grade_question(question(), observations, None, ctx(Tags(unreadable=[MV])))
    assert {(s.outcome, s.reason) for s in scores if s.check_id in ("source_certified", "deprecated_cited")
            and s.repeat == 1} == {("not_evaluable", "certification_unknown")}


def test_wi_m3g_12_no_tag_reader_in_the_context_is_certification_unknown():
    observations = [obs([cite("table_or_metric_view", MV)], ACCEPTED_PATH, repeat=1)]
    scores = grade_question(question(), observations, None, ctx(tags=None))
    assert rows(scores, "source_certified") == {(1, "not_evaluable", "certification_unknown"), (0, "not_evaluable", "certification_unknown")}


def test_wi_m3g_12_no_citations_is_not_evaluable_no_citations_for_all_three():
    observations = [obs([], path(("handoff", f"agent:{AGENT}")), repeat=1)]
    scores = grade_question(question(), observations, None, ctx(Tags({MV: CERTIFIED})))
    for check in M3G12_CHECKS:
        assert {(s.outcome, s.reason) for s in scores if s.check_id == check and s.repeat == 1} == {
            ("not_evaluable", "no_citations")}, check


def test_wi_m3g_12_a_curated_question_keeps_route_match_not_built_and_still_checks_its_sources():
    curated = question(generated=False)
    observations = [obs([cite("table_or_metric_view", MV)], ACCEPTED_PATH, repeat=1)]
    scores = grade_question(curated, observations, None, ctx(Tags({MV: CERTIFIED})))
    assert rows(scores, "route_match") == {(1, "not_evaluable", "not_built"), (0, "not_evaluable", "not_built")}
    assert rows(scores, "source_certified") == {(1, "pass", None), (0, "pass", None)}


def test_wi_m3g_12_table_tag_reader_reads_each_assets_tags_and_refusals_as_unreadable():
    from genie_one_eval.store.sql import SqlError, SqlResult

    class Executor:
        def __init__(self, rows=None, error=None):
            self.rows, self.error, self.calls = rows or [], error, []

        def execute(self, sql, params=()):
            self.calls.append(sql)
            if self.error:
                raise self.error
            columns = [{"name": n, "type_text": "STRING"} for n in
                       ("catalog_name", "schema_name", "table_name", "tag_name", "tag_value")]
            return SqlResult(columns=columns, rows=self.rows)

    source = Executor([["main", "finance", "mv_revenue", "system.certification_status", "certified"]])
    reader = TableTagReader(source, [MV])
    assert list(reader.tag_rows(MV)) == [("system.certification_status", "certified")]
    assert list(reader.tag_rows("MAIN.finance.MV_revenue")) == [("system.certification_status", "certified")]
    assert len(source.calls) == 1  # one read of the run's cited assets' tags
    refused = TableTagReader(Executor(error=SqlError("denied", access_denied=True)), [MV])
    with pytest.raises(OSError):
        list(refused.tag_rows(MV))
