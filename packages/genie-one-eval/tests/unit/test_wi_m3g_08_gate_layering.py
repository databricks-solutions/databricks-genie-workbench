"""WI-M3G-08 W-03: the layering rule of the gate's model calls (AC-09 of lanes/qualify/requirements.md,
R-10, and the lead's rulings R2 and R12 of 2026-11-08). Every payload is read from the fakes' recorded inputs."""

from __future__ import annotations

import json

import pytest

from genie_one_eval.contracts.benchmark import Check
from genie_one_eval.generate import mv_lint
from genie_one_eval.generate import qualify as gate
from genie_one_eval.generate import route as rt

from .test_wi_m3g_08_gate_qualify import (
    HASH,
    MEASURE_CELLS,
    METADATA,
    MISS,
    MV,
    OTHER,
    PHRASER,
    REPAIRED,
    RESTATEMENT,
    Q_DETAIL,
    RT_DETAIL,
    RT_SQL,
    SQL,
    UNREALISTIC,
    Warehouse,
    candidate,
    checks,
    helper,
    keyless,
    round_tripper,
    run,
)

ASSET = {"name": MV, "columns": METADATA[MV]["columns"]}  # the quality judge's: no kind, measures or values
MEASURE = {"name": "net_revenue", "definition": None}  # JL-2 (benchmark 1.73): the judge's measure; METADATA defines none
RT_ASSET = {"name": MV, "kind": None, "columns": METADATA[MV]["columns"], "measures": [],
            "values": METADATA[MV]["values"]}
MV_METADATA = {MV: {**METADATA[MV], "kind": "metric_view", "measures": ["net_revenue"]}}


def test_wi_m3g_08_gate_the_round_trip_input_holds_only_the_question_and_metadata():
    rt_model, h = round_tripper(), helper()
    c = candidate()
    run([c], rt=rt_model, repair=h)
    assert rt_model.asked("round_trip_sql") == [{"question": c.question, "asset": RT_ASSET}]
    assert h.asked("question_quality") == [{"question": c.question, "asset": ASSET, "measure": MEASURE}]  # no values
    assert gate.round_trip_input(c, METADATA) == rt_model.asked("round_trip_sql")[0]
    assert gate.quality_input(c, METADATA) == h.asked("question_quality")[0]


def test_wi_m3g_08_gate_an_entry_without_values_or_comments_is_sent_as_it_is():
    entry = {"name": MV, "columns": [{"name": "region", "type_text": "STRING"}]}
    assert gate.round_trip_input(candidate(), {MV: entry})["asset"] == {
        "name": MV, "kind": None, "columns": [{"name": "region", "type_text": "STRING", "comment": None}],
        "measures": [], "values": {}}


def test_wi_m3g_08_gate_a_metric_views_measures_reach_the_round_trip_and_its_prompt_reads_them_with_measure():
    # Finding C: every metric-view round trip failed METRIC_VIEW_MISSING_MEASURE_FUNCTION, since neither the
    # prompt nor the metadata marked a measure.
    rt_model, h = round_tripper(), helper()
    c = candidate()
    run([c], rt=rt_model, repair=h, metadata=MV_METADATA)
    (sent,) = rt_model.asked("round_trip_sql")
    assert sent == {"question": c.question, "asset": {**RT_ASSET, "kind": "metric_view", "measures": ["net_revenue"]}}
    assert h.asked("question_quality") == [{"question": c.question, "asset": ASSET, "measure": MEASURE}]  # as it was
    assert [p.ref for p, _ in rt_model.calls] == ["round_trip_sql@3"]
    assert "MEASURE(`name`)" in gate.ROUND_TRIP.text and "the names of its measures" in gate.ROUND_TRIP.text


@pytest.mark.parametrize("sql,codes", [
    ("SELECT region, net_revenue FROM main.demo.mv_revenue", ["measure_unwrapped"]),
    ("SELECT region, SUM(net_revenue) AS n FROM main.demo.mv_revenue GROUP BY region", ["measure_reaggregated"]),
    ("SELECT region, MEASURE(net_revenue) AS n FROM main.demo.mv_revenue", ["dimension_ungrouped"]),
])
def test_wi_m3g_08_adr055_round_trip_sql_that_misuses_a_metric_view_is_never_run(sql, codes):
    """The warehouse would refuse it, so it is undecidable metric_view_misuse, naming the rules only."""
    wh = Warehouse()
    (q,) = run([candidate()], warehouse=wh, rt=round_tripper(json.dumps({"sql": sql})), metadata=MV_METADATA)
    got = checks(q)["round_trip"]
    assert (got.outcome, got.reason, got.detail) == (
        "fail", "undecidable", {**RT_DETAIL, "undecidable": "metric_view_misuse", "violations": codes})
    assert wh.round_trips() == []
    (q,) = run([candidate()], warehouse=Warehouse(), rt=round_tripper(json.dumps({"sql": sql})), metadata=METADATA)
    assert checks(q)["round_trip"].detail.get("undecidable") != "metric_view_misuse"  # a table: the warehouse judges


COLUMN = {"name": "region", "type_text": "STRING", "comment": "Sales region"}
REFUSED_METADATA = [
    ({}, "no_metadata"),
    ({"main.demo.other": METADATA[MV]}, "no_metadata"),  # another asset's entry
    ({MV: {"name": MV}}, "no_metadata"),
    ({MV: {"name": MV, "columns": []}}, "no_metadata"),
    ({MV: {"name": MV, "columns": None}}, "no_metadata"),
    ({MV: {**METADATA[MV], "sample_rows": [["EMEA", 120.5]]}}, "metadata_not_allow_listed"),
    ({MV: {**METADATA[MV], "sql": SQL}}, "metadata_not_allow_listed"),
    ({MV: {"name": MV, "columns": [{**COLUMN, "sample": "EMEA"}]}}, "metadata_not_allow_listed"),
    ({MV: {"columns": [], "rows_hash": HASH}}, "metadata_not_allow_listed"),  # refused before any other reading
    ({MV: {"name": "main.demo.other", "columns": [COLUMN]}}, "bad_metadata"),
    ({MV: {"columns": [COLUMN]}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": "region"}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": ["region"]}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": [{"name": "region"}]}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": [{**COLUMN, "comment": 5}]}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": [COLUMN], "values": {"country": ["DE"]}}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": [COLUMN], "values": {"region": [1, 2]}}}, "bad_metadata"),
    ({MV: {"name": MV, "columns": [COLUMN], "values": ["EMEA"]}}, "bad_metadata"),
    ({MV: "main.demo.mv_revenue: region STRING"}, "bad_metadata"),
    ({MV: {**METADATA[MV], "kind": "table", "measures": ["net_revenue"]}}, "bad_metadata"),  # a table has none
    ({MV: {**METADATA[MV], "measures": ["net_revenue"]}}, "bad_metadata"),  # measures need the kind that has them
    ({MV: {**METADATA[MV], "kind": "metric_view", "measures": "net_revenue"}}, "bad_metadata"),
    ({MV: {**METADATA[MV], "kind": "metric_view", "measures": [5]}}, "bad_metadata"),
    ({MV: {**METADATA[MV], "kind": "metric_view", "measures": [""]}}, "bad_metadata"),
    ({MV: {**METADATA[MV], "kind": 5}}, "bad_metadata"),
]


@pytest.mark.parametrize("metadata,why", REFUSED_METADATA, ids=[f"{w}-{i}" for i, (_, w) in enumerate(REFUSED_METADATA)])
def test_wi_m3g_08_gate_a_metadata_entry_off_the_allow_list_is_refused_before_the_call(metadata, why):
    rt_model, h = round_tripper(), helper()
    (q,) = run(rt=rt_model, repair=h, metadata=metadata)
    got = checks(q)
    assert (got["round_trip"].outcome, got["round_trip"].reason, got["round_trip"].detail) == (
        "fail", "undecidable", {**RT_DETAIL, "undecidable": why})
    assert (got["quality"].outcome, got["quality"].reason, got["quality"].detail) == (
        "fail", "undecidable", {**Q_DETAIL, "undecidable": why})
    assert rt_model.calls == [] and h.calls == []  # refused, never trimmed and sent
    assert q.qualification.reasons == ["round_trip:undecidable", "quality:undecidable"]
    with pytest.raises(gate.MetadataError) as e:
        gate.round_trip_input(candidate(), metadata)
    assert e.value.args == (why,)


def _sent(models) -> list[tuple[str, dict]]:
    return [(prompt.id, payload) for m in models for prompt, payload in m.calls]


def test_wi_m3g_08_gate_no_key_value_row_hash_or_route_sql_reaches_a_model_call():
    """Every call the gate makes, all three prompts, for two items whose round trips miss, so each is repaired
    once: each payload is also checked for the other item's question."""
    first, second = candidate(1), candidate(2, question="Which region led net revenue in 2026-Q2?")
    rt_model, h = round_tripper(), helper()
    run([first, second], rt=rt_model, repair=h, warehouse=Warehouse(answers={RT_SQL: MISS}))
    sent = _sent([rt_model, h])
    assert len(sent) == 10  # per item: round trip and quality, the repair, then round trip and quality again
    assert sorted({pid for pid, _ in sent}) == ["question_quality", "repair_question", "round_trip_sql"]
    shapes = {"round_trip_sql": ({"question", "asset"}, {"name", "kind", "columns", "measures", "values"}),
              "question_quality": ({"question", "asset", "measure"}, {"name", "columns"}),  # Measure
              "repair_question": ({"measure", "dimensions", "filters", "time_period", "question", "failed_checks"},
                                  None)}
    for pid, payload in sent:
        top, asset = shapes[pid]
        assert set(payload) == top, pid
        if asset is not None:
            assert set(payload["asset"]) == asset, pid
            assert all(set(col) == {"name", "type_text", "comment"} for col in payload["asset"]["columns"])
        text = json.dumps(payload)
        for cell in MEASURE_CELLS:
            assert cell not in text, (pid, cell)
        for forbidden in (HASH, SQL, "SELECT", "MEASURE(", "app_sp", RESTATEMENT, "rows_sample", "rows_hash",
                          "row_count", "executed_at", "asset_refs", "accepted_sources", "curated", "corroboration",
                          "agent", "run_as", "cell-1", "cell-2", "pattern", "revenue.m1"):
            assert forbidden not in text, (pid, forbidden)
        others = {first.question, second.question, REPAIRED} - {payload["question"]}
        assert not any(o in text for o in others), pid  # never another item's question
    missed = [Check(check="round_trip", outcome="fail", reason="key_not_reproduced", detail={})]
    assert [p for pid, p in sent if pid == "repair_question"] == [gate.repair_input(first, missed),
                                                                  gate.repair_input(second, missed)]


def test_wi_m3g_08_gate_the_repair_input_is_the_routes_phrase_allow_list():
    (q,) = run(repair=None, quality=helper(quality=UNREALISTIC))
    failed = [c for c in q.qualification.checks if c.outcome == "fail"]
    assert gate.repair_input(candidate(), failed) == {
        "measure": "net_revenue", "dimensions": ["region"],
        "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2"]}],
        "time_period": {"time_grain": None, "as_of": None, "timezone": "America/New_York"},
        "question": candidate().question,
        "failed_checks": [{"check": "quality", "reason": "judged_unrealistic"}],
    }


def test_wi_m3g_08_gate_a_keyless_items_payloads_hold_no_key_either():
    h = helper()
    run([keyless()], repair=h)
    assert h.asked("question_quality") == [{"question": keyless().question, "asset": ASSET, "measure": MEASURE}]


def test_wi_m3g_08_gate_prompt_hashes_are_pinned():
    assert (gate.ROUND_TRIP_V1.ref, gate.QUALITY_V1.ref, gate.REPAIR_V1.ref) == (
        "round_trip_sql@1", "question_quality@1", "repair_question@1")
    assert gate.ROUND_TRIP_V1.sha256 == "fa7bc75f0f4bcce072edb1e1d2d99e805c48fac9d6eb979b0d84e877608de294"
    assert gate.QUALITY_V1.sha256 == "9b864fd6792b304b843aead7759b322b0e26bf8604266bea2e7d83671f5fcbda"
    assert gate.REPAIR_V1.sha256 == "b24fa5c94441d928954274e84e3ae2e83017b5a3e75ee351e55ac4f0c38eba16"
    # v2 (finding C): the round trip names a metric view's measures; quality is a pick-one judge.
    assert (gate.ROUND_TRIP_V2.ref, gate.QUALITY_V3.ref) == ("round_trip_sql@2", "question_quality@3")  # V3
    assert gate.ROUND_TRIP_V2.sha256 == "bce1265be27b1667bbc4c831c4e2ef4a673ea732692e64cc2cf98d238ec42afc"
    assert gate.QUALITY_V2.sha256 == "934161e6f44e7ad07a406798bf24f487e2b46e46fc9d4367502960e55dc76273"
    # v3: the round trip states mv_lint's rules, the text route_sql@3 states.
    assert gate.ROUND_TRIP_V3.ref == "round_trip_sql@3"
    assert gate.ROUND_TRIP_V3.sha256 == "d5e36dd6b2dd85d908c981814cdcb5d859d2f7b64e71de635d3d792da68040b8"
    assert mv_lint.RULES in gate.ROUND_TRIP_V3.text
    # v5: wording only, against the measure's definition; the structural rules are the planner's
    assert gate.QUALITY_V5.sha256 == "b99984f91cd6a5115854cb5e63a5e8c63ffe4c92d3e4252f208031b0c9215f05"
    assert (gate.ROUND_TRIP, gate.QUALITY) == (gate.ROUND_TRIP_V3, gate.QUALITY_V5)  # what qualify sends (v5)


def test_wi_m3g_08_gate_the_prompts_hold_no_route_key_or_item_text():
    for prompt in (gate.ROUND_TRIP_V1, gate.QUALITY_V1, gate.REPAIR_V1, gate.ROUND_TRIP_V2, gate.QUALITY_V2,
                   gate.ROUND_TRIP_V3):
        for text in (*MEASURE_CELLS, HASH, MV, "net_revenue", "region", "2026", "EMEA", OTHER, PHRASER):
            assert text not in prompt.text, (prompt.id, text)


# --- R2: the route's model-SQL gate, one function ----------------------------------------------

@pytest.mark.parametrize("sql,allowed", [
    (RT_SQL, True),
    ("SELECT `region` FROM `main`.`demo`.`mv_revenue`", True),
    ("WITH t AS (SELECT region FROM main.demo.mv_revenue) SELECT region FROM t", True),
    ("SELECT region FROM main.demo.other", False),
    ("SELECT 1", False),  # reads nothing: not the asset
    ("DELETE FROM main.demo.mv_revenue", False),
    ("SELECT region FROM main.demo.mv_revenue; DROP TABLE main.demo.mv_revenue", False),
    ("SELECT region, ai_query('m', region) FROM main.demo.mv_revenue", False),
    ("", False), (None, False),
])
def test_wi_m3g_08_gate_the_round_trip_sql_gate_is_the_routes(sql, allowed):
    assert gate.reads_only is rt.reads_only
    assert rt.reads_only(sql, allowed={MV}, must=MV) is allowed
