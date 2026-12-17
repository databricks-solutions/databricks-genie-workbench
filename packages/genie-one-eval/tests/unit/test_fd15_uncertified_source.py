"""FD-15 (diagnosis 1.26): an answer that cited a source less certified than an expected table or
metric view places uncertified_source at step 2, ranked above stale_context, on a question another check made a miss. The
scorer's fail carries each cited and each expected source's certification. Also the COUNT(*) rule of a dimension table (G7
decision 1): its aggregation cell alone. Synthetic names and values only."""

from __future__ import annotations

from datetime import timedelta

from genie_one_eval.attribution.rules import NO_MISS, NO_RULE, NotPlaced, diagnose
from genie_one_eval.generate import plan as P
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics
from genie_one_eval.recommend import templates
from genie_one_eval.scorers.sources import source_certified

from . import test_wi_m3g_12_route_source as w12

TBL, MV = w12.TBL, w12.MV
CERTIFIED, NONE, DEPRECATED = w12.CERTIFIED, [], w12.DEPRECATED  # tag rows: certified, owner-defined (none), deprecated
DIM = "main.demo.t_carriers"


def _tags():
    return w12.Tags({TBL: NONE, MV: CERTIFIED})


def _diagnose(*rows):
    observations = [w12.obs(citations=[w12.cite("table_or_metric_view", TBL)], repeat=1)]
    return diagnose(w12.question(generated=False), list(rows), observations, w12.CTX)


def _cert_fail(cited, expected):
    """A source_certified fail on repeat 1, its evidence carrying the two authorities as the scorer writes it."""
    return w12.row("source_certified", "fail", "no_certified_source", cited_status=cited, expected_status=expected)


def _rows_wrong():
    return w12.row("rows_match", "fail", "rows_differ", repeat=1)


# --- the scorer's evidence -----------------------------------------------------------------------------------------

def test_fd15_the_fail_carries_each_cited_and_each_expected_sources_certification():
    s = source_certified(w12.obs(citations=[w12.cite("table_or_metric_view", TBL)]), _tags(), [MV])
    assert (s.outcome, s.reason) == ("fail", "no_certified_source")
    assert s.evidence["cited_status"] == [{"ref": TBL, "status": "none"}]
    assert s.evidence["expected_status"] == [{"ref": MV, "status": "certified"}]


def test_fd15_a_cited_certified_source_passes_and_carries_nothing():
    s = source_certified(w12.obs(citations=[w12.cite("table_or_metric_view", MV)]), _tags(), [MV])
    assert (s.outcome, s.reason) == ("pass", None)
    assert "expected_status" not in s.evidence


# --- the rule ----------------------------------------------------------------------------------------------------------

def test_fd15_the_dev_case_a_table_cited_for_a_certified_expected_view_is_uncertified_source_not_the_wrong_query():
    # the dev walk: the answer was wrong (rows differ) and cited a plain table; the golden route expects the certified view
    d = _diagnose(_rows_wrong(), _cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "certified"}]))
    assert (d.category, d.step) == ("uncertified_source", 2)
    assert d.owner_role == "curator"


def test_fd15_a_deprecated_cited_source_keeps_its_own_cause_not_this_one():
    # deprecated_cited owns a deprecated source (stale_context, its owner); the seeded deprecated case stays that cause
    cert = _cert_fail([{"ref": TBL, "status": "deprecated"}], [{"ref": MV, "status": "none"}])
    assert _diagnose(_rows_wrong(), cert) == NotPlaced(NO_RULE)
    cited = w12.obs(citations=[w12.cite("table_or_metric_view", TBL)])
    deprecated = w12.deprecated_cited(cited, w12.Tags({TBL: DEPRECATED}), w12.CTX.metadata)
    d = _diagnose(_rows_wrong(), cert, deprecated)
    assert (d.category, d.owner_role, d.asset_ref, d.secondary) == ("stale_context", "source_owner", f"table:{TBL}", [])


def test_fd15_defined_over_defined_places_no_authority_cause():
    d = _diagnose(_rows_wrong(), _cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "none"}]))
    assert d == NotPlaced(NO_RULE)  # neither an authority gap nor an adjudicated query error


def test_fd15_an_expected_source_of_unknown_authority_places_nothing():
    d = _diagnose(_rows_wrong(), _cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "unknown"}]))
    assert d == NotPlaced(NO_RULE)


def test_fd15_it_places_only_on_a_question_another_check_made_a_miss():
    d = _diagnose(_cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "certified"}]))
    assert isinstance(d, NotPlaced) and d.reason == NO_MISS


def test_fd15_ranks_above_stale_context_at_step_2():
    stale = w12.row("freshness", "fail", "stale", repeat=1, stale=[{
        "ref": TBL, "kind": "table_or_metric_view", "against": "expected_source",
        "updated_at": w12.T0.isoformat(), "expected_ref": MV,
        "expected_updated_at": (w12.T0 + timedelta(days=3)).isoformat()}])
    d = _diagnose(_rows_wrong(), stale, _cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "certified"}]))
    assert d.category == "uncertified_source"


# --- the planner's COUNT(*) on a dimension table (G7 decision 1) -------------------------------------------------

def _dimension_table(*columns):
    return {"ref": DIM, "kind": "table"}, as_asset_semantics(table_semantics(DIM, list(columns)))


def test_fd15_a_dimension_tables_row_count_plans_its_aggregation_cells_alone():
    asset, sem = _dimension_table({"name": "alliance", "type": "STRING"}, {"name": "carrier_type", "type": "STRING"})
    cells = P.candidate_cells(DIM, asset, sem)
    assert {c["shape"] for c in cells} == {"aggregation"}  # GQ-5 D4 (scope 1.47): no lookup of a data asset
    assert all(c["shape"] != "top_n" and c["shape"] != "comparison" for c in cells)
    counts = [c for c in cells if c["shape"] == "aggregation" and c["group_by"]]
    assert {tuple(c["group_by"]) for c in counts} == {("alliance",), ("carrier_type",)}


def test_fd15_a_table_with_a_real_measure_keeps_its_top_n():
    asset, sem = _dimension_table({"name": "alliance", "type": "STRING"}, {"name": "amount", "type": "DECIMAL(18,2)"})
    assert "top_n" in {c["shape"] for c in P.candidate_cells(DIM, asset, sem)}


def test_fd15_the_dev_case_is_recommended_as_a_page_for_the_curator_not_applied():
    d = _diagnose(_rows_wrong(), _cert_fail([{"ref": TBL, "status": "none"}], [{"ref": MV, "status": "certified"}]))
    t = templates.template(d)
    assert (t.lever, t.action) == ("page", "point_to_certified")
