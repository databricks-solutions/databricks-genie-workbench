"""DB4 (benchmark 1.70, proposed): a curated_sql key at the level 1.36 gives a dashboard's or Genie Agent's
statement found only from a table (not certified, not confirmed) is Inferred, and the item rule admits it.

Before 1.70, levels.source_level wrote ``inferred`` on the route and BenchmarkItem's rule (strengths_of over
LEVELS_OF_KIND) allowed curated_sql only trusted, certified or defined. store.item_from_qualified raised a pydantic
ValidationError (a ValueError) for every such item, excluded ones included, so a run that qualified nothing failed
``store: phase_error ValueError`` instead of ending ``store: none_qualified`` with its exclusions on record.

The candidates are built by the engine: route_cell (the dashboard's qualified statement, its owner's standing from the
resolution's rule), the Candidate as GeneratePhases._candidate builds one, and the real gate with fake completers and a
fake warehouse. Synthetic data only.
"""

import pytest

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts.benchmark import Provenance
from genie_one_eval.generate import levels
from genie_one_eval.generate import qualify as gate
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.curated_sql import CuratedSource
from genie_one_eval.generate.identity import item_id
from genie_one_eval.generate.ported import concepts
from genie_one_eval.generate.qualify_checks import Candidate
from genie_one_eval.generate.store import item_from_qualified

from . import test_wi_m3g_05_route as r5
from . import test_wi_m3g_08_gate_qualify as g8
from . import test_wi_m3g_10_entry as e10
from .test_wi_m3g_10_entry import mlf  # noqa: F401 - the entry point's MLflow double

DASH = "dash-ops-01"
ORDERS = "main.demo.orders"  # the route fixtures' table
# as scope.qualified_dashboard writes it; the lookup cell's answer (a dataset keys only a cell it answers)
DATASET_SQL = "SELECT region, status FROM `main`.`demo`.orders GROUP BY region, status"
COLS = [{"name": "region", "type_text": "STRING"}, {"name": "status", "type_text": "STRING"},
        {"name": "amount", "type_text": "DECIMAL(18,2)"}]
ROWS = [["East", "a", "10.50"], ["West", "b", "7.25"], ["North", "c", "1.00"]]
METADATA = {ORDERS: {"name": ORDERS, "kind": "table", "columns": [{**c, "comment": None} for c in COLS], "values": {}}}


def _dataset_sql(group_by):
    """DB5 (benchmark 1.71): a statement keys only the cell it answers, so each lookup cell's dataset is its lookup."""
    cols = ", ".join(group_by)
    return f"SELECT {cols} FROM `main`.`demo`.orders GROUP BY {cols}"


def _outcome(standing="found_from_table", source="dashboard_dataset", ref=f"{DASH}/d1", group_by=("region", "status")):
    src = CuratedSource(source, ref, _dataset_sql(group_by), f"{source}:{ref}")
    cell = r5.cell("table", shape="lookup", measure=None, group_by=list(group_by), filters=[])
    out = rt.route_cell(cell, semantics=r5.semantics(), curated=[src], execute=r5.Executor({"*": (COLS, ROWS)}),
                        writers=r5.writers(), run_as="app_sp", as_of=None, timezone=r5.TZ, certification="none",
                        standings={ref.split("/", 1)[0]: standing})
    return cell, out


def _candidate(n=1, **kw):
    cell, out = _outcome(**kw)
    route = out.route
    pattern = concepts.pattern_id(route, cell.shape)
    return Candidate(
        item_id=item_id(scope_id="finance-revenue", pattern_id=pattern, item_kind="keyed", route=route),
        cell_id=f"c-{n:016x}", question=f"Which regions and statuses do orders have, case {n}?",
        restatement="orders by region and status (restated)", item_kind="keyed", expect="answer", route=route,
        key=out.key, key_strength=out.key_strength, pattern_id=pattern,
        provenance=Provenance(schema_version=1, origin="generated", source=f"{route.curated.source}:{route.curated.ref}"),
        asset_ref=cell.asset_ref)


RT_SQL = "SELECT region, status, amount FROM main.demo.orders"


def _gate(cands, metadata):
    reproduced = g8.key(rows=ROWS, columns=COLS, rows_hash="9a" * 32)
    wh = g8.Warehouse(answers={RT_SQL: reproduced}, again=cands[0].key)
    return gate.qualify(cands, execute=wh, contexts={ORDERS: "Orders by region."}, metadata=metadata,
                        phraser_model=g8.PHRASER, round_trip=g8.round_tripper(g8.answer(sql=RT_SQL)),
                        repair=g8.helper(), quality=g8.helper())


def test_db4_1_the_route_keys_a_found_dashboards_statement_inferred_and_the_item_rule_admits_it():
    _, out = _outcome()
    assert (out.excluded, out.route.kind, out.key_strength) == (None, "curated_sql", "inferred")
    assert out.key_strength in bm.strengths_of("keyed", out.route)
    assert "inferred" in bm.LEVELS_OF_KIND["curated_sql"]


@pytest.mark.parametrize("standing, level", [("found_from_table", "inferred"), ("explicit", "inferred"),
                                             ("domain", "defined")])
def test_db4_2_every_level_the_source_rule_gives_a_curated_key_is_one_the_item_rule_allows(standing, level):
    # one rule: levels.source_level's every answer for a curated_sql key is in strengths_of for that route
    for source, ref in (("dashboard_dataset", f"{DASH}/d1"), ("agent_benchmark", "agent-ops-01/bench-1")):
        _, out = _outcome(standing=standing, source=source, ref=ref)
        assert out.key_strength == level == levels.source_level(standing)
        assert out.key_strength in bm.strengths_of("keyed", out.route)


def test_db4_3_an_excluded_inferred_curated_candidate_builds_its_item():
    (q,) = _gate([_candidate()], metadata={})  # the asset's metadata unread: round trip and quality undecidable
    assert q.qualification.state == "excluded" and q.qualification.reasons[0] == "round_trip:undecidable"
    item = item_from_qualified(q, scope_id="finance-revenue", scope_version=3, version=1)
    assert (item.key_strength, item.golden_route.kind, item.golden_route.curated.source) == (
        "inferred", "curated_sql", "dashboard_dataset")


def test_db4_4_a_qualified_inferred_curated_candidate_builds_its_item():
    (q,) = _gate([_candidate()], metadata=METADATA)
    assert q.qualification.state == "qualified", q.qualification.reasons
    assert item_from_qualified(q, scope_id="finance-revenue", scope_version=3, version=1).key_strength == "inferred"


def test_db4_5_a_run_whose_inferred_curated_candidates_all_fail_ends_none_qualified_with_them_on_record(mlf):  # noqa: F811
    engine, store = e10._store()
    qualified = _gate([_candidate(1), _candidate(2, group_by=("region",))], metadata={})
    assert {q.qualification.state for q in qualified} == {"excluded"}
    assert e10._main(store, e10.FakePhases(store, qualified=qualified)) == 1
    row = e10._row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("failed", "store: none_qualified", 1)
    stored = engine.table("benchmark_items").rows
    assert sorted(r["item_id"] for r in stored) == sorted(q.candidate.item_id for q in qualified)
    assert {r["key_strength"] for r in stored} == {"inferred"} and mlf.datasets == {}


def test_db4_6_a_run_with_a_qualified_inferred_curated_item_stores_it_in_the_dataset(mlf):  # noqa: F811
    engine, store = e10._store()
    qualified = _gate([_candidate(1)], metadata=METADATA)
    assert e10._main(store, e10.FakePhases(store, qualified=qualified)) == 0
    assert e10._row(store)["status"] in ("succeeded", "partial")
    (dataset,) = mlf.datasets.values()
    assert [r["inputs"]["question_id"] for r in dataset.rows] == [qualified[0].candidate.item_id]


def test_db4_8_a_dashboard_dataset_key_the_round_trip_reaches_is_decided_never_undecidable():
    # Item 2's finding: every undecidable branch of qualify._round_trip comes before the comparison and reads the
    # question, the asset's metadata, the models and the warehouse, never the curated statement. A dataset's rows
    # (three columns) against a question's narrower answer (one column) are a definite miss, column_count.
    total = g8.key(rows=[["18.75"]], columns=[{"name": "amount", "type_text": "DECIMAL(28,2)"}], rows_hash="9b" * 32)
    sql = "SELECT SUM(amount) AS amount FROM main.demo.orders"
    cand = _candidate()
    wh = g8.Warehouse(answers={sql: total}, again=cand.key)
    (q,) = gate.qualify([cand], execute=wh, contexts={ORDERS: "Orders by region."}, metadata=METADATA,
                        phraser_model=g8.PHRASER, round_trip=g8.round_tripper(g8.answer(sql=sql)),
                        repair=g8.helper(), quality=g8.helper())
    (check,) = [c for c in q.qualification.checks if c.check == "round_trip"]
    assert (check.outcome, check.reason, check.detail.get("diff")) == ("fail", "key_not_reproduced", "column_count")


def test_db4_7_the_other_route_kinds_levels_are_unchanged():
    assert bm.LEVELS_OF_KIND == {"metric_view": ("certified", "defined"),
                                 "curated_sql": ("certified", "defined", "inferred"),
                                 "corroborated_sql": ("inferred",), "table_sql": ("defined",),
                                 "cross_asset": ("defined", "inferred")}
