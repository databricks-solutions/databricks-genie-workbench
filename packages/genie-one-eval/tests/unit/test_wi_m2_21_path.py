"""The observed path, missing sources, and misses by layer.

Synthetic observations, lineage rows and diagnoses only.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import (
    Citation,
    Handoff,
    Observation,
    ObservationError,
    ProgressStep,
    QueryItem,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.lineage import FakeLineage, SqlLineage
from genie_one_eval.map.path import LINEAGE_NO_ACCESS, LINEAGE_UNREAD, missing_sources, path_events, with_path
from genie_one_eval.report import layers
from genie_one_eval.report.layers import misses_by_layer

RUN = "00000000-0000-4000-8000-0000000000c3"
T0 = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
T1 = T0 + timedelta(seconds=38)
HOST = "https://workspace.example.com"
AGENT = "0123456789abcdef0123456789abcdef"
PAGE = "00000000-0000-4000-8000-000000000101"
MV = "main.finance.mv_revenue"
REPO = Path(__file__).resolve().parents[4]
CONTRACT = REPO / "contracts" / "package" / "diagnosis.yaml"


def question(**kw) -> Question:
    base = {"id": "q-1", "question": "What was synthetic revenue?",
            "expected_sources": [{"kind": "table_or_metric_view", "ref": MV}, {"kind": "page", "ref": PAGE}]}
    return Question(**{**base, **kw})


def full_obs(**kw) -> Observation:
    base = dict(
        run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0, completed_at=T1, polls=3,
        final_answer="Synthetic revenue was 3.9.",
        progress_steps=[ProgressStep(poll_index=2, text="Looking at sources"), ProgressStep(poll_index=1, text="Understanding")],
        citations=[Citation(kind="page", ref=PAGE, label="Revenue", url=f"{HOST}/one/discover/pages/{PAGE}"),
                   Citation(kind="agent", ref=AGENT, label="Sales", url=f"{HOST}/genie/rooms/{AGENT}")],
        query_items=[QueryItem(item_id="i1", sql="SELECT 1", source="handoff", statement_id="st-1")],
        handoff=Handoff(status="matched", agent_id=AGENT, sql="SELECT 1", statement_id="st-1"),
    )
    return Observation(**{**base, **kw})


LINEAGE = [
    {"statement_id": "st-1", "source_table_full_name": "main.finance.orders", "event_time": "2026-10-01T12:00:25Z"},
    {"statement_id": "st-1", "source_table_full_name": "main.finance.refunds", "event_time": "2026-10-01T12:00:24Z"},
    {"statement_id": "st-other", "source_table_full_name": "main.x.not_ours", "event_time": "2026-10-01T12:00:20Z"},
]


# --- AC-WI-M2-21.1 ----------------------------------------------------------------------------


def test_wi_m2_21_the_path_lists_every_event_in_order_with_seq_kind_ref_label_at():
    obs = with_path(full_obs(), question(), FakeLineage(LINEAGE))
    got = [(e.seq, e.kind, e.ref, e.label, e.at) for e in obs.path]
    assert got == [
        (1, "step", None, "Understanding", None),
        (2, "step", None, "Looking at sources", None),
        (3, "handoff", f"agent:{AGENT}", "Genie Agent", None),
        (4, "sql_table", "table:main.finance.refunds", "main.finance.refunds", datetime(2026, 10, 1, 12, 0, 24, tzinfo=timezone.utc)),
        (5, "sql_table", "table:main.finance.orders", "main.finance.orders", datetime(2026, 10, 1, 12, 0, 25, tzinfo=timezone.utc)),
        (6, "citation", f"page:{PAGE}", "Revenue", T1),
        (7, "citation", f"agent:{AGENT}", "Sales", T1),
        (8, "answer", None, "Synthetic revenue was 3.9.", T1),
    ]
    # Progress steps carry no node ref, and no event time is invented.
    assert all(e.ref is None and e.at is None for e in obs.path if e.kind == "step")
    assert obs.path_reasons is None


def test_wi_m2_21_only_this_answers_statements_are_read_for_lineage():
    lineage = FakeLineage(LINEAGE)
    with_path(full_obs(), question(), lineage)
    assert lineage.calls == [["st-1"]]


def test_wi_m2_21_no_sql_means_no_lineage_call_and_no_reason():
    lineage = FakeLineage(LINEAGE)
    obs = with_path(full_obs(handoff=None, query_items=[]), question(), lineage)
    assert lineage.calls == [] and obs.path_reasons is None
    assert [e.kind for e in obs.path].count("sql_table") == 0


@pytest.mark.parametrize("statement_id", [None, "", "  "], ids=["none", "empty", "blank"])
def test_wi_m2_21_sql_with_no_statement_id_is_lineage_unread_never_silent(statement_id):
    """qa's F-050 request (dev run R6): SQL ran, but there is no statement ID to read its lineage
    by. That's never "no statement ran": lineage_unread, and nothing is asked of the reader."""
    lineage = FakeLineage(LINEAGE)
    item = QueryItem(item_id="i1", sql="SELECT 1", source="mcp", statement_id=statement_id)
    obs = with_path(full_obs(handoff=None, query_items=[item]), question(), lineage)
    assert lineage.calls == [] and obs.path_reasons == [LINEAGE_UNREAD]
    assert [e.kind for e in obs.path].count("sql_table") == 0


def test_wi_m2_21_one_unidentified_item_beside_an_identified_one_keeps_its_rows_and_is_unread():
    lineage = FakeLineage(LINEAGE)
    items = [QueryItem(item_id="i1", sql="SELECT 1", source="handoff", statement_id="st-1"),
             QueryItem(item_id="i2", sql="SELECT 2", source="mcp", statement_id=None)]
    obs = with_path(full_obs(query_items=items), question(), lineage)
    assert lineage.calls == [["st-1"]] and obs.path_reasons == [LINEAGE_UNREAD]
    assert [e.kind for e in obs.path].count("sql_table") == 2  # st-1's rows still on the path


def test_wi_m2_21_a_hand_off_with_sql_and_no_statement_id_is_unread():
    handoff = Handoff(status="matched", agent_id=AGENT, sql="SELECT 1", statement_id=None)
    obs = with_path(full_obs(query_items=[], handoff=handoff), question(), FakeLineage(LINEAGE))
    assert obs.path_reasons == [LINEAGE_UNREAD]


def test_wi_m2_21_a_recorded_answer_with_sql_and_no_statement_id_records_the_gap():
    """qa's case on recorded fixtures: the MCP answers carry SQL in query items and no statement ID,
    as every live answer on dev does. Each such repeat records lineage_unread; the control, the
    same answer with a statement ID whose lineage is read, records nothing."""
    from genie_one_eval.targets.fake import observation_from_fixture

    from .helpers import completed_fixture_names, load_fixture

    with_sql = []
    for name in completed_fixture_names():
        obs = observation_from_fixture(load_fixture(name), run_id=RUN, question_id="q-1", repeat=1)
        if not any(i.sql for i in obs.query_items):
            continue
        with_sql.append(name)
        assert all(not i.statement_id for i in obs.query_items), name  # the recorded shape
        assert with_path(obs, question(), FakeLineage(LINEAGE)).path_reasons == [LINEAGE_UNREAD], name
        identified = obs.model_copy(update={"query_items": [i.model_copy(update={"statement_id": "st-1"})
                                                            for i in obs.query_items]})
        control = with_path(identified, question(), FakeLineage(LINEAGE))
        assert control.path_reasons is None and [e.kind for e in control.path].count("sql_table") == 2, name
    assert with_sql  # the recorded answers do carry SQL


def test_wi_m2_21_a_table_read_twice_is_one_event():
    rows = LINEAGE[:1] * 2
    assert [e.kind for e in path_events(full_obs(), rows)].count("sql_table") == 1


# --- AC-WI-M2-21.2 ----------------------------------------------------------------------------


def test_wi_m2_21_an_expected_source_not_cited_is_missing():
    missing = missing_sources(full_obs(), question())
    assert [(m.ref, m.reason, m.domain_ref) for m in missing] == [(f"table_or_metric_view:{MV}", "uncited", None)]


def test_wi_m2_21_a_cited_expected_source_compares_case_and_quotes_away():
    obs = full_obs(citations=[Citation(kind="table_or_metric_view", ref="`Main`.finance.MV_REVENUE", label="x", url=f"{HOST}/x")])
    assert [m.ref for m in missing_sources(obs, question())] == [f"page:{PAGE}"]


def _diagnosis(category="missing_context", asset=f"metric_view:{MV}") -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id="q-1", step=2, category=category, owner_role="curator", asset_ref=asset,
                     reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])


def test_wi_m2_21_a_missing_definition_goes_under_the_expected_sources_domain():
    domains = {f"table_or_metric_view:{MV}": "domain:Finance"}
    missing = missing_sources(full_obs(), question(), _diagnosis(), domains.get)
    assert [(m.ref, m.reason, m.domain_ref) for m in missing] == [
        (f"table_or_metric_view:{MV}", "uncited", "domain:Finance"),
        (f"metric_view:{MV}", "missing_definition", "domain:Finance"),
    ]


def test_wi_m2_21_a_missing_definition_with_no_known_domain_is_ungrouped():
    missing = missing_sources(full_obs(), question(), _diagnosis(asset=None), lambda ref: None)
    assert [(m.ref, m.reason, m.domain_ref) for m in missing][-1] == ("question:q-1", "missing_definition", None)
    no_sources = missing_sources(full_obs(), question(expected_sources=[]), _diagnosis())
    assert [(m.reason, m.domain_ref) for m in no_sources] == [("missing_definition", None)]


def test_wi_m2_21_only_a_missing_context_diagnosis_adds_a_missing_definition():
    for category in ("stale_context", "hidden_from_identity", "unsupported_claim"):
        missing = missing_sources(full_obs(), question(), _diagnosis(category))
        assert all(m.reason == "uncited" for m in missing), category


# --- AC-WI-M2-21.3 ----------------------------------------------------------------------------


@pytest.mark.parametrize("lineage,reason", [
    (FakeLineage(LINEAGE, denied=True), LINEAGE_NO_ACCESS),
    (FakeLineage(LINEAGE, failing=True), LINEAGE_UNREAD),
    (None, LINEAGE_UNREAD),
])
def test_wi_m2_21_unreadable_lineage_leaves_no_sql_table_events_and_records_the_reason(lineage, reason):
    obs = with_path(full_obs(path_reasons=["result_set_incomplete"]), question(), lineage)
    kinds = [e.kind for e in obs.path]
    assert "sql_table" not in kinds
    assert kinds == ["step", "step", "handoff", "citation", "citation", "answer"]
    assert obs.path_reasons == ["result_set_incomplete", reason]  # appended, never replacing


def test_wi_m2_21_a_reason_is_never_added_twice():
    obs = full_obs(path_reasons=[LINEAGE_NO_ACCESS])
    assert with_path(obs, question(), FakeLineage(denied=True)).path_reasons == [LINEAGE_NO_ACCESS]


# --- architect's lineage-unread ruling: read only when complete (fail closed) ----------------------


class _Raising:
    def __init__(self, exc):
        self.exc = exc

    def tables_read(self, statement_ids):
        raise self.exc


@pytest.mark.parametrize("exc", [ValueError("malformed row"), KeyError("source_table_full_name"), TimeoutError("read"),
                                 RuntimeError("an SDK or HTTP error that isn't an OSError")],
                         ids=["value", "key", "timeout", "runtime"])
def test_wi_m2_21_any_failure_but_a_refusal_is_lineage_unread(exc):
    """Not only OSError: any exception from the read other than a refusal is unread, never escapes."""
    escaped = None
    try:
        obs = with_path(full_obs(), question(), _Raising(exc))
    except Exception as raised:  # the defect itself: the read's error left read_lineage
        escaped = type(raised).__name__
    assert escaped is None, f"{escaped} escaped read_lineage"
    assert obs.path_reasons == [LINEAGE_UNREAD] and "sql_table" not in [e.kind for e in obs.path]


def test_wi_m2_21_the_sdks_permission_denied_through_the_reader_is_no_access():
    """A refusal stays no_access, never unread: the SDK's PermissionDenied (an OSError) through the
    real reader. The executor's own SqlError refusal is the next test."""
    from databricks.sdk.errors import PermissionDenied

    class SdkRefusing:
        def execute(self, sql, params=()):
            raise PermissionDenied("PERMISSION_DENIED: no SELECT on system.access.table_lineage")

    obs = with_path(full_obs(), question(), SqlLineage(SdkRefusing()))
    assert obs.path_reasons == [LINEAGE_NO_ACCESS]


def test_wi_m2_21_a_statement_with_no_lineage_row_keeps_the_rows_found_and_is_unread():
    """Lineage lags: a statement the answer ran with no row is unknown, not "read no table". The
    rows that were found still give their sql_table events."""
    two = full_obs(query_items=[QueryItem(item_id="i1", sql="SELECT 1", source="handoff", statement_id="st-1"),
                                QueryItem(item_id="i2", sql="SELECT 2", source="mcp", statement_id="st-2")])
    obs = with_path(two, question(), FakeLineage(LINEAGE))  # st-1 has rows, st-2 none
    assert obs.path_reasons == [LINEAGE_UNREAD]
    assert sorted(e.ref for e in obs.path if e.kind == "sql_table") == ["table:main.finance.orders", "table:main.finance.refunds"]


def test_wi_m2_21_no_row_at_all_for_the_answers_statement_is_unread():
    obs = with_path(full_obs(), question(), FakeLineage([]))
    assert obs.path_reasons == [LINEAGE_UNREAD] and "sql_table" not in [e.kind for e in obs.path]


class _Returning:
    def __init__(self, rows):
        self.rows = rows

    def tables_read(self, statement_ids):
        return self.rows


@pytest.mark.parametrize("bad", [
    {"statement_id": "st-1", "source_table_full_name": None},
    {"statement_id": "st-1", "source_table_full_name": "  "},
    {"statement_id": "st-other", "source_table_full_name": "main.x.not_ours"},  # a statement not asked for
    "not a row",
], ids=["no-table", "blank-table", "other-statement", "not-a-dict"])
def test_wi_m2_21_a_malformed_row_is_unread_and_left_out(bad):
    good = {"statement_id": "st-1", "source_table_full_name": "main.finance.orders", "event_time": "2026-10-01T12:00:25Z"}
    obs = with_path(full_obs(), question(), _Returning([good, bad]))
    assert obs.path_reasons == [LINEAGE_UNREAD]
    assert [e.ref for e in obs.path if e.kind == "sql_table"] == ["table:main.finance.orders"]


def test_wi_m2_21_a_read_that_isnt_a_list_is_unread():
    obs = with_path(full_obs(), question(), _Returning(None))
    assert obs.path_reasons == [LINEAGE_UNREAD]


def test_wi_m2_21_a_complete_read_clears_it():  # the control: every statement has a row, all well formed
    obs = with_path(full_obs(), question(), FakeLineage(LINEAGE))
    assert obs.path_reasons is None and [e.kind for e in obs.path].count("sql_table") == 2


def test_wi_m2_21_a_regrade_that_finds_every_row_keeps_the_earlier_reason():
    """path_reasons is append only: a later complete read builds the full path, drops nothing."""
    obs = with_path(full_obs(path_reasons=[LINEAGE_UNREAD]), question(), FakeLineage(LINEAGE))
    assert obs.path_reasons == [LINEAGE_UNREAD] and [e.kind for e in obs.path].count("sql_table") == 2


def test_wi_m2_21_the_sql_reader_maps_a_refusal_to_permission_error():
    from genie_one_eval.store.sql import SqlError

    class Refusing:
        def execute(self, sql, params=()):
            raise SqlError("PERMISSION_DENIED: no", access_denied=True)

    with pytest.raises(PermissionError):
        SqlLineage(Refusing()).tables_read(["st-1"])


# --- AC-WI-M2-21.4 ----------------------------------------------------------------------------


def test_wi_m2_21_an_errored_repeat_holds_the_events_before_the_error_then_the_error():
    obs = full_obs(status="error", error=ObservationError(code="timeout", message="m", retryable=True),
                   final_answer=None, citations=[], completed_at=None, handoff=None, query_items=[])
    path = with_path(obs, question(), FakeLineage(LINEAGE)).path
    assert [(e.kind, e.label) for e in path] == [("step", "Understanding"), ("step", "Looking at sources"), ("error", "timeout")]
    assert path[-1].seq == len(path)


def test_wi_m2_21_an_error_after_the_answer_keeps_the_answer_then_the_error():
    obs = full_obs(status="error", error=ObservationError(code="http_500", message="m", retryable=True))
    kinds = [e.kind for e in path_events(obs)]
    assert kinds[-2:] == ["answer", "error"]


# --- AC-WI-M2-21.5 ----------------------------------------------------------------------------


def d(qid, category, asset):
    return Diagnosis(run_id=RUN, question_id=qid, step=2, category=category, owner_role="curator", asset_ref=asset,
                     reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])


FIXTURE = [
    d("q-1", "missing_context", f"page:{PAGE}"),
    d("q-2", "stale_context", f"metric_view:{MV}"),
    d("q-3", "vague_context", "table:main.finance.orders"),
    d("q-4", "unsupported_claim", "column:main.finance.orders.amount"),
    d("q-5", "missing_context", "domain:Finance"),
    d("q-6", "unsupported_claim", None),
    d("q-7", "conflicting_definitions", f"agent:{AGENT}"),
    d("q-8", "wrong_agent", f"agent:{AGENT}"),
    d("q-9", "wrong_query_in_agent", f"agent:{AGENT}"),
    d("q-10", "hidden_from_identity", f"metric_view:{MV}"),
    d("q-11", "benchmark_fix", "question:q-11"),
    d("q-12", "stale_context", "page:other"),
]


def test_wi_m2_21_misses_by_layer_count_context_by_sublayer_routing_agent_and_access():
    assert misses_by_layer(FIXTURE) == [
        {"layer": "context", "sublayer": "pages", "count": 2, "question_ids": ["q-1", "q-12"]},
        {"layer": "context", "sublayer": "metric_views", "count": 1, "question_ids": ["q-2"]},
        {"layer": "context", "sublayer": "comments", "count": 2, "question_ids": ["q-3", "q-4"]},
        {"layer": "context", "sublayer": "domains", "count": 1, "question_ids": ["q-5"]},
        {"layer": "context", "sublayer": None, "count": 2, "question_ids": ["q-6", "q-7"]},
        {"layer": "routing", "sublayer": None, "count": 1, "question_ids": ["q-8"]},
        {"layer": "agent", "sublayer": None, "count": 1, "question_ids": ["q-9"]},
        {"layer": "access", "sublayer": None, "count": 1, "question_ids": ["q-10"]},
    ]
    counted = {q for e in misses_by_layer(FIXTURE) for q in e["question_ids"]}
    assert "q-11" not in counted  # a Benchmark fix counts under no layer


def test_wi_m2_21_a_not_evaluable_question_has_no_row_and_counts_nowhere():
    assert misses_by_layer([]) == []


def test_wi_m2_21_the_layer_tables_are_the_contracts():
    contract = load_yaml(CONTRACT)
    assert layers.CATEGORY_LAYER == {c["id"]: c["layer"] for c in contract["categories"]}
    assert layers.LAYERS == tuple(contract["layers"])
    assert layers.CONTEXT_SUBLAYERS == tuple(contract["context_sublayers"])
    assert layers.SUBLAYER_BY_REF_KIND == contract["context_sublayer_by_ref_kind"]


def test_wi_m2_21_the_counts_equal_the_backends_misses_by_layer_on_the_same_fixture():
    from backend.services.genie_one_eval_results import misses_by_layer as backend_misses_by_layer

    rows = [x.to_row() for x in FIXTURE]
    backend = [c.model_dump() for c in backend_misses_by_layer(rows)]
    assert backend == misses_by_layer(FIXTURE)
    assert backend  # the fixture counts something on both sides
