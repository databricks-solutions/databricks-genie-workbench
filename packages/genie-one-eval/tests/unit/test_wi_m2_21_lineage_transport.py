"""read_lineage review r1: a lineage read the transport didn't return whole is lineage_unread, through
the production chain run_phase("grade") -> services_from_workspace's SqlLineage -> SchemaGuard ->
StatementExecutionExecutor -> the workspace's Statement Execution API. The executor records why
a result isn't shown complete before it discards the manifest and chunk metadata (store/sql.py
_incomplete). The system-table reader refuses such a result, so the path records lineage_unread
rather than certifying the one row it kept.

The reviewer's three cases: manifest.truncated true; two rows declared, one returned; and an
advertised later chunk that brings no data."""

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.observation import Citation, Observation, QueryItem
from genie_one_eval.map.lineage import _LINEAGE_SQL
from genie_one_eval.map.path import LINEAGE_UNREAD
from genie_one_eval.pipeline import run_phase
from genie_one_eval.store.sql import SqlResult

from .test_s004_wiring import AGENT, RUN_1, T0, _prepared, _stored, _workspace

LINEAGE_ROW = ["st-1", "main.finance.orders", "2026-10-01T12:00:25Z"]
LINEAGE_COLUMNS = [{"name": "statement_id", "type_text": "STRING"}, {"name": "source_table_full_name", "type_text": "STRING"},
                   {"name": "event_time", "type_text": "TIMESTAMP"}]


def _observation() -> Observation:
    """q13, repeat 1, completed, its SQL ran as statement st-1."""
    return Observation(
        run_id=RUN_1, question_id="q13", repeat=1, identity="app", status="completed", asked_at=T0,
        completed_at=T0, polls=2, final_answer="SNA to SFO.", conversation_id="0000000000000000000000000000c001",
        citations=[Citation(kind="agent", ref=AGENT, label="Agent", url=f"https://workspace.example.com/genie/rooms/{AGENT}")],
        query_items=[QueryItem(item_id="i1", sql="SELECT 1", source="mcp", statement_id="st-1")],
    )


def _graded(distort=None):
    """Prepare, store the observation, distort the lineage statement's response, grade: the stored
    observation's sql_table refs and path_reasons."""
    w = _workspace()
    config, s = _prepared(w)
    w.engine.register_query(_LINEAGE_SQL.format(ids=":id0"), SqlResult(LINEAGE_COLUMNS, [list(LINEAGE_ROW)]))
    api = w.statement_execution
    real = api.execute_statement

    def execute_statement(*, statement, **kw):
        resp = real(statement=statement, **kw)
        if "system.access.table_lineage" in statement and distort is not None:
            distort(api, resp)
        return resp

    api.execute_statement = execute_statement
    s.store.upsert_observation(_observation(), created_at=T0)
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    return [e.ref for e in stored.path if e.kind == "sql_table"], stored.path_reasons


def _truncated(api, resp):
    resp.manifest.truncated = True


def _short(api, resp):
    resp.manifest.total_row_count = 2  # two declared, one returned


def _empty_chunk(api, resp):
    # A second chunk advertised, and it brings nothing. The declared count still matches what arrived
    # So only the chunk rule can tell.
    resp.manifest.total_chunk_count = 2
    api.get_statement_result_chunk_n = lambda statement_id, chunk_index: SimpleNamespace(data_array=None)


def test_wi_m2_21_a_whole_lineage_read_through_the_transport_is_read():  # the control
    refs, reasons = _graded()
    assert refs == ["table:main.finance.orders"] and reasons is None


@pytest.mark.parametrize("distort", [_truncated, _short, _empty_chunk], ids=["truncated", "short", "empty-chunk"])
def test_wi_m2_21_a_lineage_read_the_transport_didnt_return_whole_is_unread(distort):
    refs, reasons = _graded(distort)
    assert reasons == [LINEAGE_UNREAD], (distort.__name__, reasons)
    assert refs == []  # nothing from a partial read is certified as the path


def _initial_chunk_empty(api, resp):
    """read_lineage review r2: two chunks advertised, the initial (inline) one with no data, a declared
    count of 1, and the one row from the later chunk."""
    resp.manifest.total_chunk_count = 2
    resp.manifest.total_row_count = 1
    row = resp.result.data_array[0]
    resp.result.data_array = None
    api.get_statement_result_chunk_n = lambda statement_id, chunk_index: SimpleNamespace(data_array=[row])


def test_wi_m2_21_an_empty_initial_chunk_is_unread_though_the_count_matches():
    refs, reasons = _graded(_initial_chunk_empty)
    assert reasons == [LINEAGE_UNREAD] and refs == []


# --- the executor's chunk rule, on the real StatementExecutionExecutor --------------------------


def _executor(w):
    from genie_one_eval.store.sql import StatementExecutionExecutor

    return StatementExecutionExecutor(w, "wh", sleep=lambda s: None)


def _with_manifest(change, fetched=None):
    """A one-row query through the fake workspace, its response changed by ``change``; a fetched
    later chunk brings ``fetched``."""
    w = _workspace()
    w.engine.register_query("SELECT 1 AS x", SqlResult([{"name": "x", "type_text": "INT"}], [["1"]]))
    api = w.statement_execution
    real = api.execute_statement
    api.get_statement_result_chunk_n = lambda statement_id, chunk_index: SimpleNamespace(data_array=fetched)

    def execute_statement(*, statement, **kw):
        resp = real(statement=statement, **kw)
        change(api, resp)
        return resp

    api.execute_statement = execute_statement
    return _executor(w).execute("SELECT 1 AS x")


def test_wi_m2_21_a_zero_row_result_stated_with_no_chunk_is_complete():  # the zero-row control
    """The manifest states it: total_row_count 0, total_chunk_count 0, no chunk listed, no data."""
    w = _workspace()
    w.engine.register_query("SELECT 1 AS x WHERE false", SqlResult([{"name": "x", "type_text": "INT"}], []))
    result = _executor(w).execute("SELECT 1 AS x WHERE false")
    assert (result.rows, result.incomplete) == ([], None)


def _chunk(index, rows):
    from databricks.sdk.service.sql import BaseChunkInfo

    return BaseChunkInfo(chunk_index=index, row_count=rows)


@pytest.mark.parametrize("change", [
    lambda api, r: setattr(r.manifest, "total_row_count", 0) or setattr(r.manifest, "total_chunk_count", 1)
    or setattr(r.result, "data_array", None),  # zero rows declared, one chunk advertised with nothing
    lambda api, r: setattr(r.manifest, "total_chunk_count", 0),  # rows no chunk advertised
    lambda api, r: setattr(r.manifest, "total_chunk_count", None),  # no declared chunk count
    lambda api, r: setattr(r.manifest, "chunks", [_chunk(0, 2)]),  # a listed chunk's count differs
], ids=["zero-declared-chunk-empty", "rows-unadvertised", "no-chunk-count", "chunk-count-differs"])
def test_wi_m2_21_a_chunk_the_manifest_advertises_must_arrive_whole(change):
    result = _with_manifest(change)
    assert result.incomplete is not None, result


def _skips_0(api, r):
    """The list names only chunk 1 (which brings the one row): chunk 0 is skipped, nothing else is off."""
    r.manifest.chunks = [_chunk(1, 1)]


def _lists_more(api, r):
    """Two chunks listed (each brings a row, two rows declared), one chunk declared."""
    r.manifest.chunks = [_chunk(0, 1), _chunk(1, 1)]
    r.manifest.total_row_count = 2


@pytest.mark.parametrize("change", [_skips_0, _lists_more], ids=["list-skips-0", "list-vs-declared"])
def test_wi_m2_21_a_chunk_list_that_isnt_0_to_n_minus_1_of_the_declared_count_is_incomplete(change):
    result = _with_manifest(change, fetched=[["2"]])
    assert result.incomplete == "the chunk list doesn't match the declared chunk count", result


def test_wi_m2_21_a_listed_chunk_that_matches_is_complete():  # the chunk list's control
    result = _with_manifest(lambda api, r: setattr(r.manifest, "chunks", [_chunk(0, 1)]))
    assert (result.rows, result.incomplete) == ([["1"]], None)


@pytest.mark.parametrize("field", ["truncated", "total_row_count"])
def test_wi_m2_21_a_manifest_that_doesnt_state_completeness_is_unread(field):
    """An absent flag or count is unknown, never complete."""
    def absent(api, resp):
        setattr(resp.manifest, field, None)

    refs, reasons = _graded(absent)
    assert reasons == [LINEAGE_UNREAD] and refs == []
