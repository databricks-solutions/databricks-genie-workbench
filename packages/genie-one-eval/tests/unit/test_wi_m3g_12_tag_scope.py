"""The certification tags are read for the run's cited assets only, one read per grade run.

The tag reader's one statement is filtered to exactly the (catalog, schema, table) the run's observations cite,
with the names bound as parameters; an uncited asset never appears in it; a failed read stays failed; a lookup
outside the read set raises. Synthetic data only: the executor is a recorder, nothing reaches a workspace."""

from __future__ import annotations

import pytest

from genie_one_eval.scorers.context import TableTagReader
from genie_one_eval.scorers.sources import certification_assets, source_certified
from genie_one_eval.store.sql import SqlError, SqlResult

from .test_wi_m3g_12_route_source import MV, TBL, cite, obs, path


class Executor:
    """Records each statement with its parameters and answers the tag rows of ``rows`` (every row given)."""

    def __init__(self, rows=(), error=None, incomplete=None):
        self.rows = list(rows)
        self.error = error
        self.incomplete = incomplete
        self.calls: list[tuple[str, list]] = []

    def execute(self, sql, params=()):
        self.calls.append((sql, list(params)))
        if self.error is not None:
            raise self.error
        columns = [{"name": n, "type_text": "STRING"} for n in
                   ("catalog_name", "schema_name", "table_name", "tag_name", "tag_value")]
        return SqlResult(columns=columns, rows=[list(r) for r in self.rows], incomplete=self.incomplete)


def _tag_row(full_name: str, tag: str, value: str) -> list[str]:
    catalog, schema, table = full_name.split(".")
    return [catalog, schema, table, tag, value]


def _params(call) -> dict:
    return {p.name: p.value for p in call[1]}


def _all_text(calls) -> str:
    return " ".join(sql + " " + " ".join(str(p.value) for p in params) for sql, params in calls)


def test_wi_m3g_12_the_read_is_filtered_to_the_cited_assets_with_parameters():
    ex = Executor([_tag_row(MV, "system.certification_status", "certified")])
    reader = TableTagReader(ex, [MV])
    assert list(reader.tag_rows(MV)) == [("system.certification_status", "certified")]
    (call,) = ex.calls
    sql = call[0]
    assert " WHERE " in sql and sql.startswith("SELECT catalog_name, schema_name, table_name, tag_name, tag_value FROM ")
    assert sql.count(":") >= 3  # named parameters
    for part in MV.split("."):
        assert part not in sql, "a name is interpolated into the statement, not bound as a parameter"
    assert sorted(_params(call).values()) == sorted(MV.split("."))


def test_wi_m3g_12_an_uncited_asset_is_never_in_the_read():
    ex = Executor()
    reader = TableTagReader(ex, [MV])
    reader.tag_rows(MV)
    assert len(ex.calls) == 1
    text = _all_text(ex.calls).casefold()
    assert "orders" not in text and "archive" not in text and "orders_archive" not in text
    assert all(value.casefold() != "orders" for value in _params(ex.calls[0]).values())


def test_wi_m3g_12_one_read_per_run_for_every_lookup_of_the_cited_assets():
    ex = Executor([_tag_row(MV, "system.certification_status", "certified"),
                   _tag_row(TBL, "system.certification_status", "deprecated")])
    reader = TableTagReader(ex, [MV, TBL])
    assert list(reader.tag_rows(MV)) == [("system.certification_status", "certified")]
    assert list(reader.tag_rows("`MAIN`.`finance`.`ORDERS`")) == [("system.certification_status", "deprecated")]
    assert list(reader.tag_rows(TBL)) == [("system.certification_status", "deprecated")]
    assert len(ex.calls) == 1


def test_wi_m3g_12_a_failed_read_stays_failed_on_every_lookup():
    refused = Executor(error=SqlError("permission denied", access_denied=True))
    reader = TableTagReader(refused, [MV])
    for _ in range(2):
        with pytest.raises(OSError):
            reader.tag_rows(MV)
    assert len(refused.calls) == 1

    gap = Executor(incomplete="truncated")
    partial = TableTagReader(gap, [MV])
    for _ in range(2):
        with pytest.raises(OSError):
            partial.tag_rows(MV)
    assert len(gap.calls) == 1


def test_wi_m3g_12_a_lookup_outside_the_read_set_raises_and_is_never_no_tags():
    ex = Executor([_tag_row(MV, "system.certification_status", "certified")])
    reader = TableTagReader(ex, [MV])
    with pytest.raises(LookupError):
        reader.tag_rows(TBL)
    assert list(reader.tag_rows(MV)) == [("system.certification_status", "certified")]


def test_wi_m3g_12_no_cited_assets_means_no_read_and_no_lookup_can_read_as_untagged():
    ex = Executor()
    reader = TableTagReader(ex, [])
    assert ex.calls == []
    with pytest.raises(LookupError):
        reader.tag_rows(MV)


def test_wi_m3g_12_the_read_set_is_the_cited_assets_the_checks_look_up():
    cited = obs([cite("table_or_metric_view", MV), cite("agent", "0123456789abcdef0123456789abcdef")],
                path(("sql_table", f"table:{TBL}"), ("citation", f"table_or_metric_view:{MV}")), repeat=1)
    unread = obs([cite("table_or_metric_view", f"`{MV.replace('.', '`.`')}`")], path(("citation", f"table_or_metric_view:{MV}")),
                 repeat=2)
    assert certification_assets([cited, unread]) == [MV]
    # the checks' own lookups are inside the set, by construction: each one is the cited assets of its observation
    ex = Executor([_tag_row(MV, "system.certification_status", "certified")])
    reader = TableTagReader(ex, certification_assets([cited, unread]))
    assert source_certified(cited, reader).outcome == "pass"
    assert source_certified(unread, reader).outcome == "pass"
    assert len(ex.calls) == 1


# --- r2 (the run's one tag read covers every asset on the run map, cited and expected) -----


def _question(*expected: str):
    from genie_one_eval.contracts.question_set import Question

    return Question(id="q-r2", question="Synthetic question?",
                    expected_sources=[{"kind": "table_or_metric_view", "ref": ref} for ref in expected])


def test_wi_r2_the_read_set_adds_the_map_names_to_the_cited_ones():
    from genie_one_eval.map.graph import data_asset_names

    cited = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")), repeat=1)
    names = data_asset_names([_question(TBL)], [cited])
    assert [n.casefold() for n in certification_assets([cited], names)] == sorted([MV.casefold(), TBL.casefold()])
    assert certification_assets([cited]) == [MV]  # no map names: the cited set, as before


def test_wi_r2_an_expected_only_asset_is_read_in_the_same_one_read_and_never_judged():
    from types import SimpleNamespace

    from genie_one_eval.map.graph import data_asset_names
    from genie_one_eval.scorers.sources import deprecated_cited_run

    cited = obs([cite("table_or_metric_view", MV)], path(("citation", f"table_or_metric_view:{MV}")), repeat=1)
    ex = Executor([_tag_row(MV, "system.certification_status", "certified"),
                   _tag_row(TBL, "system.certification_status", "deprecated")])
    reader = TableTagReader(ex, certification_assets([cited], data_asset_names([_question(TBL)], [cited])))
    assert source_certified(cited, reader).outcome == "pass"
    ctx = SimpleNamespace(tags=reader, metadata=None)
    (row,) = deprecated_cited_run(_question(TBL), [cited], ctx)
    assert row.outcome == "pass"  # the expected deprecated asset is not a cited one: no deprecated_cited fail
    assert len(ex.calls) == 1
