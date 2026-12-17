"""Lane W20 (the lead's dev walk): the join evidence's source-table reads say why they failed.

On dev, a brief logged "a source table's keys unread (OSError)" once per source table, 16 times. OSError is every
Databricks SDK error (DatabricksError subclasses IOError), so the log never said whether the app's service principal
was refused the table, the table wasn't found, or the name read wasn't a table's. The read now names the SDK's error
class (a closed set, never the message), says it once per read with a count, and never asks Unity Catalog for a
source that isn't a three-part table name (a metric view's ``source`` may be a SQL query). Synthetic data only.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

from databricks.sdk.errors import NotFound, PermissionDenied

from genie_one_eval.generate import semantics_read as sr

SECRET = "kestrel.vanmeer@corp.example secret-token-7f3a"
VIEWS = {f"main.demo.mv_{n}": f"main.raw.src_{n}" for n in range(4)}


def _sp(sources: dict[str, str], refuse: dict[str, Exception]):
    calls: list[str] = []

    def get(full_name):
        calls.append(full_name)
        if full_name in sources:
            return SimpleNamespace(view_definition=f'version: 1.1\nsource: "{sources[full_name]}"\n', columns=[],
                                   table_constraints=None)
        if full_name in refuse:
            raise refuse[full_name]
        return SimpleNamespace(view_definition=None, columns=[SimpleNamespace(name="id", type_text="BIGINT")],
                               table_constraints=None)

    return SimpleNamespace(tables=SimpleNamespace(get=get), genie=None), calls


def _semantics(refs):
    return [SimpleNamespace(asset_ref=ref, kind="metric_view") for ref in refs]


def _resolution(refs):
    return {"assets": [{"ref": ref, "status": "ok", "kind": "metric_view"} for ref in refs]}


def test_w20_refused_source_tables_are_one_warning_naming_the_sdk_error_class_and_the_count(caplog):
    refuse = {VIEWS["main.demo.mv_0"]: PermissionDenied(SECRET), VIEWS["main.demo.mv_1"]: PermissionDenied(SECRET),
              VIEWS["main.demo.mv_2"]: NotFound(SECRET)}
    sp, _ = _sp(VIEWS, refuse)
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.generate.semantics_read"):
        joins = sr.read_join_inputs(sp, _resolution(VIEWS), _semantics(VIEWS))
    keys = [r.getMessage() for r in caplog.records if "keys unread" in r.getMessage()]
    assert keys == ["Genie One Eval join evidence: 3 of 4 source tables' keys unread (NotFound 1, PermissionDenied 2)"]
    assert set(joins.constraints) == {VIEWS["main.demo.mv_3"]}  # only the table read backs a key
    assert SECRET not in caplog.text


def test_w20_a_source_that_isnt_a_table_name_is_never_asked_for_and_is_named_as_such(caplog):
    sources = {"main.demo.mv_q": "SELECT * FROM main.raw.lines WHERE region = 'EMEA'",
               "main.demo.mv_bare": "lines",
               "main.demo.mv_quoted": "`main`.`raw`.`orders`"}
    sp, calls = _sp(sources, {})
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.generate.semantics_read"):
        joins = sr.read_join_inputs(sp, _resolution(sources), _semantics(sources))
    # a quoted three-part name is that table, read unquoted; a query or a bare name is never sent to tables.get
    assert [c for c in calls if c not in sources] == ["main.raw.orders"]
    assert joins.sources == {"main.demo.mv_quoted": "main.raw.orders"}
    messages = [r.getMessage() for r in caplog.records]
    assert "Genie One Eval join evidence: 2 metric views' source isn't a table name, so no key is read for it" in messages
    assert "WHERE" not in caplog.text and "lines" not in caplog.text


def test_w20_every_source_read_gives_no_warning(caplog):
    sp, _ = _sp(VIEWS, {})
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.generate.semantics_read"):
        joins = sr.read_join_inputs(sp, _resolution(VIEWS), _semantics(VIEWS))
    assert set(joins.constraints) == set(VIEWS.values())
    assert caplog.records == []
