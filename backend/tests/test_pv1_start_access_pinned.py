"""PV1 (the start's asking-group access check reads the pinned scope version): a scope saved as version 3 and not
resolved yet, its benchmark pinned to resolved version 2, and the asking group missing SELECT on a metric view of
version 2. The start refuses with version 2's GRANT (the run's pinned version), not with nothing. Synthetic names only."""

from __future__ import annotations

import json
from types import SimpleNamespace

from backend.routers import genie_one_eval as router
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture

SETTINGS = SimpleNamespace(configured=True, table=lambda name: f"cat.sch.{name}")
SCOPE = "persona-walk"  # a hyphenated scope ID: its key is persona_walk
REF = "main.genie_one_eval.benchmark_persona_walk__b3"  # benchmark version 3, generated from scope version 2
ASKING = "finance-askers"  # synthetic: the asking group a start picked
MV = "main.demo.mv_revenue"
AGENT = "a" * 32  # synthetic: a Genie space in the resolution
ASSETS = [{"kind": "metric_view", "ref": MV, "status": "ok"}, {"kind": "genie_agent", "ref": AGENT, "status": "ok"}]
RESOLVED_V2 = {"scope_version": 2, "assets": ASSETS}
# the asking group holds USE CATALOG and USE SCHEMA, but no SELECT on the metric view
READS = {ASKING: {("CATALOG", "main"): frozenset({"USE_CATALOG"}), ("SCHEMA", "main.demo"): frozenset({"USE_SCHEMA"}),
                  ("TABLE", MV): frozenset()}}


def _patch(monkeypatch, *, benchmark_items_version=2):
    """The scope's rows: the newest is version 3 and not resolved (no resolution); version 2 is resolved. The
    benchmark's items name scope version ``benchmark_items_version`` (None: the items name no scope version)."""
    monkeypatch.setattr(keys, "scope_holder", lambda settings, key: SCOPE if key == "persona_walk" else None)
    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: SimpleNamespace(version=3, resolution=None))
    monkeypatch.setattr(scopes, "version_row", lambda settings, scope_id, version: SimpleNamespace(
        version=version, resolution=RESOLVED_V2 if version == 2 else None))
    rows = [] if benchmark_items_version is None else [{"scope_version": benchmark_items_version}]
    monkeypatch.setattr(scopes.store, "_rows_or_empty", lambda settings, sql, params: (
        rows if "benchmark_items" in sql else []))
    monkeypatch.setattr(scopes, "_sp", lambda: None)
    monkeypatch.setattr(scopes, "_effective_reads", lambda sp, principal, refs, **kw: READS[principal])
    monkeypatch.setattr(scopes, "_visible_grants", lambda sp, refs, effective, **kw: {})
    monkeypatch.setattr(personas, "_rows", lambda settings, scope_id: [])


def test_pv1_the_start_refuses_with_the_pinned_versions_grant_not_the_newest_unresolved_row(monkeypatch):
    _patch(monkeypatch)
    response = router._asking_group_unreadable(SETTINGS, REF, [(ASKING, "gid", "chosen")])
    assert response is not None and response.status_code == 409
    body = json.loads(response.body)
    assert body["code"] == "asking_group_cannot_read" and body["scope_id"] == SCOPE
    assert body["unreadable"][0]["asset"] == MV
    grant = f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{ASKING}`;"
    assert body["unreadable"][0]["grant_sql"] == [grant]
    assert MV in body["detail"] and "GRANT" not in body["detail"]  # lane GR3 (api 1.214): the SQL is in the lists
    # the run grants name version 2 (the pinned version): the Genie Agent share's ID is the one for version 2
    assert [g["sql"] for g in body["run_grants"] if g["kind"] == "sql"] == [grant]
    assert [g["id"] for g in body["run_grants"] if g["kind"] == "genie_agent_share"] == [scopes.share_id(SCOPE, 2, AGENT)]


def test_pv1_a_benchmark_whose_items_name_no_scope_version_refuses_nothing(monkeypatch):
    # no scope version to read: the start can't tell, so it goes ahead (never a refusal on a guess)
    _patch(monkeypatch, benchmark_items_version=None)
    assert router._asking_group_unreadable(SETTINGS, REF, [(ASKING, "gid", "chosen")]) is None
