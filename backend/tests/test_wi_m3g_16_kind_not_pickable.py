""" (scope 1.33 kind_not_pickable): a new definition names domains and Unity
Catalog securables only. A create or save whose assets entry is a genie_agent or dashboard is refused, naming the entry.
A stored definition that names one stays readable and resolvable: it is never refused on read.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from backend.models import ScopeDefinitionInput
from backend.services import genie_one_eval_scopes as scopes
from genie_one_eval.contracts import scope as scope_contract

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def _body(*assets):
    return ScopeDefinitionInput.model_validate({
        "name": "S8", "domains": [], "assets": list(assets), "excludes": [], "personas": [], "owners": [],
        "rubric_items": [], "user_timezone": None, "asset_cap": 50,
    })


@pytest.mark.parametrize("kind", ["genie_agent", "dashboard"])
def test_wi_m3g_16_6_a_new_definition_naming_an_agent_or_dashboard_is_refused_naming_the_entry(kind):
    body = _body({"kind": "table", "ref": "main.fin.sales"}, {"kind": kind, "ref": "entity-1"})
    with pytest.raises(scopes.ScopeRefused) as refused:
        scopes._definition("scope-s8", 1, body, scopes.DEFAULT_COST_CAP, "caller", NOW)
    assert refused.value.code == "kind_not_pickable"
    assert refused.value.status == 422
    assert "assets[1]" in refused.value.detail


def test_wi_m3g_16_6_a_new_definition_of_securables_and_domains_is_accepted():
    body = _body({"kind": "catalog", "ref": "main"}, {"kind": "table", "ref": "main.fin.sales"},
                 {"kind": "metric_view", "ref": "main.fin.mv_revenue"})
    doc = scopes._definition("scope-s8", 1, body, scopes.DEFAULT_COST_CAP, "caller", NOW)
    assert [a["kind"] for a in doc["assets"]] == ["catalog", "table", "metric_view"]


def test_wi_m3g_16_6_a_stored_definition_naming_an_agent_stays_readable_and_resolvable():
    # the stored row is read through the contract's parser, never through the save refusal
    stored = {"schema_version": 1, "scope_id": "scope-s8", "version": 1, "name": "S8", "domains": [],
              "assets": [{"kind": "genie_agent", "ref": "entity-1"}, {"kind": "table", "ref": "main.fin.sales"}],
              "excludes": [], "personas": [], "owners": [], "rubric_items": [], "user_timezone": None,
              "asset_cap": 50, "cost_cap": {"asks": None, "model_calls": None}, "created_by": "caller",
              "created_at": "2026-12-01T09:00:00Z"}
    parsed = scope_contract.parse_scope_definition(stored)
    assert [a.kind for a in parsed.assets] == ["genie_agent", "table"]


# --- D6: a stored agent or dashboard entry is removed on save, with a notice, never refused ----

class _Reader:
    """The caller's reader: agents and dashboards keyed by ID, each with the tables it reads."""

    def __init__(self, agents, dashboards):
        self.agents, self.dashboards = agents, dashboards

    def agent(self, agent_id, *, statements=True):
        from genie_one_eval.generate.scope import AgentRead

        return AgentRead(assets=tuple(("table", t) for t in self.agents[agent_id]))

    def dashboard(self, dashboard_id):
        from genie_one_eval.generate.scope import DashboardRead

        return DashboardRead(tables=tuple(self.dashboards[dashboard_id]))


def _stored_row(assets, resolved_tables):
    definition = {"schema_version": 1, "scope_id": "scope-s8", "version": 1, "name": "S8", "domains": [],
                  "assets": assets, "excludes": [], "personas": [], "owners": [], "rubric_items": [],
                  "user_timezone": None, "asset_cap": 50, "cost_cap": {"asks": None, "model_calls": None},
                  "created_by": "caller", "created_at": "2026-12-01T09:00:00Z"}
    resolution = {"assets": [{"ref": t, "kind": "table", "status": "ok", "included_because": []}
                             for t in resolved_tables], "excluded": [], "error": None}
    return scopes.ScopeRow("scope-s8", 1, definition, resolution, None, None, "caller", NOW)


def _save(monkeypatch, row, body, reader, agents=(), dashboards=(), listing_error=False, snapshot=()):
    """``agents`` and ``dashboards`` are the caller's own listings (the caller's token): (ref, display name) pairs.
    ``snapshot`` is the identity snapshot's dashboards, which a notice must never name (the caller may not open them).
    ``listing_error`` makes the caller's listing raise, so no name can be read."""
    saved = []

    def caller_listing(client, kind, needle, limit):
        if listing_error:
            raise RuntimeError("listing unavailable")
        pairs = agents if kind == "genie_agent" else dashboards
        return [scopes.ScopeAssetOption(kind=kind, ref=ref, name=name) for ref, name in pairs]

    monkeypatch.setattr(scopes, "latest_row", lambda settings, scope_id: row)
    monkeypatch.setattr(scopes, "_insert", lambda settings, new_row, *, first: saved.append(new_row))
    monkeypatch.setattr(scopes, "_caller_reader", lambda: reader)
    monkeypatch.setattr(scopes, "_user_client", lambda: object())
    monkeypatch.setattr(scopes, "bounded_read_client", lambda client: client)
    monkeypatch.setattr(scopes, "_user_assets", caller_listing)
    monkeypatch.setattr(scopes, "_snapshot_dashboards", lambda settings, needle, limit: [
        scopes.ScopeAssetOption(kind="dashboard", ref=ref, name=name) for ref, name in snapshot])
    ref = scopes.save_scope(object(), "scope-s8", body, "caller", True)
    return ref, saved


def test_wi_m3g_16_d6_a_stored_agent_entry_is_removed_on_save_and_said_to_be_found(monkeypatch):
    row = _stored_row([{"kind": "genie_agent", "ref": "agent-1"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "genie_agent", "ref": "agent-1"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, saved = _save(monkeypatch, row, body, _Reader({"agent-1": ["main.fin.sales"]}, {}),
                       agents=[("agent-1", "Sales Agent")])  # never refused
    assert ref.version == 2 and ref.notices == ["Sales Agent is now found from the tables it reads"]
    assert [a["kind"] for a in saved[0].definition["assets"]] == ["table"]


def test_wi_m3g_16_d6_a_stored_dashboard_that_reads_no_scope_table_leaves_the_scope(monkeypatch):
    row = _stored_row([{"kind": "dashboard", "ref": "dash-1"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "dashboard", "ref": "dash-1"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, saved = _save(monkeypatch, row, body, _Reader({}, {"dash-1": ["main.hr.roster"]}),
                       dashboards=[("dash-1", "Ops Dashboard")])
    assert ref.notices == ["Ops Dashboard reads no table in this scope, so it leaves the scope"]
    assert [a["kind"] for a in saved[0].definition["assets"]] == ["table"]


def test_wi_m3g_16_d6_kind_not_pickable_still_refuses_a_new_entry_naming_one():
    # D6 replaces the refusal on save only; a NEW entry naming an agent is still refused
    with pytest.raises(scopes.ScopeRefused) as refused:
        scopes._definition("scope-s8", 1, _body({"kind": "genie_agent", "ref": "agent-1"}),
                           scopes.DEFAULT_COST_CAP, "caller", NOW)
    assert refused.value.code == "kind_not_pickable"


def test_wi_m3g_16_d6_a_notice_names_the_agent_and_dashboard_and_never_carries_their_ids(monkeypatch):
    # the notice carries the display name from the caller's listing, never the space_id or dashboard_id (api 1.84a)
    row = _stored_row([{"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "dashboard", "ref": "dash-9c1e"},
                       {"kind": "table", "ref": "main.fin.sales"}], ["main.fin.sales"])
    body = _body({"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "dashboard", "ref": "dash-9c1e"},
                 {"kind": "table", "ref": "main.fin.sales"})
    reader = _Reader({"space-7f3a": ["main.fin.sales"]}, {"dash-9c1e": ["main.hr.roster"]})
    ref, _ = _save(monkeypatch, row, body, reader, agents=[("space-7f3a", "Sales Agent")],
                   dashboards=[("dash-9c1e", "Ops Dashboard")])
    assert ref.notices == ["Sales Agent is now found from the tables it reads",
                           "Ops Dashboard reads no table in this scope, so it leaves the scope"]
    assert not any("space-7f3a" in n or "dash-9c1e" in n for n in ref.notices)


def test_wi_m3g_16_d6_an_agent_the_caller_cannot_open_is_named_you_cant_open(monkeypatch):
    # not in the caller's listing: its name can't be read, so the notice says so instead of showing an ID
    row = _stored_row([{"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, _ = _save(monkeypatch, row, body, _Reader({}, {}), agents=[])
    assert ref.notices == ["A Genie Agent you can't open reads no table in this scope, so it leaves the scope"]
    assert "space-7f3a" not in ref.notices[0]


def test_wi_m3g_16_d6_a_dashboard_the_caller_cannot_open_is_named_you_cant_open(monkeypatch):
    # not in the identity snapshot: its name can't be read, so the notice says "A dashboard you can't open"
    row = _stored_row([{"kind": "dashboard", "ref": "dash-9c1e"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "dashboard", "ref": "dash-9c1e"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, _ = _save(monkeypatch, row, body, _Reader({}, {"dash-9c1e": ["main.fin.sales"]}), dashboards=[])
    assert ref.notices == ["A dashboard you can't open is now found from the tables it reads"]
    assert "dash-9c1e" not in ref.notices[0]


def test_wi_m3g_16_d6_a_dashboard_in_the_snapshot_but_not_readable_by_the_caller_is_never_named(monkeypatch):
    # the identity snapshot knows the dashboard's name, but the caller's own listing doesn't show it: never named
    row = _stored_row([{"kind": "dashboard", "ref": "dash-9c1e"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "dashboard", "ref": "dash-9c1e"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, _ = _save(monkeypatch, row, body, _Reader({}, {"dash-9c1e": ["main.hr.roster"]}),
                   dashboards=[], snapshot=[("dash-9c1e", "Ops Dashboard")])
    assert ref.notices == ["A dashboard you can't open reads no table in this scope, so it leaves the scope"]
    assert not any("Ops Dashboard" in n or "dash-9c1e" in n for n in ref.notices)


def test_wi_m3g_16_d6_an_unreadable_listing_gives_the_you_cant_open_wording(monkeypatch):
    # the caller's agent listing raises: every agent's name is unread, so each says "you can't open"
    row = _stored_row([{"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "table", "ref": "main.fin.sales"}],
                      ["main.fin.sales"])
    body = _body({"kind": "genie_agent", "ref": "space-7f3a"}, {"kind": "table", "ref": "main.fin.sales"})
    ref, _ = _save(monkeypatch, row, body, _Reader({"space-7f3a": ["main.fin.sales"]}, {}), listing_error=True)
    assert ref.notices == ["A Genie Agent you can't open is now found from the tables it reads"]
