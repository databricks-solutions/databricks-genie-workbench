""" (scope 1.33, the reverse reach): the backend's candidates and their reads.

 the candidates are read for every scope, not only one with a domain: the reverse reach needs them for a catalog-only
scope too. a candidate Genie Agent's serialized-space read is cached with the scope version (and the caller, since
what a caller can see is the caller's): one read per candidate per resolve, and a new version reads again.
"""

from __future__ import annotations

import pytest

from genie_one_eval.generate.scope import AgentRead

from backend.services import genie_one_eval_scopes as scopes


def test_wi_m3g_22_11_the_candidates_are_read_for_a_catalog_only_scope_too(monkeypatch):
    # the gate is not the domain: a scope with no domain still reads the agents it could reach tables through
    calls = []
    marker = {"genie_agent": ["agent-1"], "dashboard": []}

    def fake_domain_candidates(settings):
        calls.append(settings)
        return marker

    monkeypatch.setattr(scopes, "_domain_candidates", fake_domain_candidates)
    assert scopes._resolve_candidates("settings") == marker
    assert calls == ["settings"]


class _Inner:
    """A user reader that counts its reads; an agent with ID ``broken`` fails."""

    def __init__(self):
        self.reads = []

    def agent(self, agent_id, *, statements=True):
        self.reads.append((agent_id, statements))
        if agent_id == "broken":
            raise PermissionError(agent_id)
        return AgentRead(assets=(("table", "main.fin.sales"),))

    def dashboard(self, dashboard_id):
        self.reads.append(("dashboard", dashboard_id))
        return "dash"


@pytest.fixture(autouse=True)
def _empty_cache():
    scopes._REACH.clear()
    yield
    scopes._REACH.clear()


def test_wi_m3g_22_11_an_agent_is_read_once_per_scope_version_and_caller():
    inner = _Inner()
    first = scopes._cached_reach(inner, caller="alice", scope_id="s8", version=3)
    first.agent("agent-1", statements=False)
    first.agent("agent-1", statements=False)  # the same resolve: served from the cache
    assert inner.reads == [("agent-1", False)]

    scopes._cached_reach(inner, caller="alice", scope_id="s8", version=4).agent("agent-1", statements=False)
    assert inner.reads[-1] == ("agent-1", False)  # a new version reads again

    scopes._cached_reach(inner, caller="bob", scope_id="s8", version=4).agent("agent-1", statements=False)
    assert inner.reads[-1] == ("agent-1", False)  # another caller's visibility is their own read


def test_wi_m3g_22_11_a_statements_read_is_cached_by_its_shape_and_a_failed_read_is_never_cached():
    # the found agent's own statements are read once per version too (scope 1.33, its curated statements are a definition
    # source), keyed by the read's shape; a failed read is retried, never served from the cache
    inner = _Inner()
    reach = scopes._cached_reach(inner, caller="alice", scope_id="s8", version=3)
    reach.agent("agent-1", statements=True)
    reach.agent("agent-1", statements=True)
    reach.agent("agent-1", statements=False)
    assert inner.reads == [("agent-1", True), ("agent-1", False)]
    with pytest.raises(PermissionError):
        reach.agent("broken", statements=False)
    with pytest.raises(PermissionError):
        reach.agent("broken", statements=False)
    assert inner.reads.count(("broken", False)) == 2  # a failure is retried, never served from the cache


def test_wi_m3g_22_11_dashboards_pass_through_unchanged():
    inner = _Inner()
    assert scopes._cached_reach(inner, caller="alice", scope_id="s8", version=3).dashboard("dash-1") == "dash"
