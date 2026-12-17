"""AC-WI-M3G-22.3 at the resolver: a candidate Genie Agent whose tag read fails is excluded with tags_unreadable, the
user can open it; it is never read as untagged. And every page of an entity's tag assignments is read to the end.
Fakes: the app service principal's entity tag reads and the user's open checks, as the resolver calls them."""

from datetime import datetime, timezone

import pytest
from types import SimpleNamespace

from genie_one_eval.generate.scope import AgentRead, _entity_tag_rows, resolve

NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
AGENT = "0123456789abcdef0123456789abcdef"
FINANCE = {"domain_id": None, "tag_key": "finance", "name": "Finance"}


class Sp:
    """Table tags readable and empty; entity tags by entity ID; ``fail`` raises."""

    def __init__(self, entity=None, fail=()):
        self.entity = entity or {}
        self.fail = set(fail)

    def table_tags(self):
        return []

    def container_tags(self):
        return []

    def entity_tags(self, entity_type, entity_id):
        if entity_id in self.fail:
            raise OSError("tag read refused")
        return self.entity.get(entity_id, [])

    def asset(self, ref):
        raise OSError("no asset read in this fake")

    def list_assets(self, catalog, schema):
        return []

    def use_30d(self, refs):
        return {}


class User:
    def agent(self, agent_id, *, statements=True):
        return AgentRead(assets=(("table", "main.demo.orders"),))

    def dashboard(self, dashboard_id):
        raise PermissionError("not used")


class Api:
    """The SDK's workspace_entity_tag_assignments: list_tag_assignments yields every item across its pages."""

    def __init__(self, items):
        self.items = items
        self.calls = []

    def list_tag_assignments(self, entity_type, entity_id):
        self.calls.append((entity_type, entity_id))
        yield from self.items


def definition(**changes):
    doc = {"schema_version": 1, "scope_id": "finance-revenue", "version": 1, "name": "Finance revenue",
           "domains": [FINANCE], "assets": [], "excludes": [], "asset_cap": 500}
    doc.update(changes)
    return doc


def test_wi_m3g_22_3_a_failed_entity_tag_read_is_excluded_with_its_reason_never_untagged():
    out = resolve(definition(), Sp(fail={AGENT}), User(), now=NOW, candidates={"genie_agent": [AGENT]})
    assert {"kind": "genie_agent", "ref": AGENT, "reason": "tags_unreadable"} in out.resolution["excluded"]
    assert AGENT not in [a["ref"] for a in out.resolution["assets"]]


def test_wi_m3g_22_3_every_tag_assignment_the_sdk_lists_is_read():
    api = Api([SimpleNamespace(tag_key="other", tag_value=None), SimpleNamespace(tag_key="finance", tag_value=None)])
    rows = _entity_tag_rows(api, "geniespaces", AGENT)
    assert [r["tag_key"] for r in rows] == ["other", "finance"]
    assert api.calls == [("geniespaces", AGENT)]


def test_wi_m3g_22_3_a_tag_assignment_off_the_shape_is_unreadable_not_partial():
    api = Api([SimpleNamespace(tag_key="finance", tag_value=None), SimpleNamespace(tag_key=None, tag_value=None)])
    with pytest.raises(OSError):
        _entity_tag_rows(api, "dashboards", AGENT)
