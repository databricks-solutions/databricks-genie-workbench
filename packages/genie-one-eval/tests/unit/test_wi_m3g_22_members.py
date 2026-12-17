"""AC-WI-M3G-22.2 at the resolver: a domain's members are the catalogs, schemas, tables and metric views tagged with its
tag key. A table inherits its schema's or catalog's tag. Each asset is listed once, with the level its tag came from
(scope 1.28 ``included_because[].level``: catalog, schema, table, entity). A tag read that fails, or a tagged catalog or
schema that can't be listed, has its own reason: never read as untagged or empty.

Fakes: the app service principal's table tags, catalog and schema tags (information_schema), listings and entity
tags, and the user's open checks. Synthetic names only."""

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts import scope as contract
from genie_one_eval.generate.scope import AgentRead, AssetMeta, SqlContainerTagReader, resolve
from genie_one_eval.store.sql import SqlError, SqlResult

NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
FINANCE = {"domain_id": None, "tag_key": "finance", "name": "Finance"}
AGENT = "0123456789abcdef0123456789abcdef"


def _meta(ref, kind="table"):
    return AssetMeta(ref, kind, None)


LISTINGS = {
    "fin_cat": [_meta("fin_cat.ledger.journal"), _meta("fin_cat.ledger.mv_close", "metric_view")],
    "shared.revenue": [_meta("shared.revenue.invoices"), _meta("shared.revenue.v_daily", "view")],
    "fin_cat.ledger": [_meta("fin_cat.ledger.journal"), _meta("fin_cat.ledger.mv_close", "metric_view")],
}


def _table_tag(ref, name="finance"):
    catalog, schema, table = ref.split(".")
    return {"catalog_name": catalog, "schema_name": schema, "table_name": table, "tag_name": name, "tag_value": None}


class Sp:
    """``tags``: table tag rows; ``containers``: catalog and schema tag rows; ``fail``: method names that raise;
    ``deny``: listing keys that raise."""

    def __init__(self, tags=(), containers=(), fail=(), deny=(), entity=None):
        self.tags, self.containers = list(tags), list(containers)
        self.fail, self.deny, self.entity = set(fail), set(deny), entity or {}
        self.listed = []

    def table_tags(self):
        if "table_tags" in self.fail:
            raise OSError("table tags failed")
        return list(self.tags)

    def container_tags(self):
        if "container_tags" in self.fail:
            raise PermissionError("container tags refused")
        return list(self.containers)

    def entity_tags(self, entity_type, entity_id):
        return self.entity.get(entity_id, [])

    def asset(self, ref):
        for metas in LISTINGS.values():
            for m in metas:
                if m.ref == ref:
                    return m
        return _meta(ref)

    def list_assets(self, catalog, schema):
        key = catalog if schema is None else f"{catalog}.{schema}"
        self.listed.append(key)
        if key in self.deny or key not in LISTINGS:
            raise PermissionError(key)
        return list(LISTINGS[key])

    def use_30d(self, refs):
        return {}


class User:
    def agent(self, agent_id, *, statements=True):
        return AgentRead(assets=(("table", "shared.revenue.invoices"),))

    def dashboard(self, dashboard_id):
        raise PermissionError("not used")


def definition(**changes):
    doc = {"schema_version": 1, "scope_id": "finance-revenue", "version": 1, "name": "Finance revenue",
           "domains": [FINANCE], "assets": [], "excludes": [], "asset_cap": 500}
    doc.update(changes)
    return doc


def _domain_reasons(resolved):
    return {a["ref"]: [w for w in a["included_because"] if w["via"] == "domain"]
            for a in resolved.resolution["assets"]}


CATALOG_ROW = {"catalog_name": "fin_cat", "schema_name": None, "tag_name": "finance", "tag_value": None}
SCHEMA_ROW = {"catalog_name": "shared", "schema_name": "revenue", "tag_name": "finance", "tag_value": None}


def test_wi_m3g_22_2_members_inherit_a_catalog_or_schema_tag_each_listed_once_with_its_level():
    sp = Sp(tags=[_table_tag("other_cat.misc.budget"), _table_tag("fin_cat.ledger.journal")],
            containers=[CATALOG_ROW, SCHEMA_ROW,
                        {"catalog_name": "fin_cat", "schema_name": "ledger", "tag_name": "finance", "tag_value": None}])
    out = resolve(definition(), sp, User(), now=NOW)
    contract.Resolution.model_validate(out.resolution)
    reasons = _domain_reasons(out)
    assert reasons == {
        "fin_cat.ledger.journal": [{"via": "domain", "ref": "finance", "level": "catalog"}],  # tagged too: once
        "fin_cat.ledger.mv_close": [{"via": "domain", "ref": "finance", "level": "catalog"}],
        "shared.revenue.invoices": [{"via": "domain", "ref": "finance", "level": "schema"}],
        "shared.revenue.v_daily": [{"via": "domain", "ref": "finance", "level": "schema"}],
        "other_cat.misc.budget": [{"via": "domain", "ref": "finance", "level": "table"}],
    }
    refs = [a["ref"] for a in out.resolution["assets"]]
    assert len(refs) == len(set(refs))
    kinds = {a["ref"]: a["kind"] for a in out.resolution["assets"]}
    assert kinds["fin_cat.ledger.mv_close"] == "metric_view" and kinds["shared.revenue.v_daily"] == "view"
    assert "fin_cat.ledger" not in sp.listed  # inside a tagged catalog: listed with it, not again
    assert out.resolution["excluded"] == []


def test_wi_m3g_22_2_another_keys_container_is_not_a_member():
    sp = Sp(tags=[_table_tag("other_cat.misc.budget")],
            containers=[{**CATALOG_ROW, "tag_name": "sales"}])
    out = resolve(definition(), sp, User(), now=NOW)
    assert list(_domain_reasons(out)) == ["other_cat.misc.budget"]
    assert sp.listed == []


def test_wi_m3g_22_2_an_agent_tagged_as_an_entity_has_level_entity():
    sp = Sp(tags=[_table_tag("other_cat.misc.budget")],
            entity={AGENT: [{"tag_key": "finance", "tag_value": None}]})
    out = resolve(definition(), sp, User(), now=NOW, candidates={"genie_agent": [AGENT]})
    assert _domain_reasons(out)[AGENT] == [{"via": "domain", "ref": "finance", "level": "entity"}]


def test_wi_m3g_22_2_unreadable_container_tags_exclude_the_domain_with_tags_unreadable_never_untagged():
    sp = Sp(tags=[_table_tag("other_cat.misc.budget")], fail={"container_tags"})
    out = resolve(definition(), sp, User(), now=NOW)
    assert out.resolution["excluded"] == [{"kind": "domain", "ref": "finance", "reason": "tags_unreadable"}]
    assert out.resolution["assets"] == []  # never a partial membership from the table tags alone


def test_wi_m3g_22_2_unreadable_tags_with_a_tagged_agent_still_name_the_domain_unreadable():
    sp = Sp(fail={"container_tags"}, entity={AGENT: [{"tag_key": "finance", "tag_value": None}]})
    out = resolve(definition(), sp, User(), now=NOW, candidates={"genie_agent": [AGENT]})
    assert {"kind": "domain", "ref": "finance", "reason": "tags_unreadable"} in out.resolution["excluded"]


@pytest.mark.parametrize("bad", [
    {"catalog_name": "fin_cat", "schema_name": None, "tag_name": None, "tag_value": None},
    {"catalog_name": None, "schema_name": "ledger", "tag_name": "finance", "tag_value": None},
    {"catalog_name": "fin_cat", "schema_name": "a.b", "tag_name": "finance", "tag_value": None},
    {"catalog_name": "fin_cat", "schema_name": None, "tag_name": "finance", "tag_value": 3},
    "not a row",
])
def test_wi_m3g_22_2_a_container_tag_row_off_the_shape_is_unreadable_not_skipped(bad):
    sp = Sp(tags=[_table_tag("other_cat.misc.budget")], containers=[CATALOG_ROW, bad])
    out = resolve(definition(), sp, User(), now=NOW)
    assert out.resolution["excluded"] == [{"kind": "domain", "ref": "finance", "reason": "tags_unreadable"}]


def test_wi_m3g_22_2_a_tagged_catalog_that_cant_be_listed_is_excluded_with_its_reason():
    sp = Sp(tags=[_table_tag("other_cat.misc.budget")], containers=[CATALOG_ROW], deny={"fin_cat"})
    out = resolve(definition(), sp, User(), now=NOW)
    assert {"kind": "catalog", "ref": "fin_cat", "reason": "no_metadata_access"} in out.resolution["excluded"]
    assert list(_domain_reasons(out)) == ["other_cat.misc.budget"]


def test_wi_m3g_22_2_a_domain_whose_only_tagged_catalog_cant_be_listed_is_not_none_visible():
    sp = Sp(containers=[CATALOG_ROW], deny={"fin_cat"})
    out = resolve(definition(), sp, User(), now=NOW)
    assert out.resolution["excluded"] == [{"kind": "catalog", "ref": "fin_cat", "reason": "no_metadata_access"},
                                          {"kind": "domain", "ref": "finance", "reason": "no_metadata_access"}]


def test_wi_m3g_22_2_an_excluded_member_of_a_tagged_catalog_is_left_out():
    sp = Sp(containers=[CATALOG_ROW])
    out = resolve(definition(excludes=[{"kind": "table", "ref": "fin_cat.ledger.journal"}]), sp, User(), now=NOW)
    assert list(_domain_reasons(out)) == ["fin_cat.ledger.mv_close"]
    assert {"kind": "table", "ref": "fin_cat.ledger.journal", "reason": "excluded_by_user"} in out.resolution["excluded"]


class Executor:
    """The warehouse: catalog_tags and schema_tags by table name; ``error`` raises; ``incomplete`` marks a gap."""

    def __init__(self, *, catalogs=(), schemas=(), error=None, incomplete=None):
        self.catalogs, self.schemas, self.error, self.incomplete = catalogs, schemas, error, incomplete
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if self.error is not None:
            raise self.error
        if "catalog_tags" in sql:
            cols = ["catalog_name", "tag_name", "tag_value"]
            rows = self.catalogs
        else:
            cols = ["catalog_name", "schema_name", "tag_name", "tag_value"]
            rows = self.schemas
        return SqlResult([{"name": c, "type_text": "STRING"} for c in cols], [list(r) for r in rows],
                         incomplete=self.incomplete)


def test_wi_m3g_22_2_the_container_reader_reads_both_tables_and_fails_closed():
    ex = Executor(catalogs=[("fin_cat", "finance", None)], schemas=[("shared", "revenue", "finance", "x")])
    rows = SqlContainerTagReader(ex).container_tags()
    assert rows == [{"catalog_name": "fin_cat", "schema_name": None, "tag_name": "finance", "tag_value": None},
                    {"catalog_name": "shared", "schema_name": "revenue", "tag_name": "finance", "tag_value": "x"}]
    assert any("system.information_schema.catalog_tags" in s for s in ex.statements)
    assert any("system.information_schema.schema_tags" in s for s in ex.statements)
    with pytest.raises(OSError):
        SqlContainerTagReader(Executor(incomplete="truncated")).container_tags()
    with pytest.raises(PermissionError):
        SqlContainerTagReader(Executor(error=SqlError("refused", access_denied=True))).container_tags()
    with pytest.raises(OSError):
        SqlContainerTagReader(Executor(error=SqlError("failed"))).container_tags()
