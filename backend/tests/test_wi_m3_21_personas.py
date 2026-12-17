"""The persona registry, starter suggestions and setup status.

requirements-f098.md AC-01 to AC-07 and its failure-modes rows. The fake warehouse is
SQLite, so the one Delta MERGE (``_write_row``) is faked at its function, with its own test
of the exact statement. The probes' client is a fake directory: SCIM groups, Unity Catalog
effective permissions and (api 1.74, AC-WI-M3-21.1 and 21.2 restated) the Domains list.
"""

from __future__ import annotations

import ast
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound

from backend import models
from backend.routers._validators import DESCRIPTION_ALLOWED, checked_persona_description
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, MEMBER, OTHER, g1e  # noqa: F401 - g1e is a fixture

SCOPE = "finance-revenue"
CALLER = ADMIN["X-Forwarded-Email"]
TABLE = "main.gold_finance.revenue_daily"
SECRET_TAG = "ledger_secret_tag"  # sentinel: a tag value or name that must never show
SECRET_NAME = "Priya Raman's private desk"
SECRET_ERROR = "permission denied for kestrel.vanmeer on main.gold_finance"


def _definition(domains=(("finance", "Finance"), ("sales", "Sales"), ("ops", "Operations"))):
    return {"schema_version": 1, "scope_id": SCOPE, "version": 1, "name": "Finance revenue",
            "domains": [{"domain_id": None, "tag_key": k, "name": n} for k, n in domains],
            "assets": [], "personas": [], "owners": [], "rubric_items": [],
            "user_timezone": None, "asset_cap": 500, "cost_cap": {"asks": None, "model_calls": None},
            "created_by": CALLER, "created_at": "2026-11-05T10:00:00Z"}


def _resolution(refs=(TABLE,), kind="table"):
    return {"schema_version": 1, "scope_id": SCOPE, "scope_version": 1,
            "resolved_at": "2026-11-05T10:00:00Z",
            "assets": [{"ref": ref, "kind": kind,
                        "included_because": [{"via": "domain", "ref": "finance"}],
                        "certification": {"status": "none", "source": None},
                        "has_comment": None, "use_30d": None, "status": "ok", "read_as": "app_sp"}
                       for ref in refs],
            "excluded": [], "error": None}


DOMAINS = "/api/2.0/domains"
THREE = (("finance", "Finance"), ("sales", "Sales"), ("ops", "Operations"))


def _listed(domains=THREE):
    """The Domains list's entries (synthetic IDs) for (tag_key, subtitle) pairs. lane Q26: the recorded shape, where
    ``name`` is the resource path (``domains/<id>``), never a display name; a person reads the tag key."""
    return [{"domain_id": f"d-{i:03d}", "tag_key": k, "name": f"domains/d-{i:03d}", "subtitle": n or "",
             "parent_domain_id": None} for i, (k, n) in enumerate(domains)]


def _carrying(keys=("finance", "sales", "ops")):
    """A resolution whose one asset the domain resolver reached through each of ``keys``'s
    tags (scope.py's included_because, via domain): the scope's assets carry those keys."""
    resolution = _resolution()
    resolution["assets"][0]["included_because"] = [{"via": "domain", "ref": k} for k in keys]
    return resolution


OMIT = object()  # a group whose members SCIM leaves out


class Directory:
    """The probes' client: raw GETs through ``api_client.do``, as the REST APIs answer.

    SCIM groups by display name (``group_rows``: name -> member ids, or OMIT), served in
    pages of the requested count; effective permissions by (securable type, name)
    (``grant_rows``: principal -> privileges). ``scim_pages`` and ``grant_pages`` replace
    the built answers with raw pages, in order: SCIM's by start index, a grant read's by
    page token ("" for the first, then each page's token). A value that's an exception is
    raised.

    api 1.74: the Domains list (``GET /api/2.0/domains``, SPK-33's shape) answers
    ``domain_rows`` (each a {tag_key, name} entry) in one page, or ``domain_pages`` by page
    token ("" for the first); an exception is raised.

    api 1.79: each group carries ``meta.resourceType`` (``group_types``: name -> its value,
    "Group", an account group, unless named; OMIT leaves meta out), and only when the read
    asks for the meta attribute, as SCIM returns only the attributes asked for. Each SCIM
    read's attributes are kept in ``scim_attributes``."""

    def __init__(self, groups=None, grants=None, domains=None):
        self.group_rows = groups if groups is not None else {}
        self.group_types: dict = {}
        self.scim_attributes: list[str] = []
        self.grant_rows = grants if grants is not None else {}
        self.domain_rows = domains if domains is not None else _listed()
        self.domain_pages: dict | None = None
        self.scim_pages: list | None = None
        self.by_id = None
        self.grant_pages: dict = {}
        self.calls: list[tuple] = []
        self.api_client = SimpleNamespace(do=self._do)

    def _do(self, method, path, query=None, body=None, headers=None):
        assert method == "GET" and body is None, (method, body)
        if path == DOMAINS:
            return self._domains(query)
        if path == personas.SCIM_GROUPS:
            return self._scim(query)
        if path.startswith(personas.SCIM_GROUPS + "/"):
            return self._scim_by_id(path[len(personas.SCIM_GROUPS) + 1:], query)
        prefix = personas.EFFECTIVE + "/"
        assert path.startswith(prefix), path
        securable_type, full_name = path[len(prefix):].split("/", 1)
        return self._effective(securable_type, full_name, query)

    def _domains(self, query):
        token = (query or {}).get("page_token", "")
        self.calls.append(("domains.list", token))
        if self.domain_pages is not None:
            return self.domain_pages[token]
        if isinstance(self.domain_rows, Exception):
            raise self.domain_rows
        return {"domains": [dict(d) for d in self.domain_rows]}

    def _scim(self, query):
        self.calls.append(("groups.list", query["filter"], query["startIndex"]))
        self.scim_attributes.append(query["attributes"])
        if isinstance(self.group_rows, Exception):
            raise self.group_rows
        if self.scim_pages is not None:
            return self.scim_pages[len([c for c in self.calls if c[0] == "groups.list"]) - 1]
        wanted = query["filter"].split('"')[1]
        # SCIM's eq on displayName isn't case-exact: near-case names come back too.
        found = []
        for i, (name, members) in enumerate(self.group_rows.items()):
            if name.lower() != wanted.lower():
                continue
            group = {"id": str(i), "displayName": name}
            if members is not OMIT:
                group["members"] = [{"value": m} for m in members]
            kind = self.group_types.get(name, "Group")
            if kind is not OMIT and "meta" in query["attributes"].split(","):
                group["meta"] = {"resourceType": kind}
            found.append(group)
        start, count = query["startIndex"], query["count"]
        page = found[start - 1:start - 1 + count]
        return {"totalResults": len(found), "startIndex": start, "itemsPerPage": len(page),
                **({"Resources": page} if page else {})}

    def _scim_by_id(self, group_id, query):
        """``GET .../Groups/{id}``, the full resource (no attributes asked for), meta included unless
        the group's kind is OMIT. ``by_id`` overrides it: an answer, or an exception to raise."""
        self.calls.append(("groups.get", group_id, query))
        if isinstance(self.by_id, Exception):
            raise self.by_id
        if self.by_id is not None:
            return self.by_id
        for i, (name, members) in enumerate(self.group_rows.items()):
            if str(i) == group_id:
                group = {"id": group_id, "displayName": name,
                         **({} if members is OMIT else {"members": [{"value": m} for m in members]})}
                kind = self.group_types.get(name, "Group")
                if kind is not OMIT:
                    group["meta"] = {"resourceType": kind}
                return group
        raise NotFound("no such group")

    def _effective(self, securable_type, full_name, query):
        principal = query["principal"]
        self.calls.append(("grants.get_effective", securable_type, full_name, principal,
                           query.get("page_token", ""), query.get("max_results")))
        pages = self.grant_pages.get((securable_type, full_name))
        if pages is not None:
            return pages[query.get("page_token", "")]
        found = self.grant_rows.get((securable_type, full_name))
        if isinstance(found, Exception):
            raise found
        return {"privilege_assignments": [
            {"principal": p, "privileges": [{"privilege": v, "inherited_from_type": None}
                                            for v in privileges]}
            for p, privileges in (found or {}).items()]}


def _readable(group):
    return {("catalog", "main"): {group: ["USE_CATALOG"]},
            ("schema", "main.gold_finance"): {group: ["USE_SCHEMA"]},
            ("table", TABLE): {group: ["SELECT"]}}


@pytest.fixture
def rig(g1e):
    """Flag on, the scopes and personas tables, a directory (whose Domains list lists the
    three domains), and a fake for the MERGE."""
    g1e.warehouse.create_contract_tables("scopes", "personas")
    g1e.directory = Directory()
    g1e.writes: list[dict] = []
    g1e.monkeypatch.setattr(personas, "probe_client", lambda: g1e.directory)

    def write_row(settings, row):  # the MERGE's effect, in SQLite: the creator stays
        g1e.writes.append(dict(row))
        values = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
        existing = g1e.warehouse.db.execute(
            "SELECT created_by FROM personas WHERE scope_id = :scope_id AND persona_id = :persona_id",
            values).fetchone()
        if existing:
            values["created_by"] = existing[0]
            g1e.warehouse.db.execute(
                "DELETE FROM personas WHERE scope_id = :scope_id AND persona_id = :persona_id", values)
        g1e.warehouse.insert("personas", **values)

    g1e.monkeypatch.setattr(personas, "_write_row", write_row)
    return g1e


def _save_scope(rig, definition=None, resolution=None, version=1):
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=version,
                         definition_json=json.dumps(definition or _definition()),
                         resolved_assets_json=json.dumps(resolution) if resolution else None,
                         readiness_json=None, plan_json=None, created_by=CALLER,
                         created_at="2026-11-05T10:00:00Z")


def _body(**changes):
    return {"name": "Finance analyst", "role_group": "genie-eval-finance-analyst",
            "description": None, "domains": ["finance"], "expect_defaults": {"finance": "answer"},
            **changes}


def _put(rig, persona_id="finance-analyst", headers=ADMIN, **changes):
    return rig.client.put(f"/api/genie-one-eval/scopes/{SCOPE}/personas/{persona_id}",
                          headers=headers, json=_body(**changes))


def _status(setup: dict) -> tuple:
    return setup["status"], {s["step"]: s["status"] for s in setup["steps"]}


# ── AC-01, AC-02: suggestions ────────────────────────────────────────────────────

def test_wi_m3_21_three_domains_give_three_an_exec_and_an_outsider(rig):
    _save_scope(rig, resolution=_carrying())
    body = rig.get(f"/scopes/{SCOPE}/persona-suggestions").json()
    assert body["reason"] is None and body["scope_id"] == SCOPE
    kinds = [(s["persona_id"], s["kind"], s["domains"]) for s in body["suggestions"]]
    assert kinds == [("finance", "domain", ["finance"]), ("sales", "domain", ["sales"]),
                     ("ops", "domain", ["ops"]), ("exec", "exec", ["finance", "sales", "ops"]),
                     ("outsider", "outsider", [])]
    assert [s["proposed_role_group"] for s in body["suggestions"]] == [
        f"genie-eval-{SCOPE}-finance", f"genie-eval-{SCOPE}-sales", f"genie-eval-{SCOPE}-ops",
        f"genie-eval-{SCOPE}-exec", f"genie-eval-{SCOPE}-outsider"]
    assert [s["name"] for s in body["suggestions"][:3]] == ["finance", "sales", "ops"]  # The tag keys
    assert all(set(s) == {"persona_id", "kind", "name", "proposed_role_group", "domains"}
               for s in body["suggestions"])  # no grants, nothing else
    assert rig.writes == [] and rig.warehouse.rows("personas") == []  # nothing saved
    # api 1.74: the domains came from the Domains list, read as the app service principal.
    assert ("domains.list", "") in rig.directory.calls


def _suggested(rig) -> tuple[int, dict]:
    response = rig.get(f"/scopes/{SCOPE}/persona-suggestions")
    return response.status_code, response.json()


def test_wi_m3_21_domains_unreadable(rig):
    _save_scope(rig, resolution=_carrying())
    rig.directory.domain_rows = PermissionError(SECRET_ERROR)
    assert _suggested(rig) == (
        200, {"scope_id": SCOPE, "suggestions": [], "reason": "domains_unreadable"})
    assert _put(rig).status_code == 200  # the registry can still be edited by hand


@pytest.mark.parametrize("pages", [
    pytest.param({"": None}, id="not-an-object"),
    pytest.param({"": {}}, id="no-domains-field"),
    pytest.param({"": {"domains": "finance"}}, id="domains-not-a-list"),
    pytest.param({"": {"domains": ["finance"]}}, id="an-entry-not-an-object"),
    pytest.param({"": {"domains": [{"name": "Finance"}]}}, id="an-entry-without-its-tag-key"),
    pytest.param({"": {"domains": [{"tag_key": 7, "name": "Finance"}]}}, id="a-tag-key-not-text"),
    pytest.param({"": {"domains": [{"tag_key": "/", "name": "domains/d-000"}]}}, id="an-entry-without-a-name"),
    pytest.param({"": {"domains": [], "next_page_token": 3}}, id="a-token-not-text"),
    pytest.param({"": {"domains": _listed()[:1], "next_page_token": "t1"},
                  "t1": {"domains": _listed()[1:], "next_page_token": "t1"}}, id="a-token-seen-twice"),
])
def test_wi_m3_21_a_domains_list_off_its_shape_is_unreadable(rig, pages):
    """A list that can't be read in full is never a partial listing (the scopes service's
    reader, _domain_list), and never a 502."""
    _save_scope(rig, resolution=_carrying())
    rig.directory.domain_pages = pages
    assert _suggested(rig) == (
        200, {"scope_id": SCOPE, "suggestions": [], "reason": "domains_unreadable"})


def test_wi_m3_21_every_domains_page_is_read(rig):
    _save_scope(rig, resolution=_carrying())
    rig.directory.domain_pages = {"": {"domains": _listed()[:1], "next_page_token": "t1"},
                                  "t1": {"domains": _listed()[1:2], "next_page_token": "t2"},
                                  "t2": {"domains": _listed()[2:], "next_page_token": ""}}
    _, body = _suggested(rig)
    assert [s["persona_id"] for s in body["suggestions"]] == [
        "finance", "sales", "ops", "exec", "outsider"]
    assert [c for c in rig.directory.calls if c[0] == "domains.list"] == [
        ("domains.list", ""), ("domains.list", "t1"), ("domains.list", "t2")]


def test_wi_m3_21_the_domains_list_is_the_scopes_services_reader():
    """Imported, never copied: one reader of the Domains list for the picker and here."""
    from backend.services import genie_one_eval_scopes as scopes
    assert personas._domain_list is scopes._domain_list


def test_wi_m3_21_no_listed_domain_is_no_domains(rig):
    _save_scope(rig, resolution=_carrying())
    rig.directory.domain_rows = []
    assert _suggested(rig) == (200, {"scope_id": SCOPE, "suggestions": [], "reason": "no_domains"})
    assert _put(rig).status_code == 200  # the registry can still be edited by hand


def test_wi_m3_21_a_tag_alone_is_never_a_domain(rig):
    """The scope's assets carry three tag keys, the Domains list lists one of them: only that
    one is a domain."""
    _save_scope(rig, resolution=_carrying())
    rig.directory.domain_rows = _listed((("sales", "Sales"),))
    status, body = _suggested(rig)
    assert status == 200, body  # a 200 with suggestions, never a failure read as none
    assert [(s["persona_id"], s["domains"]) for s in body["suggestions"]] == [
        ("sales", ["sales"]), ("exec", ["sales"]), ("outsider", [])]


def test_wi_m3_21_a_listed_domain_the_assets_dont_carry_is_not_suggested(rig):
    _save_scope(rig, resolution=_carrying(("ops",)))
    _, body = _suggested(rig)
    assert [(s["persona_id"], s["domains"]) for s in body["suggestions"]] == [
        ("ops", ["ops"]), ("exec", ["ops"]), ("outsider", [])]


@pytest.mark.parametrize("resolution", [
    pytest.param(None, id="never-resolved"),
    pytest.param(_resolution(), id="assets-carry-no-listed-key"),
])
def test_wi_m3_21_assets_carrying_no_listed_domain_are_no_domains(rig, resolution):
    """finance is in the definition and listed, but no resolved asset carries its tag (the
    resolver reached the asset through a catalog that happens to be named finance, or nothing
    was resolved): no_domains."""
    if resolution is not None:
        resolution["assets"][0]["included_because"] = [{"via": "catalog", "ref": "finance"}]
    _save_scope(rig, resolution=resolution)
    assert _suggested(rig) == (200, {"scope_id": SCOPE, "suggestions": [], "reason": "no_domains"})


def test_wi_m3_21_a_carried_listed_key_outside_the_definition_is_not_suggested(rig):
    """A suggestion is one a PUT takes: its domains are the scope's."""
    _save_scope(rig, _definition((("finance", "Finance"),)), _carrying(("finance", "sales")))
    _, body = _suggested(rig)
    assert [s["persona_id"] for s in body["suggestions"]] == ["finance", "exec", "outsider"]


def test_wi_m3_21_a_suggestion_takes_the_domains_tag_key_never_its_resource_path(rig):
    """The Domains list's ``name`` is a resource path; a suggestion is named by the tag key's last segment."""
    key = "Example Airline Commercial/Loyalty"
    _save_scope(rig, _definition(((key, "domains/d-000"),)), _carrying((key,)))
    rig.directory.domain_rows = _listed(((key, "Members and miles"),))
    _, body = _suggested(rig)
    assert body["suggestions"][0]["name"] == "Loyalty"
    assert "domains/" not in json.dumps(body)


def test_wi_m3_21_no_suggestible_domain_is_no_domains(rig):
    """Listed and carried, but no key passes the allow-list: no_domains, not a lone outsider."""
    _save_scope(rig, _definition((("exec", "Exec"),)), _carrying(("exec",)))
    rig.directory.domain_rows = _listed((("exec", "Exec"),))
    assert _suggested(rig) == (200, {"scope_id": SCOPE, "suggestions": [], "reason": "no_domains"})


def test_wi_m3_21_suggestions_are_allow_listed(rig):
    domains = (("Network Planning/Route", "Route\x00 economics"),  # a control char in the name
               ("Fin Ance;DROP TABLE x", "Fine"), (f"`{SECRET_TAG}`", None),
               ("base", "Base"), ("exec", "Exec"), ("---", "Dashes"))
    _save_scope(rig, _definition(domains), _carrying([k for k, _ in domains]))
    rig.directory.domain_rows = _listed(domains)
    body = rig.get(f"/scopes/{SCOPE}/persona-suggestions").json()
    domain_rows = [s for s in body["suggestions"] if s["kind"] == "domain"]
    # Only the allow-listed key is suggested, under its slug; lane Q26: named by its tag path's last segment.
    assert [(s["persona_id"], s["name"], s["domains"]) for s in domain_rows] == [
        ("network-planning-route", "Route", ["Network Planning/Route"])]
    text = json.dumps(body)
    assert SECRET_TAG not in text and "DROP" not in text and "\\u0000" not in text
    for s in body["suggestions"]:
        assert models.PersonaSuggestion.model_validate(s)
        assert personas.checked_role_group(s["proposed_role_group"])


def test_wi_m3_21_suggestion_cap(rig):
    domains = tuple((f"domain{i:02d}", None) for i in range(personas.SUGGESTED_DOMAINS + 5))
    _save_scope(rig, _definition(domains), _carrying([k for k, _ in domains]))
    rig.directory.domain_rows = _listed(domains)
    body = rig.get(f"/scopes/{SCOPE}/persona-suggestions").json()
    assert len([s for s in body["suggestions"] if s["kind"] == "domain"]) == personas.SUGGESTED_DOMAINS


def test_wi_m3_21_suggestions_read_no_tags():
    """api 1.74: nothing in the module reads a tag table: no domain is guessed from tags."""
    source = MODULE.read_text(encoding="utf-8")
    assert "information_schema" not in source and "_tag_names" not in source


def test_wi_m3_21_unknown_scope_is_404_and_writes_nothing(rig):
    assert rig.get(f"/scopes/{SCOPE}/persona-suggestions").status_code == 404
    assert _put(rig).status_code == 404
    assert rig.writes == [] and rig.directory.calls == []


# ── AC-03, AC-04: setup status ───────────────────────────────────────────────────

GROUP = "genie-eval-finance-analyst"


def test_wi_m3_21_missing_group_names_no_sql(rig):
    """api 1.79: a group that doesn't exist is missing with no SQL: a persona's role is an
    account group made in the account console; CREATE GROUP makes a
    workspace-local one, which Unity Catalog can't grant to."""
    _save_scope(rig, resolution=_resolution())
    setup = _put(rig).json()["setup"]
    assert _status(setup) == ("missing", {"group": "missing", "assume": "unknown",
                                          "data_grant": "missing"})
    assert setup["steps"][0] == {"step": "group", "status": "missing", "sql": None}


# api 1.79: the group's kind, from SCIM meta.resourceType (the SDK's iam.ResourceMeta: Group,
# an account group; WorkspaceGroup, a workspace-local group).
@pytest.mark.parametrize(("kind", "status", "reason", "membership"), [
    ("Group", "ok", None, "none"),
    ("WorkspaceGroup", "missing", "workspace_local", "none"),
    # api 1.129: an unknown kind names why. Lane M23 (walk W22): no stated kind, even read again by id,
    # is kind_unread, never unknown_kind (a stated kind that is neither).
    (OMIT, "unknown", "kind_unread", "unknown"),
    (None, "unknown", "kind_unread", "unknown"),
    ("", "unknown", "kind_unread", "unknown"),
    ("group", "unknown", "unknown_kind", "unknown"),
    ("ServicePrincipal", "unknown", "unknown_kind", "unknown"),
    (7, "unknown", "kind_unread", "unknown"),
], ids=["account-group", "workspace-local", "no-meta", "null-type", "empty-type", "lower-case-type",
        "another-type", "int-type"])
def test_wi_m3_21_the_group_kind_decides_the_group_step(rig, kind, status, reason, membership):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.group_types = {GROUP: kind}
    step, read = personas._group_step(rig.directory, GROUP)
    assert (step.status, step.sql, step.reason, read) == (status, None, reason, membership)


@pytest.mark.parametrize("meta", [OMIT, None, "Group", ["Group"], {}],
                         ids=["no-meta", "null-meta", "string-meta", "list-meta", "empty-meta"])
def test_wi_m3_21_a_meta_off_its_shape_is_unknown(rig, meta):
    group = {"id": "1", "displayName": GROUP, "members": [], **({} if meta is OMIT else {"meta": meta})}
    rig.directory.scim_pages = [{"totalResults": 1, "Resources": [group]}]
    rig.directory.by_id = dict(group)  # Read again by id, the same off-shape meta
    step, read = personas._group_step(rig.directory, GROUP)
    assert (step.status, step.sql, step.reason, read) == ("unknown", None, "kind_unread", "unknown")


def test_wi_m3_21_the_group_read_asks_for_meta(rig):
    rig.directory.group_rows = {GROUP: []}
    personas._group_step(rig.directory, GROUP)
    assert rig.directory.scim_attributes and all(
        {"id", "displayName", "members", "meta"} <= set(a.split(",")) for a in rig.directory.scim_attributes)


def test_wi_m3_21_a_workspace_local_group_is_missing_never_ok(rig):
    """The human's report: a workspace-local group of the persona's name is
    missing workspace_local, never ok and never shared_role, even with members; the data
    grant reads nothing (Unity Catalog can't grant to it) and carries its SQL, for the
    account group of the same name."""
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: ["7"]}
    rig.directory.group_types = {GROUP: "WorkspaceGroup"}
    rig.directory.grant_rows = _readable(GROUP)
    setup = _put(rig).json()["setup"]
    assert _status(setup) == ("missing", {"group": "missing", "assume": "unknown",
                                          "data_grant": "missing"})
    assert setup["steps"][0] == {"step": "group", "status": "missing", "sql": None,
                                 "reason": "workspace_local"}
    assert setup["steps"][2]["sql"] == GRANT_SQL
    assert not [c for c in rig.directory.calls if c[0] == "grants.get_effective"]
    listed = rig.get(f"/scopes/{SCOPE}/personas").json()["personas"][0]["setup"]
    assert listed["steps"][0]["reason"] == "workspace_local" and listed["status"] == "missing"


def test_wi_m3_21_no_readable_asset_is_missing(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    setup = _put(rig).json()["setup"]
    assert _status(setup) == ("missing", {"group": "ok", "assume": "unknown",
                                          "data_grant": "missing"})
    assert setup["steps"][2]["sql"] == (
        f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;\n"
        f"GRANT USE SCHEMA, SELECT ON SCHEMA `main`.`gold_finance` TO `{GROUP}`;")


def test_wi_m3_21_one_blocked_asset_is_a_missing_grant(rig):
    # PX1 (the Access rule, one per asset): the group reads TABLE but not the blocked table, so the data grant is missing
    # (with the grant SQL for the blocked table's schema), not ok: one readable asset is not every asset.
    other = "main.gold_finance.blocked_table"
    _save_scope(rig, resolution=_resolution((other, TABLE)))
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {**_readable(GROUP), ("table", other): {GROUP: []}}
    setup = _put(rig).json()["setup"]
    assert _status(setup) == ("missing", {"group": "ok", "assume": "unknown", "data_grant": "missing"})
    data_grant = next(s for s in setup["steps"] if s["step"] == "data_grant")
    assert "GRANT USE SCHEMA, SELECT ON SCHEMA `main`.`gold_finance`" in data_grant["sql"]


def test_wi_m3_21_assume_unknown_without_a_record(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    setup = _put(rig).json()["setup"]
    assert setup["status"] == "unknown" and setup["steps"][1] == {
        "step": "assume", "status": "unknown", "sql": None, "reason": "not_checked_yet"}  # api 1.129


def test_wi_m3_21_members_make_a_shared_role(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: ["12345"]}
    rig.directory.grant_rows = _readable(GROUP)
    assert _put(rig).json()["setup"]["status"] == "shared_role"


def test_wi_m3_21_unreadable_group_is_unknown(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = PermissionError(SECRET_ERROR)
    # The data grant is still probed (here the role reads nothing), never unknown because the group is
    assert _status(_put(rig).json()["setup"]) == (
        "missing", {"group": "unknown", "assume": "unknown", "data_grant": "missing"})
    rig.directory.grant_rows = _readable(GROUP)
    assert _status(_put(rig).json()["setup"]) == (
        "unknown", {"group": "unknown", "assume": "unknown", "data_grant": "ok"})


def test_wi_m3_21_group_matched_exactly(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP.upper(): []}  # SCIM returns a near-case name
    assert _put(rig).json()["setup"]["steps"][0]["status"] == "missing"
    rig.directory.group_rows = {GROUP: [], GROUP.upper(): []}
    assert _put(rig).json()["setup"]["steps"][0]["status"] == "ok"


def test_wi_m3_21_unreadable_grants_is_unknown(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {("catalog", "main"): PermissionError(SECRET_ERROR)}
    assert _put(rig).json()["setup"]["steps"][2]["status"] == "unknown"


def test_wi_m3_21_other_principals_grants_ignored(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable("someone-else")
    assert _put(rig).json()["setup"]["steps"][2]["status"] == "missing"


def test_wi_m3_21_grant_probe_cap(rig):
    refs = tuple(f"main.gold_finance.t{i:02d}" for i in range(personas.GRANT_PROBE_ASSETS + 3))
    _save_scope(rig, resolution=_resolution(refs))
    rig.directory.group_rows = {GROUP: []}
    step = _put(rig).json()["setup"]["steps"][2]
    # A probed asset the group can't read is a missing grant, whether or not the cap was reached
    assert step["status"] == "missing"
    probed = {c[2] for c in rig.directory.calls if c[0] == "grants.get_effective" and c[1] == "table"}
    assert len(probed) <= personas.GRANT_PROBE_ASSETS


def test_wi_m3_21_no_resolution_leaves_data_grant_unknown(rig):
    _save_scope(rig)
    rig.directory.group_rows = {GROUP: []}
    assert _put(rig).json()["setup"]["steps"][2]["status"] == "unknown"


def test_wi_m3_21_unprintable_names_print_no_sql(rig):
    _save_scope(rig, resolution=_resolution(("main.gold`finance.t",)))
    rig.directory.group_rows = {GROUP: []}
    # Never put into a request path, so never probed: unknown, and no SQL printed.
    assert _put(rig).json()["setup"]["steps"][2] == {
        "step": "data_grant", "status": "unknown", "sql": None, "reason": "unsafe_name"}  # api 1.129
    assert [c for c in rig.directory.calls if c[0] == "grants.get_effective"] == []
    rig.directory.group_rows = {}  # with the group missing, still no unsafe SQL
    assert _put(rig).json()["setup"]["steps"][2] == {
        "step": "data_grant", "status": "missing", "sql": None}


def test_wi_m3_21_probe_is_live(rig):
    _save_scope(rig, resolution=_resolution())
    assert _put(rig).json()["setup"]["steps"][0]["status"] == "missing"
    rig.directory.group_rows = {GROUP: []}  # an admin created it since
    (persona,) = rig.get(f"/scopes/{SCOPE}/personas").json()["personas"]
    assert persona["setup"]["steps"][0]["status"] == "ok"


def test_wi_m3_21_grant_probe_cap_probes_the_readable_first_asset(rig):
    # TABLE (first) is readable, but the other probed tables are not: missing, not ok (ok needs every asset)
    refs = (TABLE, *(f"main.gold_finance.t{i:02d}" for i in range(personas.GRANT_PROBE_ASSETS + 3)))
    _save_scope(rig, resolution=_resolution(refs))
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    assert _put(rig).json()["setup"]["steps"][2]["status"] == "missing"


def test_wi_m3_21_all_privileges_counts(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = {("catalog", "main"): {GROUP: ["ALL_PRIVILEGES"]},
                                ("schema", "main.gold_finance"): {GROUP: ["USE_SCHEMA"]},
                                ("table", TABLE): {GROUP: ["ALL_PRIVILEGES"]}}
    assert _put(rig).json()["setup"]["steps"][2]["status"] == "ok"


# ── review r1 P1-2: completeness by allow-list ───────────────────────────────────

def _probe(rig, resolution=None) -> tuple:
    setup = personas.probe_setup(rig.directory, GROUP, models.Resolution.model_validate(
        resolution or _resolution()))
    return setup.status, {s.step: s.status for s in setup.steps}


@pytest.mark.parametrize("page", [
    {"Resources": [{"displayName": GROUP, "members": []}]},  # no totalResults
    {"totalResults": None, "Resources": []},
    {"totalResults": "1", "Resources": [{"displayName": GROUP, "members": []}]},
    {"totalResults": 1},  # Resources left out while totalResults says one
    {"totalResults": 1, "Resources": None},
    {"totalResults": 1, "Resources": [None]},
    {"totalResults": 2, "Resources": []},  # a page that ends short
    None,
    [],
], ids=["no-total", "null-total", "string-total", "no-resources", "null-resources",
        "null-resource", "short-page", "null-page", "list-page"])
def test_wi_m3_21_an_incomplete_scim_answer_is_unknown(rig, page):
    rig.directory.scim_pages = [page]
    assert _probe(rig)[1]["group"] == "unknown"


ACCOUNT = {"resourceType": "Group"}  # api 1.79: an account group's SCIM meta
MATCH = {"id": "1", "displayName": GROUP, "members": [], "meta": ACCOUNT}


# Review r2 P1-2: each of these, read the old way, gave a definite state (ok or missing).
@pytest.mark.parametrize("pages", [
    [{"totalResults": 1, "Resources": [{"id": "1", "members": []}]}],  # no displayName
    [{"totalResults": 1, "Resources": [{"id": "1", "displayName": None, "members": []}]}],
    [{"totalResults": 1, "Resources": [{"id": "1", "displayName": 7, "members": []}]}],
    [{"totalResults": 2, "Resources": [MATCH, {"id": "2"}]}],  # one of two unreadable
    [{"totalResults": 0, "Resources": [MATCH]}],  # 0 with a match
    [{"totalResults": 1, "Resources": [MATCH, {"id": "2", "displayName": "other"}]}],  # 1 with two
    [{"totalResults": False}],  # a boolean count read as 0
    [{"totalResults": True, "Resources": [MATCH]}],  # a boolean count read as 1
    [{"totalResults": 1.0, "Resources": [MATCH]}],
    [{"totalResults": -1}],
    [{"totalResults": 3, "Resources": [{"id": "2", "displayName": "other"}]},
     {"totalResults": 2, "Resources": [MATCH]}],  # the total changes, then adds up
], ids=["no-display-name", "null-display-name", "int-display-name", "one-of-two-unreadable",
        "zero-with-a-match", "one-with-two", "false-total", "true-total", "float-total",
        "negative-total", "total-changes"])
def test_wi_m3_21_an_inconsistent_scim_answer_is_unknown(rig, pages):
    rig.directory.scim_pages = pages
    rig.directory.grant_rows = _readable(GROUP)
    status, steps = _probe(rig)
    assert steps["group"] == "unknown" and status == "unknown"
    step, membership = personas._group_step(rig.directory, GROUP)
    assert (step.status, step.sql, membership) == ("unknown", None, "unknown")


@pytest.mark.parametrize(("pages", "group", "membership"), [
    ([{"totalResults": 0}], "missing", "none"),
    ([{"totalResults": 0, "Resources": []}], "missing", "none"),
    ([{"totalResults": 1, "Resources": [{"id": "1", "displayName": GROUP.upper()}]}],
     "missing", "none"),  # read completely; only a near-case name
    ([{"totalResults": 1, "Resources": [MATCH]}], "ok", "none"),
    ([{"totalResults": 1, "Resources": [{**MATCH, "members": [{"value": "9"}]}]}], "ok", "shared"),
    ([{"totalResults": 2, "Resources": [{"id": "2", "displayName": "other"}]},
      {"totalResults": 2, "Resources": [MATCH]}], "ok", "none"),
], ids=["zero", "zero-empty-list", "near-case-only", "one", "one-with-members", "two-pages"])
def test_wi_m3_21_a_complete_scim_answer_keeps_its_result(rig, pages, group, membership):
    rig.directory.scim_pages = pages
    step, read = personas._group_step(rig.directory, GROUP)
    assert (step.status, read) == (group, membership)


def test_wi_m3_21_zero_groups_read_completely_is_missing(rig):
    rig.directory.scim_pages = [{"totalResults": 0, "startIndex": 1, "itemsPerPage": 0}]
    assert _probe(rig) == ("missing", {"group": "missing", "assume": "unknown",
                                       "data_grant": "missing"})


def test_wi_m3_21_every_scim_page_is_read(rig):
    rig.monkeypatch.setattr(personas, "SCIM_PAGE", 1)
    rig.directory.group_rows = {GROUP.upper(): [], GROUP.title(): [], GROUP: []}  # exact one last
    rig.directory.grant_rows = _readable(GROUP)
    assert _probe(rig)[1]["group"] == "ok"
    assert [c[2] for c in rig.directory.calls if c[0] == "groups.list"] == [1, 2, 3]


def test_wi_m3_21_the_scim_page_cap_is_unknown(rig):
    rig.monkeypatch.setattr(personas, "SCIM_PAGE", 1)
    rig.monkeypatch.setattr(personas, "PAGE_CAP", 2)
    rig.directory.group_rows = {GROUP.upper(): [], GROUP.title(): [], GROUP: []}
    assert _probe(rig)[1]["group"] == "unknown"  # never missing: the exact one is unread
    assert len([c for c in rig.directory.calls if c[0] == "groups.list"]) == 2


@pytest.mark.parametrize("members", [OMIT, None, "12345", {"value": "1"}, [None], ["12345"]])
def test_wi_m3_21_members_not_read_as_a_list_are_unknown(rig, members):
    rig.directory.scim_pages = [{"totalResults": 1, "Resources": [
        {"displayName": GROUP, "meta": ACCOUNT, **({} if members is OMIT else {"members": members})}]}]
    rig.directory.grant_rows = _readable(GROUP)
    status, steps = _probe(rig)
    assert steps == {"group": "ok", "assume": "unknown", "data_grant": "ok"}
    assert status == "unknown"  # never ok, and never shared_role without a member read
    rig.directory.calls.clear()
    step, membership = personas._group_step(rig.directory, GROUP)
    assert (step.status, membership) == ("ok", "unknown")  # not "none": never read as empty


@pytest.mark.parametrize("page", [
    {"privilege_assignments": None},
    {"privilege_assignments": {}},
    {"privilege_assignments": [{"principal": GROUP}]},  # privileges left out
    {"privilege_assignments": [{"principal": GROUP, "privileges": None}]},
    {"privilege_assignments": [{"principal": GROUP, "privileges": [{}]}]},
    {"privilege_assignments": [{"principal": GROUP, "privileges": [{"privilege": None}]}]},
    {"privilege_assignments": [None]},
    {"privilege_assignments": [], "next_page_token": 7},
    None,
], ids=["null-assignments", "dict-assignments", "no-privileges",
        "null-privileges", "no-privilege", "null-privilege", "null-assignment",
        "int-token", "null-page"])
def test_wi_m3_21_an_incomplete_grant_answer_is_unknown(rig, page):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_pages = {("catalog", "main"): {"": page}}
    assert _probe(rig)[1]["data_grant"] == "unknown"


USE_CATALOG = {"principal": GROUP, "privileges": [{"privilege": "USE_CATALOG"}]}


# Review r2 P1-2: with every other securable readable, the old reading gave ok or missing.
@pytest.mark.parametrize("page", [
    {"privilege_assignments": [USE_CATALOG], "next_page_token": 0},
    {"privilege_assignments": [USE_CATALOG], "next_page_token": False},
    {"privilege_assignments": [USE_CATALOG], "next_page_token": []},
    {"privilege_assignments": [USE_CATALOG], "next_page_token": {}},
    {"privilege_assignments": [{"privileges": [{"privilege": "USE_CATALOG"}]}]},  # no principal
    {"privilege_assignments": [{"principal": None, "privileges": [{"privilege": "USE_CATALOG"}]}]},
    {"privilege_assignments": [{"principal": 7, "privileges": [{"privilege": "USE_CATALOG"}]}]},
    {"privilege_assignments": [USE_CATALOG, {"privileges": []}]},  # one of two without
], ids=["zero-token", "false-token", "list-token", "dict-token", "no-principal",
        "null-principal", "int-principal", "one-of-two-without-principal"])
def test_wi_m3_21_an_unreadable_grant_field_is_unknown(rig, page):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    rig.directory.grant_pages = {("catalog", "main"): {"": page}}
    assert _probe(rig)[1]["data_grant"] == "unknown"


@pytest.mark.parametrize(("page", "expected"), [
    ({"privilege_assignments": [USE_CATALOG]}, "ok"),
    ({"privilege_assignments": [USE_CATALOG], "next_page_token": None}, "ok"),
    ({"privilege_assignments": [USE_CATALOG], "next_page_token": ""}, "ok"),
    ({"privilege_assignments": []}, "missing"),
    ({}, "missing"),  # The API's answer for a principal with no privileges omits privilege_assignments (live)
    ({"privilege_assignments": [{"principal": "someone-else", "privileges": [
        {"privilege": "USE_CATALOG"}]}]}, "missing"),
    ({"privilege_assignments": [{"principal": GROUP.upper(), "privileges": [{"privilege": "USE_CATALOG"}]}]}, "ok"),
], ids=["ok", "ok-null-token", "ok-empty-token", "empty", "no-assignments-is-none", "another-principal",
        "the-principal-in-another-case"])
def test_wi_m3_21_a_complete_grant_answer_keeps_its_result(rig, page, expected):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    rig.directory.grant_pages = {("catalog", "main"): {"": page}}
    assert _probe(rig)[1]["data_grant"] == expected


def test_wi_m3_21_every_grant_page_is_read(rig):
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    rig.directory.grant_pages = {("table", TABLE): {
        "": {"privilege_assignments": [{"principal": GROUP, "privileges": [{"privilege": "MODIFY"}]}],
             "next_page_token": "t1"},
        "t1": {"privilege_assignments": [{"principal": GROUP, "privileges": [{"privilege": "SELECT"}]}],
               "next_page_token": ""}}}
    assert _probe(rig)[1]["data_grant"] == "ok"
    reads = [c for c in rig.directory.calls if c[0] == "grants.get_effective" and c[1] == "table"]
    assert [(c[4], c[5]) for c in reads] == [("", 0), ("t1", 0)]  # every page, max_results=0


def test_wi_m3_21_an_unread_grant_page_is_unknown(rig):
    rig.monkeypatch.setattr(scopes, "EFFECTIVE_PAGE_CAP", 3)  # The one reader's cap
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    # Never SELECT on a page read, always another page: the cap is reached, never missing.
    rig.directory.grant_pages = {("table", TABLE): {
        token: {"privilege_assignments": [], "next_page_token": f"t{i + 1}"}
        for i, token in enumerate(["", "t1", "t2", "t3", "t4"])}}
    assert _probe(rig)[1]["data_grant"] == "unknown"
    assert len([c for c in rig.directory.calls if c[1] == "table"]) == 3


def test_wi_m3_21_a_confirmed_missing_grant_is_missing_whatever_the_others_say(rig):
    # TABLE has no SELECT (a confirmed missing grant): missing, even while the other asset's read failed (unknown
    # would hide the grant the persona needs). Before PX1 a failed read kept the step unknown.
    other = "main.gold_finance.other"
    rig.directory.group_rows = {GROUP: []}
    no_select = {**_readable(GROUP), ("table", TABLE): {GROUP: ["MODIFY"]}}
    rig.directory.grant_rows = {**no_select, ("table", other): PermissionError("x")}
    assert _probe(rig, _resolution((TABLE, other)))[1]["data_grant"] == "missing"
    rig.directory.grant_rows = {**no_select, ("table", other): {}}
    assert _probe(rig, _resolution((TABLE, other)))[1]["data_grant"] == "missing"


# ── review r1 P1-3: one precedence for the aggregate ─────────────────────────────

STATUSES = ("ok", "missing", "unknown")
MEMBERSHIPS = ("none", "shared", "unknown")
# The table, written out: shared_role > missing > unknown > ok.
RANK = {"shared_role": 0, "missing": 1, "unknown": 2, "ok": 3}


@pytest.mark.parametrize("group", STATUSES)
@pytest.mark.parametrize("assume", STATUSES)
@pytest.mark.parametrize("data", STATUSES)
@pytest.mark.parametrize("membership", MEMBERSHIPS)
def test_wi_m3_21_the_aggregate_follows_the_table(group, assume, data, membership):
    steps = [models.PersonaSetupStep(step=s, status=v, sql=None)
             for s, v in (("group", group), ("assume", assume), ("data_grant", data))]
    shown = [group, assume, data, {"none": "ok", "shared": "shared_role",
                                   "unknown": "unknown"}[membership]]
    assert personas.aggregate(steps, membership) == min(shown, key=RANK.__getitem__)


def test_wi_m3_21_the_precedence_is_the_table():
    assert personas.PRECEDENCE == ("shared_role", "missing", "unknown", "ok")
    assert set(personas.PRECEDENCE) == set(models.PersonaSetupStatus.model_fields["status"]
                                           .annotation.__args__)


def test_wi_m3_21_ok_only_when_everything_is_ok():
    ok = [models.PersonaSetupStep(step=s, status="ok", sql=None)
          for s in ("group", "assume", "data_grant")]
    assert personas.aggregate(ok, "none") == "ok"
    assert personas.aggregate(ok, "unknown") == "unknown"
    assert personas.aggregate(ok, "shared") == "shared_role"


# ── review r1 P1-4: every missing step carries its SQL when the scope gives a target ─

GRANT_SQL = (f"GRANT USE CATALOG ON CATALOG `main` TO `{GROUP}`;\n"
             f"GRANT USE SCHEMA, SELECT ON SCHEMA `main`.`gold_finance` TO `{GROUP}`;")
UNSAFE = "main.gold`finance.t"


@pytest.mark.parametrize(("groups", "grants", "refs", "expected"), [
    # group missing: no group can read, so data_grant is missing too; its SQL needs a target.
    # api 1.79: the group step names no SQL: an account group is made in the account console.
    ({}, {}, (TABLE,), {"group": None, "data_grant": GRANT_SQL}),
    ({}, {}, (UNSAFE, TABLE), {"group": None, "data_grant": GRANT_SQL}),
    ({}, {}, (UNSAFE,), {"group": None, "data_grant": None}),
    ({}, {}, None, {"group": None, "data_grant": None}),
    # group ok, data_grant missing
    ({GROUP: []}, {}, (TABLE,), {"data_grant": GRANT_SQL}),
    ({GROUP: []}, _readable("someone-else"), (TABLE, "main.gold_finance.t2"),
     {"data_grant": GRANT_SQL}),
    # group missing, data unread: still missing (the group reads nothing) with its SQL
    ({}, {("catalog", "main"): PermissionError("x")}, (TABLE,),
     {"group": None, "data_grant": GRANT_SQL}),
], ids=["both", "both-first-unsafe", "both-no-safe-target", "both-no-resolution",
        "data", "data-two-assets", "both-grants-unreadable"])
def test_wi_m3_21_each_missing_step_carries_its_sql(rig, groups, grants, refs, expected):
    rig.directory.group_rows = groups
    rig.directory.grant_rows = grants
    resolution = models.Resolution.model_validate(_resolution(refs)) if refs else None
    setup = personas.probe_setup(rig.directory, GROUP, resolution)
    missing = {s.step: s.sql for s in setup.steps if s.status == "missing"}
    assert missing == expected
    assert all(s.sql is None for s in setup.steps if s.status != "missing")
    for sql in filter(None, missing.values()):  # only the allow-listed statement, quoted
        assert sql == GRANT_SQL


def test_wi_m3_21_the_printed_sql_is_never_run(rig):
    _save_scope(rig, resolution=_resolution())
    _put(rig)
    ran = [sql.split()[0].upper() for sql in rig.warehouse.statements]
    assert "CREATE" not in ran and "GRANT" not in ran


# ── review r1 P1-5: write, then probe, then return what was observed ─────────────

def test_wi_m3_21_upsert_writes_then_probes_then_records(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    events: list[str] = []
    during_probe: list = []
    write, record, rows, do = (personas._write_row, personas._record_setup, personas._rows,
                               rig.directory.api_client.do)

    def probe(*args, **kwargs):
        events.append("probe")
        during_probe.append([r["setup_status_json"] for r in rig.warehouse.rows("personas")])
        return do(*args, **kwargs)

    rig.monkeypatch.setattr(personas, "_write_row", lambda *a: events.append("write") or write(*a))
    rig.monkeypatch.setattr(personas, "_record_setup",
                            lambda *a: events.append("record") or record(*a))
    rig.monkeypatch.setattr(personas, "_rows", lambda *a: events.append("read") or rows(*a))
    rig.directory.api_client.do = probe
    returned = _put(rig).json()
    first_probe = events.index("probe")
    assert events[:first_probe] == ["write"]
    assert set(events[first_probe:-2]) == {"probe"}
    assert events[-2:] == ["record", "read"]
    assert during_probe and all(seen == [None] for seen in during_probe)  # the row was there first
    (row,) = rig.warehouse.rows("personas")
    assert json.loads(row["setup_status_json"]) == returned["setup"]  # returned as stored


def test_wi_m3_21_a_failed_write_probes_nothing(rig):
    _save_scope(rig, resolution=_resolution())

    def broken(settings, row):
        raise store.StatementError("FAILED")

    rig.monkeypatch.setattr(personas, "_write_row", broken)
    assert _put(rig).status_code == 502
    assert rig.directory.calls == []


def test_wi_m3_21_an_observation_not_read_back_is_502(rig):
    _save_scope(rig, resolution=_resolution())
    rig.monkeypatch.setattr(personas, "_record_setup", lambda *a: None)
    assert _put(rig).status_code == 502


def test_wi_m3_21_record_setup_is_one_parameterised_update():
    seen = []
    original = store.execute
    try:
        store.execute = lambda settings, sql, params=None: seen.append((sql, params)) or []
        settings = SimpleNamespace(table=lambda name: f"`c`.`s`.{name}")
        personas._record_setup(settings, SCOPE, "p", '{"status": "ok"}')
    finally:
        store.execute = original
    assert seen == [("UPDATE `c`.`s`.personas SET setup_status_json = :setup_status_json "
                     "WHERE scope_id = :scope_id AND persona_id = :persona_id",
                     {"setup_status_json": '{"status": "ok"}', "scope_id": SCOPE,
                      "persona_id": "p"})]


# ── AC-05, AC-07: the registry ───────────────────────────────────────────────────

def test_wi_m3_21_upsert_stores_and_returns_the_persona(rig):
    _save_scope(rig)
    stored = _put(rig).json()
    assert {k: stored[k] for k in ("scope_id", "persona_id", "name", "role_group", "description",
                                   "domains", "expect_defaults", "created_by")} == {
        "scope_id": SCOPE, "persona_id": "finance-analyst", "name": "Finance analyst",
        "role_group": GROUP, "description": None, "domains": ["finance"],
        "expect_defaults": {}, "created_by": CALLER}  # api 1.200: expect_defaults is retired, always {}
    (row,) = rig.warehouse.rows("personas")
    assert json.loads(row["domains_json"]) == ["finance"]
    assert json.loads(row["setup_status_json"])["status"] == "missing"
    rig.client.put(f"/api/genie-one-eval/scopes/{SCOPE}/personas/finance-analyst",
                   headers={**ADMIN, "X-Forwarded-Email": "other-admin@example.com"},
                   json=_body(name="Finance lead"))
    (row,) = rig.warehouse.rows("personas")
    assert (row["name"], row["created_by"]) == ("Finance lead", CALLER)  # the creator stays


def test_wi_m3_21_a_non_admin_gets_403_and_nothing_is_written(rig):
    _save_scope(rig)
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    assert _put(rig, headers=MEMBER).status_code == 403
    assert _put(rig, headers=OTHER).status_code == 403
    assert rig.writes == [] and rig.directory.calls == []


def test_wi_m3_21_expect_defaults_is_retired_and_a_request_value_is_ignored(rig):
    # api 1.200: a persona's expectation is its group's access, so a request's
    # expect_defaults is accepted and stores nothing; a domain outside the scope is still refused (below)
    _save_scope(rig)
    response = _put(rig, expect_defaults={"legal": "refusal"})
    assert response.status_code == 200, response.text
    assert response.json()["expect_defaults"] == {}
    (row,) = rig.warehouse.rows("personas")
    assert json.loads(row["expect_defaults_json"] or "{}") == {}


@pytest.mark.parametrize(("changes", "field"), [
    ({"domains": ["finance", "legal"]}, "domains[1]"),
])
def test_wi_m3_21_domain_outside_the_scope_is_422(rig, changes, field):
    _save_scope(rig)
    response = _put(rig, **changes)
    assert response.status_code == 422
    assert response.json() == {"detail": f"{field}: domain_outside_scope: not one of the scope's "
                                         "domains", "code": "domain_outside_scope", "field": field}
    assert rig.writes == []


def test_wi_m3_21_base_is_reserved(rig):
    _save_scope(rig)
    assert _put(rig, persona_id="base").status_code == 422
    assert rig.writes == []


def test_wi_m3_21_empty_registry_is_an_empty_list(rig, g1e):
    assert rig.get(f"/scopes/{SCOPE}/personas").json() == {"scope_id": SCOPE, "personas": []}


def test_wi_m3_21_missing_tables_read_as_an_empty_registry(g1e):
    g1e.monkeypatch.setattr(personas, "probe_client", lambda: Directory())
    assert g1e.get(f"/scopes/{SCOPE}/personas").json() == {"scope_id": SCOPE, "personas": []}


def test_wi_m3_21_rows_are_keyed_by_scope(rig):
    _save_scope(rig)
    _put(rig)
    rig.warehouse.insert("personas", scope_id="another-scope", persona_id="spy", name="Spy",
                         role_group="spies", description=None, domains_json="[]",
                         expect_defaults_json=None, setup_status_json=None,
                         created_by=CALLER, updated_at="2026-11-05T10:00:00Z")
    ids = [p["persona_id"] for p in rig.get(f"/scopes/{SCOPE}/personas").json()["personas"]]
    assert ids == ["finance-analyst"]


@pytest.mark.parametrize("row", [
    {"domains_json": "not json"},
    {"domains_json": json.dumps({"schema_version": 1})},  # not a list
    {"role_group": "bad`group"},  # stored outside the allow-list
    {"setup_status_json": json.dumps({"status": "sparkly", "steps": [], "probed_at": None})},
])
def test_wi_m3_21_a_bad_row_is_left_out(rig, row):
    _save_scope(rig)
    _put(rig)
    rig.warehouse.insert("personas", **{
        "scope_id": SCOPE, "persona_id": "zz-broken", "name": "Broken", "role_group": "fine",
        "description": None, "domains_json": "[]", "expect_defaults_json": None,
        "setup_status_json": None, "created_by": CALLER, "updated_at": "2026-11-05T10:00:00Z",
        **row})
    response = rig.get(f"/scopes/{SCOPE}/personas")
    assert response.status_code == 200, response.text  # one bad row never fails the read
    assert [p["persona_id"] for p in response.json()["personas"]] == ["finance-analyst"]


def test_wi_m3_21_registry_read_failure_is_502(rig):
    def broken(settings, sql, params=None):
        raise store.StatementError(f"FAILED: {SECRET_ERROR}")

    rig.monkeypatch.setattr(store, "execute", broken)
    response = rig.get(f"/scopes/{SCOPE}/personas")
    assert response.status_code == 502
    assert SECRET_ERROR not in response.text and "kestrel" not in response.text


# ── AC-06: allow-lists, and no body logged ───────────────────────────────────────

@pytest.mark.parametrize(("field", "value"), [
    ("role_group", "evil`; DROP TABLE x; --"),
    ("role_group", 'quote"group'),
    ("role_group", " leading-space"),
    ("role_group", "g" * 129),
    ("role_group", "line\nbreak"),
    ("name", "tab\there"),
    ("name", "n" * 101),
    ("name", ""),
    ("description", "bell\x07"),
    ("description", "d" * 2001),
])
def test_wi_m3_21_persona_text_outside_the_allow_list_is_422(rig, field, value):
    _save_scope(rig)
    response = _put(rig, **{field: value})
    assert response.status_code == 422, response.text
    assert rig.writes == [] and rig.directory.calls == []


# Every Unicode category C character, not only ASCII's controls.
UNPRINTABLE = {"Cc NEL": "\x85", "Cc CR": "\r", "Cc DEL": "\x7f", "Cf RLO": "‮",
               "Cf ZWSP": "​", "Cf BOM": "﻿", "Cf tag": "\U000e0041",
               "Co private": "", "Cn unassigned": "͸"}


@pytest.mark.parametrize("field", ["name", "description"])
@pytest.mark.parametrize("char", list(UNPRINTABLE))
def test_wi_m3_21_unicode_category_c_is_422(rig, field, char):
    _save_scope(rig)
    response = _put(rig, **{field: f"Finance{UNPRINTABLE[char]}analyst"})
    assert response.status_code == 422, response.text
    assert rig.writes == []


@pytest.mark.parametrize("char", list(UNPRINTABLE) + ["Cs surrogate"])
def test_wi_m3_21_the_validators_refuse_category_c(char):
    text = f"a{UNPRINTABLE.get(char, chr(0xD800))}b"
    with pytest.raises(ValueError):
        personas.checked_persona_name(text)
    with pytest.raises(ValueError):
        checked_persona_description(text)


def test_wi_m3_21_only_tab_and_newline_are_allowed_and_only_in_a_description():
    assert checked_persona_description("a\tb\nc") == "a\tb\nc"
    for allowed in ("\t", "\n"):
        with pytest.raises(ValueError):
            personas.checked_persona_name(f"a{allowed}b")
    assert DESCRIPTION_ALLOWED == frozenset("\t\n")
    # Printable text outside ASCII stays: letters, marks, symbols, separators.
    for text in ("Финансы — analyst", "財務アナリスト", "Café́", "€ ✓", "a b"):
        assert personas.checked_persona_name(text) == text
        assert checked_persona_description(text) == text


def test_wi_m3_21_allowed_text_is_stored_exactly(rig):
    _save_scope(rig)
    text = {"name": "Finance — analyst (EMEA)", "role_group": "Genie Eval.finance_analyst-1",
            "description": "Line one\n\tline two"}
    stored = _put(rig, **text).json()
    assert {k: stored[k] for k in text} == text


def test_wi_m3_21_no_body_name_tag_or_upstream_message_is_logged(rig, caplog):
    caplog.set_level(logging.DEBUG)
    _save_scope(rig, _definition(((SECRET_TAG, SECRET_NAME),)), _carrying((SECRET_TAG,)))
    rig.directory.domain_rows = _listed(((SECRET_TAG, SECRET_NAME),))
    rig.directory.group_rows = PermissionError(SECRET_ERROR)
    rig.directory.grant_rows = {("catalog", "main"): PermissionError(SECRET_ERROR)}
    rig.get(f"/scopes/{SCOPE}/persona-suggestions")
    _put(rig, name=SECRET_NAME, role_group="genie-eval-desk", description=SECRET_NAME,
         domains=[SECRET_TAG], expect_defaults={})
    rig.get(f"/scopes/{SCOPE}/personas")
    rig.directory.domain_rows = PermissionError(SECRET_ERROR)
    rig.get(f"/scopes/{SCOPE}/persona-suggestions")
    # Every logger's records (the transport, below the SDK: test_wi_m3_21_personas_transport).
    logged = "\n".join(f"{r.name} {r.getMessage()} {r.exc_text or ''}" for r in caplog.records)
    for sentinel in (SECRET_TAG, SECRET_NAME, SECRET_ERROR, "kestrel", "genie-eval-desk"):
        assert sentinel not in logged, sentinel


# ── AC-03: the guard: the app issues no create or grant ─────────────────────────

MODULE = Path(personas.__file__)
# The SDK's writing calls (groups, grants, permissions, statements), by exact name.
_MUTATING = {"create", "update", "patch", "delete", "replace", "set_permissions",
             "update_permissions", "execute_statement"}


def _sql_text(node) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "{}" for v in node.values)
    return None


def _write_target(node) -> str | None:
    """The table expression a MERGE INTO or UPDATE f-string writes: its first part must be
    exactly the verb and a space, its second the formatted table."""
    if not (isinstance(node, ast.JoinedStr) and len(node.values) >= 2):
        return None
    verb, table = node.values[0], node.values[1]
    if not (isinstance(verb, ast.Constant) and verb.value in ("MERGE INTO ", "UPDATE ")
            and isinstance(table, ast.FormattedValue)):
        return None
    return ast.unparse(table.value)


def _guard_violations(source: str) -> list[str]:
    tree = ast.parse(source)
    found = []
    executes = dos = 0
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        name = node.func.attr
        if name in _MUTATING:
            found.append(f"call .{name}()")
        if name == "do":  # the probes' raw reads: a literal GET, nothing else
            dos += 1
            method = node.args[0] if node.args else None
            if not (isinstance(method, ast.Constant) and method.value == "GET") or any(
                    k.arg in (None, "method", "body", "data", "files") for k in node.keywords):
                found.append("a .do() that isn't a literal GET")
        if name == "execute":
            executes += 1
            sql = _sql_text(node.args[1]) if len(node.args) > 1 else None
            words = sql.split() if sql else []
            if sql is None:
                found.append("execute() with SQL that isn't written out")
            elif ";" in sql:
                found.append("execute() with more than one statement")
            elif words[:1] == ["SELECT"]:
                continue
            elif words[:2] == ["MERGE", "INTO"] or words[:1] == ["UPDATE"]:
                if _write_target(node.args[1]) != "settings.table('personas')":
                    found.append(f"a {words[0]} into another table")
            else:
                found.append(f"execute() runs {words[0] if words else 'nothing'}")
    if executes == 0 or dos == 0:
        found.append("no execute() or .do() found: the guard reads nothing")
    return found


def test_wi_m3_21_the_app_issues_no_create_or_grant():
    assert _guard_violations(MODULE.read_text(encoding="utf-8")) == []


@pytest.mark.parametrize("extra", [
    'store.execute(settings, f"GRANT SELECT ON TABLE x TO `{g}`")',
    'store.execute(settings, f"CREATE GROUP `{g}`")',
    "store.execute(settings, sql)",
    "ws.groups.create(display_name=g)",
    "ws.grants.update(securable_type='table', full_name='x')",
    'store.execute(settings, f"MERGE INTO {settings.table(\'scopes\')} AS t USING x")',
    'store.execute(settings, f"UPDATE {settings.table(\'scopes\')} SET x = 1")',
    'store.execute(settings, f"UPDATE {g} SET x = 1 -- {settings.table(\'personas\')}")',
    'store.execute(settings, "SELECT 1; DROP TABLE x")',
    'store.execute(settings, "select 1")',
    'store.execute(settings, "DELETE FROM x")',
    'ws.api_client.do("POST", "/api/2.0/preview/scim/v2/Groups")',
    "ws.api_client.do(sql, '/x')",
    "ws.api_client.do('GET', '/x', body={'a': 1})",
    "ws.api_client.do(method='PATCH', path='/x')",
])
def test_wi_m3_21_the_guard_refuses_each_form(extra):
    source = MODULE.read_text(encoding="utf-8") + f"\n\ndef _planted(settings, ws, g, sql):\n    {extra}\n"
    assert _guard_violations(source) != []


def test_wi_m3_21_write_row_is_one_parameterised_merge():
    seen = []
    original = store.execute
    try:
        store.execute = lambda settings, sql, params=None: seen.append((sql, params)) or []
        settings = SimpleNamespace(table=lambda name: f"`c`.`s`.{name}")
        row = {"scope_id": SCOPE, "persona_id": "p", "name": SECRET_NAME,
               "role_group": "g", "description": SECRET_NAME, "domains_json": "[]",
               "expect_defaults_json": "{}", "setup_status_json": "{}", "created_by": CALLER,
               "updated_at": "2026-11-05T10:00:00Z"}
        personas._write_row(settings, row)
    finally:
        store.execute = original
    ((sql, params),) = seen
    assert sql.startswith("MERGE INTO `c`.`s`.personas AS t USING (SELECT :scope_id AS scope_id")
    assert "ON t.scope_id = s.scope_id AND t.persona_id = s.persona_id" in sql
    update = sql.split("WHEN MATCHED THEN UPDATE SET ", 1)[1].split(" WHEN NOT MATCHED", 1)[0]
    assert "created_by" not in update  # the creator stays on update
    assert SECRET_NAME not in sql and params == row


# ── AC-WI-M3-21.4 restated (Q-01, uc 1.37, api 1.76): the evaluation job's Assume check ──────────

CHECKED_AT = "2026-11-24T09:00:00+00:00"


def _set_up(rig):
    """A saved persona whose group and data grant are in place, so the assume step decides."""
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    rig.warehouse.create_contract_tables("persona_assume_checks")


def _checked(rig, status, reason=None, role_group=GROUP, persona_id="finance-analyst", scope_id=SCOPE):
    rig.warehouse.insert("persona_assume_checks", scope_id=scope_id, persona_id=persona_id,
                         role_group=role_group, status=status, reason=reason,
                         run_id="3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", checked_at=CHECKED_AT)


def _assume(rig) -> tuple[str, dict]:
    (persona,) = rig.get(f"/scopes/{SCOPE}/personas").json()["personas"]
    return persona["setup"]["status"], persona["setup"]["steps"][1]


def test_wi_m3_21_assume_ok_from_the_jobs_check(rig):
    _set_up(rig)
    _checked(rig, "ok")
    _put(rig)
    status, step = _assume(rig)
    assert step["step"] == "assume" and step["status"] == "ok" and step["sql"] is None
    assert store.as_datetime(step["checked_at"]) == store.as_datetime(CHECKED_AT) and "reason" not in step
    assert status == "ok"  # every step in place and no members: the persona is set up


def test_wi_m3_21_assume_refused_is_missing_with_no_sql(rig):
    _set_up(rig)
    _checked(rig, "missing", "assume_refused")
    setup = _put(rig).json()["setup"]
    step = setup["steps"][1]
    assert (setup["status"], step["status"], step["sql"], step["reason"]) == (
        "missing", "missing", None, "assume_refused")
    assert store.as_datetime(step["checked_at"]) == store.as_datetime(CHECKED_AT)
    assert _assume(rig)[1] == step  # the list reads the same row


def test_wi_m3_21_assume_check_failed_is_unknown_with_its_reason(rig):
    _set_up(rig)
    _checked(rig, "unknown", "check_failed:OSError")
    _put(rig)
    status, step = _assume(rig)
    assert (status, step["status"], step["sql"], step["reason"]) == (
        "unknown", "unknown", None, "check_failed:OSError")
    assert step["checked_at"]


@pytest.mark.parametrize("row", [
    {"role_group": "genie-eval-old-name"},  # checked before the group was renamed
    {"persona_id": "someone-else"},
    {"scope_id": "another-scope"},
], ids=["old-role-group", "other-persona", "other-scope"])
def test_wi_m3_21_a_row_for_another_role_group_is_unknown(rig, row):
    _set_up(rig)
    _checked(rig, "ok", **row)
    _put(rig)
    status, step = _assume(rig)
    assert (status, step) == ("unknown", {"step": "assume", "status": "unknown", "sql": None,
                                          "reason": "not_checked_yet"})  # api 1.129


def test_wi_m3_21_no_checks_table_yet_is_unknown(rig):
    _save_scope(rig, resolution=_resolution())
    rig.directory.group_rows = {GROUP: []}
    rig.directory.grant_rows = _readable(GROUP)
    _put(rig)
    assert _assume(rig) == ("unknown", {"step": "assume", "status": "unknown", "sql": None,
                                        "reason": "not_checked_yet"})


@pytest.mark.parametrize("status, reason, shown", [
    ("sparkly", None, "unknown"),  # a status this version doesn't name: never ok
    ("ok", "check_failed:" + SECRET_ERROR, "ok"),  # a reason that isn't the contract's: dropped, never shown
    ("missing", "Permission denied", "missing"),
])
def test_wi_m3_21_an_odd_check_row_never_reads_ok_or_shows_text(rig, status, reason, shown):
    _set_up(rig)
    _checked(rig, status, reason)
    _put(rig)
    _, step = _assume(rig)
    assert step["status"] == shown and step["sql"] is None and "reason" not in step
    assert SECRET_ERROR not in json.dumps(step)
    if status == "sparkly":
        assert "checked_at" not in step  # nothing read from that row


def test_wi_m3_21_an_unreadable_check_is_unknown(rig, caplog):
    _set_up(rig)
    _checked(rig, "ok")
    _put(rig)
    warehouse = store.execute

    def broken(settings, sql, params=None):
        if "persona_assume_checks" in sql:
            raise store.StatementError(f"FAILED: {SECRET_ERROR}")
        return warehouse(settings, sql, params)

    rig.monkeypatch.setattr(store, "execute", broken)
    caplog.set_level(logging.DEBUG)
    assert _assume(rig) == ("unknown", {"step": "assume", "status": "unknown", "sql": None})
    assert SECRET_ERROR not in caplog.text


def test_wi_m3_21_the_check_is_read_by_key_with_parameters(rig):
    _set_up(rig)
    _checked(rig, "ok")
    _put(rig)
    reads = [s for s in rig.warehouse.statements if "persona_assume_checks" in s]
    assert reads and all(s.startswith("SELECT ") and ":scope_id" in s and ":persona_id" in s for s in reads)
    assert all(GROUP not in s and SCOPE not in s for s in reads)  # values travel as parameters


