"""WI-M2-20 lever generators: AC-25 to AC-29, R-29, R-30 (requirements).

Synthetic metadata only; every reader is a fake. Planted faults: plants_wi_m2_20_levers.py.
"""

from __future__ import annotations

import json

import pytest
from databricks.sdk.errors import DatabricksError, InternalError, NotFound, PermissionDenied

from genie_one_eval import sqlcheck
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.recommend import levers, templates
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.levers import access, comment
from genie_one_eval.recommend.levers.readers import TAGS_SQL, SqlDomainReader, WorkspaceDomains, names_from_pages
from genie_one_eval.scorers.context import MetadataAccessError, PageMeta, TableMeta
from genie_one_eval.store.sql import SqlError, SqlResult

ASSET = "main.sales.orders"
PRINCIPAL = "4f1c2b9e-0000-4000-8000-00000000e5a1"
PAGE_ID = "00000000-0000-4000-8000-000000000101"
TAG_COLUMNS = [{"name": n} for n in ("catalog_name", "schema_name", "table_name", "tag_name", "tag_value")]


def diag(category: str, asset_ref: str | None = f"table:{ASSET}", qid: str = "q-orders-1",
         owner_role: str = "curator") -> Diagnosis:
    return Diagnosis(run_id="run-1", question_id=qid, step=2, category=category, owner_role=owner_role,
                     asset_ref=asset_ref, reason="synthetic", confidence="exact", provisional=True,
                     inconsistent=False, secondary=[])


class Meta:
    def __init__(self, comment=None, error: Exception | None = None, missing: bool = False):
        self.comment, self.error, self.missing, self.calls = comment, error, missing, []

    def table(self, full_name):
        self.calls.append(full_name)
        if self.error is not None:
            raise self.error
        return None if self.missing else TableMeta(full_name=full_name, kind="table", comment=self.comment)


class Executor:
    def __init__(self, rows=(), *, error: Exception | None = None, incomplete: str | None = None):
        self.rows, self.error, self.incomplete, self.calls = list(rows), error, incomplete, []

    def execute(self, sql, params=()):
        self.calls.append(sql)
        if self.error is not None:
            raise self.error
        return SqlResult(columns=TAG_COLUMNS, rows=[list(r) for r in self.rows], incomplete=self.incomplete)


class Names:
    def __init__(self, answer=None, error: Exception | None = None):
        self.answer, self.error = answer if answer is not None else {}, error

    def domain_names(self):
        if self.error is not None:
            raise self.error
        return self.answer


def ctx_domains(rows=(), names=None, **kw) -> LeverContext:
    return LeverContext(domains=WorkspaceDomains(Executor(rows, **kw), names))


def string_values(text: str) -> list[str]:
    return [t.value for s in sqlcheck.statements(text) for t in s if t.kind == "string"]


# --- AC-25: the comment lever --------------------------------------------------------------------


@pytest.mark.parametrize("ref", [f"table:{ASSET}", "metric_view:main.finance.mv_revenue"])
@pytest.mark.parametrize("category", ["vague_context", "stale_context", "unsupported_claim"])
def test_wi_m2_20_levers_comment_extends_the_current_comment_whole_at_its_start(ref, category):
    current = "Orders placed online.\nOne row per order line; it's the 'gross' view."
    a = levers.build(diag(category, ref, owner_role="source_owner"), None, LeverContext(metadata=Meta(current)))
    assert (a.lever, a.action, a.current_text) == ("comment", "extend_comment", current)
    [value] = string_values(a.content)
    assert value.startswith(current) and value != current
    assert sqlcheck.statements(a.content)[0][0].value == "COMMENT"
    assert levers.validate("comment", a.content, current_text=current, target=ref)
    [(kind, item_ref, detail)] = levers.final_items(a, a.content, target=ref)
    assert (kind, item_ref) == ("comment_diff", ref)
    assert json.loads(detail) == {"current": current, "proposed": value}


@pytest.mark.parametrize("meta", [Meta(None), Meta("   "), Meta(missing=True), Meta(error=MetadataAccessError("browse", ASSET)),
                                  Meta(error=PermissionDenied("no")), None],
                         ids=["none", "blank", "missing", "unreadable", "sdk_refused", "no_reader"])
def test_wi_m2_20_levers_comment_with_no_readable_current_comment_is_add_comment(meta):
    a = levers.build(diag("vague_context"), None, LeverContext(metadata=meta))
    assert (a.lever, a.action, a.current_text, a.current_spans) == ("comment", "add_comment", None, ())
    assert json.loads(levers.final_items(a, a.content)[0][2])["current"] is None
    assert levers.validate("comment", a.content, target=f"table:{ASSET}")


def test_wi_m2_20_levers_comment_on_a_column_is_alter_column():
    a = levers.build(diag("stale_context", f"column:{ASSET}.net_amount"), None, LeverContext(metadata=Meta("x")))
    assert a.action == "add_comment"  # a column's comment isn't in MetadataReader: unread
    assert "ALTER TABLE main.sales.orders ALTER COLUMN net_amount COMMENT '" in a.content
    assert levers.validate("comment", a.content, target=f"column:{ASSET}.net_amount")
    assert set(a.identifiers) == {ASSET, "net_amount"}


@pytest.mark.parametrize("current", ["It's the \"net\" amount", "back\\slash and 'quotes'", "ends with a quote'",
                                     "-- not a comment; /* nor this */ 'x'"],
                         ids=["quote", "backslash", "trailing_quote", "sql_markers"])
def test_wi_m2_20_levers_comment_statements_parse_with_quotes_in_the_comment(current):
    a = levers.build(diag("vague_context"), None, LeverContext(metadata=Meta(current)))
    # parses, binds to the target and keeps the current text
    assert levers.validate("comment", a.content, current_text=current, target=f"table:{ASSET}")
    stmts = sqlcheck.statements(a.content)
    assert len(stmts) == 1 and comment.comment_text(stmts[0]) is not None
    assert string_values(a.content)[0].startswith(current)


def test_wi_m2_20_levers_comment_quotes_a_name_that_isnt_plain():
    a = levers.build(diag("vague_context", "table:main.sales.order-lines"), None, LeverContext())
    assert "COMMENT ON TABLE main.sales.`order-lines` IS" in a.content
    assert levers.validate("comment", a.content, target="table:main.sales.order-lines")
    assert set(a.identifiers) == {"main", "sales", "order-lines"}


@pytest.mark.parametrize("text", [
    "COMMENT ON TABLE main.s.t IS 'Orders.';",  # drops the current text
    "COMMENT ON TABLE main.s.t IS 'x Orders placed online.';",  # current text not at the start
    "SELECT 1;", "DROP TABLE main.s.t;", "COMMENT ON TABLE main.s.t IS 'Orders placed online.'; DROP TABLE main.s.t;",
    "COMMENT ON TABLE main.s.t IS 'unterminated;", "", "-- only a comment\n",
    "COMMENT ON TABLE a.b.c.d IS 'Orders placed online.';", "COMMENT ON TABLE main.s.t IS NULL;",
], ids=["dropped", "not_at_start", "select", "drop", "two_statements", "unterminated", "empty", "comment_only",
        "four_parts", "null"])
def test_wi_m2_20_levers_validate_refuses_a_comment_that_isnt_one(text):
    assert not levers.validate("comment", text, current_text="Orders placed online.", target="table:main.s.t")


def test_wi_m2_20_levers_validate_accepts_both_comment_forms():
    table = ("COMMENT ON TABLE `main`.sales.t IS 'Orders placed online. More.';\n"
             "COMMENT ON TABLE main.sales.t IS 'Orders placed online. Again.';")
    column = "ALTER TABLE main.sales.t ALTER COLUMN `c` COMMENT 'Orders placed online. And c.';"
    assert levers.validate("comment", table, current_text="Orders placed online.", target="table:main.sales.t")
    assert levers.validate("comment", column, current_text="Orders placed online.", target="column:main.sales.t.c")


# --- AC-26: the page lever -----------------------------------------------------------------------


def test_wi_m2_20_levers_page_has_a_definition_synonyms_and_related_assets():
    q = Question(id="q-orders-1", question="How many orders shipped?", key_terms=["shipped", "dispatched"])
    ctx = LeverContext(questions={q.id: q})
    a = levers.build(diag("missing_context"), None, ctx)
    assert (a.lever, a.action) == ("page", "create_page")
    assert "**Definition:** <to be written by the curator>" in a.content
    assert "**Synonyms:** shipped, dispatched" in a.content
    assert f"**Related assets:** {ASSET}" in a.content
    assert a.identifiers == (ASSET,)
    # The template meets its invariants; a whole Page is never a valid draft (only the prose is).
    assert levers.shortfall(a, a.content, [diag("missing_context")], ctx) is None
    assert not levers.validate("page", a.content) and a.prose == "<to be written by the curator>"


def test_wi_m2_20_levers_page_updates_a_cited_page():
    a = levers.build(diag("stale_context", f"page:{PAGE_ID}"), None, LeverContext())
    assert (a.lever, a.action) == ("page", "update_page")
    assert f"**Page:** {PAGE_ID}" in a.content and a.identifiers == (PAGE_ID,)


def test_wi_m2_20_levers_page_consolidation_puts_cited_and_expected_side_by_side():
    q = Question(id="q-orders-1", question="Net revenue?",
                 expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.finance.mv_revenue")])
    a = levers.build(diag("conflicting_definitions", f"page:{PAGE_ID}"), None, LeverContext(questions={q.id: q}))
    assert (a.lever, a.action) == ("page", "consolidate_pages")
    assert "| Cited | Expected |" in a.content
    assert f"| Page {PAGE_ID} | main.finance.mv_revenue |" in a.content
    assert set(a.identifiers) == {PAGE_ID, "main.finance.mv_revenue"}


@pytest.mark.parametrize("ref", [f"table:{ASSET}", f"column:{ASSET}.c", "metric_view:main.f.mv", f"page:{PAGE_ID}",
                                 "agent:01ef0000000000000000000000000001", "domain:finance", None])
@pytest.mark.parametrize("privilege", [None, "SELECT"])
def test_wi_m2_20_levers_hidden_never_gets_a_create_action(ref, privilege):
    d = diag("hidden_from_identity", ref, owner_role="platform_admin")
    a = levers.build(d, privilege, LeverContext(metadata=Meta("x"), domains=WorkspaceDomains(Executor()),
                                                eval_principal=PRINCIPAL))
    assert a.lever == "access" and not a.action.startswith("create_")


# --- AC-27: the domain lever ---------------------------------------------------------------------


def tag(table, key, value="", catalog="main", schema="sales"):
    return (catalog, schema, table, key, value)


DOMAIN_CASES = {
    "plain": ([tag("customers", "finance", "core")], "finance", "core"),
    "empty_value": ([tag("customers", "finance", None)], "finance", ""),
    "sub_domain": ([tag("customers", "Finance/Revenue", "")], "Finance/Revenue", ""),
    "other_catalog": ([tag("customers", "marketing", "x", catalog="other"), tag("leads", "marketing", "x", catalog="other"),
                       tag("customers", "finance", "core")], "finance", "core"),
    "most_used": ([tag("a", "ops"), tag("b", "finance", "core"), tag("c", "finance", "core")], "finance", "core"),
}


@pytest.mark.parametrize("case", list(DOMAIN_CASES))
def test_wi_m2_20_domain_plan_names_the_tag_key_and_value(case):
    rows, key, value = DOMAIN_CASES[case]
    ctx = ctx_domains(rows)
    a = levers.build(diag("missing_context"), None, ctx)
    assert (a.lever, a.action, a.reach) == ("domain", "assign_domain", "domain")
    assert f"| {ASSET} | {key} | {value or '(no value)'} |" in a.content
    assert f"**Domain:** {key}" in a.content  # no names reader: the tag name names it
    assert {ASSET, key} <= set(a.identifiers) and (not value or value in a.identifiers)
    assert "marketing" not in a.content
    assert dict(a.selected) == {"domain": key, "tag_key": key, "tag_value": value}  # Selected, not text
    assert levers.shortfall(a, a.content, [diag("missing_context")], ctx) is None
    assert not levers.validate("domain", a.content)


@pytest.mark.parametrize("rows", [[], [tag("customers", "finance", catalog="other")],
                                  [tag("customers", "finance", schema="hr")]], ids=["no_rows", "other_catalog", "other_schema"])
def test_wi_m2_20_domain_plan_creates_a_sub_domain_when_none_fits(rows):
    a = levers.build(diag("missing_context"), None, ctx_domains(rows))
    assert (a.lever, a.action) == ("domain", "create_subdomain")
    assert "create sub-domain <Parent>/sales" in a.content and f"| {ASSET} |" in a.content
    assert set(a.identifiers) == {ASSET, "sales"}


def test_wi_m2_20_domain_plan_with_names_counts_only_listed_keys_as_domains():
    rows = [tag("customers", "pii", "yes")]
    a = levers.build(diag("missing_context"), None, ctx_domains(rows, Names({"finance": ("Finance", None)})))
    assert a.action == "create_subdomain"


@pytest.mark.parametrize("names", [None, Names({"finance": ("Finance", None)})], ids=["tag_names", "api_names"])
def test_wi_m2_20_domain_lever_isnt_offered_for_an_asset_already_in_a_domain(names):
    rows = [tag("orders", "finance", "core"), tag("customers", "finance", "core")]
    a = levers.build(diag("missing_context"), None, ctx_domains(rows, names))
    assert (a.lever, a.action) == ("page", "create_page")


@pytest.mark.parametrize("ref", [f"page:{PAGE_ID}", f"column:{ASSET}.c", None])
def test_wi_m2_20_domain_lever_only_for_a_table_or_metric_view(ref):
    a = levers.build(diag("missing_context", ref), None, ctx_domains([tag("customers", "finance")]))
    assert (a.lever, a.action) == ("page", "create_page")


UNREADABLE = {
    "denied": dict(error=SqlError("PERMISSION_DENIED: no BROWSE", access_denied=True)),
    "denied_message": dict(error=SqlError("[INSUFFICIENT_PERMISSIONS] User does not have USE SCHEMA")),
    "sdk_denied": dict(error=PermissionDenied("no")),
    "failed": dict(error=SqlError("warehouse stopped")),
    "sdk_failed": dict(error=InternalError("boom")),
    "incomplete": dict(incomplete="truncated"),
}


@pytest.mark.parametrize("case", list(UNREADABLE))
def test_wi_m2_20_domain_lever_with_table_tags_unreadable_keeps_the_page_lever(case):
    a = levers.build(diag("missing_context"), None, ctx_domains([tag("customers", "finance", "core")], **UNREADABLE[case]))
    assert (a.lever, a.action) == ("page", "create_page")


@pytest.mark.parametrize("case,expect", [("denied", PermissionError), ("denied_message", PermissionError),
                                         ("sdk_denied", PermissionError), ("failed", OSError),
                                         ("sdk_failed", OSError), ("incomplete", OSError)])
def test_wi_m2_20_levers_sql_domain_reader_converts_errors_and_reads_one_select(case, expect):
    ex = Executor([tag("customers", "finance")], **UNREADABLE[case])
    with pytest.raises(expect) as info:
        SqlDomainReader(ex).table_tags()
    assert expect is OSError or isinstance(info.value, PermissionError)
    assert ex.calls == [TAGS_SQL] and sqlcheck.is_read_only(TAGS_SQL)


def test_wi_m2_20_levers_sql_domain_reader_reads_every_row():
    rows = [tag("customers", "finance", "core"), tag("t", "Finance/Revenue", None, catalog="x")]
    got = SqlDomainReader(Executor(rows)).table_tags()
    assert [tuple(r.values()) for r in got] == rows


@pytest.mark.parametrize("names", [Names(error=PermissionDenied("not authorized to access domains")),
                                   Names(error=NotFound("Not Found")), Names(error=InternalError("boom")),
                                   Names(error=DatabricksError("x")), Names(error=RuntimeError("x")),
                                   Names({}), Names({"finance": "not a pair"})],
                         ids=["denied", "not_found", "failed", "sdk_error", "any_exception", "empty", "not_in_shape"])
def test_wi_m2_20_domain_plan_uses_the_tag_name_when_the_domains_api_refuses(names):
    a = levers.build(diag("missing_context"), None, ctx_domains([tag("customers", "finance", "core")], names))
    assert (a.lever, a.action) == ("domain", "assign_domain")
    assert "**Domain:** finance\n" in a.content


def test_wi_m2_20_domain_plan_uses_the_domains_api_name_when_it_answers():
    names = Names({"finance": ("Finance and revenue", "Money in and out.")})
    a = levers.build(diag("missing_context"), None, ctx_domains([tag("customers", "finance", "core")], names))
    assert "**Domain:** Finance and revenue" in a.content and "Money in and out." in a.content
    assert set(a.identifiers) == {"finance", "core", ASSET}  # the names reader's text is content


def test_wi_m2_20_levers_workspace_domains_with_no_names_reader_is_empty():
    assert WorkspaceDomains(Executor()).domain_names() == {}


def dom(key="Finance", subtitle="", draft=False, **kw):
    """The recorded shape: ``name`` is the resource path; the name a person reads is the tag key's last
    segment, else the subtitle."""
    d = {"domain_id": "d1", "tag_key": key, "name": "domains/d1", "subtitle": subtitle, "description": "About.", **kw}
    if draft is not None:
        d["effective_draft"] = draft
    return d


@pytest.mark.parametrize("domain", [dom(key=None), dom(key=""), dom(key="/"), dom(key=" / ", subtitle="domains/d1"),
                                    dom(draft=True), dom(draft="false")],
                         ids=["no_tag_key", "empty_tag_key", "no_segment", "only_a_resource_path", "draft",
                              "draft_not_bool"])
def test_wi_m2_20_domain_names_skip_a_domain_not_in_the_listed_shape(domain):
    got = names_from_pages([{"domains": [domain, dom(key="Operations")]}])
    assert got == {"Operations": ("Operations", "About.")}


def test_wi_m2_20_domain_names_take_an_absent_draft_flag_as_published():
    assert names_from_pages([{"domains": [dom(draft=None)]}]) == {"Finance": ("Finance", "About.")}


def test_q26_domain_names_are_the_tag_keys_last_segment_never_the_resource_path():
    got = names_from_pages([{"domains": [dom(key="Example Airline Commercial/Loyalty"), dom(key="/", subtitle="Miles")]}])
    assert got == {"Example Airline Commercial/Loyalty": ("Loyalty", "About."), "/": ("Miles", "About.")}


def test_wi_m2_20_domain_names_read_every_page():
    pages = [{"domains": [dom()], "next_page_token": "t1"}, {"domains": [dom(key="ops")], "next_page_token": "t2"},
             {"domains": [dom(key="hr")]}]
    assert set(names_from_pages(pages)) == {"Finance", "ops", "hr"}


@pytest.mark.parametrize("pages", [
    [{"domains": [dom()], "next_page_token": "t1"}, {"domains": [dom(key="ops")], "next_page_token": "t1"}, {"domains": []}],
    [{"domains": [dom()], "next_page_token": "t1"}],
    [{"domains": [dom()]}, "not a page"],
    [{"domains": "not a list"}],
], ids=["repeated_token", "stops_early", "page_not_a_dict", "domains_not_a_list"])
def test_wi_m2_20_domain_names_fail_closed_to_tag_names(pages):
    assert names_from_pages(pages) == {}


def test_wi_m2_20_domain_names_drop_a_key_two_domains_name_differently():
    assert names_from_pages([{"domains": [dom(), dom(description="Other."), dom(key="Ops")]}]) == {
        "Ops": ("Ops", "About.")}


# --- AC-28: the access lever ---------------------------------------------------------------------


@pytest.mark.parametrize("ref,privilege,expect", [
    (f"table:{ASSET}", "USE CATALOG", "GRANT USE CATALOG ON CATALOG main TO"),
    (f"table:{ASSET}", "USE SCHEMA", "GRANT USE SCHEMA ON SCHEMA main.sales TO"),
    (f"table:{ASSET}", "SELECT", f"GRANT SELECT ON TABLE {ASSET} TO"),
    ("metric_view:main.finance.mv_churn", "SELECT", "GRANT SELECT ON TABLE main.finance.mv_churn TO"),
    (f"column:{ASSET}.c", "SELECT", f"GRANT SELECT ON TABLE {ASSET} TO"),
], ids=["use_catalog", "use_schema", "select", "metric_view", "column"])
def test_wi_m2_20_levers_access_grants_the_exact_missing_privilege(ref, privilege, expect):
    d = diag("hidden_from_identity", ref, owner_role="platform_admin")
    a = levers.build(d, privilege, LeverContext(eval_principal=PRINCIPAL))
    assert (a.lever, a.action, a.reach) == ("access", "grant_access", "asset")
    assert f"{expect} `{PRINCIPAL}`;" in a.content
    [stmt] = sqlcheck.statements(a.content)
    assert access.grant_parts(stmt) is not None and stmt[1].value == privilege.split()[0]
    assert PRINCIPAL in a.identifiers and expect.split(" ON ")[1].split()[1] in a.identifiers
    assert any(k == "reach" for k, _ in a.prerequisites)
    assert levers.validate("access", a.content)
    assert d.owner_role == "platform_admin"  # the record's owner role is the diagnosis's, untouched


def test_wi_m2_20_levers_access_names_a_placeholder_when_the_identity_is_unknown():
    a = levers.build(diag("hidden_from_identity", owner_role="platform_admin"), "SELECT", LeverContext())
    assert f"GRANT SELECT ON TABLE {ASSET} TO `<evaluation-identity>`;" in a.content
    assert levers.validate("access", a.content) and a.identifiers == (ASSET,)


@pytest.mark.parametrize("ref,privilege", [(f"table:{ASSET}", None), (f"table:{ASSET}", "MODIFY"),
                                           (f"page:{PAGE_ID}", "SELECT"), (None, "SELECT")],
                         ids=["unknown", "not_a_read_privilege", "page", "question"])
def test_wi_m2_20_levers_access_confirms_intent_when_the_privilege_isnt_known(ref, privilege):
    a = levers.build(diag("hidden_from_identity", ref, owner_role="platform_admin"), privilege,
                     LeverContext(eval_principal=PRINCIPAL))
    assert (a.lever, a.action) == ("access", "confirm_intent")
    assert f"`{PRINCIPAL}`" in a.content and "GRANT" not in a.content.split("or grant")[0]
    assert sqlcheck.statements(a.content) == [] and levers.validate("access", a.content)


# --- AC-29: Auto-Optimize seeds ------------------------------------------------------------------


@pytest.mark.parametrize("category", ["wrong_query_in_agent", "wrong_agent"])
def test_wi_m2_20_levers_seeds_of_a_curated_question_carry_no_text_or_sql(category):
    """recommendation 1.11: a curated question has no stored shape, so its seed is the template's
    question-ID form, never the question's text or reference SQL."""
    q = Question(id="q-orders-1", question="How many orders shipped last week?",
                 reference_sql="SELECT count(*) FROM main.sales.orders WHERE status = 'shipped'")
    a = levers.build(diag(category, "agent:01ef0000000000000000000000000001", owner_role="agent_author"), None,
                     LeverContext(questions={q.id: q}))
    assert (a.lever, a.action) == ("auto_optimize_seeds", "seed_benchmark")
    assert a.content == templates.template(diag(category, "agent:01ef0000000000000000000000000001")).content
    assert q.question not in a.content and "SELECT" not in a.content
    assert levers.validate("auto_optimize_seeds", a.content) is False  # the template is not a shape document


def test_wi_m2_20_levers_seeds_without_the_question_fall_back_to_the_template():
    a = levers.build(diag("wrong_query_in_agent", None), None, LeverContext())
    assert (a.lever, a.action) == ("auto_optimize_seeds", "seed_benchmark")
    assert a.content == templates.template(diag("wrong_query_in_agent", None)).content


def test_wi_m2_20_levers_benchmark_fix_keeps_the_template():
    d = diag("benchmark_fix", None, owner_role="question_set_author")
    a = levers.build(d, None, LeverContext())
    assert (a.lever, a.action, a.content) == ("benchmark_fix", "fix_reference", templates.template(d).content)


# --- identifiers -----------------------------------------------------------------------------------


def _cases():
    q = Question(id="q-orders-1", question="Net revenue?", key_terms=["net"],
                 expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.finance.mv_revenue")])
    full = LeverContext(metadata=Meta("Orders placed online."), eval_principal=PRINCIPAL, questions={q.id: q},
                        domains=WorkspaceDomains(Executor([tag("customers", "finance", "core")]),
                                                 Names({"finance": ("Finance", "Money.")})))
    yield "comment", diag("vague_context"), None, full, {ASSET}
    yield "column", diag("vague_context", f"column:{ASSET}.amount"), None, full, {ASSET, "amount"}
    yield "page", diag("missing_context", "metric_view:main.f.mv"), None, LeverContext(), {"main.f.mv"}
    yield "update_page", diag("stale_context", f"page:{PAGE_ID}"), None, full, {PAGE_ID}
    yield "consolidate", diag("conflicting_definitions", f"table:{ASSET}"), None, full, {ASSET, "main.finance.mv_revenue"}
    yield "domain", diag("missing_context"), None, full, {ASSET, "finance", "core"}
    yield "subdomain", diag("missing_context"), None, ctx_domains([]), {ASSET, "sales"}
    yield "grant", diag("hidden_from_identity"), "USE SCHEMA", full, {"main.sales", PRINCIPAL}
    yield "confirm", diag("hidden_from_identity", f"page:{PAGE_ID}"), None, full, {PAGE_ID, PRINCIPAL}


@pytest.mark.parametrize("case", list(_cases()), ids=[c[0] for c in _cases()])
def test_wi_m2_20_levers_every_value_copied_from_metadata_is_in_identifiers(case):
    _, d, privilege, ctx, copied = case
    a = levers.build(d, privilege, ctx)
    for value in copied:
        assert value in a.content, value
    assert copied <= set(a.identifiers)
    assert all(i in a.content for i in a.identifiers)


def test_wi_m2_20_levers_validate_refuses_an_unknown_lever_or_an_empty_text():
    assert not levers.validate("metric_view", "anything")
    assert not levers.validate("page", "  \n") and not levers.validate("domain", "")
    assert not levers.validate("auto_optimize_seeds", '{"benchmarks": []}')
    assert not levers.validate("access", "GRANT ALL PRIVILEGES ON TABLE a.b.c TO `x`;")


# --- F-049 review r1 (round 2): the shipped artifact's invariants (R-36) ---------------------------


class PageReader:
    """A metadata reader with one Page (and no table comment)."""

    def __init__(self, page: PageMeta | None = None, error: Exception | None = None):
        self.page_meta, self.error, self.calls = page, error, []

    def table(self, full_name):
        return None

    def page(self, page_id):
        self.calls.append(page_id)
        if self.error is not None:
            raise self.error
        return self.page_meta


def _group_ctx() -> LeverContext:
    qs = [Question(id="q-orders-1", question="How many orders shipped?", key_terms=["shipped"],
                   reference_sql="SELECT 1", expected_sources=[ExpectedSource(kind="table_or_metric_view",
                                                                               ref="main.finance.mv_revenue")]),
          Question(id="q-orders-2", question="Orders dispatched last week?", key_terms=["dispatched", "shipped"],
                   expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.sales.shipments")])]
    return LeverContext(questions={q.id: q for q in qs})


@pytest.mark.parametrize("case", ["seeds", "page_synonyms", "consolidation"])
def test_wi_m2_20_levers_r5_a_group_is_built_from_every_member(case):
    ctx = _group_ctx()
    category, ref, owner = {"seeds": ("wrong_query_in_agent", "agent:01ef0000000000000000000000000001", "agent_author"),
                            "page_synonyms": ("missing_context", f"column:{ASSET}.c", "curator"),
                            "consolidation": ("conflicting_definitions", f"table:{ASSET}", "curator")}[case]
    members = [diag(category, ref, qid=q, owner_role=owner) for q in ("q-orders-1", "q-orders-2")]
    a = levers.build(members, None, ctx)
    if case == "seeds":  # curated questions: no stored shape, so the template's form, no question text
        assert a.content == templates.template(members[0]).content
        assert "How many orders shipped?" not in a.content and "SELECT 1" not in a.content
    else:
        assert "**Synonyms:** shipped, dispatched\n" in a.content
    if case == "consolidation":
        assert f"| {ASSET} | main.finance.mv_revenue |" in a.content and "|  | main.sales.shipments |" in a.content
        assert {ASSET, "main.finance.mv_revenue", "main.sales.shipments"} <= set(a.identifiers)
    if case != "seeds":  # the seeds are curated questions' template form here: no shape, so no group to build from
        assert levers.build(members[0], None, ctx).content != a.content  # a lone diagnosis is a group of one


R3_CASES = {
    # (target, text, valid)
    "table": (f"table:{ASSET}", f"COMMENT ON TABLE {ASSET} IS 'Orders. More.';", True),
    "case_and_quotes": (f"table:{ASSET}", "COMMENT ON TABLE `Main`.SALES.`orders` IS 'Orders. More.';", True),
    "metric_view": ("metric_view:main.f.mv", "COMMENT ON TABLE main.f.mv IS 'Orders. More.';", True),
    "column": (f"column:{ASSET}.c", f"ALTER TABLE {ASSET} ALTER COLUMN `C` COMMENT 'Orders. More.';", True),
    "same_target_twice": (f"table:{ASSET}", f"COMMENT ON TABLE {ASSET} IS 'Orders. A.'; "
                                            f"COMMENT ON TABLE {ASSET} IS 'Orders. B.';", True),
    "other_table": (f"table:{ASSET}", "COMMENT ON TABLE main.sales.customers IS 'Orders. More.';", False),
    "other_schema": (f"table:{ASSET}", "COMMENT ON TABLE main.hr.orders IS 'Orders. More.';", False),
    "short_name": (f"table:{ASSET}", "COMMENT ON TABLE orders IS 'Orders. More.';", False),
    "other_column": (f"column:{ASSET}.c", f"ALTER TABLE {ASSET} ALTER COLUMN d COMMENT 'Orders. More.';", False),
    "column_of_other_table": (f"column:{ASSET}.c", "ALTER TABLE main.sales.t ALTER COLUMN c COMMENT 'Orders. More.';",
                              False),
    "column_on_a_table_target": (f"table:{ASSET}", f"ALTER TABLE {ASSET} ALTER COLUMN c COMMENT 'Orders. More.';",
                                 False),
    "table_on_a_column_target": (f"column:{ASSET}.c", f"COMMENT ON TABLE {ASSET} IS 'Orders. More.';", False),
    "several_targets": (f"table:{ASSET}", f"COMMENT ON TABLE {ASSET} IS 'Orders. A.'; "
                                          "COMMENT ON TABLE main.sales.customers IS 'Orders. B.';", False),
    "keeps_no_current_text": (f"table:{ASSET}", f"COMMENT ON TABLE {ASSET} IS 'More.';", False),
    "no_target": (None, f"COMMENT ON TABLE {ASSET} IS 'Orders. More.';", False),
    "page_target": (f"page:{PAGE_ID}", f"COMMENT ON TABLE {ASSET} IS 'Orders. More.';", False),
}


@pytest.mark.parametrize("case", list(R3_CASES))
def test_wi_m2_20_levers_r3_a_comment_draft_must_bind_every_statement_to_the_target(case):
    target, text, ok = R3_CASES[case]
    assert levers.validate("comment", text, current_text="Orders.", target=target) is ok


def test_wi_m2_20_levers_r4_the_keep_existing_text_warning_survives_a_draft():
    ref = f"column:{ASSET}.net_amount"
    a = levers.build(diag("stale_context", ref), None, LeverContext(metadata=Meta("x")))
    assert templates.KEEP_EXISTING_TEXT in a.prerequisites
    # A draft that drops the warning line from the content is still valid; the prerequisite is the
    # Artifact's, which no draft rewrites, so the shipped recommendation still carries it.
    draft = f"ALTER TABLE {ASSET} ALTER COLUMN net_amount COMMENT 'Net of refunds.';"
    assert levers.validate("comment", draft, target=ref) and KEEP_LINE not in draft
    assert templates.KEEP_EXISTING_TEXT in templates.template(diag("stale_context", ref)).prerequisites
    table = levers.build(diag("stale_context"), None, LeverContext(metadata=Meta("x")))
    assert templates.KEEP_EXISTING_TEXT not in table.prerequisites  # a table's comment is read


KEEP_LINE = templates.KEEP_EXISTING_TEXT[1]


@pytest.mark.parametrize("current", ["It's the 'gross' view", "Up 12% since 2023; back\\slash"],
                         ids=["apostrophe", "number_and_backslash"])
def test_wi_m2_20_levers_r6_current_spans_hold_the_current_text_as_written(current):
    a = levers.build(diag("vague_context"), None, LeverContext(metadata=Meta(current)))
    [(start, end)] = a.current_spans
    assert a.content[start:end] == comment.sql_string(current)[1:-1]  # the literal's escaped form
    assert a.content[start - 1] == "'" and string_values(a.content)[0].startswith(current)


def test_wi_m2_20_levers_r7_the_comment_diff_is_the_final_texts():
    current = "Orders placed online."
    ref = f"table:{ASSET}"
    a = levers.build(diag("vague_context"), None, LeverContext(metadata=Meta(current)))
    assert not any(kind == "comment_diff" for kind, _, _ in a.items)
    draft = f"COMMENT ON TABLE {ASSET} IS 'Orders placed online.\n\nOne row per order line.';"
    assert levers.validate("comment", draft, current_text=current, target=ref)
    [(kind, item_ref, detail)] = levers.final_items(a, draft, target=ref)
    assert (kind, item_ref) == ("comment_diff", ref)
    assert json.loads(detail) == {"current": current, "proposed": "Orders placed online.\n\nOne row per order line."}
    [(_, _, template_detail)] = levers.final_items(a, a.content, target=ref)
    assert json.loads(template_detail)["proposed"] == string_values(a.content)[0]
    with pytest.raises(ValueError):
        levers.final_items(a, "SELECT 1;", target=ref)
    page = levers.build(diag("missing_context"), None, LeverContext())
    assert levers.final_items(page, page.content) == page.items


PAGE_TEXT = "Net revenue: gross minus refunds.\nIt's 12% of 'gross'."
R8_CASES = {
    "published": (PageReader(PageMeta(page_id=PAGE_ID, title="Revenue", text=PAGE_TEXT)), PAGE_TEXT, None),
    "unreadable": (PageReader(error=MetadataAccessError("app_sp.scope_catalog.browse", PAGE_ID)), None,
                   "page_text_unreadable"),
    "text_unreadable": (PageReader(PageMeta(page_id=PAGE_ID, title="Revenue", text=None)), None, "page_text_unreadable"),
    "missing": (PageReader(None), None, "page_text_unreadable"),
    "no_reader": (None, None, "page_text_unreadable"),
    "draft": (PageReader(PageMeta(page_id=PAGE_ID, title="Revenue", text=PAGE_TEXT, draft=True)), None, "page_is_draft"),
}


@pytest.mark.parametrize("category", ["stale_context", "conflicting_definitions"])
@pytest.mark.parametrize("case", list(R8_CASES))
def test_wi_m2_20_levers_r8_the_pages_current_text_is_read(case, category):
    reader, current, prerequisite = R8_CASES[case]
    if reader is not None:
        reader.calls.clear()
    ctx = LeverContext(metadata=reader)
    a = levers.build(diag(category, f"page:{PAGE_ID}"), None, ctx)
    assert a.action == ("update_page" if category == "stale_context" else "consolidate_pages")
    assert a.current_text == current
    kinds = [k for k, _ in a.prerequisites]
    if current is None:
        assert prerequisite in kinds and a.current_spans == () and "It's 12%" not in a.content
    else:
        [(start, end)] = a.current_spans
        assert a.content[start:end] == PAGE_TEXT
        assert not {"page_text_unreadable", "page_is_draft"} & set(kinds)
    if reader is not None:
        assert reader.calls == [PAGE_ID]
    assert levers.shortfall(a, a.content, [diag(category, f"page:{PAGE_ID}")], ctx) is None


def test_wi_m2_20_levers_r2_a_domain_description_is_content_not_an_identifier():
    names = Names({"finance": ("Finance and revenue", "Net revenue was 12.5M in 2023.")})
    a = levers.build(diag("missing_context"), None, ctx_domains([tag("customers", "finance", "core")], names))
    assert "Net revenue was 12.5M in 2023." in a.content and "**Domain:** Finance and revenue" in a.content
    assert set(a.identifiers) == {ASSET, "finance", "core"}
    assert all(" " not in i for i in a.identifiers)
    spaced = levers.build(diag("missing_context"), None, ctx_domains([tag("customers", "finance", "Core revenue")]))
    assert "Core revenue" in spaced.content and "Core revenue" not in spaced.identifiers
