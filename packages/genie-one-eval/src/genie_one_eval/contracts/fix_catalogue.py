"""The fix catalogue (package/fix_catalogue.yaml@1.0): one row per fix kind, in CM-1's layer order.

One source for the path from a cause to its fix: ``recommend`` reads the levers table (destination and owner role),
``templates`` and ``levers`` are tested against the rows (a template's lever and action is a built row for its
cause), and ``owners`` names the privilege a fix's owner must hold. ``attribution/rules.py`` reads the catalogue's
causes in its last step.

The YAML is the contract; this module is its Python mirror, and a test holds the two equal. Nothing here reads a
workspace or writes anything. A row's ``status`` says whether the code produces it (``built``) or only the contract
holds it (``designed``).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

CATALOGUE_VERSION = "1.3"

LAYERS = ("context", "routing", "agent", "access")  # diagnosis.yaml layers
SUBLAYERS = ("pages", "metric_views", "comments", "domains")  # diagnosis.yaml context_sublayers
APPLIERS = ("drafted", "run_as_person", "handoff_gso", "never")  # Applied methods
STATUSES = ("built", "designed")
OWNER_ROLES = ("curator", "metric_view_author", "domain_curator", "source_owner", "platform_admin", "agent_author",
               "question_set_author", "admin", "tool_owner")  # tool_owner is designed, not currently generated
FIREWALLS = ("genie_context", "genie_one", "asset_owner", "agent_author", "benchmark_owner", "gso_gate",
             "template_only", "fixed_template")


@dataclass(frozen=True)
class Lever:
    id: str
    destination: str
    owner_role: str
    status: str


@dataclass(frozen=True)
class Row:
    id: str
    layer: str
    sublayer: str | None
    cause: str
    ref_kind: tuple[str, ...]
    lever: str
    action: str
    owner_role: str
    owner_privilege: str
    applier: str
    firewall: str
    status: str

    def as_dict(self) -> dict:
        """The row as the YAML holds it (ref_kind as a list)."""
        out = asdict(self)
        out["ref_kind"] = list(self.ref_kind)
        return out


# The levers, as the YAML's levers list. The six built ones are recommendation.yaml's levers.
LEVERS: tuple[Lever, ...] = (
    Lever("comment", "genie_context", "source_owner", "built"),
    Lever("page", "genie_context", "curator", "built"),
    Lever("domain", "genie_context", "domain_curator", "built"),
    Lever("access", "asset_owner", "platform_admin", "built"),
    Lever("auto_optimize_seeds", "agent_author", "agent_author", "built"),
    Lever("benchmark_fix", "benchmark_owner", "question_set_author", "built"),
    Lever("gso_handoff", "gso_gate", "agent_author", "built"),
    Lever("metric_view_ddl", "template_only", "metric_view_author", "designed"),
    Lever("tag", "template_only", "source_owner", "designed"),
    Lever("tool_description", "genie_context", "tool_owner", "designed"),
    Lever("repeatability_note", "agent_author", "agent_author", "built"),
    Lever("sample_questions", "genie_context", "agent_author", "designed"),
    Lever("create_agent", "genie_context", "agent_author", "designed"),
    Lever("access_removal", "asset_owner", "source_owner", "built"),
)

_DOMAIN_OWNER = ("the domain's Business owner, then its Technical owner; MANAGE DOMAIN when neither is set")
_PAGE_OWNER = "MANAGE DISCOVER holders (PP-1); named as the fallback when none is visible"


def _row(id, layer, sublayer, cause, ref_kind, lever, action, owner_role, owner_privilege, applier, firewall,
         status) -> Row:
    return Row(id, layer, sublayer, cause, tuple(ref_kind), lever, action, owner_role, owner_privilege, applier,
               firewall, status)


ROWS: tuple[Row, ...] = (
    # --- Domain ---
    _row("domain.assign_domain", "context", "domains", "missing_context", ("table", "metric_view"), "domain",
         "assign_domain", "domain_curator", _DOMAIN_OWNER, "drafted", "genie_context", "built"),
    _row("domain.assign_domain_scope", "context", "domains", "out_of_scope_agent", ("domain",), "domain",
         "assign_domain", "domain_curator", _DOMAIN_OWNER, "drafted", "genie_context", "built"),
    _row("domain.create_subdomain", "context", "domains", "missing_context", ("table", "metric_view"), "domain",
         "create_subdomain", "domain_curator", "MANAGE DOMAIN on the parent domain", "drafted", "genie_context", "built"),
    _row("domain.describe_or_own", "context", "domains", "out_of_scope_source", ("domain",), "domain",
         "set_description", "domain_curator",
         "MANAGE DOMAIN on the domain; owners are set in Catalog Explorer and linked, never written (ADR-117)",
         "drafted", "genie_context", "designed"),
    # --- Page ---
    _row("page.create_page", "context", "pages", "missing_context", ("none", "table", "metric_view"), "page",
         "create_page", "curator", _PAGE_OWNER, "drafted", "genie_context", "built"),
    _row("page.update_page", "context", "pages", "vague_context", ("page",), "page", "update_page", "curator",
         _PAGE_OWNER, "drafted", "genie_context", "built"),
    _row("page.consolidate_pages", "context", "pages", "conflicting_definitions", ("page", "table", "metric_view"),
         "page", "consolidate_pages", "curator", _PAGE_OWNER, "drafted", "genie_context", "built"),
    # --- Genie Agent ---
    _row("agent.seed_shape", "agent", None, "wrong_agent", ("agent",), "auto_optimize_seeds", "seed_benchmark",
         "agent_author", "CAN_MANAGE on the agent; the seeds are the question's shape, never its text or SQL",
         "handoff_gso", "agent_author", "built"),
    _row("agent.seed_shape_wrong_query", "agent", None, "wrong_query_in_agent", ("agent",), "auto_optimize_seeds",
         "seed_benchmark", "agent_author", "CAN_MANAGE on the agent", "handoff_gso", "agent_author", "built"),
    _row("agent.update_instructions", "agent", None, "vague_context", ("agent",), "gso_handoff",
         "update_instruction_section", "agent_author",
         "CAN_MANAGE on the agent starts the GSO run (GSO lever 5)", "handoff_gso", "gso_gate", "built"),
    _row("agent.add_table", "agent", None, "wrong_agent", ("table", "metric_view"), "gso_handoff", "add_table",
         "agent_author",
         "CAN_MANAGE on the agent starts the run; the asset owner's SELECT grant is run as the person (ADR-119)",
         "handoff_gso", "gso_gate", "designed"),
    _row("agent.remove_table", "agent", None, "wrong_agent", ("table", "metric_view"), "gso_handoff", "remove_table",
         "agent_author", "CAN_MANAGE on the agent starts the run", "handoff_gso", "gso_gate", "designed"),
    _row("agent.add_join", "agent", None, "wrong_query_in_agent", ("agent",), "gso_handoff", "add_join_spec",
         "agent_author", "CAN_MANAGE on the agent starts the run (GSO lever 4)", "handoff_gso", "gso_gate", "designed"),
    _row("agent.add_example_sql", "agent", None, "wrong_query_in_agent", ("agent",), "gso_handoff", "add_example_sql",
         "agent_author", "CAN_MANAGE on the agent starts the run; the shape, never the SQL (GSO lever 5)",
         "handoff_gso", "gso_gate", "designed"),
    _row("agent.add_snippet", "agent", None, "wrong_query_in_agent", ("agent",), "gso_handoff",
         "add_sql_snippet_measure", "agent_author", "CAN_MANAGE on the agent starts the run (GSO lever 6)",
         "handoff_gso", "gso_gate", "designed"),
    _row("agent.sample_questions", "agent", None, "vague_context", ("agent",), "sample_questions",
         "draft_sample_questions", "agent_author",
         "CAN_MANAGE on the agent; config.sample_questions text for its author", "drafted", "genie_context", "designed"),
    _row("agent.create", "agent", None, "out_of_scope_agent", ("none",), "create_agent", "create_agent_plan",
         "agent_author", "create rights in the target folder; run as the person", "run_as_person", "genie_context",
         "designed"),
    # --- Dashboard ---
    _row("dashboard.update_description", "context", None, "stale_context", ("dashboard",), "comment",
         "update_description", "source_owner", "CAN_MANAGE on the dashboard", "drafted", "genie_context", "designed"),
    # --- Metric view ---
    _row("metric_view.update_measure_attached", "agent", "metric_views", "wrong_query_in_agent", ("metric_view",),
         "gso_handoff", "update_mv_measure", "metric_view_author",
         "CAN_MANAGE on the agent starts the run (GSO lever 2: add_mv_measure, update_mv_measure, add_mv_dimension); "
         "the metric view's owner applies its own YAML", "handoff_gso", "gso_gate", "designed"),
    _row("metric_view.create_unattached", "context", "metric_views", "missing_context", ("metric_view",),
         "metric_view_ddl", "create_metric_view_ddl", "metric_view_author",
         "the UC owner, with CREATE on the schema; the owner reviews and applies the DDL", "drafted", "template_only",
         "designed"),
    _row("metric_view.comment", "context", "metric_views", "missing_context", ("metric_view",), "comment",
         "extend_comment", "metric_view_author", "the UC owner", "drafted", "genie_context", "built"),
    _row("metric_view.synonym", "context", "metric_views", "defined_term_cited", ("metric_view",), "comment",
         "add_synonym", "metric_view_author",
         "the UC owner; no GSO patch carries a metric view synonym", "drafted", "genie_context", "designed"),
    # --- Table or view ---
    _row("table.comment", "context", "comments", "stale_context", ("table", "column"), "comment", "extend_comment",
         "source_owner", "the UC owner, or MANAGE on the table", "drafted", "genie_context", "built"),
    _row("table.add_comment", "context", "comments", "vague_context", ("table", "column"), "comment", "add_comment",
         "source_owner", "the UC owner, or MANAGE on the table", "drafted", "genie_context", "built"),
    _row("table.certify_or_deprecate", "context", "comments", "deprecated_cited", ("table", "view", "metric_view"),
         "tag", "tag_plan", "source_owner",
         "the UC owner, with APPLY TAG; the tag plan is never applied by the app", "drafted", "template_only",
         "designed"),
    # The diagnosis owner (source_owner) is among this row's owner roles; no behaviour change.
    _row("source.unsupported_claim", "context", "comments", "unsupported_claim", ("table", "view", "metric_view"),
         "comment", "extend_comment", "source_owner",
         "the UC owner, or MANAGE on the table; the owner states or corrects the claim in the asset's comment",
         "drafted", "genie_context", "designed"),
    # Point less certified sources to more certified ones.
    _row("source.point_to_certified", "context", "pages", "uncertified_source", ("table", "view", "metric_view"),
         "page", "point_to_certified", "curator", _PAGE_OWNER, "drafted", "genie_context", "built"),
    _row("view.comment", "context", "comments", "vague_context", ("view",), "comment", "extend_comment",
         "source_owner", "the UC owner", "drafted", "genie_context", "designed"),
    _row("view.create", "context", "comments", "missing_context", ("view",), "metric_view_ddl", "create_view",
         "source_owner",
         "the UC owner, with CREATE on the schema; proposed from repeated GSO join or measure handoffs on one table set",
         "drafted", "template_only", "designed"),
    # --- Skill and MCP server ---
    _row("mcp.tool_description", "routing", None, "tool_not_used", ("mcp", "mcp_tool"), "tool_description",
         "update_tool_description", "tool_owner",
         "the owner of the UC connection behind the external MCP server; a managed server resolves to the underlying "
         "asset's owner (ADR-116 section 5.2)", "drafted", "genie_context", "designed"),
    _row("skill.description", "routing", None, "tool_not_used", ("skill",), "tool_description",
         "update_tool_description", "tool_owner", "the skill's author; no signal yet (ADR-116 section 5.3)", "drafted",
         "genie_context", "designed"),
    # --- Permissions, persona-aware ---
    _row("access.grant_persona", "access", None, "hidden_from_identity",
         ("table", "metric_view", "column", "page"), "access", "grant_access", "platform_admin",
         "the object owner, or MANAGE on it; the grant goes to the persona's asking group (ADR-118), never "
         "<evaluation-identity>", "run_as_person", "asset_owner", "built"),
    _row("access.confirm_intent", "access", None, "hidden_from_identity",
         ("table", "metric_view", "column", "page", "none"), "access", "confirm_intent", "platform_admin",
         "the object owner, or MANAGE on it, when no privilege is known", "drafted", "asset_owner", "built"),
    _row("access.revoke_too_much", "access", None, "too_much_access", ("table", "metric_view"), "access_removal",
         "revoke_access", "source_owner",
         "the UC owner, or MANAGE on the object; a drafted REVOKE the app never runs (ADR-119 excludes REVOKE)",
         "drafted", "fixed_template", "built"),
    # --- Benchmark and repeatability ---
    _row("benchmark.fix_reference", None, None, "benchmark_fix", ("question",), "benchmark_fix", "fix_reference",
         "question_set_author", "the question-set author", "drafted", "benchmark_owner", "built"),
    _row("repeatability.note", "agent", None, "ambiguous_repeatable", ("agent", "question"), "repeatability_note",
         "review_repeatability", "agent_author",
         "CAN_MANAGE on the agent when its answer changes between repeats; the question-set author only when the "
         "reference SQL admits two answers (ADR-120 answer 2)", "drafted", "agent_author", "built"),
)


def rows_for(cause: str, ref_kind: str) -> tuple[Row, ...]:
    """The catalogue rows for a cause at a ref kind, in catalogue order (empty when none)."""
    return tuple(r for r in ROWS if r.cause == cause and ref_kind in r.ref_kind)


def lever_table() -> dict[str, Lever]:
    """lever id -> its Lever row."""
    return {lever.id: lever for lever in LEVERS}
