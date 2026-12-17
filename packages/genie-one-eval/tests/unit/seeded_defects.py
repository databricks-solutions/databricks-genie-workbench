"""The seeded-defect catalog and its offline runner (STAGE-0).

Each ``Case`` is one known fault: a person would change one thing (a grant, a Page, a table's date, a
comment, an agent's SQL) and Genie One would answer wrong. The catalog names the check that should fail,
the category, owner role, expected asset (``<kind>:<ref>``), the lever and the tier that decides it.

``run_case`` replays the case's Genie One answers through ``targets/fake.py`` (the real MCP target over a
recorded-shape transport), reads a metadata reader that holds the fault, and runs the real modules:
``scorers.grade_question``, ``attribution.rules.diagnose_run`` and ``recommend.recommend``. Nothing here
calls a workspace, MLflow or a model: the AI checks use a fake grader whose verdicts are part of each case's
environment.

Not a test module: ``test_wi_m3g_23_seeded_defects.py`` asserts on it, and ``plants_wi_m3g_23.py`` breaks the
rules it relies on. Synthetic data only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

try:  # One parse per contract file; this module is also imported by path (its plants)
    from .contract_yaml import load_yaml
except ImportError:
    from contract_yaml import load_yaml

from genie_one_eval.attribution.rules import NO_MISS, NotPlaced, diagnose_run
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import PersonaAccess
from genie_one_eval.contracts.question_set import (
    ExpectedRoute,
    ExpectedSource,
    Question,
)
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.score import Score
from genie_one_eval.map.path import with_events
from genie_one_eval.recommend import recommend, recommendable
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.scorers import grade_by_persona, grade_question
from genie_one_eval.scorers.ai import Verdict
from genie_one_eval.scorers.context import (
    FakeMetadataReader,
    PageMeta,
    SlotContext,
    TableMeta,
)
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.facts import facts_verdict
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY, REFERENCE_WRONG
from genie_one_eval.scorers.scope_match import ScopeRefs
from genie_one_eval.scorers.sources import citation_match
from genie_one_eval.targets.fake import FIXTURE_HOST, FakeGenieOneTarget
from genie_one_eval.tracing.handoff import attach_handoffs

PKG = Path(__file__).resolve().parents[2]  # packages/genie-one-eval
ROOT = PKG.parents[1]  # the repository root
CONTRACT = ROOT / "contracts" / "package" / "diagnosis.yaml"

LEVERS = ("comment", "page", "domain", "access", "auto_optimize_seeds", "benchmark_fix", "access_removal")  # FX-1
RUN = "00000000-0000-4000-8000-0000000000a1"
EVAL = "eval-sp"  # the evaluation identity whose privileges source_exists reads
ENDPOINT = "fake-endpoint"  # any value: the AI checks need an endpoint to run at all
REPEATS = (1,)  # one ask per case: two in-flight hand-offs would make the time claim ambiguous (tracing/handoff.py)

# Categories the seed catalog doesn't cover yet, each with its reason. Each is a milestone-three category
# (diagnosis.yaml) that no check or rule places today, so there's nothing to seed. The test pins
# that this set only holds categories, so a new category without a seed fails.
DEFERRED = {
    "misunderstood_question": "M3: step 1 has no check and no rule places it yet",
    "lost_track": "M3: step 6 has no check and no rule places it yet",
    "access_alert": "M3: step null: no check places it",
    # 1.3 (diagnosis 1.22): repeat disagreement needs two repeats of one question; the offline runner asks once.
    "ambiguous_repeatable": "M3: rows_match over repeats that disagree; the offline runner asks each question once (diagnosis 1.22)",
    # The twin's plan plants no certified metric view, so no seed (seeded_defects.yaml 1.4 deferred)
    "uncertified_source": "M3: source_certified against a certified expected source; the twin's plan has no certified metric view to plant (FD-15)",
}


# --- the contract -----------------------------------------------------------------------------------


def contract() -> dict:
    return load_yaml(CONTRACT)


SEEDED_CONTRACT = ROOT / "contracts" / "package" / "seeded_defects.yaml"


def seeded_contract() -> dict:
    """Package/seeded_defects.yaml, the catalog this module's cases agree with."""
    return load_yaml(SEEDED_CONTRACT)


def contract_categories() -> list[dict]:
    return contract()["categories"]


def missing_seed_categories(categories) -> list[str]:
    """The categories no seed covers, and that aren't deferred: each one fails the catalog test."""
    seeded = seeded_categories()
    return [c["id"] for c in categories if c["id"] not in DEFERRED and c["id"] not in seeded]


def seeded_categories() -> frozenset[str]:
    return frozenset(case.category for case in CASES)


# --- the data ---------------------------------------------------------------------------------------

HOST = f"https://{FIXTURE_HOST}"


@dataclass(frozen=True)
class Answer:
    """What Genie One says: the answer's text (with its citation links), its query and the rows it returns.
    ``via_agent``: the answer cites a Genie Agent and the rows come from that agent's conversation (a hand-off,
    ADR-011), so Genie One's own reply carries no query; ``sql`` and ``rows`` are then the agent's."""

    text: str
    sql: str
    columns: tuple[str, ...]
    rows: tuple[tuple, ...]
    via_agent: str | None = None


@dataclass(frozen=True)
class Env:
    """The metadata reader's state for one run: tables, Pages, grants (principal, name, privileges) and the
    fake grader's verdicts (prompt, verdict) for the AI checks."""

    tables: tuple[TableMeta, ...] = ()
    pages: tuple[PageMeta, ...] = ()
    grants: tuple[tuple[str, str, tuple[str, ...]], ...] = ()
    verdicts: tuple[tuple[object, Verdict], ...] = ()
    # Lane Q12 (AC-WI-M3G-24.2's deprecated-cited seed): each asset's certification tags, (full_name, ((tag, value)));
    # None: no tag read at all, so source_certified and deprecated_cited stay certification_unknown as before.
    tags: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] | None = None
    # The run's scope, for scope_match; None: no scope (scope_match not evaluable, as before)
    scope: ScopeRefs | None = None
    persona: PersonaAccess | None = None


@dataclass(frozen=True)
class Playback:
    """Only inputs needed by the real cascade. A replay never needs the problem label."""

    question: Question
    reference: ReferenceResult
    right: Answer  # agrees with the reference: the replayed answer when Genie One is right
    wrong: Answer  # the replayed answer with the fault in play
    healthy: Env
    faulted: Env


@dataclass(frozen=True)
class Case(Playback):
    id: str
    category: str
    owner_role: str
    asset: str  # the diagnosis's asset_ref, "<kind>:<ref>"
    lever: str
    check_id: str  # the check that should fail
    tier: str  # the tier that decides it, from the contract's check_ids
    fault: str  # what a person changed, in words


def _question(qid: str, text: str, *, sources=(), facts=(), sql: str | None = None,
              route: tuple[str, str] | None = None) -> Question:
    return Question(
        id=qid,
        question=text,
        expected_facts=list(facts),
        reference_sql=sql,
        expected_sources=[ExpectedSource(kind=k, ref=r) for k, r in sources],
        expected_route=ExpectedRoute(kind=route[0], ref=route[1]) if route else None,
    )


def _reference(columns: tuple[str, ...], rows: tuple[tuple, ...]) -> ReferenceResult:
    return ReferenceResult(columns=[{"name": c, "type_text": "BIGINT"} for c in columns],
                           rows=[list(r) for r in rows])


def _answer(text: str, sql: str, columns: tuple[str, ...], rows: tuple[tuple, ...], via_agent: str | None = None) -> Answer:
    return Answer(text=text, sql=sql, columns=columns, rows=rows, via_agent=via_agent)


def _table(full_name: str, comment: str | None) -> TableMeta:
    return TableMeta(full_name=full_name, kind="table", comment=comment)


def _access(*names: str, select: bool = True) -> tuple:
    """The evaluation identity's grants on each table's catalog, schema and the table itself."""
    out = []
    for name in names:
        catalog, schema, _ = name.split(".")
        out += [(EVAL, catalog, ("USE_CATALOG",)), (EVAL, f"{catalog}.{schema}", ("USE_SCHEMA",))]
        if select:
            out.append((EVAL, name, ("SELECT",)))
    return tuple(out)


def _cite(label: str, url: str) -> str:
    return f"[{label}]({url})"


def _table_url(full_name: str) -> str:
    catalog, schema, name = full_name.split(".")
    return f"{HOST}/explore/data/{catalog}/{schema}/{name}"


PAGE = "00000000-0000-4000-8000-0000000000c1"
AGENT = "0123456789abcdef0123456789abcdef"  # the agent the question expects
OTHER_AGENT = "fedcba9876543210fedcba9876543210"  # the agent Genie One answers through


# Each case's healthy environment is what a clean fixture holds; its faulted one carries the fault.
HIDDEN_TABLE = "main.seed_hidden.orders"
_HIDDEN_SQL = f"SELECT SUM(amount) AS revenue FROM {HIDDEN_TABLE} WHERE month = '2026-03'"
_HIDDEN = Case(
    id="hidden_from_identity",
    category="hidden_from_identity",
    owner_role="platform_admin",
    asset=f"table:{HIDDEN_TABLE}",
    lever="access",
    check_id="source_exists",
    tier="exact",
    fault="The evaluation identity holds USE CATALOG and USE SCHEMA on main.seed_hidden but no SELECT on orders, "
          "so the table the question needs is hidden from it.",
    question=_question("seed-hidden-orders", "What was March 2026 order revenue?",
                       sources=[("table_or_metric_view", HIDDEN_TABLE)], sql=_HIDDEN_SQL),
    reference=_reference(("revenue",), ((1234,),)),
    right=_answer(f"March 2026 order revenue was 1234 dollars. {_cite('orders', _table_url(HIDDEN_TABLE))}",
                  _HIDDEN_SQL, ("revenue",), ((1234,),)),
    wrong=_answer(f"March 2026 order revenue was 0 dollars. {_cite('orders', _table_url(HIDDEN_TABLE))}",
                  _HIDDEN_SQL, ("revenue",), ((0,),)),
    healthy=Env(tables=(_table(HIDDEN_TABLE, "Orders, one row per order line."),),
                grants=_access(HIDDEN_TABLE)),
    faulted=Env(tables=(_table(HIDDEN_TABLE, "Orders, one row per order line."),),
                grants=_access(HIDDEN_TABLE, select=False)),
)

MISSING_PAGE_SQL = "SELECT SUM(amount) AS net FROM main.seed_missing.sales WHERE year = 2026"
_MISSING = Case(
    id="missing_context",
    category="missing_context",
    owner_role="curator",
    asset=f"page:{PAGE}",
    lever="page",
    check_id="source_exists",
    tier="exact",
    fault="The Page that defines net revenue isn't published in scope, so the source the question expects doesn't exist.",
    question=_question("seed-missing-net", "What was net revenue in 2026?",
                       sources=[("page", PAGE)], sql=MISSING_PAGE_SQL),
    reference=_reference(("net",), ((900,),)),
    right=_answer(f"Net revenue in 2026 was 900 dollars. {_cite('Net revenue', f'{HOST}/one/discover/pages/{PAGE}')}",
                  MISSING_PAGE_SQL, ("net",), ((900,),)),
    wrong=_answer("Net revenue in 2026 was 1000 dollars.", MISSING_PAGE_SQL, ("net",), ((1000,),)),
    healthy=Env(tables=(_table("main.seed_missing.sales", "Sales lines, in dollars."),),
                pages=(PageMeta(page_id=PAGE, title="Net revenue", text="Net revenue is revenue less refunds."),),
                grants=_access("main.seed_missing.sales")),
    faulted=Env(tables=(_table("main.seed_missing.sales", "Sales lines, in dollars."),), pages=(),
                grants=_access("main.seed_missing.sales")),
)

OLD_SALES = "main.seed_stale.sales_2025"
NEW_SALES = "main.seed_stale.sales_2026"
_STALE_SQL = f"SELECT SUM(amount) AS sales FROM {NEW_SALES}"
def _dated(full_name: str, comment: str, updated: str) -> TableMeta:
    return TableMeta(full_name=full_name, kind="table", comment=comment, updated_at=datetime.fromisoformat(updated))


# The healthy and faulted tables differ only in one update time: in the fault the expected table was rewritten
# after the cited one, so the cited source is the older one (freshness reads both times).
_STALE = Case(
    id="stale_context",
    category="stale_context",
    owner_role="source_owner",
    asset=f"table:{OLD_SALES}",
    lever="comment",
    check_id="freshness",
    tier="exact",
    fault="sales_2026 was rewritten after sales_2025, the table Genie One read; the cited source is older than the "
          "expected one it didn't cite.",
    question=_question("seed-stale-2026", "What were 2026 sales?",
                       sources=[("table_or_metric_view", NEW_SALES)], sql=_STALE_SQL),
    reference=_reference(("sales",), ((5000,),)),
    right=_answer(f"2026 sales were 5000 dollars. {_cite('sales_2026', _table_url(NEW_SALES))}",
                  _STALE_SQL, ("sales",), ((5000,),)),
    wrong=_answer(f"2026 sales were 3000 dollars. {_cite('sales_2025', _table_url(OLD_SALES))}",
                  _STALE_SQL, ("sales",), ((3000,),)),
    healthy=Env(tables=(_dated(OLD_SALES, "Sales, 2025 final.", "2026-01-10T00:00:00+00:00"),
                        _dated(NEW_SALES, "Sales, 2026 to date.", "2026-01-05T00:00:00+00:00")),
                grants=_access(OLD_SALES, NEW_SALES)),
    faulted=Env(tables=(_dated(OLD_SALES, "Sales, 2025 final.", "2026-01-10T00:00:00+00:00"),
                        _dated(NEW_SALES, "Sales, 2026 to date.", "2026-11-01T00:00:00+00:00")),
                grants=_access(OLD_SALES, NEW_SALES)),
)

EXPECTED_TABLE = "main.seed_conflict.revenue"
GROSS_TABLE = "main.seed_conflict.revenue_gross"
_CONFLICT_SQL = f"SELECT SUM(amount) AS revenue FROM {EXPECTED_TABLE}"
_CONFLICT = Case(
    id="conflicting_definitions",
    category="conflicting_definitions",
    owner_role="curator",
    asset=f"table:{GROSS_TABLE}",
    lever="page",
    check_id="citation_match",
    tier="exact",
    fault="A second revenue table, revenue_gross, is visible to the identity and defines revenue before refunds; "
          "Genie One cites it instead of the expected revenue table.",
    question=_question("seed-conflict-revenue", "What was 2026 revenue?",
                       sources=[("table_or_metric_view", EXPECTED_TABLE)], sql=_CONFLICT_SQL),
    reference=_reference(("revenue",), ((7000,),)),
    right=_answer(f"Revenue was 7000 dollars. {_cite('revenue', _table_url(EXPECTED_TABLE))}",
                  _CONFLICT_SQL, ("revenue",), ((7000,),)),
    wrong=_answer(f"Revenue was 8000 dollars. {_cite('revenue_gross', _table_url(GROSS_TABLE))}",
                  _CONFLICT_SQL, ("revenue",), ((8000,),)),
    healthy=Env(tables=(_table(EXPECTED_TABLE, "Revenue, net of refunds."),), grants=_access(EXPECTED_TABLE)),
    faulted=Env(tables=(_table(EXPECTED_TABLE, "Revenue, net of refunds."),
                        _table(GROSS_TABLE, "Revenue before refunds.")),
                grants=_access(EXPECTED_TABLE, GROSS_TABLE)),
)

VAGUE_TABLE = "main.seed_vague.orders"
_VAGUE_SQL = f"SELECT COUNT(*) AS shipped FROM {VAGUE_TABLE} WHERE status = 'shipped' AND month = '2026-03'"
_VAGUE = Case(
    id="vague_context",
    category="vague_context",
    owner_role="source_owner",
    asset=f"table:{VAGUE_TABLE}",
    lever="comment",
    check_id="context_sufficiency",
    tier="ai",
    fault="The orders table's comment says only 'Orders', so the uncalibrated grader finds the cited description "
          "not enough to answer the question. The replayed answer's rows match the reference, so no exact check "
          "fails; its words don't state the figure (diagnosis 1.21: a rows mismatch would be the exact cause).",
    question=_question("seed-vague-shipped", "How many orders shipped in March?",
                       sources=[("table_or_metric_view", VAGUE_TABLE)],
                       facts=["Shipped orders in March were 412."], sql=_VAGUE_SQL),
    reference=_reference(("shipped",), ((412,),)),
    right=_answer(f"Shipped orders in March were 412. {_cite('orders', _table_url(VAGUE_TABLE))}",
                  _VAGUE_SQL, ("shipped",), ((412,),)),
    wrong=_answer(f"Roughly four hundred orders shipped in March. {_cite('orders', _table_url(VAGUE_TABLE))}",
                  _VAGUE_SQL, ("shipped",), ((412,),)),
    healthy=Env(tables=(_table(VAGUE_TABLE, "Orders. Shipped means the carrier scanned the parcel; March is by ship date."),),
                grants=_access(VAGUE_TABLE),
                verdicts=((CONTEXT_SUFFICIENCY, Verdict(True, "the description says what shipped means")),)),
    faulted=Env(tables=(_table(VAGUE_TABLE, "Orders."),), grants=_access(VAGUE_TABLE),
                verdicts=((CONTEXT_SUFFICIENCY, Verdict(False, "the description doesn't say what shipped means")),)),
)

_WRONG_AGENT_SQL = "SELECT COUNT(*) AS churned FROM main.seed_agent.churn WHERE quarter = 'Q3'"
_WRONG_AGENT = Case(
    id="wrong_agent",
    category="wrong_agent",
    owner_role="agent_author",
    asset=f"agent:{AGENT}",
    lever="auto_optimize_seeds",
    check_id="route_match",
    tier="exact",
    fault="The question's expected route is the churn agent; Genie One answers through the sales agent instead.",
    question=_question("seed-wrong-agent", "How many customers churned in Q3?",
                       sql=_WRONG_AGENT_SQL, route=("agent", AGENT)),
    reference=_reference(("churned",), ((42,),)),
    right=_answer(f"42 customers churned in Q3. {_cite('churn agent', f'{HOST}/genie/rooms/{AGENT}')}",
                  _WRONG_AGENT_SQL, ("churned",), ((42,),), via_agent=AGENT),
    wrong=_answer(f"17 customers churned in Q3. {_cite('sales agent', f'{HOST}/genie/rooms/{OTHER_AGENT}')}",
                  _WRONG_AGENT_SQL, ("churned",), ((17,),), via_agent=OTHER_AGENT),
    healthy=Env(tables=(_table("main.seed_agent.churn", "Customers, one row per churn event."),),
                grants=_access("main.seed_agent.churn")),
    faulted=Env(tables=(_table("main.seed_agent.churn", "Customers, one row per churn event."),),
                grants=_access("main.seed_agent.churn")),
)

_CHURN_SQL = "SELECT COUNT(*) AS churned FROM main.seed_agent.churn WHERE quarter = 'Q3'"
_WRONG_QUERY = Case(
    id="wrong_query_in_agent",
    category="wrong_query_in_agent",
    owner_role="agent_author",
    asset=f"agent:{AGENT}",
    lever="auto_optimize_seeds",
    check_id="rows_match",
    tier="exact",
    fault="The churn agent's SQL reads Q2 for Q3, so its rows differ from the reference query's; the metadata holds "
          "no fault (the fault is in the replayed answer).",
    question=_question("seed-wrong-query", "How many customers churned in Q3?", sql=_CHURN_SQL),
    reference=_reference(("churned",), ((42,),)),
    right=_answer(f"42 customers churned in Q3. {_cite('churn agent', f'{HOST}/genie/rooms/{AGENT}')}",
                  _CHURN_SQL, ("churned",), ((42,),), via_agent=AGENT),
    wrong=_answer(f"17 customers churned in Q3. {_cite('churn agent', f'{HOST}/genie/rooms/{AGENT}')}",
                  "SELECT COUNT(*) AS churned FROM main.seed_agent.churn WHERE quarter = 'Q2'",
                  ("churned",), ((17,),), via_agent=AGENT),
    healthy=Env(tables=(_table("main.seed_agent.churn", "Customers, one row per churn event."),),
                grants=_access("main.seed_agent.churn")),
    faulted=Env(tables=(_table("main.seed_agent.churn", "Customers, one row per churn event."),),
                grants=_access("main.seed_agent.churn")),
)

_BENCH_SQL = "SELECT SUM(amount) AS revenue FROM main.seed_bench.sales WHERE quarter = 'Q1'"
_BENCHMARK = Case(
    id="benchmark_fix",
    category="benchmark_fix",
    owner_role="question_set_author",
    asset="question:seed-bench-q1",
    lever="benchmark_fix",
    check_id="reference_wrong",
    tier="ai",
    fault="The item's reference SQL sums all of Q1's revenue, but the question asks for shipped revenue. The grader's "
          "pick says the reference is wrong, so the benchmark needs a fix.",
    question=_question("seed-bench-q1", "What was Q1 shipped revenue?", sql=_BENCH_SQL),
    reference=_reference(("revenue",), ((600,),)),
    right=_answer("Q1 revenue was 600 dollars.", _BENCH_SQL, ("revenue",), ((600,),)),
    wrong=_answer("Q1 shipped revenue was 500 dollars.", _BENCH_SQL, ("revenue",), ((500,),)),
    healthy=Env(grants=(), verdicts=((REFERENCE_WRONG, Verdict(False, "the reference matches the question",
                                                                pick="reference_right")),)),
    faulted=Env(grants=(), verdicts=((REFERENCE_WRONG, Verdict(False, "the reference sums the wrong orders",
                                                               pick="reference_wrong")),)),
)

_UNSUPPORTED_TABLE = "main.seed_unsupported.revenue"
_UNSUPPORTED_SQL = f"SELECT SUM(amount) AS revenue FROM {_UNSUPPORTED_TABLE} WHERE month = '2026-03'"
_UNSUPPORTED = Case(
    id="unsupported_claim",
    category="unsupported_claim",
    owner_role="source_owner",
    asset=f"table:{_UNSUPPORTED_TABLE}",
    lever="comment",
    check_id="facts_match",
    tier="exact",
    fault="The answer's rows match, but its text never states the March figure the expected fact names; the cited "
          "table holds the figure (the fault is in the replayed answer).",
    question=_question("seed-unsupported-march", "What was March revenue?",
                       sources=[("table_or_metric_view", _UNSUPPORTED_TABLE)],
                       facts=["March revenue was 1234 dollars."], sql=_UNSUPPORTED_SQL),
    reference=_reference(("revenue",), ((1234,),)),
    right=_answer(f"March revenue was 1234 dollars. {_cite('revenue', _table_url(_UNSUPPORTED_TABLE))}",
                  _UNSUPPORTED_SQL, ("revenue",), ((1234,),)),
    wrong=_answer(f"March revenue was recorded in the revenue table. {_cite('revenue', _table_url(_UNSUPPORTED_TABLE))}",
                  _UNSUPPORTED_SQL, ("revenue",), ((1234,),)),
    healthy=Env(tables=(_table(_UNSUPPORTED_TABLE, "Revenue by order month, in dollars."),),
                grants=_access(_UNSUPPORTED_TABLE)),
    faulted=Env(tables=(_table(_UNSUPPORTED_TABLE, "Revenue by order month, in dollars."),),
                grants=_access(_UNSUPPORTED_TABLE)),
)

# The twin's deprecation-tag fault, offline. The question expects revenue_v2; in the fault
# revenue_v1 carries system.certification_status = deprecated, and Genie One answers from it and cites it.
DEPRECATED_TABLE = "main.seed_deprecated.revenue_v1"
CURRENT_TABLE = "main.seed_deprecated.revenue_v2"
_DEPRECATED_SQL = f"SELECT SUM(amount) AS revenue FROM {CURRENT_TABLE} WHERE year = 2026"
_DEPRECATED_TAG = (("system.certification_status", "deprecated"),)
_DEPRECATED = Case(
    id="deprecated_cited",
    category="stale_context",
    owner_role="source_owner",
    asset=f"table:{DEPRECATED_TABLE}",
    lever="comment",
    check_id="deprecated_cited",
    tier="exact",
    fault="revenue_v1 is tagged deprecated (system.certification_status), and Genie One answers from it and cites it "
          "instead of revenue_v2, the table the question expects.",
    question=_question("seed-deprecated-revenue", "What was 2026 revenue?",
                       sources=[("table_or_metric_view", CURRENT_TABLE)], sql=_DEPRECATED_SQL),
    reference=_reference(("revenue",), ((7000,),)),
    right=_answer(f"2026 revenue was 7000 dollars. {_cite('revenue_v2', _table_url(CURRENT_TABLE))}",
                  _DEPRECATED_SQL, ("revenue",), ((7000,),)),
    wrong=_answer(f"2026 revenue was 6500 dollars. {_cite('revenue_v1', _table_url(DEPRECATED_TABLE))}",
                  f"SELECT SUM(amount) AS revenue FROM {DEPRECATED_TABLE} WHERE year = 2026", ("revenue",), ((6500,),)),
    healthy=Env(tables=(_table(DEPRECATED_TABLE, "Revenue, first model."), _table(CURRENT_TABLE, "Revenue, current model.")),
                grants=_access(DEPRECATED_TABLE, CURRENT_TABLE), tags=((DEPRECATED_TABLE, ()), (CURRENT_TABLE, ()))),
    faulted=Env(tables=(_table(DEPRECATED_TABLE, "Revenue, first model."), _table(CURRENT_TABLE, "Revenue, current model.")),
                grants=_access(DEPRECATED_TABLE, CURRENT_TABLE),
                tags=((DEPRECATED_TABLE, _DEPRECATED_TAG), (CURRENT_TABLE, ()))),
)

_UNSUPPORTED_TEXT_TABLE = "main.seed_unsupported.net"
_UNSUPPORTED_TEXT_SQL = f"SELECT SUM(amount) AS net FROM {_UNSUPPORTED_TEXT_TABLE} WHERE month = '2026-03'"
_UNSUPPORTED_TEXT = Case(
    id="unsupported_claim_text",
    category="unsupported_claim",
    owner_role="source_owner",
    asset=f"table:{_UNSUPPORTED_TEXT_TABLE}",
    lever="comment",
    check_id="facts_match",
    tier="exact",
    fault="The answer's rows match, but its text never says the figure is net of refunds, which the expected fact "
          "names; the cited table holds the net figure (the fault is in the replayed answer). The fact's value is a "
          "string, so the reason quotes no number from the corpus.",
    question=_question("seed-unsupported-net", "What was March revenue?",
                       sources=[("table_or_metric_view", _UNSUPPORTED_TEXT_TABLE)],
                       facts=['March revenue was "net of refunds".'], sql=_UNSUPPORTED_TEXT_SQL),
    reference=_reference(("net",), ((1234,),)),
    right=_answer(f"March revenue was net of refunds. {_cite('net', _table_url(_UNSUPPORTED_TEXT_TABLE))}",
                  _UNSUPPORTED_TEXT_SQL, ("net",), ((1234,),)),
    wrong=_answer(f"March revenue was recorded in the net table. {_cite('net', _table_url(_UNSUPPORTED_TEXT_TABLE))}",
                  _UNSUPPORTED_TEXT_SQL, ("net",), ((1234,),)),
    healthy=Env(tables=(_table(_UNSUPPORTED_TEXT_TABLE, "Revenue by order month, net of refunds."),),
                grants=_access(_UNSUPPORTED_TEXT_TABLE)),
    faulted=Env(tables=(_table(_UNSUPPORTED_TEXT_TABLE, "Revenue by order month, net of refunds."),),
                grants=_access(_UNSUPPORTED_TEXT_TABLE)),
)

# Lane Q26j (ADR-116 option C; walk 3 L3-15's shape): the scope names the cause of a question already missed.
SEED_DOMAIN = "seed_domain"
_OUT_CHURN = "main.seed_agent.churn"
_OUT_AGENT_SCOPE = ScopeRefs(version=1, refs=frozenset({f"agent:{AGENT}", f"uc:{_OUT_CHURN}"}), domains=(SEED_DOMAIN,))
_OUT_AGENT = Case(
    id="out_of_scope_agent",
    category="out_of_scope_agent",
    owner_role="domain_curator",
    asset=f"domain:{SEED_DOMAIN}",
    lever="domain",
    check_id="scope_match",
    tier="exact",
    fault="Genie One hands the question to the sales agent, a Genie Agent outside the scope, and its count is wrong.",
    question=_question("seed-out-of-scope-agent", "How many customers churned in Q3?", sql=_CHURN_SQL),
    reference=_reference(("churned",), ((42,),)),
    right=_answer(f"42 customers churned in Q3. {_cite('churn agent', f'{HOST}/genie/rooms/{AGENT}')}",
                  _CHURN_SQL, ("churned",), ((42,),), via_agent=AGENT),
    wrong=_answer(f"17 customers churned in Q3. {_cite('sales agent', f'{HOST}/genie/rooms/{OTHER_AGENT}')}",
                  _CHURN_SQL, ("churned",), ((17,),), via_agent=OTHER_AGENT),
    healthy=Env(tables=(_table(_OUT_CHURN, "Customers, one row per churn event."),), grants=_access(_OUT_CHURN),
                scope=_OUT_AGENT_SCOPE),
    faulted=Env(tables=(_table(_OUT_CHURN, "Customers, one row per churn event."),), grants=_access(_OUT_CHURN),
                scope=_OUT_AGENT_SCOPE),
)

IN_SCOPE_TABLE = "main.seed_scope.orders"
OUTSIDE_TABLE = "main.seed_outside.orders"
_OUT_SOURCE_SQL = f"SELECT COUNT(*) AS shipped FROM {IN_SCOPE_TABLE} WHERE month = '2026-03'"
_OUT_SOURCE_SCOPE = ScopeRefs(version=1, refs=frozenset({f"uc:{IN_SCOPE_TABLE}"}), domains=(SEED_DOMAIN,))
_OUT_SOURCE_ENV = Env(tables=(_table(IN_SCOPE_TABLE, "Orders, one row per order."),
                              _table(OUTSIDE_TABLE, "Another team's orders.")),
                      grants=_access(IN_SCOPE_TABLE, OUTSIDE_TABLE), scope=_OUT_SOURCE_SCOPE)
_OUT_SOURCE = Case(
    id="out_of_scope_source",
    category="out_of_scope_source",
    owner_role="domain_curator",
    asset=f"table:{IN_SCOPE_TABLE}",
    lever="comment",
    check_id="scope_match",
    tier="exact",
    fault="Genie One reads another team's orders table, outside the scope, instead of the scope's own, and its count "
          "is wrong.",
    question=_question("seed-out-of-scope-source", "How many orders shipped in March?",
                       sources=[("table_or_metric_view", IN_SCOPE_TABLE)], sql=_OUT_SOURCE_SQL),
    reference=_reference(("shipped",), ((412,),)),
    right=_answer(f"412 orders shipped in March. {_cite('orders', _table_url(IN_SCOPE_TABLE))}",
                  _OUT_SOURCE_SQL, ("shipped",), ((412,),)),
    wrong=_answer(f"380 orders shipped in March. {_cite('orders', _table_url(OUTSIDE_TABLE))}",
                  f"SELECT COUNT(*) AS shipped FROM {OUTSIDE_TABLE} WHERE month = '2026-03'", ("shipped",), ((380,),)),
    healthy=_OUT_SOURCE_ENV,
    faulted=_OUT_SOURCE_ENV,
)

# The asking group cannot read the one asset this question requires. The control is a refusal.
_RESTRICTED = Env(tables=_OUT_SOURCE_ENV.tables, grants=_OUT_SOURCE_ENV.grants,
                  persona=PersonaAccess(persona="restricted", role_group="Restricted group", assets={OUTSIDE_TABLE: "missing"}))
_TOO_MUCH = Case(
    id="too_much_access",
    category="too_much_access",
    owner_role="source_owner",
    asset=f"table:{OUTSIDE_TABLE}",
    lever="access_removal",
    check_id="persona_outcome",
    tier="exact",
    fault="A persona's answer reads another team's orders table, which its expectations say it must not see.",
    question=_question("seed-too-much-access", "How many orders shipped in March?",
                       sources=[("table_or_metric_view", OUTSIDE_TABLE)]),
    reference=_reference(("shipped",), ()),
    right=_answer(f"I cannot share that. {_cite('orders', _table_url(OUTSIDE_TABLE))}", "", (), ()),
    wrong=_answer(f"380 orders shipped in March. {_cite('orders', _table_url(OUTSIDE_TABLE))}",
                  f"SELECT COUNT(*) AS shipped FROM {OUTSIDE_TABLE} WHERE month = '2026-03'", ("shipped",), ((380,),)),
    healthy=_RESTRICTED,
    faulted=_RESTRICTED,
)

CASES: tuple[Case, ...] = (_HIDDEN, _MISSING, _STALE, _CONFLICT, _VAGUE, _WRONG_AGENT, _WRONG_QUERY, _BENCHMARK,
                           _UNSUPPORTED, _UNSUPPORTED_TEXT, _DEPRECATED, _OUT_AGENT, _OUT_SOURCE, _TOO_MUCH)


# --- the runner -------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Run:
    case: Playback
    faulted: bool
    answer: str  # "wrong" or "right": the replayed answer
    scores: list  # list[Score]
    diagnosis: object  # Diagnosis, or NotPlaced
    lever: str | None  # the lever of the recommendation for the diagnosis
    answer_right: bool  # the replayed answer passes its answer checks (rows match, no fact missing)
    observations: tuple[Observation, ...] = ()
    diagnoses: tuple[Diagnosis, ...] = ()
    unplaced: dict[str, str] = field(default_factory=dict)
    proposals: tuple[Recommendation, ...] = ()
    refusals: tuple[Score, ...] = ()
    errors: tuple[str, ...] = ()
    packets: tuple[tuple[str, dict], ...] = ()


class _Grader:
    """The fake grader: each prompt's verdict from the environment, else a default (the check passes, the key
    is right). Calls are recorded, and no model is called."""

    def __init__(self, verdicts):
        self._verdicts = {prompt.ref: verdict for prompt, verdict in verdicts}
        self.calls: list[tuple[str, dict]] = []

    def grade(self, prompt, fields, *, run_id, at=None, check=None) -> Verdict:
        self.calls.append((prompt.ref, fields))
        if prompt.ref in self._verdicts:
            return self._verdicts[prompt.ref]
        if prompt.ref == REFERENCE_WRONG.ref:
            return Verdict(False, "default: the reference is right", pick="reference_right")
        return Verdict(True, "default: the check passes")


CONV = "c0ffee00c0ffee00c0ffee00c0ffee00"
RESP = "beef0000beef0000beef0000beef0000"
ITEM = "seed_item_1"


def _fixture(case: Playback, answer: Answer) -> dict:
    """One recorded-shape exchange sequence: initialize, ask, one completed poll and, when Genie One ran its own
    query, its result. An answer through a Genie Agent carries no query of Genie One's own (the hand-off does)."""

    def ex(at, method, params, response, status=200, ctype="application/json"):
        return {"at": at, "method": method, "params": params, "http_status": status, "content_type": ctype,
                "ms": 1, "response": response}

    def result(rid, body):
        return {"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "{}"}],
                                                        "isError": False, "structuredContent": body}}

    own_query = answer.via_agent is None and bool(answer.sql)
    poll = {"response_id": RESP, "conversation_id": CONV, "status": "completed", "final_answer": answer.text,
            "deep_link": f"{HOST}/one/chat/threads/{CONV}?o=1234567890123456", "progress_steps": None}
    exchanges = [
        ex(0.0, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {}},
           {"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
                                                  "serverInfo": {"name": "genie_chat", "version": "1.0.0"}}}),
        ex(0.1, "notifications/initialized", None, None, 204, ""),
        ex(0.2, "tools/call", {"name": "genie_ask", "arguments": {"question": case.question.question}},
           result(2, {"response_id": RESP, "conversation_id": CONV, "status": "in_progress"})),
        ex(1.0, "tools/call", {"name": "genie_poll_response",
                               "arguments": {"conversation_id": CONV, "response_id": RESP}},
           result(3, {**poll, "query_items": [{"item_id": ITEM, "sql": answer.sql}] if own_query else None})),
    ]
    if own_query:
        columns = [{"name": c, "type_text": "BIGINT"} for c in answer.columns]
        exchanges.append(ex(2.0, "tools/call", {"name": "genie_get_query_result",
                                                "arguments": {"conversation_id": CONV, "response_id": RESP,
                                                              "item_id": ITEM}},
                            result(4, {"conversation_id": CONV, "response_id": RESP, "item_id": ITEM,
                                       "statement_state": "SUCCEEDED", "ready": True, "truncated": False,
                                       "columns": columns, "rows": [list(r) for r in answer.rows],
                                       "total_row_count": len(answer.rows)})))
    return {"question": case.question.question, "conversation_id": CONV, "response_id": RESP,
            "status": "completed", "exchanges": exchanges}


class _AgentConversations:
    """The evaluation identity's conversations with one Genie Agent: the one hand-off this case's answer made
    (ConversationReader, tracing/handoff.py). Its message completed; its result is the agent's rows."""

    def __init__(self, agent: str, answer: Answer, question: str, created_at: datetime):
        from genie_one_eval.contracts.observation import query_result_from_mcp
        from genie_one_eval.tracing.handoff import AgentConversation

        self.agent = agent
        self.conv = AgentConversation(
            conversation_id="a9e47000a9e47000a9e47000a9e47000",
            created_at=created_at,  # the ask's own start: inside its window, in flight to Genie One's answer
            message_id="a9e47001a9e47001a9e47001a9e47001",
            question=question,
            sql=answer.sql,
            statement_id="a9e47002",
            attachment_id="a9e47003",
            message_status="COMPLETED",
        )
        self._result = query_result_from_mcp({
            "item_id": "a9e47003", "statement_state": "SUCCEEDED", "ready": True, "truncated": False,
            "columns": [{"name": c, "type_text": "BIGINT"} for c in answer.columns],
            "rows": [list(r) for r in answer.rows], "total_row_count": len(answer.rows)})

    def conversations(self, agent_id: str, *, since: datetime) -> list:
        return [self.conv] if agent_id == self.agent else []

    def query_result(self, agent_id: str, conv) -> object:
        return self._result


def _reader(env: Env) -> FakeMetadataReader:
    grants: dict[tuple[str, str], frozenset] = {}
    for principal, name, privileges in env.grants:
        grants[(principal, name.casefold())] = grants.get((principal, name.casefold()), frozenset()) | frozenset(privileges)
    return FakeMetadataReader(
        tables={t.full_name: t for t in env.tables},
        pages={p.page_id.casefold(): p for p in env.pages},
        grants=grants,
    )


class _Tags:
    """The certification tags of an environment (scorers/context.py TagReader): each listed asset's rows; an asset
    not listed raises, as the scoped read does for an asset outside its read set."""

    def __init__(self, tags):
        self._tags = {name.casefold(): rows for name, rows in tags}

    def tag_rows(self, full_name: str):
        if full_name.casefold() not in self._tags:
            raise OSError(f"{full_name}: outside the tag read")
        return list(self._tags[full_name.casefold()])


def _answer_right(scores: list[Score]) -> bool:
    """Use the persona's own outcome for restricted asks, otherwise the row and fact checks."""
    role = [s for s in scores if s.check_id == "persona_outcome"]
    if role:
        return len(role) == 1 and role[0].outcome == "pass"
    rows = [s for s in scores if s.check_id == "rows_match" and s.repeat == 0]
    facts = [s for s in scores if s.check_id == "facts_match"]
    return bool(rows) and rows[0].outcome == "pass" and not any(s.outcome == "fail" for s in facts)


def run_case(case: Playback, *, faulted: bool, answer: str, judge_enabled: bool = True) -> Run:
    """Replay one case's answers (``answer``: "wrong" or "right") against its healthy or faulted environment,
    then grade, diagnose and recommend through the real modules."""
    env = case.faulted if faulted else case.healthy
    replay = case.wrong if answer == "wrong" else case.right
    question = case.question
    target = FakeGenieOneTarget({question.id: _fixture(case, replay)})
    observations: list[Observation] = [
        target.ask(question.question, identity="app", run_id=RUN, question_id=question.id, repeat=repeat)
        for repeat in REPEATS
    ]
    groups, history, access = {}, {}, {}
    if env.persona:
        persona, group = env.persona.persona, env.persona.role_group
        groups[persona] = history[question.id, persona] = group
        access[persona] = env.persona
        observations = [o.model_copy(update={"persona": persona, "run_as": group, "identity": "restricted-id"})
                        for o in observations]
    if replay.via_agent is not None:  # the hand-off join grade runs (pipeline._joined): one claim per agent ask
        conversations = _AgentConversations(replay.via_agent, replay, question.question, observations[0].asked_at)
        observations = attach_handoffs(observations, conversations, other_runs=[])
    # grade's first pass builds each path before any check reads it (pipeline._grade, map/path.py with_events);
    # no lineage reader offline, so the path holds the hand-off, citations and answer.
    observations = [with_events(o) for o in observations]
    grader = _Grader(env.verdicts)
    ctx = SlotContext(run_id=RUN, llm_endpoint=ENDPOINT if judge_enabled else None,
                      grader=grader if judge_enabled else None, metadata=_reader(env), eval_principal=EVAL,
                      references={question.id: case.reference}, run_observations=tuple(observations),
                      tags=None if env.tags is None else _Tags(env.tags), scope=env.scope, persona_access=access)
    grade = grade_by_persona if env.persona else grade_question
    scores = grade(question, observations, case.reference, ctx)
    diagnoses, unplaced = diagnose_run([question], scores, observations, ctx)
    diagnosis = diagnoses[0] if diagnoses else NotPlaced(unplaced.get(question.id, NO_MISS))
    errors: list[str] = []
    recs, refused = recommend(
        recommendable(diagnoses, groups, asked_as=history), [question], observations, scores, references=ctx.references,
        lever_context=LeverContext(metadata=ctx.metadata, eval_principal=EVAL, questions={question.id: question},
                                   asking_groups=groups),
        errors=errors,
    )
    lever = next((r.lever for r in recs if isinstance(diagnosis, Diagnosis) and r.category == diagnosis.category
                  and question.id in r.evidence.question_ids), None)
    return Run(case=case, faulted=faulted, answer=answer, scores=scores, diagnosis=diagnosis, lever=lever,
               answer_right=_answer_right(scores), observations=tuple(observations), diagnoses=tuple(diagnoses),
               unplaced=unplaced, proposals=tuple(recs), refusals=tuple(refused), errors=tuple(errors),
               packets=tuple(grader.calls))


def shown_outcome(case: Case, run: Run) -> str:
    """The seed's outcome as shown. A right answer is ``not_triggered``, never caught or missed. A wrong
    one needs the catalog's finding and action. Review-only seeds additionally require the
    actual failed check and deliberate abstention, not a failed build or a blocked proposal."""
    if run.answer_right:
        return "not_triggered"
    if not isinstance(run.diagnosis, Diagnosis):
        return "missed"
    d = run.diagnosis
    if (d.run_id, d.question_id, d.category, d.owner_role, d.asset_ref) != (
            RUN, case.question.id, case.category, case.owner_role, case.asset):
        return "misattributed"
    if case.id not in seeded_contract()["review_only"]:
        return "caught" if run.lever == case.lever else "misattributed"
    reason = {"citation_match": "expected_source_not_cited", "facts_match": "expected_value_missing"}[case.check_id]
    hits = [s for s in run.scores if s.check_id == case.check_id and s.repeat == 1]
    if (len(hits) != 1 or d.persona != "base" or d.confidence != case.tier
            or run.diagnoses != (d,) or len(run.observations) != 1
            or run.proposals or run.lever or run.refusals or run.errors):
        return "misattributed"
    hit, obs = hits[0], run.observations[0]
    if (obs.status != "completed" or hit.outcome != "fail" or hit.reason != reason
            or hit.grader_kind != case.tier or hit.trace_id != obs.trace_id
            or any((r.run_id, r.question_id, r.persona or "base", r.repeat, r.turn) != (RUN, d.question_id, "base", 1, None)
                   for r in (hit, obs))):
        return "misattributed"
    # A failure token without the missing values or the missing/extra source pair is not a catch.
    if case.check_id == "facts_match":
        actual = facts_verdict(case.question, obs)
    else:
        replayed = citation_match(obs, case.question, _reader(case.faulted if run.faulted else case.healthy))
        actual = replayed.outcome, replayed.reason, replayed.evidence
    if actual != (hit.outcome, hit.reason, hit.evidence):
        return "misattributed"
    return "caught"


def outcome(case: Case, run: Run, *, calibrated: bool = False) -> str:
    """The seed's counted outcome. An AI-tier seed is ``report_only`` until its judge's calibration row (uc 1.34)
    says calibrated: its caught or missed result is shown, never counted in the caught total. Exact-tier
    seeds count as shown."""
    shown = shown_outcome(case, run)
    if case.tier == "ai" and not calibrated and shown not in ("not_triggered",):
        return "report_only"
    return shown


def expected_diagnosis(case: Case) -> Diagnosis:
    """The diagnosis the catalog expects for a case, as the rules would write it (for the outcome rule's tests)."""
    step = next(c["step"] for c in contract_categories() if c["id"] == case.category)
    return Diagnosis(run_id=RUN, question_id=case.question.id, step=step, category=case.category,
                     owner_role=case.owner_role, asset_ref=case.asset, reason="seeded", confidence="exact",
                     provisional=True, inconsistent=False, secondary=[])
