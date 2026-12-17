"""What the generate job's notebook, jobs/run_generate.py, runs (WI-M3G-10, F-086; interfaces.md §3.5; W-05).

``main`` reads job_params 1.5's ``generate_job`` parameters, runs ``GENERATE_PHASES`` in order (resolve, plan,
route, phrase, qualify, store), and writes each phase and status to ``generate_runs``, ending with a
``GenerateSummary``.

Fail closed:
- Parameters are exactly ``generate_job``'s keys, checked as given (every widget the job has, through
  ``getAll``), before any default. An unknown key, a missing required one (``schema`` too: its default is
  advisory), or a value off its pattern stops the run before any read, naming the key and never the value.
- The router wrote the ``generate_runs`` row (``queued``). It's read first, refused when it's missing, belongs to
  another scope, scope version or plan version, or is already finished. Every write is an UPDATE conditional on
  the row still being live (queued or running), so a row is never created here and a ``cancelled`` row is never
  overwritten, not even by the terminal write.
- Each phase marks the row and reads it back; anything but ``running`` (``cancelled``, or finished by another
  instance) stops the run at once and leaves the row as it is.
- A phase's failure ends the run ``failed`` (``partial`` once a version is stored), with ``error`` one of
  benchmark 1.3 §8 ``generate_errors``: the phase and a code, or ``phase_error`` and the exception's class from a
  fixed allow-list, else ``other`` (no message, and no reflection). The version lookup and every row write are
  inside that boundary, so a run never stays ``running`` on them.
- A failed or partial run publishes the version it wrote rows for, else null (benchmark 1.3 §7).
- Every statement passes the schema guard (ADR-008), as the runner's do.
- ``round_trip_endpoint`` empty, or of the phraser's model family (benchmark 1.1 ``model_families``), fails qualify
  with ``round_trip_model_missing``, and ``llm_endpoint`` empty fails phrase with ``no_llm_endpoint``. Neither is
  skipped.
- Every item the generate built reaches ``store_version``, excluded ones with their reasons (benchmark.yaml §7, the
  lead's Q-W5-01 ruling), and the store puts only the runnable ones in the dataset. A version none of whose items a
  run could read is stored without a dataset and fails ``store: none_qualified``.
- Production completers are built here only, as counted ``GenerateCompleter``s through ``_route_completion``, each
  sending its prompt's text from the Prompt Registry (F-109); the quality check's is a judge (``GenerateJudge``,
  F-128). Resolve first finds or registers every pin the job sends (``GENERATE_PROMPTS``): a registry that can't
  give one fails ``resolve`` with its code, before any model call. There is no planning completer: the job reads
  the saved plan, and the plan's estimate already counts its brief's call.

The phase modules come in through the ``Phases`` seam; production uses ``GeneratePhases`` (F-086), as the app
service principal, which holds no user token:
- resolve never re-resolves. It reads the ``scopes`` row at (scope_id, scope_version) and returns its stored
  Resolution, keeping the definition on the run. No row, a second row, or a row off its contract or of another
  scope version fails the phase (``phase_error KeyError`` or ``ValueError``).
- plan reads the same row's plan, which must be the run's plan and scope version, validates it and costs it at
  ``plan.REPEATS``.
- route reads the scope's rejected patterns once (a failed read fails the phase), and routes only metric_view and
  table_sql cells with a target, as app_sp: a cell of another kind is ``not_built`` (FD-13: counted once, never routed), and one whose
  predicted or actual pattern was rejected ``route_error:PatternRejected``, both with no SQL and no model call
  before the decision. Any route error or undecidable check makes a finished run ``partial``, except a rejected
  pattern, which was the user's decision.
- route asks a hand-off cell's Genie Agent (F-079 1.6b, the human's 2026-11-13 06:30 decision, benchmark 1.18) as
  the run's asking group (ADR-118, AU-4 decision 2): one one-time asking run per question, through
  ``group_ask.GroupAgentAsker``, the group read from generate_runs.config_json (``route_error:no_eval_identity``
  when it names none). The question is ``agent_questions.handoff_question``'s: the agent's own, read from its
  serialized space as the app service principal (Can Edit, SPK-39), else one ``handoff_question@1`` call from its
  title and description. The agent is asked only when no run asking as the group is ``running`` within
  ``history.GUARD_WINDOW_S`` (F-144's guard), checked just before each ask: one going is ``RunInProgress``, runs
  that can't be read ``RunsUnread``.
- phrase builds one item per routed cell: a hand-off cell's asked question, else its first seed's question,
  through the phrase gate (no call), else one phrasing call. A refused question drops the cell as an excluded
  route outcome.
- qualify reads each asset's metadata, context text and low-cardinality values as the service principal; a failed
  read leaves the asset out, so its checks are undecidable.
Route and qualify share one executor, which refuses any identity but app_sp before a statement and runs every
statement through the job's guarded store executor.
"""

from __future__ import annotations

import json
import re
import sys
import threading
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Protocol, Sequence

from genie_one_eval import diagnostics
from genie_one_eval.contracts.benchmark import (
    GENERATE_PHASES,
    ONE_PER_CELL,
    BenchmarkItem,
    GenerateSummary,
    Key,
    Provenance,
    RouteAsset,
    ScopeVerdict,
    model_family,
    undecidable_of,
)
from genie_one_eval.contracts.run import AskingGroup, scope_key
from genie_one_eval.contracts.scope import CostEstimate, Resolution, parse_plan, parse_scope_definition
from genie_one_eval.group_ask import GroupAgentAsker, record_entry
from genie_one_eval.jobs import execution_limits
from genie_one_eval.generate import cross_asset, follow_up, join_evidence, kinds, levels, question_rules, special
from genie_one_eval.generate import store as generate_store
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.curated_sql import sources_of
from genie_one_eval.generate.identity import item_id
from genie_one_eval.generate.phrase import NO_KEY, PHRASE_V2, PhraseError, gate_question, phrase, restate
from genie_one_eval.generate.plan import REPEATS, estimate, registered_personas, validate_plan
from genie_one_eval.generate.ported import concepts
from genie_one_eval.generate.qualify import QUALITY, REPAIR_V1, ROUND_TRIP, duplicate_verdict, qualify
from genie_one_eval.generate.qualify_checks import SQL_DETAIL_FIELDS, Candidate
from genie_one_eval.generate import levels
from genie_one_eval.generate.route import ROUTE_TYPES as BUILT_ROUTE_TYPES
from genie_one_eval.generate.agent_questions import HANDOFF_QUESTION_V1, handoff_question
from genie_one_eval.generate.route import (
    AGENT_ROUTE_TYPE,
    ROUTE_SQL_V5,
    CrossKeyError,
    IncompleteResult,
    KindNotBuilt,
    NoEvalIdentity,
    PatternRejected,
    PatternUnnamed,
    QuestionUnwritten,
    RouteOutcome,
    RunInProgress,
    RunsUnread,
    excluded,
    key_from_result,
    route_agent,
    route_cell,
    route_cross,
    spec_of,
)
from genie_one_eval.generate.semantics_merge import merge_table
from genie_one_eval.generate.semantics_read import (
    read_agent_semantics,
    read_dashboard_semantics,
    read_join_inputs,
    read_plan_semantics,
    read_table_semantics,
)
from genie_one_eval.generate.store import EmptyVersion, StoreError, item_from_qualified, store_version
from genie_one_eval.generate.values import (  # noqa: F401 - LOW_CARDINALITY, asset_values_sql: the tests read them here
    LOW_CARDINALITY,
    ValuesUnread,
    asset_values_sql,
    candidate_dimensions,
    read_asset_values,
)
from genie_one_eval.scorers.ai import (
    GenerateCallError, GenerateCompleter, GenerateJudge, Judge, ModelCallCapReached, ModelCalls, require_judge_support,
)
from genie_one_eval.scorers.context import context_text
from genie_one_eval.scorers.prompts.registry import PromptRegistry, PromptRegistryError, pins_record
from genie_one_eval.store import Store
from genie_one_eval.jobs.generate_progress import ProgressWriter
from genie_one_eval.store.ddl import (
    BENCHMARK_DECISIONS,
    BENCHMARK_ITEMS,
    GENERATE_PROGRESS,
    GENERATE_RUNS,
    PERSONAS,
    SCOPES,
    ensure_tables,
)
from genie_one_eval.store.reader import coerce
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor, ident
from genie_one_eval.store.writer import to_param_value
from genie_one_eval.tracing import experiment
from genie_one_eval.tracing.generate import trace_items

# --- the parameters: job_params 1.5 generate_job ------------------------------------------------------
REQUIRED = ("generate_run_id", "catalog", "schema", "scope_id", "scope_version", "plan_version", "warehouse_id")
# job_params 1.7 (ADR-118, AU-4 decision 4): eval_secret_scope is retired from generate_job. The generate run's hand-off
# asks are asked as its asking group (generate_runs.config_json), so no job parameter names a secret scope; an old
# router's key is an unknown job parameter.
OPTIONAL = ("llm_endpoint", "round_trip_endpoint", "experiment_folder", "holdout_seed", "holdout_share")
DEFAULTS = {"schema": "genie_one_eval", "llm_endpoint": "", "round_trip_endpoint": "", "experiment_folder": "",
            "holdout_seed": "0", "holdout_share": "0.2"}
PATTERNS = {  # each fullmatched; job_params' anchors are implied
    "scope_id": re.compile(r"[a-z0-9][a-z0-9_-]{0,63}"),
    "scope_version": re.compile(r"[1-9][0-9]*"),
    "plan_version": re.compile(r"[1-9][0-9]*"),
    "experiment_folder": re.compile(r"(|/(?!Shared(/|$)).+)", re.S),
    "holdout_seed": re.compile(r"[0-9]+"),
    "holdout_share": re.compile(r"0(\.[0-9]+)?"),
}
# An exception's class, named from this list only (no reflection: the WI-M2-27 and WI-M2-29 guards). First match wins.
ERROR_CLASSES = ((StoreError, "StoreError"), (GenerateCallError, "GenerateCallError"), (SqlError, "SqlError"),
                 (TimeoutError, "TimeoutError"), (PermissionError, "PermissionError"), (OSError, "OSError"),
                 (KeyError, "KeyError"), (ValueError, "ValueError"), (TypeError, "TypeError"),
                 (RuntimeError, "RuntimeError"))
OTHER_ERROR = "other"  # benchmark 1.3 §8: any class the list doesn't name
LIVE = ("queued", "running")  # a row in another status is never run, or written
GENERATE_PROMPTS = (PHRASE_V2, ROUTE_SQL_V5, ROUND_TRIP, QUALITY, REPAIR_V1, HANDOFF_QUESTION_V1,
                    cross_asset.PHRASE_CROSS_ASSET_V2, cross_asset.ROUND_TRIP_CROSS_ASSET_V2,
                    follow_up.PHRASE_FOLLOW_UP_V1)  # every prompt the job sends (benchmark 1.44: the follow-ups')
CROSS_ROUTE_TYPE = "cross_asset"  # scope 1.26 / benchmark 1.31: routed by route_cross, phrased and qualified by cross_asset
FOLLOW_UP_ROUTE_TYPE = "follow_up"  # benchmark 1.44 (lane M14, F-082): routed, phrased and gated turn by turn
BUILT_KINDS = kinds.BUILT_KINDS  # every route type the job routes (FD-13: one list, generate/kinds.py, the scope check reads it too)


class GenerateParamsError(ValueError):
    """A parameter outside generate_job: ``args[0]`` names the key and the rule, never the value."""


class GenerateFailed(Exception):
    """A phase's named failure: ``args`` are (phase, reason code)."""


@dataclass(frozen=True)
class GenerateParams:
    generate_run_id: str
    catalog: str
    schema: str
    scope_id: str
    scope_version: int
    plan_version: int
    warehouse_id: str
    llm_endpoint: str
    round_trip_endpoint: str
    experiment_folder: str
    holdout_seed: int
    holdout_share: float


def parse_params(params: Mapping[str, str]) -> GenerateParams:
    """job_params 1.5 ``generate_job``, or GenerateParamsError naming the first key off the contract."""
    if not isinstance(params, Mapping):
        raise GenerateParamsError("parameters: unreadable")
    for key in sorted(params):
        if key not in REQUIRED and key not in OPTIONAL:
            raise GenerateParamsError(f"{key}: unknown key")
    for key in REQUIRED:  # as given: a default never stands in for a required key
        if not isinstance(params.get(key), str) or not params[key].strip():
            raise GenerateParamsError(f"{key}: required")
    values = {**DEFAULTS, **params}
    for key in (*REQUIRED, *OPTIONAL):
        if not isinstance(values[key], str):
            raise GenerateParamsError(f"{key}: must be a string")
        pattern = PATTERNS.get(key)
        if pattern is not None and not pattern.fullmatch(values[key]):
            raise GenerateParamsError(f"{key}: off its pattern")
    return GenerateParams(
        generate_run_id=values["generate_run_id"], catalog=values["catalog"], schema=values["schema"],
        scope_id=values["scope_id"], scope_version=int(values["scope_version"]),
        plan_version=int(values["plan_version"]), warehouse_id=values["warehouse_id"],
        llm_endpoint=values["llm_endpoint"], round_trip_endpoint=values["round_trip_endpoint"],
        experiment_folder=values["experiment_folder"],
        holdout_seed=int(values["holdout_seed"]), holdout_share=float(values["holdout_share"]))


def params_from_argv(argv: Sequence[str]) -> dict[str, str]:
    """``key=value`` strings, as tests and a CLI give them."""
    out = {}
    for arg in argv:
        key, sep, value = arg.partition("=")
        if not sep:
            raise GenerateParamsError("parameters: each must be key=value")
        out[key] = value
    return out


def widget_params() -> dict[str, str]:
    """Every widget the notebook has (``dbutils.widgets.getAll``), unknown ones included, so ``parse_params`` sees
    the parameters as the job gave them. Without ``getAll`` they can't be read whole: unreadable."""
    from databricks.sdk.runtime import dbutils

    try:
        values = dbutils.widgets.getAll()
    except Exception:  # no getAll on this runtime, or it failed: never read key by key
        raise GenerateParamsError("parameters: unreadable") from None
    if not isinstance(values, Mapping):
        raise GenerateParamsError("parameters: unreadable")
    return dict(values)


def error_class(exc: BaseException) -> str:
    return next((name for cls, name in ERROR_CLASSES if isinstance(exc, cls)), OTHER_ERROR)


# --- the completers -----------------------------------------------------------------------------------
@dataclass(frozen=True)
class Completers:
    """The generate job's model calls (interfaces.md §4, benchmark 1.1). None where none can be made."""

    phrase: Callable | None
    writers: tuple[Callable, Callable] | None  # corroboration: two different families
    round_trip: Callable | None
    repair: Callable | None
    quality: Callable | None  # the question-quality judge on llm_endpoint (F-128, benchmark 1.6)


def build_completers(workspace_client, params: GenerateParams, calls: ModelCalls, prompts: PromptRegistry, *,
                     sleep: Callable[[float], None] | None = None) -> Completers:
    """The only place production completers are built: counted GenerateCompleters through ``_route_completion``, and
    the quality judge, all sending the registry's text."""
    scope = scope_key(params.scope_id)  # every call's gateway scope tag (mlflow_conventions 1.15)

    def make(endpoint: str, kind: str) -> GenerateCompleter | None:
        if not endpoint:
            return None
        return GenerateCompleter(workspace_client, endpoint, prompts, kind=kind, calls=calls,
                                 run_id=params.generate_run_id, sleep=sleep, scope=scope)

    llm, other = params.llm_endpoint, params.round_trip_endpoint
    families_differ = (bool(llm) and bool(other) and model_family(llm) is not None
                       and model_family(other) is not None and model_family(llm) != model_family(other))
    quality = GenerateJudge(Judge(workspace_client, llm, prompts, calls=calls, kind="generate_quality", scope=scope),
                            run_id=params.generate_run_id) if llm else None
    return Completers(
        phrase=make(llm, "generate_phrase"),
        writers=(make(llm, "generate_corroborate"), make(other, "generate_corroborate")) if families_differ else None,
        round_trip=make(other, "generate_round_trip") if families_differ else None,
        repair=make(llm, "generate_repair"), quality=quality)


# --- the phases ---------------------------------------------------------------------------------------
@dataclass
class Run:
    """What a generate run carries from phase to phase."""

    params: GenerateParams
    store: Store
    completers: Completers
    calls: ModelCalls
    prompts: Any = None  # the Prompt Registry (production); None: the completers hold their own text (tests)
    definition: Any = None  # the scope row's ScopeDefinition
    scope_row: Any = None  # the scopes row resolve read, which plan reads its plan from when its run row has no copy
    run_row: Any = None  # uc 1.59 (lane M24j): its generate_runs row, whose plan_json is the plan it was started from
    semantics: Any = None  # AssetSemantics by asset ref, read at route
    tables: Any = None  # TableSemantics by asset ref, read at route for the cells the table builder builds
    joins: Any = None  # JoinInputs (the join evidence's reads), read at route when a cross cell has a target
    inferred_parts: dict = field(default_factory=dict)  # FD-10 follow-up: a cross cell's agreed table statements, by part
    resolution: Any = None
    plan: Any = None
    estimate: Any = None
    routes: Any = None
    candidates: Any = None
    qualified: Any = None
    carried: frozenset[str] | None = None  # the IDs the next version carries, read at qualify; the store checks them
    rejected: frozenset[str] | None = None  # the scope's rejected patterns, read once at route; the store retires by them
    version: int | None = None
    stored: Any = None
    experiment_id: str | None = None  # the scope's experiment, opened and set active at resolve
    traces_unwritten: int = 0
    progress: Any = None  # _Progress (benchmark 1.16); generating never reads it
    handoffs: dict = field(default_factory=dict)  # cell_id -> the HandoffQuestion its routed agent was asked
    follow_ups: dict = field(default_factory=dict)  # cell_id -> its generate.follow_up.FollowUpRoute (benchmark 1.44)
    outside: dict = field(default_factory=dict)  # benchmark 1.61 §5b: an out_of_scope cell_id -> (asset, measure)


class Phases(Protocol):
    """The seam to the phase modules (interfaces.md §2 and §3). Each takes the run and returns its result;
    ``GenerateFailed(phase, reason)`` names a failure."""

    def resolve(self, run: Run) -> Any: ...

    def plan(self, run: Run) -> tuple[Any, Any]: ...  # (Plan, CostEstimate)

    def route(self, run: Run) -> list: ...  # RouteOutcome

    def phrase(self, run: Run) -> list: ...  # Candidate

    def qualify(self, run: Run) -> list: ...  # Qualified


# --- the production phases (F-086) --------------------------------------------------------------------
def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


RUN_AS = "app_sp"  # the job is the app service principal; persona execution isn't built


class ScopeRowMissing(KeyError):
    """No ``scopes`` row holds the run's scope version."""


class ScopeRowInvalid(ValueError):
    """The ``scopes`` row isn't the run's approved scope; ``args[0]`` names the column and rule, never a value."""


def _document(row: Mapping, column: str, parse: Callable):
    value = row.get(column)
    if not isinstance(value, str):
        raise ScopeRowInvalid(f"scopes.{column}: none")
    try:
        return parse(json.loads(value))
    except (TypeError, ValueError, RecursionError):
        raise ScopeRowInvalid(f"scopes.{column}: off its contract") from None


@dataclass(frozen=True)
class _Predicted:
    """The fields of a route ``concepts.pattern_id`` reads, as a cell predicts them before it's routed."""

    kind: str
    measure: str | None
    asset_refs: tuple
    agent: Any = None


@dataclass(frozen=True)
class _PredictedAgent:
    agent_id: str


def predicted_pattern_id(cell, certification: str) -> str | None:
    """A cell's pattern_id before it's routed: one concept rule over its own asset and measure, by the route kind
    ``route_cell`` builds for it from its route type and its asset's ``certification`` (the builder's for a metric_view
    cell over a view whose certification was read, a lookup too, else SQL, whose rule curated and corroborated routes
    share), or ``route_agent``'s for a hand-off cell. A cross cell's is its cross pattern (cross_asset), named by its spec."""
    if cell.route_type == CROSS_ROUTE_TYPE:
        try:
            return cross_asset.pattern_of_spec(spec_of(cell))
        except CrossKeyError:
            return None  # refused by route_cross's own shape check, as a route error
    if cell.route_type == AGENT_ROUTE_TYPE:
        asset = RouteAsset(kind="genie_agent", ref=cell.asset_ref)
        return concepts.pattern_id(_Predicted("agent", cell.measure, (asset,), _PredictedAgent(cell.asset_ref)),
                                   cell.shape)
    built = cell.route_type == "metric_view" and levels.owner_defined(certification)
    asset = RouteAsset(kind="metric_view" if cell.route_type == "metric_view" else "table", ref=cell.asset_ref)
    return concepts.pattern_id(_Predicted("metric_view" if built else "corroborated_sql", cell.measure, (asset,)),
                               cell.shape)


def _cross_builds_table(cell, semantics: Mapping, certifications: Mapping) -> bool:
    """A cross cell has a table part the table builder builds (FD-10): either of its two parts' measures is an owner's."""
    if cell.route_type != CROSS_ROUTE_TYPE or cell.cross is None:
        return False
    parts = ((cell.asset_ref, cell.measure), (cell.cross.second, cell.cross.second_measure))
    return any(levels.table_built(semantics.get(ref), measure, certifications.get(ref, "unknown"))
               for ref, measure in parts)


def table_records(sp_client, resolution: Mapping, cells, semantics: Mapping, certifications: Mapping) -> dict:
    """benchmark 1.22: the table records, by asset ref, with each definition's expression, merged as
    ``read_plan_semantics`` merges them, read only when a cell with a target is one the table builder builds, or a cross
    cell has a table part it builds (FD-10); {} otherwise. ``route_cell`` refuses a record unlike the plan's semantics
    (``DefinitionUnread``)."""
    if not any(c.target_count >= 1 and c.route_type == "table_sql" and levels.table_built(
            semantics.get(c.asset_ref), c.measure, certifications.get(c.asset_ref, "unknown")) for c in cells) and not any(
            c.target_count >= 1 and _cross_builds_table(c, semantics, certifications) for c in cells):
        return {}
    tables = read_table_semantics(sp_client, resolution)
    agents = read_agent_semantics(sp_client, resolution, tables)
    dashboards = read_dashboard_semantics(sp_client, resolution, tables)
    return {t.asset_ref: merge_table(t, agents, dashboards) for t in tables}


class RouteExecutor:
    """interfaces.md §3.1's ``execute(sql, *, run_as) -> Key``, the one route and qualify share. Any identity but
    the app service principal is refused before a statement. Each statement runs through the job's store executor,
    so the schema guard (ADR-008) sees it as it sees the runner's reference SQL: one read-only query may read a
    user asset, and anything else is refused."""

    def __init__(self, executor: SqlExecutor, now: Callable[[], datetime]):
        self.executor, self.now = executor, now

    def __call__(self, sql: str, *, run_as: str) -> Key:
        if run_as != RUN_AS:
            raise PermissionError("run_as: the generate job runs as app_sp only")
        return key_from_result(self.executor.execute(sql), executed_at=self.now())


@dataclass(frozen=True)
class ValuesRows:
    """A values read's whole result as generate.values reads it: its row count and every row."""

    row_count: int
    rows_sample: list


class ValuesExecutor:
    """The literal values reads' ``execute(sql, *, run_as)`` (scope 1.29): as ``RouteExecutor``, the app service
    principal only and through the job's store executor (so the schema guard sees it), but with every row of the
    result: one asset's statement holds up to LOW_CARDINALITY + 1 rows per dimension, more than a Key's sample. A
    result not shown complete raises, so the asset is unread."""

    def __init__(self, executor: SqlExecutor):
        self.executor = executor

    def __call__(self, sql: str, *, run_as: str) -> ValuesRows:
        if run_as != RUN_AS:
            raise PermissionError("run_as: the generate job runs as app_sp only")
        result = self.executor.execute(sql)
        if result.incomplete is not None or not isinstance(result.rows, list) \
                or any(not isinstance(r, list) for r in result.rows):
            raise IncompleteResult()
        return ValuesRows(row_count=len(result.rows), rows_sample=[list(r) for r in result.rows])


class GeneratePhases:
    """The production seam (F-086), as the app service principal ``workspace_client``. It never resolves: the scope
    row the backend approved holds the resolution and the plan."""

    def __init__(self, workspace_client, *, now: Callable[[], datetime] | None = None, group_jobs=None,
                 group_context=None):
        self.w, self.now = workspace_client, now or _utc_now
        # ADR-118 (AU-4 decision 2): the asking runs' submitter and the job's own settings; None reads them from the job's
        # notebook context (jobs/entry.group_bindings), as the runner's ask task does. Tests pass fakes.
        self.group_jobs, self.group_context = group_jobs, group_context

    def executor(self, run: Run) -> RouteExecutor:
        return RouteExecutor(run.store.executor, self.now)

    def values_executor(self, run: Run) -> "ValuesExecutor":
        """qualify's literal values reads (scope 1.29): every row, never a Key's 200-row sample."""
        return ValuesExecutor(run.store.executor)

    def resolve(self, run: Run) -> Resolution:
        p = run.params
        rows = run.store.select(SCOPES, scope_id=p.scope_id, version=p.scope_version)
        if not rows:
            raise ScopeRowMissing("scopes: no row at the run's scope version")
        if len(rows) != 1:
            raise ScopeRowInvalid("scopes: two rows at one version")
        row = rows[0]
        definition = _document(row, "definition_json", parse_scope_definition)
        resolution = _document(row, "resolved_assets_json", Resolution.model_validate)
        want = (p.scope_id, p.scope_version)
        if want != (row.get("scope_id"), row.get("version")) or want != (definition.scope_id, definition.version) \
                or want != (resolution.scope_id, resolution.scope_version):
            raise ScopeRowInvalid("scopes: a column of another scope version")
        run.definition, run.scope_row = definition, row
        run.calls.limit = definition.cost_cap.model_calls  # WI-M3G-35: the run-time stop; None is no limit
        return resolution

    def plan(self, run: Run) -> tuple[Any, CostEstimate]:
        p = run.params
        # uc 1.59 (lane M24j): the scopes row's plan is saved in place, so the plan this run was started from is the
        # copy on its own row; a row from before uc 1.59 has none, and the scopes row holds it as before.
        recorded = run.run_row if run.run_row is not None and run.run_row.get("plan_json") is not None else None
        plan = _document(recorded if recorded is not None else run.scope_row, "plan_json", parse_plan)
        if (plan.scope_id, plan.scope_version, plan.plan_version) != (p.scope_id, p.scope_version, p.plan_version):
            raise ScopeRowInvalid("scopes.plan_json: not the run's plan version")
        doc = plan.model_dump(mode="json")
        resolution = run.resolution.model_dump(mode="json")
        semantics = read_plan_semantics(self.w, resolution)  # read live, once per run (review A P2-1, P2-2)
        run.semantics = {s.asset_ref: s for s in semantics}
        validate_plan(doc, resolution, semantics)
        # scope 1.49 (W81): the scope's personas are its personas table's rows, the same rows the backend's estimate reads
        try:
            rows = run.store.select(PERSONAS, scope_id=p.scope_id)
        except SqlError:  # a table the app hasn't created reads as none stored, as the backend reads it
            if execution_limits.single_attempt():
                raise execution_limits.ExecutionStopped("persona_inventory_unknown") from None
            rows = []
        personas = registered_personas(rows)
        cost = estimate(doc, run.definition.model_dump(mode="json"), repeats=REPEATS, resolution=resolution,
                        semantics=semantics, personas=personas)
        return plan, CostEstimate.model_validate(cost)

    def route(self, run: Run) -> list:
        """Every planned cell with a target, in plan order: routed, or excluded before any SQL or call when its kind
        isn't built or its predicted pattern was rejected. A routed cell whose pattern was rejected, or can't be
        named, is excluded too."""
        p, timezone_name = run.params, run.definition.user_timezone
        if timezone_name is None:
            raise ScopeRowInvalid("scopes.definition_json: no user_timezone to pin the routes to")
        ensure_tables(run.store.executor, p.catalog, p.schema, (BENCHMARK_DECISIONS, BENCHMARK_ITEMS))
        rejected = run.rejected = generate_store.rejected_patterns(run.store, p.scope_id)
        resolution = run.resolution.model_dump(mode="json")
        if run.semantics is None:  # the plan phase read them; a route run alone reads them here
            run.semantics = {s.asset_ref: s for s in read_plan_semantics(self.w, resolution)}
        execute, out = self.executor(run), []
        certifications = {a.ref: a.certification.status for a in run.resolution.assets}
        run.tables = table_records(self.w, resolution, run.plan.cells, run.semantics, certifications)
        if any(c.target_count >= 1 and c.route_type == CROSS_ROUTE_TYPE for c in run.plan.cells):
            # AC-WI-M3G-31.3 (restated) and decision (b): the join evidence's reads, once per run, as the plan's
            # forecast reads them (backend get_plan), so the route's level and the forecast can't disagree
            run.joins = read_join_inputs(self.w, resolution, list(run.semantics.values()))
        for cell in run.plan.cells:
            if cell.target_count < 1:
                continue
            if cell.route_type not in BUILT_KINDS:  # FD-13: counted once as not_built, never routed, never a route error
                out.append(RouteOutcome(cell.cell_id, None, None, levels.written(cell.forecast_strength), kinds.NOT_BUILT))
                continue
            if cell.route_type in special.SPECIAL_ROUTE_TYPES:  # benchmark 1.61 §5b: no route; phrase builds the item
                out.append(self._special_outcome(run, cell))
                continue
            certification = certifications.get(cell.asset_ref, "unknown")  # one it can't find is never read
            if concepts.is_rejected(predicted_pattern_id(cell, certification), rejected):
                out.append(excluded(cell, PatternRejected()))
                continue
            with run.calls.about(cell.cell_id):
                if cell.route_type == AGENT_ROUTE_TYPE:
                    outcome = self._handoff(run, cell, timezone_name)
                elif cell.route_type == CROSS_ROUTE_TYPE:
                    outcome = self._cross_outcome(run, cell, certifications, execute, timezone_name)
                else:
                    # scope 1.23 (decision 6, option A): the statements resolve stored, none when the block is absent
                    args = dict(semantics=run.semantics, curated=sources_of(run.resolution.curated), execute=execute,
                                writers=run.completers.writers, run_as=RUN_AS, as_of=None,
                                timezone=timezone_name, certification=certification, tables=run.tables,
                                standings=levels.source_standings(run.resolution.model_dump()))  # AC-WI-M3G-34.9
                    outcome = (self._follow_up_outcome(run, cell, args) if cell.route_type == FOLLOW_UP_ROUTE_TYPE
                               else route_cell(cell, **args))
            if outcome.route is not None:
                actual = (cross_asset.pattern_of_route(outcome.route) if cell.route_type == CROSS_ROUTE_TYPE
                          else concepts.pattern_id(outcome.route, cell.shape))
                if actual is None:
                    outcome = excluded(cell, PatternUnnamed())
                elif concepts.is_rejected(actual, rejected):
                    outcome = excluded(cell, PatternRejected())
            out.append(outcome)
        return out

    def _special_outcome(self, run: Run, cell) -> RouteOutcome:
        """benchmark 1.61 §5b: an out_of_scope or ambiguous cell has no route and no key. An out_of_scope cell's asset is
        read now (special.outside_asset over the cell's asset's schema, as the app service principal); none excludes it.
        An ambiguous cell's item is built in phrase, from a phrased keyed question."""
        draft = levels.written("draft")
        if cell.route_type == special.AMBIGUOUS:
            return RouteOutcome(cell.cell_id, None, None, draft, None)
        parts = cell.asset_ref.split(".")
        try:
            listed = list(self.w.tables.list(catalog_name=parts[0], schema_name=parts[1])) if len(parts) == 3 else []
            tables = [{"full_name": t.full_name, "table_type": t.table_type.value if t.table_type else None,
                       "columns": [{"name": c.name, "type_text": c.type_text} for c in (t.columns or [])]}
                      for t in listed]
        except Exception:  # noqa: BLE001 - the schema couldn't be listed: no asset outside the scope is known
            tables = []
        found = special.outside_asset(tables, [a.ref for a in run.resolution.assets])
        if found is None:
            return RouteOutcome(cell.cell_id, None, None, draft, special.NO_ASSET_OUTSIDE)
        run.outside[cell.cell_id] = found
        return RouteOutcome(cell.cell_id, None, None, draft, None)

    def _follow_up_outcome(self, run: Run, cell, args: dict):
        """benchmark 1.44 (lane M14, F-082): every turn routed by route_cell's rules (generate.follow_up), with the
        keyed cells' route arguments; the cell's outcome is turn 1's, at the weakest turn's level, the whole route kept
        in ``run.follow_ups`` for phrase. A turn the route excludes excludes the cell with its reason."""
        routed = follow_up.route_follow_up(cell, **args)
        if routed.excluded is not None:
            return RouteOutcome(cell.cell_id, None, None, levels.written(cell.forecast_strength), routed.excluded)
        run.follow_ups[cell.cell_id] = routed
        first = routed.turns[0]
        return RouteOutcome(cell.cell_id, first.route, first.key, routed.key_strength, None)

    def _handoff(self, run: Run, cell, timezone_name: str):
        """A hand-off cell's routing key: the asking group first (generate_runs.config_json, written at start), then the
        question (no ask yet), then the guard, just before the one ask. Any refusal excludes the cell by class, before
        the agent is asked. The question is read as the app service principal; the ask is the group's (ADR-118,
        AU-4 decision 2): one asking run per question, never the evaluation identity."""
        try:
            group = self._asking_group(run)
            asked = handoff_question(
                cell.asset_ref, read_space=lambda agent: self.w.genie.get_space(agent, include_serialized_space=True),
                read_text=lambda agent: self.w.genie.get_space(agent), write=run.completers.phrase)
            self._alone(run, group)
        except (NoEvalIdentity, QuestionUnwritten, RunInProgress, RunsUnread) as exc:
            return excluded(cell, exc)
        outcome = route_agent(cell, question=asked.question, ask=self._group_asker(run, group), as_of=None,
                              timezone=timezone_name, source=asked.source, fallback=asked.fallback)
        if outcome.route is not None:
            run.handoffs[cell.cell_id] = asked
        return outcome

    def _asking_group(self, run: Run) -> AskingGroup:
        """The group the run's hand-off asks are asked as: the first of generate_runs.config_json.asking_groups (the
        start writes it, ADR-118 AU-4 decision 1). A row that names none refuses its hand-off cells: no_eval_identity,
        the route's code for a cell with no one to ask as."""
        row = read_row(run.store, run.params.generate_run_id)
        try:
            doc = json.loads(row.get("config_json") or "{}")
            first = (doc.get("asking_groups") or [None])[0] if isinstance(doc, dict) else None
            return AskingGroup(group_name=first["group_name"], group_id=first["group_id"], source=first["source"])
        except (TypeError, KeyError, ValueError):  # no group, or one the contract refuses (AskingGroup)
            raise NoEvalIdentity() from None

    def _group_asker(self, run: Run, group: AskingGroup) -> GroupAgentAsker:
        """The route's ask for this run's hand-off cells: as the group, through asking runs of the generate job's own
        jobs (the same bindings the runner's ask task reads, jobs/entry.group_bindings), each recorded on the run."""
        jobs, ctx = self.group_jobs, self.group_context
        if jobs is None or ctx is None:
            from genie_one_eval.jobs.entry import group_bindings

            jobs, ctx = group_bindings(self.w)
        doc = json.loads(read_row(run.store, run.params.generate_run_id).get("config_json") or "{}")
        base = len([r for r in doc.get("asking_runs", []) if r.get("group_id") == group.group_id])
        return GroupAgentAsker(run_id=run.params.generate_run_id, group=group, ctx=ctx, jobs=jobs,
                               record=lambda entry: _record_asking(run, entry), now=self.now, base=base)

    def _alone(self, run: Run, group: AskingGroup) -> None:
        """F-144's guard, keyed on the group (ADR-118): no run asking as this group is ``running`` and started within the
        job's longest possible run. Unknown is never "nothing running"."""
        from genie_one_eval.history import GUARD_WINDOW_S

        try:
            others = run.store.runs_in_progress_for_groups([group.group_id],
                                                           since=self.now() - timedelta(seconds=GUARD_WINDOW_S),
                                                           exclude_run_id="")
        except Exception:  # noqa: BLE001 - the store's SQL or SDK errors
            raise RunsUnread() from None
        if not isinstance(others, list):
            raise RunsUnread()
        if others:
            raise RunInProgress()

    def phrase(self, run: Run) -> list:
        """One candidate per routed cell, whatever its target_count. A cell whose question is refused is replaced
        in ``run.routes`` by its exclusion, so the summary counts it."""
        cells = {c.cell_id: c for c in run.plan.cells}
        routes, candidates = [], []
        for outcome in run.routes:
            if outcome.excluded is None:
                cell = cells[outcome.cell_id]
                if cell.route_type == special.OUT_OF_SCOPE:  # benchmark 1.61 §5b: no route, no key, no model call
                    asset, measure = run.outside[cell.cell_id]
                    candidates.append(special.out_of_scope_candidate(
                        scope_id=run.params.scope_id, scope_refs=[a.ref for a in run.resolution.assets],
                        asset_ref=asset, measure=measure, cell_id=cell.cell_id))
                elif cell.route_type == special.AMBIGUOUS:
                    pass  # built below, from the phrased keyed questions
                else:
                    try:
                        with run.calls.about(cell.cell_id):
                            if outcome.route.kind == "cross_asset":
                                candidates.append(self._cross_candidate(run, cell, outcome))
                            else:
                                candidates.append(self._candidate(run, cell, outcome))
                    except PhraseError as exc:
                        outcome = excluded(cell, exc)
            routes.append(outcome)
        run.routes = [self._ambiguous(run, cells[o.cell_id], o, candidates)
                      if o.excluded is None and cells[o.cell_id].route_type == special.AMBIGUOUS else o for o in routes]
        return candidates

    def _ambiguous(self, run: Run, cell, outcome, candidates: list) -> RouteOutcome:
        """benchmark 1.61 §5b: an ambiguous cell's item, appended to ``candidates``: the first phrased keyed candidate
        (by cell_id) at Certified or Defined level whose question states a year its route's filters hold, with that
        period taken out (special.underspecified_candidate). None such excludes the cell NoPeriodToRemove."""
        for source in sorted(candidates, key=lambda c: c.cell_id):
            if source.item_kind != "keyed" or source.route is None or source.route.kind == "cross_asset" or \
                    levels.LEVEL_OF_STRENGTH.get(source.key_strength) not in ("certified", "defined"):
                continue
            period = special.period_of(source.question, source.route)
            if period is None:
                continue
            try:
                candidates.append(special.underspecified_candidate(
                    scope_id=run.params.scope_id, cell_id=cell.cell_id, route=source.route, question=source.question,
                    period=period, restatement=f"{source.restatement} (the period left unsaid)",
                    pattern_id=source.pattern_id, asset_ref=source.asset_ref))
            except ValueError:
                continue
            return outcome
        return RouteOutcome(cell.cell_id, None, None, outcome.key_strength, special.NO_PERIOD)

    def _cross_outcome(self, run: Run, cell, certifications: Mapping, execute: RouteExecutor, timezone_name: str):
        """A cross cell's route (benchmark 1.31): the join's evidence from the reads (``run.joins``: a UC key or an owner's
        join edge, else a name match), then ``route_cross``. A cell whose shape can't be read is refused by route_cross."""
        try:
            spec = spec_of(cell)
            evidence = join_evidence.evidence(run.joins or JoinInputs(), spec.first, spec.second, spec.shared)
        except CrossKeyError:
            evidence = ["name_match"]  # route_cross refuses the cell's shape itself, as a route error
        return route_cross(cell, semantics=run.semantics, certification=certifications, evidence=evidence,
                           execute=execute, run_as=RUN_AS, as_of=None, timezone=timezone_name, tables=run.tables,
                           writers=run.completers.writers, inferred=run.inferred_parts)

    def _cross_candidate(self, run: Run, cell, outcome) -> Candidate:
        """A cross answer's question (``phrase_cross``: names, filters and the period, never a key value) and its candidate,
        keyed at the route's level."""
        spec = spec_of(cell)
        timezone_name = run.definition.user_timezone
        question = cross_asset.phrase_cross(spec, outcome.key, scope_timezone=timezone_name, complete=run.completers.phrase)
        return Candidate(
            item_id=cross_asset.item_id(spec, run.params.scope_id), cell_id=cell.cell_id, question=question,
            restatement=cross_asset.restatement_of(spec, None, timezone_name), item_kind="keyed", expect="answer",
            route=outcome.route, key=outcome.key, key_strength=outcome.key_strength,
            pattern_id=cross_asset.pattern_of_route(outcome.route),
            provenance=Provenance(schema_version=1, origin="generated", source=None), asset_ref=cell.asset_ref)

    def _candidate(self, run: Run, cell, outcome) -> Candidate:
        if cell.route_type == FOLLOW_UP_ROUTE_TYPE:  # benchmark 1.44: turn 1 as a question, the rest as follow-ups
            routed = run.follow_ups[cell.cell_id]
            questions = follow_up.phrase_turns(routed, scope_timezone=run.definition.user_timezone,
                                               complete=run.completers.phrase)
            first = outcome.route.curated  # benchmark.yaml: a curated route's source is <source>:<ref>
            source = None if first is None else f"{first.source}:{first.ref}"
            return follow_up.candidate_of(routed, questions, cell=cell, scope_id=run.params.scope_id,
                                          pattern_id=concepts.pattern_id(outcome.route, cell.shape),
                                          provenance=Provenance(schema_version=1, origin="generated", source=source))
        route = outcome.route
        key = outcome.key if outcome.key is not None else NO_KEY
        asked = run.handoffs.get(cell.cell_id) if route.kind == "agent" else None
        if route.kind == "agent" and asked is None:
            raise PhraseError("not_asked")  # a routing key is the agent's answer to the question it was asked
        if asked is not None:
            question = gate_question(json.dumps({"question": asked.question}), route, key=key)
            restatement = restate(route)
            origin, source = ("generated", None) if asked.source == "model_written" else ("real", asked.source_ref)
        elif cell.seeds:
            seed = cell.seeds[0]
            question = gate_question(json.dumps({"question": seed.question}), route, key=key)
            restatement, origin, source = restate(route), "real", seed.source_ref
        else:
            phrased = phrase(route, key=key, scope_timezone=run.definition.user_timezone,
                             complete=run.completers.phrase)
            question, restatement, origin, source = phrased.question, phrased.restatement, "generated", None
        pattern = concepts.pattern_id(route, cell.shape)
        if source is None and route.curated is not None:  # benchmark.yaml: a curated route's source is <source>:<ref>
            source = f"{route.curated.source}:{route.curated.ref}"
        return Candidate(
            item_id=item_id(scope_id=run.params.scope_id, pattern_id=pattern, item_kind="keyed", route=route),
            cell_id=cell.cell_id, question=question, restatement=restatement, item_kind="keyed", expect="answer",
            route=route, key=outcome.key, key_strength=outcome.key_strength, pattern_id=pattern,
            provenance=Provenance(schema_version=1, origin=origin, source=source), asset_ref=cell.asset_ref,
            # GQ-5 D2 (benchmark 1.60): whether the route's measure counts every row, read off the asset's semantics
            counts_every_row=question_rules.counts_every_row((run.semantics or {}).get(cell.asset_ref), route.measure))

    def qualify(self, run: Run) -> list:
        """The single-asset candidates through the gate, and each cross candidate through ``cross_asset.qualify_cross``
        (benchmark 1.31): its key re-runs, its round trip re-keys, and its verdict is stored at its route's level."""
        cells = {c.cell_id: c for c in run.plan.cells}
        # benchmark 1.61 §5b: an out_of_scope candidate has no route, and goes through the single-asset gate
        single = [c for c in run.candidates if (c.route is None or c.route.kind != "cross_asset")
                  and c.item_kind != "follow_up"]
        verdicts = self._qualify_single(run, single) if single else []
        # benchmark 1.44 (lane M14, F-082): a follow_up is gated turn by turn, never repaired, its duplicate among
        # follow_ups and carried items by item_id only, so it never collides with its turn 1's keyed item by pattern.
        held_follow_ups = set(run.carried or ())
        for c in run.candidates:
            if c.item_kind != "follow_up":
                continue
            if c.item_id in held_follow_ups:
                verdicts.append(duplicate_verdict(c))
                continue
            held_follow_ups.add(c.item_id)
            verdict = follow_up.qualify_follow_up(c, gate=lambda cands: self._qualify_single(run, cands, repair=False))
            if run.progress is not None:
                try:
                    run.progress.checked(c, verdict.qualification.state)
                except Exception:  # noqa: BLE001 - progress is told, never asked
                    pass
            verdicts.append(verdict)
        # lane M9 (listed_twice on dev): the gate's duplicate rule holds for a cross candidate too. One whose item_id
        # the version carries, or an earlier candidate holds, is its own duplicate, checked no further, so the store
        # keeps the one row its ID has.
        held = set(run.carried or ()) | {c.item_id for c in single}
        for c in run.candidates:
            if c.route is None or c.route.kind != "cross_asset":
                continue
            if c.item_id in held:
                verdicts.append(duplicate_verdict(c))
            else:
                verdicts.append(self._qualify_cross(run, cells[c.cell_id], c))
                held.add(c.item_id)
        return verdicts

    def _qualify_cross(self, run: Run, cell, candidate: Candidate):
        spec = spec_of(cell)
        evidence = join_evidence.evidence(run.joins or JoinInputs(), spec.first, spec.second, spec.shared)
        certification = {a.ref: a.certification.status for a in run.resolution.assets}
        state, checks = cross_asset.qualify_cross(
            spec, candidate.key, candidate.question, semantics=run.semantics, certification=certification,
            evidence=evidence, execute=self.executor(run), run_as=RUN_AS, as_of=None,
            timezone=run.definition.user_timezone, round_trip_complete=run.completers.round_trip, tables=run.tables,
            writers=run.completers.writers, inferred=run.inferred_parts)
        return cross_asset.qualified(candidate, state, checks, candidate.key)

    def _qualify_single(self, run: Run, candidates: Sequence[Candidate], repair: bool = True) -> list:
        """The single-asset gate. ``repair`` False is a follow_up's turn (benchmark 1.44): no repair, nothing carried
        (its item's duplicate was decided before), and no progress told (its item's verdict is told once)."""
        kinds = {a.ref: a.kind for a in run.resolution.assets}
        execute, metadata, contexts = self.executor(run), {}, {}
        for cand in candidates:  # benchmark 1.18 §4: an agent's context is its title and description
            if cand.cell_id in run.handoffs:
                contexts[cand.asset_ref] = run.handoffs[cand.cell_id].context
        for ref in dict.fromkeys(c.asset_ref for c in candidates):
            if kinds.get(ref) == "genie_agent":
                continue  # no table to read: a routing item's checks read no metadata
            read = self._asset(ref, kinds.get(ref), run.semantics or {}, self.values_executor(run))
            if read is not None:
                metadata[ref], contexts[ref] = read
        c = run.completers
        return qualify(candidates, execute=execute, contexts=contexts, metadata=metadata,
                       phraser_model=c.phrase.model, round_trip=c.round_trip, repair=c.repair if repair else None,
                       quality=c.quality, phraser_prompt=PHRASE_V2.ref, carried=(run.carried or ()) if repair else (),
                       about=lambda cand: run.calls.about(cand.cell_id),
                       checked=run.progress.checked if run.progress is not None and repair else None)

    def _asset(self, ref: str, kind: str | None, semantics: Mapping, execute: RouteExecutor) -> tuple[dict, str] | None:
        """One asset's qualify metadata and context text, read as the service principal; None (the asset is in
        neither map, so its checks are undecidable) when a read fails or a field isn't its type."""
        try:
            info = self.w.tables.get(full_name=ref)
            comment = info.comment
            columns = [{"name": c.name, "type_text": c.type_text, "comment": c.comment} for c in (info.columns or [])]
        except Exception:  # noqa: BLE001 - unread: no metadata and no context for the asset
            return None
        texts = [comment, *(col["comment"] for col in columns)]
        if not all(isinstance(col["name"], str) and isinstance(col["type_text"], str) for col in columns) \
                or not all(text is None or isinstance(text, str) for text in texts):
            return None
        names = {col["name"] for col in columns}
        # Only a metric view marks measures, so the round trip reads them with MEASURE() (finding C); a table or view
        # reads values for the dimensions its semantics name, below.
        use = kind == "metric_view" and ref in semantics
        measures = [f.name for f in semantics[ref].measures] if use else []
        # A table's or view's values only for the dimensions its semantics name, never every string column; it has
        # no measures to mark (AC-WI-M3G-26.5).
        use = use or (kind in ("table", "view") and ref in semantics and semantics[ref].kind == "table")
        # scope 1.29: the shared per-asset reader, its STRING plain dimensions in one statement, with no budget.
        dimensions = [d for d in candidate_dimensions(semantics[ref]) if d in names] if use else []
        try:
            values = read_asset_values(execute, ref, dimensions, run_as=RUN_AS)
        except ValuesUnread:
            return None  # benchmark.yaml §4: an unread asset is in neither map, so its checks are undecidable
        # JL-2 (benchmark 1.73): the measures' owner definitions, the quality judge's (never the round trip's)
        definitions = levels.owner_definitions(semantics.get(ref))
        return ({"name": ref, "kind": kind, "columns": columns, "measures": measures, "values": values,
                 **({"definitions": definitions} if definitions else {})},
                context_text(comment, [col["comment"] for col in columns]))


def _phase_resolve(run: Run, phases: Phases) -> None:
    p = run.params
    if not p.experiment_folder:
        raise GenerateFailed("resolve", "no_experiment_folder")  # before any MLflow call (benchmark 1.11)
    experiment.bind_traces_to(p.catalog, p.schema, p.warehouse_id)  # 1.136 (lane B28, UT-1a): the control schema
    # The scope's experiment active before the prompt sync: with none, MLflow makes one at the task's file path
    # (mlflow_conventions 1.14 experiment.active). The store step writes the version's dataset into it.
    run.experiment_id = experiment.ensure_experiment(p.experiment_folder, scope_key(p.scope_id))
    experiment.activate(run.experiment_id)
    if run.prompts is not None:
        try:
            synced = run.prompts.sync(GENERATE_PROMPTS)
        except PromptRegistryError as exc:  # PR-1: only prompt_mismatch reaches here; an off registry is never a failure
            raise GenerateFailed("resolve", exc.code) from None
        _record_prompts(run, pins_record(synced.values()))  # each pin and the status it was sent under (uc 1.67)
    run.resolution = phases.resolve(run)  # a contracts.scope Resolution
    if run.resolution.error is not None:
        raise GenerateFailed("resolve", run.resolution.error.code)  # scope_too_large: nothing is generated


def _phase_plan(run: Run, phases: Phases) -> None:
    run.plan, run.estimate = phases.plan(run)
    if not run.plan.cells:
        raise GenerateFailed("plan", "no_cells")
    if run.estimate.over_cap:
        raise GenerateFailed("plan", "over_cost_cap")  # before any route, phrase or qualify call
    if execution_limits.single_attempt():
        plan, estimate = run.plan, run.estimate
        cells = plan.cells
        if (plan != _document(run.run_row, "plan_json", parse_plan)
                or plan.source != "edited" or plan.needs_recheck or plan.recheck_reason
                or plan.brief or plan.imported_sets or plan.rubric_items
                or len(cells) not in (2, 3) or len({c.cell_id for c in cells}) != len(cells)
                or estimate.questions != len(cells) or estimate.personas != 0
                or any(c.target_count != 1 or c.seeds or c.cross or c.shape == "lookup"
                       or c.route_type not in ("table_sql", "metric_view") for c in cells)):
            raise execution_limits.ExecutionStopped("single_attempt_plan_refused")


def _phase_route(run: Run, phases: Phases) -> None:
    routes = phases.route(run)
    if not {o.cell_id for o in routes} <= {c.cell_id for c in run.plan.cells}:
        raise ValueError("route: an outcome for a cell the plan doesn't have")  # the summary counts by the plan's cells
    run.routes = routes


def _phase_phrase(run: Run, phases: Phases) -> None:
    if run.completers.phrase is None:
        raise GenerateFailed("phrase", "no_llm_endpoint")
    run.candidates = phases.phrase(run)


def _carried(run: Run) -> frozenset[str]:
    return generate_store.carried_ids(run.store, run.params.scope_id, run.version)


def _phase_qualify(run: Run, phases: Phases) -> None:
    if run.completers.round_trip is None:
        raise GenerateFailed("qualify", "round_trip_model_missing")  # never skipped: job_params 1.5
    run.carried = _carried(run)
    run.qualified = phases.qualify(run)


def _phase_store(run: Run, phases: Phases) -> None:
    p = run.params
    if run.rejected is None:
        raise ValueError("store: the rejected patterns weren't read at route")  # never "no rejections" (M14)
    items = [item_from_qualified(q, scope_id=p.scope_id, scope_version=p.scope_version, version=run.version)
             for q in run.qualified]  # every built item, excluded ones too (benchmark.yaml §7)
    if not p.experiment_folder:
        raise GenerateFailed("store", "no_experiment_folder")  # the version's dataset lives in the scope's experiment
    experiment_id = run.experiment_id or experiment.ensure_experiment(p.experiment_folder, scope_key(p.scope_id))
    try:  # carried items count: the store, not the fresh list, knows whether a run could read the version
        run.stored = store_version(
            run.store, catalog=p.catalog, schema=p.schema, experiment_id=experiment_id, scope_id=p.scope_id,
            scope_version=p.scope_version, version=run.version, fresh=items,
            retire=generate_store.key_wrong_retirements(run.store, p.scope_id, run.version, run.carried),
            rejected=run.rejected,
            target=sum(c.target_count for c in run.plan.cells), seed=p.holdout_seed, share=p.holdout_share,
            carried=run.carried)
    except EmptyVersion:
        if not any(c.target_count >= 1 and c.route_type in BUILT_KINDS for c in run.plan.cells):
            # FD-13: a plan of only kinds generate doesn't build has nothing to qualify: none_qualified never reads them
            raise GenerateFailed("plan", "no_cells") from None
        raise GenerateFailed("store", "none_qualified") from None
    if run.stored.dataset_name is None:
        raise GenerateFailed("store", "none_qualified")  # stored, so the exclusions are on record; no dataset


_PHASE_STEPS = {"resolve": _phase_resolve, "plan": _phase_plan, "route": _phase_route, "phrase": _phase_phrase,
                "qualify": _phase_qualify, "store": _phase_store}


# --- generate_runs ------------------------------------------------------------------------------------
class RowError(RuntimeError):
    """The generate_runs row can't be read or written, or isn't this run's: ``args[0]`` is a code."""


def read_row(store: Store, generate_run_id: str) -> dict:
    sql = f"SELECT * FROM {store.full(GENERATE_RUNS)} WHERE `generate_run_id` = :generate_run_id"
    try:
        result = store.executor.execute(sql, [Param("generate_run_id", generate_run_id)])
    except Exception:
        raise RowError("generate_runs_unreadable") from None
    if result.incomplete is not None:
        raise RowError("generate_runs_unreadable")
    rows = result.dicts()
    if len(rows) != 1:
        raise RowError("generate_run_missing" if not rows else "generate_runs_unreadable")
    types = {c.name: c.type for c in GENERATE_RUNS.columns}
    if set(rows[0]) != set(types):
        raise RowError("generate_run_mismatch")
    try:
        return {k: coerce(v, types[k]) for k, v in rows[0].items()}
    except (TypeError, ValueError):
        raise RowError("generate_runs_unreadable") from None


def _record_prompts(run: Run, pins: dict) -> None:
    """generate_runs.config_json.prompts (uc 1.67, PR-1): each generate prompt's pin (ref, SHA-256) and the registry
    status its text was sent under, merged into the row's config_json while the row is live. Holds no text."""
    doc = json.loads(read_row(run.store, run.params.generate_run_id).get("config_json") or "{}")
    update_row(run.store, run.params.generate_run_id,
               config_json=json.dumps({**doc, "prompts": pins}, sort_keys=True, default=str))


def _record_asking(run: Run, entry: dict) -> None:
    """generate_runs.config_json.asking_runs (ADR-118, AU-4 decision 2): this asking run's entry, replaced by its
    (group, run) key, written while the row is live (update_row never writes a finished row)."""
    doc = json.loads(read_row(run.store, run.params.generate_run_id).get("config_json") or "{}")
    update_row(run.store, run.params.generate_run_id,
               config_json=json.dumps(record_entry(doc, entry), sort_keys=True, default=str))


def update_row(store: Store, generate_run_id: str, **fields) -> None:
    """Set ``fields`` on the run's row while it's live (queued or running). A row the router cancelled, or one
    already finished, is left as it is, and no row is ever created."""
    sets, params = [], [Param("generate_run_id", generate_run_id)]
    for name, value in fields.items():
        sets.append(f"{ident(name)} = :{name}")
        params.append(Param(name, to_param_value(value), GENERATE_RUNS.col(name).type))
    live = ", ".join(f"'{status}'" for status in LIVE)
    sql = (f"UPDATE {store.full(GENERATE_RUNS)} SET {', '.join(sets)} "
           f"WHERE `generate_run_id` = :generate_run_id AND `status` IN ({live})")
    try:
        store.executor.execute(sql, params)
    except Exception:
        raise RowError("generate_runs_unwritable") from None


def _scope_verdict(row: Mapping | None) -> dict | None:
    """benchmark 1.13: the scope check's verdict and reason codes the run's scopes row holds (scope 1.6), copied, never
    recomputed; None when the row has none or it isn't the contract's shape, which never fails the run."""
    try:
        check = json.loads(row["readiness_json"])["scope_check"]
        return ScopeVerdict.model_validate(
            {"verdict": check["verdict"], "reasons": [r["code"] for r in check["reasons"]]}).model_dump(mode="json")
    except (KeyError, TypeError, ValueError, RecursionError):
        return None


def _excluded_before_qualify(run: Run) -> Counter[str]:
    """benchmark.yaml 1.5: a cell excluded at route counts its whole target; phrase writes one question per routed
    cell, so the rest of its target is ``phrase:one_per_cell``."""
    targets = {c.cell_id: c.target_count for c in run.plan.cells} if run.plan is not None else {}
    excluded: Counter[str] = Counter()
    for outcome in run.routes or []:
        target = targets[outcome.cell_id]
        if outcome.excluded:
            excluded[outcome.excluded] += target
        elif target > 1:
            excluded[ONE_PER_CELL] += target - 1
    return excluded


def _excluded_detail(run: Run) -> list[dict]:
    """benchmark.yaml 1.57 (G13): each set-aside cell at route, its structured reason beside its class, counted by its whole
    target as excluded_by_reason counts it; GQ4: and each item qualify excluded. Closed fields only, sorted by count, then
    reason."""
    targets = {c.cell_id: c.target_count for c in run.plan.cells} if run.plan is not None else {}
    counts: Counter[tuple] = Counter()
    for outcome in run.routes or []:
        if not outcome.excluded:
            continue
        detail = dict(outcome.excluded_detail or {})
        key = (outcome.excluded, *sorted(detail.items()))
        counts[key] += targets[outcome.cell_id]
    # GQ4 (benchmark X.next): each item qualify excluded counts once under its first reason, as excluded_by_reason counts
    # it, with the closed statement detail of the check that gave that reason when it is a re-run's route_error
    for q in run.qualified or []:
        if q.qualification.state != "excluded" or not q.qualification.reasons:
            continue
        reason = q.qualification.reasons[0]
        counts[(reason, *sorted(_reason_detail(reason, q.qualification.checks).items()))] += 1
    rows = [{"reason": key[0], **dict(key[1:]), "count": n} for key, n in counts.items() if n]
    return sorted(rows, key=lambda r: (-r["count"], r["reason"]))


def _reason_detail(reason: str, checks) -> dict:
    """GQ4: the closed statement detail (``qualify_checks.SQL_DETAIL_FIELDS``) of the route_error check that gave an
    excluded item's first reason: ``route_error:<class>`` (the single-asset gate's) or ``<check>:route_error`` (a cross's).
    {} for any other reason, or a route_error whose statement stated none. JL-2 (benchmark 1.73): a ``<check>:undecidable``
    reason carries its check's word (``undecidable_of``), so the summary says why the check couldn't decide."""
    word = undecidable_of(reason, checks)
    if word is not None:
        return {"undecidable": word}
    for c in checks:
        if c.reason != "route_error" or not (reason.startswith("route_error:") or reason == f"{c.check}:route_error"):
            continue
        return {k: v for k, v in c.detail.items() if k in SQL_DETAIL_FIELDS and isinstance(v, str) and v}
    return {}


def _summary(run: Run, status: str) -> GenerateSummary:
    """benchmark.yaml 1.5: each planned item that didn't qualify counts once, under one reason."""
    excluded = _excluded_before_qualify(run)
    stored = run.stored
    over = {i.item_id for i in stored.items if i.retired_reason == "over_target"} if stored is not None else set()
    qualified = [q for q in run.qualified or []
                 if q.qualification.state in generate_store.RUNNABLE and q.candidate.item_id not in over]
    for q in run.qualified or []:
        if q.qualification.state == "excluded":
            excluded[q.qualification.reasons[0]] += 1
    return GenerateSummary.model_validate({
        "schema_version": 1, "status": status,
        "planned": sum(c.target_count for c in run.plan.cells) if run.plan is not None else 0,
        "qualified": len(qualified), "excluded_by_reason": dict(excluded),
        **({"excluded_detail": detail} if (detail := _excluded_detail(run)) else {}),  # benchmark 1.57 (G13)
        "strength_split": dict(Counter(q.candidate.key_strength for q in qualified)),
        "holdout_count": stored.holdout_count if stored is not None else 0,
        "retired_count": stored.retired_count if stored is not None else 0,
        "holdout_seed": run.params.holdout_seed, "holdout_share": run.params.holdout_share,
        **({"traces_unwritten": run.traces_unwritten} if run.traces_unwritten else {}),  # benchmark 1.14: not 0
        **({"scope_verdict": verdict} if (verdict := _scope_verdict(run.scope_row)) is not None else {}),
        **({"imported_sets": sets} if (sets := _imported_sets(run.plan)) is not None else {}),
        **({"rubric_items": items} if (items := _rubric_items(run.plan)) else {}),  # benchmark 1.26: absent when none
        **({"carried": {"count": sum(stored.carried_split.values()), "strength_split": stored.carried_split}}
           if stored is not None else {})})  # benchmark 1.23: absent when nothing was stored, never 0


def _imported_sets(plan) -> dict | None:
    """scope.yaml 1.10 ``imported_sets_copied``: the plan's imported sets as stored; None when it holds neither."""
    sets = plan.imported_sets if plan is not None else None
    if sets is None or (sets.target is None and sets.must_never_break is None):
        return None
    return sets.model_dump(mode="json")


def _rubric_items(plan) -> list[str]:
    """package/scope.yaml ``Plan.rubric_items`` as stored: the plan's rubric rules, copied; empty when it has none."""
    return list(plan.rubric_items) if plan is not None else []


def _stop_reason(error: str | None) -> str | None:
    """generate_runs.error's reason code: ``'<phase>: <code>'``, or phase_error for ``'<phase>: phase_error <X>'``."""
    return (error.partition(": ")[2].split(" ", 1)[0] or None) if error else None


class _Progress:
    """The run's GenerateProgress (benchmark 1.16) as it goes; nothing here raises or changes the run."""

    def __init__(self, run: Run, writer: ProgressWriter):
        self.run, self.writer = run, writer
        self.final: dict[str, str] = {}  # cell_id -> state, told by qualify; phrase writes one question per cell
        self.told = 0
        self.qualify_started: float | None = None

    def _counts(self) -> tuple[int, int, int]:
        run = self.run
        planned = sum(c.target_count for c in run.plan.cells) if run.plan is not None else 0
        states = ([q.qualification.state for q in run.qualified] if run.qualified is not None
                  else list(self.final.values()))
        ready = sum(state in generate_store.RUNNABLE for state in states)
        return planned, ready, sum(_excluded_before_qualify(run).values()) + len(states) - ready

    def _write(self, *, seconds_left: int | None = None, finished: GenerateSummary | None = None,
               error: str | None = None) -> None:
        try:
            planned, ready, set_aside = self._counts()
            if finished is not None:
                ready, set_aside = finished.qualified, planned - finished.qualified
        except Exception:  # noqa: BLE001 - a run state the counts can't read: this write is skipped
            self.writer.unwritten += 1
            return
        self.writer.write(planned=planned, ready=ready, set_aside=set_aside, seconds_left=seconds_left,
                          stop_reason=_stop_reason(error))

    def phase(self, phase: str) -> None:
        if phase == "qualify":
            self.qualify_started = self.writer.clock()
        self._write()

    def checked(self, candidate, state: str | None) -> None:
        self.told += 1
        if state is not None:
            self.final[candidate.cell_id] = state
        if self.writer.due():
            self._write(seconds_left=self._seconds_left())

    def _seconds_left(self) -> int | None:
        if self.qualify_started is None or not self.told or self.run.candidates is None:
            return None
        left = max(0, len(self.run.candidates) - len(self.final))
        return round((self.writer.clock() - self.qualify_started) / self.told * left)

    def finish(self, status: str, summary: GenerateSummary, error: str | None) -> None:
        self._write(finished=summary if status in ("succeeded", "partial") else None, error=error)


def _machinery_lost(run: Run) -> bool:
    """A planned cell lost to a route error or an undecidable check: the run is partial, not succeeded.

    A rejected pattern was the user's decision, not a loss, so it never makes the run partial. A cell of a kind the
    engine doesn't build yet does: the plan asked for it. Every reason of an excluded item is read, not only the first
    one the summary counts it under."""
    reasons = [o.excluded for o in run.routes or [] if o.excluded]
    reasons += [r for q in run.qualified or [] if q.qualification.state == "excluded" for r in q.qualification.reasons]
    return any((r.startswith("route_error:") and r != "route_error:PatternRejected") or r == kinds.NOT_BUILT
               or r.endswith(":undecidable") for r in reasons)


def generate(params: GenerateParams, store: Store, phases: Phases, completers: Completers, calls: ModelCalls, *,
             now: Callable[[], datetime] = _utc_now, prompts: PromptRegistry | None = None) -> int:
    """Run the phases over the row the router wrote. 0 when the run finished (succeeded or partial), 1 otherwise."""
    require_judge_support()  # direct callers must pass the same preflight as the notebook
    row = read_row(store, params.generate_run_id)
    if (row["scope_id"], row["scope_version"], row["plan_version"]) != (
            params.scope_id, params.scope_version, params.plan_version):
        raise RowError("generate_run_mismatch")
    if row["status"] not in LIVE:
        raise RowError("generate_run_finished")  # a finished run is never re-run, and its row isn't touched
    if execution_limits.single_attempt() and (
            row["status"] != "queued" or row["phase"] is not None or row["benchmark_version"] is not None
            or not row["plan_json"]):
        raise RowError("single_attempt_fresh_plan_required")
    run = Run(params=params, store=store, completers=completers, calls=calls, prompts=prompts, run_row=row)
    run.progress =_Progress(run, ProgressWriter(store, params.generate_run_id, now=now))
    run.version = row["benchmark_version"]  # a re-run of a live row writes the version it was assigned
    stopped: str | None = None  # the phase the model-call cap stopped (WI-M3G-35): later phases don't run, store does
    for phase in GENERATE_PHASES:
        if stopped is not None and phase != "store":
            continue
        try:
            if phase == "store" and run.version is None:
                run.version = generate_store.latest_version(store, params.scope_id) + 1
                update_row(store, params.generate_run_id, benchmark_version=run.version)
            update_row(store, params.generate_run_id, status="running", phase=phase, error=None)
            if read_row(store, params.generate_run_id)["status"] != "running":
                return 1  # cancelled by the router, or finished by another instance: left as it is
            run.progress.phase(phase)
            _PHASE_STEPS[phase](run, phases)
        except ModelCallCapReached as stop:  # the next call past the cap was never sent: keep what qualified
            stopped = phase
            run.qualified = list(stop.partial)  # qualify's verdicts so far; a phase before it has none
            if run.carried is None:
                run.carried = _carried(run)
        except GenerateFailed as exc:
            failed_phase, reason = exc.args
            return _finish(store, params, run, "failed", now, error=f"{failed_phase}: {reason}")
        except Exception as exc:  # never the message: the phase, a code and the class
            # uc 1.46 (lane M3): a store refusal also names its refusal, a fixed code with no value in it
            refusal = f" {exc.refusal}" if isinstance(exc, StoreError) else ""
            return _finish(store, params, run, "partial" if run.stored is not None else "failed", now,
                           error=f"{phase}: phase_error {error_class(exc)}{refusal}")
    if stopped is not None:  # the store step wrote what qualified; with nothing, it failed as none_qualified above
        return _finish(store, params, run, "partial", now, error=f"{stopped}: model_call_cap")
    status = "partial" if _machinery_lost(run) else "succeeded"
    return _finish(store, params, run, status, now, error=None)


def _published_version(store: Store, params: GenerateParams, run: Run) -> int | None:
    """benchmark 1.3 §7: the version the store step wrote rows for, else null; the one assigned while the store
    step runs is never published on its own."""
    if run.stored is not None:
        return run.stored.version
    if run.version is None:
        return None
    try:
        return run.version if generate_store.latest_version(store, params.scope_id) == run.version else None
    except StoreError:
        return None  # can't be read: null


TRACE_BOUND_S = 60  # review B P3-3: the status write never waits on the traces longer than this (generate_trace)


def _trace(run: Run) -> int:
    """mlflow_conventions 1.16 generate_trace: one trace per item the run built (``run.qualified``, never the
    version's carried rows: 1.20 one_per), once the store step has written; how many weren't written. A trace never
    changes the run (generate_trace.unwritten). The step runs on a daemon thread joined for at most TRACE_BOUND_S, so
    the final status is written on time; a step still running past it counts every item unwritten."""
    p = run.params
    qualified = run.qualified or []
    result: list[int] = []

    def work() -> None:
        try:
            result.append(trace_items(experiment_id=run.experiment_id, generate_run_id=p.generate_run_id,
                                      scope=scope_key(p.scope_id), scope_version=p.scope_version,
                                      benchmark_version=run.stored.version, qualified=qualified,
                                      records=run.calls.records))
        except Exception:  # trace_items never raises; should it, every item's trace is unwritten
            result.append(len(qualified))

    worker = threading.Thread(target=work, name="g1e-generate-traces", daemon=True)
    worker.start()
    worker.join(TRACE_BOUND_S)
    if not result:
        return len(qualified)  # past the bound: never waited on, every item counted unwritten
    return result[0]


def _finish(store: Store, params: GenerateParams, run: Run, status: str, now, *, error: str | None) -> int:
    if run.stored is not None:
        run.traces_unwritten = _trace(run)
    summary = _summary(run, status)
    update_row(store, params.generate_run_id, status=status,
               summary_json=json.dumps(summary.model_dump(mode="json", exclude_unset=True), sort_keys=True), finished_at=now(),
               error=error, benchmark_version=_published_version(store, params, run))
    if run.progress is not None:
        run.progress.finish(status, summary, error)
    if read_row(store, params.generate_run_id)["status"] != status:
        return 1  # cancelled under the run: the router's row is left as it is
    return 0 if status in ("succeeded", "partial") else 1


# --- the task -------------------------------------------------------------------------------------------
def main(argv: list[str] | None = None, *, store: Store | None = None, phases: Phases | None = None,
         workspace_client=None, sleep: Callable[[float], None] | None = None) -> int:
    """The notebook task. ``argv`` as ``key=value`` (tests), else the job's widgets. 0 on a finished run."""
    diagnostics.install()  # before any read (F-101 review r1 R1)
    require_judge_support()  # quality is mandatory: don't start generation if it can't finish safely
    try:
        params = parse_params(params_from_argv(argv) if argv is not None else widget_params())
    except GenerateParamsError as exc:
        print(f"generate: {exc.args[0]}", file=sys.stderr)
        return 1
    except Exception:  # the widgets can't be read: nothing more is tried
        print("generate: parameters: unreadable", file=sys.stderr)
        return 1
    if workspace_client is None:
        from databricks.sdk import WorkspaceClient

        workspace_client = WorkspaceClient()
    if store is None:
        from genie_one_eval.store import sql
        from genie_one_eval.store.guard import SchemaGuard

        guarded = SchemaGuard(sql.StatementExecutionExecutor(workspace_client, params.warehouse_id), params.catalog,
                              params.schema)
        store = Store(guarded, params.catalog, params.schema)
    calls = ModelCalls()
    prompts = PromptRegistry(params.catalog, params.schema)
    completers = build_completers(workspace_client, params, calls, prompts, sleep=sleep)
    try:
        return generate(params, store, phases if phases is not None else GeneratePhases(workspace_client), completers,
                        calls, prompts=prompts)
    except RowError as exc:
        print(f"generate: {exc.args[0]}", file=sys.stderr)
        return 1


def run_notebook(**kwargs) -> None:
    """The notebook task: ``main``, and a run that didn't finish fails the task (``main`` printed why)."""
    from genie_one_eval.jobs.execution_limits import check_task

    check_task("generate")
    if main(**kwargs) != 0:
        raise RuntimeError("generate: the run didn't finish; its generate_runs row holds the status")
