"""Phase orchestration used by the job tasks and by tests.

A run goes prepare -> ask -> grade -> publish. Each phase reads what it needs
from the store, so any phase can re-run on its own without repeating finished
work: prepare and grade upsert by key, ask skips repeats already answered. A
phase failure sets ``runs.status = failed`` with ``<phase>: <message>`` and
re-raises; nothing is swallowed.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from dataclasses import replace as _replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable, Iterable, Mapping

from genie_one_eval import diagnostics, review_rule, run_keys
from genie_one_eval.errors import CredentialRejected, PreflightError  # noqa: F401 (re-exported)
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.persona import (
    BASE_PERSONA,
    PERSONA_ACCESS,
    PERSONA_ACCESS_REASON,
    persona_access_of,
    persona_access_reason_of,
)
from genie_one_eval.contracts.target import TargetRecord, refused_words
from genie_one_eval.targets.run_target import RunTargetSwitch, refuses
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.rows import reference_spec
from genie_one_eval.contracts.run import (
    BENCHMARK_KEY_FIELD,
    PHASES,
    AskingGroup,
    RunConfig,
    RunStatus,
    benchmark_parts,
    dataset_ref,
    dataset_scope,
    scope_key,
)
from genie_one_eval.datasets.yaml import load_from_volume
from genie_one_eval.jobs import execution_limits
from genie_one_eval.scorers import grade_by_persona
from genie_one_eval.scorers.context import MetadataReader, SlotContext, TableTagReader, TagReader
from genie_one_eval.scorers.exact import ReferenceResult, is_read_only, needs_rehash
from genie_one_eval.scorers.bounded import within as _within  # The one bounded-call helper
from genie_one_eval.scorers.facts import with_key_facts
from genie_one_eval.scorers.prompts import DRAFT_TEXT, JUDGE_PROMPTS
from genie_one_eval.scorers.rubric import RUBRIC_JUDGE
from genie_one_eval.scorers.special import INTENT_CLARIFY
from genie_one_eval.rules.asks import ask_units, tally
from genie_one_eval.scorers.reference import PLAN_ERROR, is_no_access, no_access_object
from genie_one_eval.scorers.sources import certification_assets
from genie_one_eval.store import Store
from genie_one_eval.store.guard import SchemaGuard
from genie_one_eval.store.reader import RETEST
from genie_one_eval.store.sql import Files, SqlError, SqlExecutor, StatementExecutionExecutor, WorkspaceFiles, has_result_shape
from genie_one_eval.targets.base import EvalTarget
from genie_one_eval.verify import control as retest_control
from genie_one_eval.verify import retest as retests
from genie_one_eval.verify.retest import RetestRefused

if TYPE_CHECKING:
    from genie_one_eval.map.lineage import LineageReader
    from genie_one_eval.recommend.artifact import DomainReader
    from genie_one_eval.recommend.owners import Owners
    from genie_one_eval.report.cost import CountingExecutor, SqlBilling
    from genie_one_eval.rules.published_results import PublishedRun
    from genie_one_eval.scorers.ai import Drafter
    from genie_one_eval.scorers.ai import Judge
    from genie_one_eval.scorers.ai import ModelCalls
    from genie_one_eval.tracing.unified_trace import UnifiedTrace
    from genie_one_eval.scorers.prompts.registry import PromptRegistry
    from genie_one_eval.tracing.gateway_join import SystemTables
    from genie_one_eval.tracing.handoff import ConversationReader

log = logging.getLogger("genie_one_eval.pipeline")
# Once at engine start, for the process: MLflow's and the Databricks SDK's records are withheld at their
# source, before any handler sees them (F-054 error-code review r2).
diagnostics.install()

RETRY_STATUSES = frozenset({"error"})  # a repeat that errored is asked again when ask re-runs
# runs.config_json (uc 1.7; context_snapshot from uc 1.8), kept as recorded on a re-run
# Kept from the first prepare in every later config_json write: the context snapshot's
# and the pinned dataset's name (uc 1.12 config_json.dataset_ref).
DATASET_REF = "dataset_ref"
# The keys re-executed at prepare and the golden routes retired by a route that no longer runs.
RUN_KEYS = "run_keys"
CONTAMINATED = "contaminated"  # uc 1.29: {question_id, asset_ref} found in an asset's context at run start
RUBRIC_ITEMS = "rubric_items"  # uc 1.27: a benchmark run's plan rubric rules, read once by prepare, kept as recorded
# uc 1.30: the patterns a benchmark run skipped because they wait for approval,
# read once by prepare, kept as recorded on a re-run.
AWAITING_APPROVAL = "awaiting_approval"
REJECTED = "rejected"  # uc 1.31
# A run with nothing left to ask is refused before any question, never an empty run.
NOTHING_READY = "benchmark_items nothing_ready"  # uc 1.31: every runnable item waits or is rejected
CONTEXT_KEYS = ("context_manifest", "context_hash", "context_snapshot", DATASET_REF, RUN_KEYS, RUBRIC_ITEMS, CONTAMINATED,
                AWAITING_APPROVAL, REJECTED)  # uc 1.30, 1.31: kept as recorded on a re-run
SNAPSHOT_SKIPPED = "prepare.snapshot:"  # the mlflow_errors entry that says why context_snapshot is absent
PROMPTS_STEP = "prepare.prompts"  # the mlflow_errors entry when the registry can't give a pin
RUNNER_PROMPTS = (*JUDGE_PROMPTS, DRAFT_TEXT, RUBRIC_JUDGE)  # every prompt the runner sends: the judges', the drafter's, the rubric judge's
RUNNER_PROMPTS = (*RUNNER_PROMPTS, INTENT_CLARIFY)  # mlflow_conventions 1.43: the intent judge


class PublicationRolloutError(ValueError):
    """A new run lacks trusted evidence of a compatible deployment."""


@dataclass
class Services:
    store: Store
    files: Files
    target: EvalTarget | None = None
    now: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))
    sleep: Callable[[float], None] | None = None  # the hand-off re-read's waits; None: time.sleep
    judge: "Judge | None" = None  # the AI checks' judges (scorers/ai.py); None: not evaluable, no_llm_endpoint
    # A conversation's two session judges (scorers/ai.SessionJudge); None: not evaluable, no_llm_endpoint
    session_judge: "SessionJudge | None" = None
    prompts: "PromptRegistry | None" = None  # the Prompt Registry, only with an llm_endpoint
    metadata: MetadataReader | None = None  # the metadata reader (scorers/context.py)
    eval_principal: str | None = None  # the evaluation identity, for effective permissions
    # uc 1.33: the client prepare lists the Genie Agents and dashboards with, the job's own
    # identity (the principal above); None: no listing is written (a test double, or no workspace client).
    identity_client: object | None = None
    conversations: "ConversationReader | None" = None  # hand-offs (tracing/handoff.py); None: not read
    system_tables: "SystemTables | None" = None  # gateway joins and Page audit (tracing/gateway_join.py)
    # observation 1.30: the unified trace table (tracing/unified_trace.py); None: off, as G1E_TRACE_TABLE empty
    trace_reader: "UnifiedTrace | None" = None
    # uc 1.74: the trace table setting the job read (genie_one_eval.app_settings), recorded by grade; None: off
    trace_table: str | None = None
    lineage: "LineageReader | None" = None  # tables the SQL read, for the path (map/lineage.py); None: unread
    owners: "Owners | None" = None  # recommendations' owners (recommend/owners.py); None: the platform admin
    domains: "DomainReader | None" = None  # the domain lever's tags (recommend/levers/readers.py); None: no domain lever
    # certification tags for source_certified, deprecated_cited and the run map's marks: called with the run's
    # cited and expected assets by grade, which makes its one scoped read; None: certification_unknown
    tags: "Callable[[Iterable[str]], TagReader] | None" = None
    drafter: "Drafter | None" = None  # the AI drafter (scorers/ai.py), only with an llm_endpoint; None: templates only
    statements: "CountingExecutor | None" = None  # the run's statement counter (report/cost.py); None: not counted
    billing: "SqlBilling | None" = None  # system.billing for the actual cost (report/cost.py); None: not evaluable
    model_calls: "ModelCalls | None" = None  # model requests sent by the graders and drafter (scorers/ai.py)
    # 5.2 (serving/genie_one_api 1.2): the ask target for the run, the Genie One API pinned to the run's
    # warehouse and zone; set by bind in the ask phase. None: asks go to ``target`` (MCP, which can't pin them).
    ask_target: object | None = None
    # ADR-118 (ID-5 step A): the asking runs' submitter and the runner's own settings, set by the ask task's entry point
    # (jobs/entry.py) for a run with asking_groups; None for a run without them.
    group_jobs: object | None = None  # group_ask.JobsApi
    group_context: object | None = None  # group_ask.RunnerContext
    # The job's binder for the two above, called only when the run's recorded asking groups need them (the job's
    # parameters carry none since job_params 1.6, so the ask task can't decide before the run's row is read).
    bind_groups: object | None = None
    # The deployment's trusted inventory provider, never a submitted run or job parameter.
    publication_rollout: Callable[[], Mapping[str, object]] | None = None
    # uc 1.92: the job read the admin's single_install publication_writer setting at prepare (app_settings), so a run
    # with no rollout file may be marked. Never set from a submitted run or job parameter.
    single_install_publication: bool = False


_sleep = time.sleep  # the clock's pauses (conftest drives it)
REREAD_WAITS_S = (15, 30, 60)  # grade's waits before reading an unread hand-off again, 105 s in all
# runs.error '<phase>: <reason>' (api runs.error): another run of the identity is going, or the runs can't be read.
RUN_IN_PROGRESS = "run_in_progress"
RUNS_UNREAD = "runs_unread"
# A run with no asking group can't start, and never asks as the app's service principal. The app refuses
# earlier (409 no_asking_group); this is the engine's own guard, and it says what to do in words.
NO_ASKING_GROUP = ("no_asking_group: this run names no group to ask Genie One as. Choose a group the person can act as "
                   "(or the shared default group, for an admin), then start the run again.")


def build_services(executor: SqlExecutor, files: Files, config: RunConfig, target: EvalTarget | None = None) -> Services:
    """Services whose every statement passes the schema guard, and is counted for the run's cost
    (report/cost.py: one counter under every store and reader, A-35), with the tally the graders and
    drafter tick for each model request (scorers/ai.py ModelCalls)."""
    from genie_one_eval.report.cost import CountingExecutor, SqlBilling
    from genie_one_eval.scorers.ai import ModelCalls

    counted = CountingExecutor(executor)
    guarded = SchemaGuard(counted, config.catalog, config.schema)
    return Services(store=Store(guarded, config.catalog, config.schema, files=files), files=files, target=target,
                    statements=counted, billing=SqlBilling(guarded), model_calls=ModelCalls())


def with_trace_setting(services, catalog: str, schema: str) -> None:
    """TS-1 (uc 1.74): the trace table setting the app keeps (genie_one_eval.app_settings, the newest
    app_settings row), read by the job's own SQL executor when it runs, so a setting saved in the app is the next run's.
    A cleared or unreadable setting is off: no reader, and the system-table fallback carries on."""
    from genie_one_eval.app_settings import read_trace_table

    services.trace_table = read_trace_table(services.store.executor, catalog, schema)
    services.trace_reader = None
    if services.trace_table:
        from genie_one_eval.tracing.unified_trace import UnifiedTrace

        services.trace_reader = UnifiedTrace(services.store.executor, services.trace_table)


def services_from_workspace(workspace_client, config: RunConfig, target: EvalTarget | None = None, *,
                            trace_table: str | None = None) -> Services:
    """The run's services. ``workspace_client`` is the job's run_as, the app service principal: it runs system tables,
    lineage, metadata, reference SQL, Delta, files, MLflow and the grader. Nothing here asks Genie One: the asks, the
    MCP probe and the history clearing are the asking runs', each as its group, through the submitter the
    ask task binds. ``target`` is for tests only: a production run gets none. ``trace_table`` (observation 1.30) is
    the unified trace table; None: off."""
    if not config.warehouse_id:
        raise ValueError("warehouse_id: required to run reference SQL and write the tables")
    services = build_services(
        StatementExecutionExecutor(workspace_client, config.warehouse_id), WorkspaceFiles(workspace_client), config, target
    )
    if trace_table:  # observation 1.30: read as the app SP; a test names it directly
        from genie_one_eval.tracing.unified_trace import UnifiedTrace

        services.trace_table = trace_table
        services.trace_reader = UnifiedTrace(services.store.executor, trace_table)
    else:  # TS-1 (uc 1.74): the job reads the setting itself, through the one rule; before it, no job read any
        with_trace_setting(services, config.catalog, config.schema)
    # The graders, their prompts and the drafter call MLflow, so a run with no experiment folder gets none
    # (mlflow_conventions 1.14 experiment.no_folder): its AI checks are not evaluable.
    with_ai = bool(config.llm_endpoint and config.experiment_folder)
    if with_ai:
        from genie_one_eval.scorers.ai import Judge
        from genie_one_eval.scorers.prompts.registry import PromptRegistry

        services.prompts = PromptRegistry(config.catalog, config.schema)
        services.judge = Judge(workspace_client, config.llm_endpoint, services.prompts, calls=services.model_calls)
        from genie_one_eval.scorers.ai import SessionJudge

        services.session_judge = SessionJudge(workspace_client, config.llm_endpoint, services.prompts,
                                              calls=services.model_calls)
    from genie_one_eval.map.lineage import SqlLineage
    from genie_one_eval.tracing.gateway_join import SqlSystemTables
    from genie_one_eval.tracing.handoff import SdkConversationReader

    # System tables and lineage are read as the app service principal, through the guarded executor.
    services.system_tables = SqlSystemTables(services.store.executor)
    services.lineage = SqlLineage(services.store.executor)
    from genie_one_eval.recommend.owners import Owners, SdkAgentManagers, SdkTableOwners

    # Owners are read as the app service principal in every identity mode. No source
    # names a domain's curators or a Page's domain yet, so those fall back. A domain's own
    # Business and Technical owners are the run's scope version's (grade sets domain_owners).
    services.owners = Owners(tables=SdkTableOwners(workspace_client), pages=services.system_tables,
                             agents=SdkAgentManagers(workspace_client))
    from genie_one_eval.recommend.levers.readers import WorkspaceDomains

    # The levers read domain tags as the app service principal; no Domains API reader in
    # production. The AI drafter runs only where the graders do.
    services.domains = WorkspaceDomains(services.store.executor)
    # The source checks and the run map read certification tags: one read per grade run, scoped to the assets the run
    # cites and expects.
    services.tags = lambda assets: TableTagReader(services.store.executor, assets)
    if with_ai:
        from genie_one_eval.scorers.ai import LlmDrafter

        services.drafter = LlmDrafter(workspace_client, config.llm_endpoint, services.prompts,
                                      calls=services.model_calls)
    # Hand-offs and the source checks' metadata are read as the app service principal (the group asks; the
    # app grades and reads the answers it was given).
    services.conversations = SdkConversationReader(workspace_client)
    services.eval_principal = _app_principal(workspace_client)
    services.identity_client = workspace_client  # uc 1.33: prepare's listing (_record_identity_listing)
    if services.eval_principal:
        from genie_one_eval.scorers.context import SdkMetadataReader

        services.metadata = SdkMetadataReader(workspace_client)
    return services


EVAL_PRINCIPAL ="eval_principal"  # runs.config_json: the run's pinned evaluation identity (F-072 review r2)
# uc 1.36: its display name from the same confirmation read, written once beside the pin, never compared.
EVAL_PRINCIPAL_NAME = "eval_principal_name"


def _recorded_config(run_id: str, s: Services) -> dict:
    """The run's config_json; one that isn't an object is refused, never read as "nothing recorded"."""
    run = s.store.get_run(run_id) or {}
    recorded = json.loads(run.get("config_json") or "{}")
    if not isinstance(recorded, dict):
        raise ValueError("config_json: not an object; the run's recorded principal can't be read")
    return recorded


def _recorded_rubric_items(run_id: str, s: Services) -> tuple[str, ...]:
    """uc 1.27: the run's rubric rules as prepare recorded them (none on a curated run): each judged by grade."""
    items = _recorded_config(run_id, s).get(RUBRIC_ITEMS)
    if items is None:
        return ()
    if not isinstance(items, list) or not all(isinstance(i, str) and i for i in items):
        raise ValueError("config_json.rubric_items: not a list of rules; the run's rubric judges can't be read")
    return tuple(items)


def _app_principal(workspace_client) -> str | None:
    """The job identity's principal name (the app service principal's application ID),
    whose privileges source_exists checks; None when it can't be read, so those checks report
    no metadata access instead of failing the run."""
    try:
        me = workspace_client.current_user.me
    except AttributeError:  # a client without the users API (a test double)
        return None
    try:
        return me().user_name or None
    except OSError:  # every SDK and transport error (databricks-python-sdk-notes)
        return None


ASKING_PHASES = ("prepare", "ask")  # the phases that start asks


def _asking_groups(row: dict) -> tuple[AskingGroup, ...]:
    recorded = json.loads(row.get("config_json") or "{}").get("asking_groups") or []
    return tuple(AskingGroup(group_name=g["group_name"], group_id=g["group_id"], source=g["source"])
                 for g in recorded if isinstance(g, dict))


def _asking_config(run: dict, config: RunConfig) -> RunConfig:
    """The run's asking groups as the app recorded them at start (``runs.config_json.asking_groups``, uc 1.61 and the
    app's writer), read by the job's own phase. The job parameters don't carry them (job_params 1.6)."""
    if config.asking_groups:
        return config
    groups = _asking_groups(run)
    return _replace(config, asking_groups=groups) if groups else config


def run_phase(phase: str, run_id: str, config: RunConfig, services: Services) -> None:
    if phase not in PHASES:
        raise ValueError(f"phase: must be one of {', '.join(PHASES)}")
    diagnostics.install()  # the filter on MLflow and SDK loggers created since the engine started
    if config.experiment_folder:  # 1.136: traces in the run's own control schema; reads by its warehouse
        from genie_one_eval.tracing.experiment import bind_traces_to

        bind_traces_to(config.catalog, config.schema, config.warehouse_id)
    store = services.store
    single = execution_limits.single_attempt()
    prior_run = prior_pub_id = prior_req_ver = None
    preserve_committed = phase == "publish"  # A failed initial read cannot prove there's no commit.
    try:
        # Setup is inside the handler too: a DDL failure or a failed status write is recorded.
        if phase == "prepare" and not single:
            store.ensure_tables()
        from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION
        from genie_one_eval.store.publication import (
            PublicationConflictError,
            check_publication_schema_compatibility,
            publication_writer_enabled,
        )

        prior_run = store.get_run(run_id) or {}
        prior_pub_id = prior_run.get("publication_id")
        prior_req_ver = prior_run.get("publication_required_version")
        prior_phase = prior_run.get("phase")
        if single:
            expected = None if phase == "prepare" else PHASES[PHASES.index(phase) - 1]
            status = RunStatus.QUEUED if phase == "prepare" else RunStatus.RUNNING
            if prior_phase != expected or prior_run.get("status") != status or prior_pub_id is not None:
                preserve_committed = True  # a replay must not overwrite the original run
                raise PreflightError("single_attempt: phase repair or out-of-order delivery refused")
            if phase == "prepare":
                store.ensure_tables()
        if prior_req_ver is not None and (type(prior_req_ver) is not int or prior_req_ver != PUBLICATION_SCHEMA_VERSION):
            preserve_committed = True  # V1 is read-only, including phase accounting.
            raise PublicationConflictError("unsupported_publication_version")
        if (prior_pub_id is not None and prior_req_ver is None) or (
            prior_pub_id is None and prior_run.get("publication_meta_json") is not None
        ):
            preserve_committed = True
            raise PublicationConflictError("publication_marker_missing")
        if phase in ASKING_PHASES:  # A phase that asks needs the run's asking group, or it doesn't start
            config = _asking_config(prior_run, config)
            if not config.asking_groups:
                raise PreflightError(NO_ASKING_GROUP)
            if single:
                from genie_one_eval.group_ask import check_single_config

                check_single_config(config)
        # An explicit re-prepare/re-ask/re-grade keeps the prior committed publication live
        # throughout the phase (never nulling publication_id) and supersedes it atomically via
        # compare-and-swap at publish time. Publish-only retries keep the committed run's status
        # untouched so conflicting publishers fail closed without clobbering the committed run.
        supersede_prior = (
            prior_pub_id
            if phase == "publish" and prior_pub_id is not None and prior_phase in ("prepare", "ask", "grade")
            else None
        )
        preserve_committed = phase == "publish" and prior_pub_id is not None and supersede_prior is None

        if not preserve_committed:
            start_fields: dict = {"status": RunStatus.RUNNING, "phase": phase, "error": None}
            if prior_pub_id is None:  # Only a different revision can replace the committed finish time.
                start_fields["finished_at"] = None
            new_marker = False
            if prior_req_ver is None and prior_phase is None and prior_run.get("question_set_version") is None:
                # The marker and phase are written together. A running row without
                # either is a preflight in progress, never a new legacy request.
                retry = prior_run.get("status") in (RunStatus.FAILED, RunStatus.RUNNING)
                if retry and phase != "prepare":
                    # Refuse the start on the row without advancing its phase.
                    # A failed status write is a setup failure in its own right.
                    store.update_run(run_id, status=RunStatus.FAILED, error=f"{phase}: PublicationRolloutError",
                                     finished_at=services.now())
                    preserve_committed = True  # No phase started; don't record this refusal twice.
                    raise PublicationRolloutError("publication_prepare_required")
                if phase == "prepare" and (retry or prior_run.get("status") == RunStatus.QUEUED):
                    new_marker = publication_writer_enabled(config)
                if retry and not new_marker:
                    raise PublicationRolloutError("publication_writer_disabled")
                if new_marker:
                    # Persist intent *before* attempting the marker. Even both the
                    # marker and failure write can be lost during an outage.
                    store.update_run(run_id, status=RunStatus.RUNNING)
                    intent = store.get_run(run_id) or {}
                    if (intent.get("status") != RunStatus.RUNNING or any(intent.get(key) is not None for key in (
                        "phase", "question_set_version", "publication_required_version", "publication_id",
                        "publication_meta_json",
                    ))):
                        raise PublicationConflictError("publication_prepare_unconfirmed")
            if phase == "prepare" and (prior_req_ver is not None or new_marker):
                if new_marker and services.single_install_publication:
                    from genie_one_eval.store.ddl import PUBLICATION_STORAGE, ensure_tables

                    # uc 1.92: the single installation's opt-in is the migration's approval; additive only.
                    ensure_tables(store.executor, store.catalog, store.schema, PUBLICATION_STORAGE)
                check_publication_schema_compatibility(store)
                if new_marker:
                    from genie_one_eval.store.rollout import require_compatible_rollout

                    try:
                        provider = services.publication_rollout
                        # A protected wheel's rollout file is always checked; without one, only the single
                        # installation's own admin setting admits the marker.
                        if provider is not None or not services.single_install_publication:
                            require_compatible_rollout(provider() if provider else None)
                    except Exception as exc:
                        raise PublicationRolloutError("publication_rollout_unconfirmed") from exc
                start_fields["publication_required_version"] = PUBLICATION_SCHEMA_VERSION
            store.update_run(run_id, **start_fields)
            if new_marker:
                started = store.get_run(run_id) or {}
                if (started.get("status") != RunStatus.RUNNING or started.get("phase") != "prepare"
                        or started.get("publication_required_version") != PUBLICATION_SCHEMA_VERSION):
                    raise PublicationConflictError("publication_prepare_unconfirmed")
        if phase != "prepare" and config.experiment_folder:
            run = _activate_recorded(run_id, services)  # before the phase's first MLflow call; prepare sets its own
            _tag_scope(services, run)
        if phase == "publish":
            _publish(run_id, config, services, prior_run=prior_run, supersede_prior=supersede_prior)
            # A marked publish either sealed the final cost or rechecked an identical winner.
            # In neither case can this delivery add statements to the committed run.
            preserve_committed = prior_req_ver is not None
        else:
            _PHASES[phase](run_id, config, services)
            if phase == "grade" and prior_pub_id is not None:
                # Grade and publish can be separate tasks. Decide before grade's
                # accounting write whether this is work on a different revision.
                results = _read_results(run_id, config, services, store.get_run(run_id) or {})
                candidate, _, _, _ = _plan_publication(run_id, services, results, published_at=services.now())
                preserve_committed = candidate.publication_id == prior_pub_id
    except BaseException as exc:
        # A named stop (PreflightError, or the evaluation identity's token refused mid-run) is its
        # reason only; anything else is its class, never its message (uc runs.error, D-RUNERR):
        # the message stays in the task's own traceback, which the raise below keeps.
        from genie_one_eval.store.publication import PublicationConflictError

        if isinstance(exc, PublicationConflictError):
            preserve_committed = True  # A lost CAS cannot update the winner's cost in finally.
        if not preserve_committed and prior_run is None:
            # Bootstrap can fail before the first read. Only a confirmed
            # unpublished run can receive the failure's time and accounting.
            try:
                current = store.get_run(run_id)
                preserve_committed = not current or current.get("publication_id") is not None
            except Exception as read_exc:  # noqa: BLE001 - preserve the original phase error
                preserve_committed = True
                exc.add_note(f"publication state unconfirmed: {type(read_exc).__name__}")
        if not preserve_committed and phase == "publish" and prior_req_ver is not None:
            # A competing publish can finish while this delivery is failing a batch.
            # Do not mark its result failed or run the phase accounting over it.
            try:
                current = store.get_run(run_id) or {}
                preserve_committed = (current.get("publication_id") != prior_pub_id
                                      or current.get("status") != RunStatus.RUNNING)
            except Exception as read_exc:  # noqa: BLE001 - a failed read never permits a write over a possible winner
                preserve_committed = True
                exc.add_note(f"publication state unconfirmed: {type(read_exc).__name__}")
        if not preserve_committed:
            named = isinstance(exc, (PreflightError, CredentialRejected))
            message = f"{phase}: {exc}" if named else f"{phase}: {type(exc).__name__}"
            # Record a failed repair, but never change the committed report's
            # finish time or charge it for an unsuccessful attempt.
            preserve_committed = prior_pub_id is not None
            try:
                finish = {} if preserve_committed else {"finished_at": services.now()}
                store.update_run(run_id, status=RunStatus.FAILED, error=message, **finish)
            except Exception as record_exc:  # the runs table can't be written; the original error still propagates
                exc.add_note(f"recording the failure on runs also failed: {type(record_exc).__name__}: {record_exc}")
        raise
    finally:
        if not preserve_committed:
            _account(run_id, services, phase)
        else:
            # A replay's reads cannot leak into the next phase on shared services.
            _taken_calls(services)
            _taken_tokens(services)
            if services.statements is not None:
                services.statements.take()


def _activate_recorded(run_id: str, services: Services) -> dict:
    """The run's experiment, from ``runs.mlflow_experiment_id``, active before the phase's first MLflow call
    (mlflow_conventions 1.14). One that can't be set is logged and the phase goes on: MLFLOW_EXPERIMENT_ID is set
    by then, so a later lookup raises rather than creating an experiment. A folder run with no ID recorded never
    got past prepare; one here stops the same way, before any MLflow call could pick a default. Returns
    the run row read."""
    run = services.store.get_run(run_id) or {}
    experiment_id = run.get("mlflow_experiment_id")
    if not _bound(run):
        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:run {UNREGISTERED_SNAPSHOT}")
    from genie_one_eval.tracing.experiment import activate

    try:
        activate(str(experiment_id))
    except Exception as exc:  # noqa: BLE001 -- the phase's own MLflow steps record their failures
        log.warning("experiment: not set active: %s", type(exc).__name__)
    return run


def _tag_scope(services: Services, run: dict) -> None:
    """The run's scope key on its judge's and drafter's gateway tags (mlflow_conventions 1.15 gateway_tags): they're
    built before the run's scope is read."""
    key = scope_key(run.get("scope") or "")
    for caller in (services.judge, services.drafter):
        if caller is not None:
            caller.scope = key


def _taken_calls(services: Services) -> dict[str, int]:
    return services.model_calls.take() if services.model_calls is not None else {}


def _taken_tokens(services: Services) -> dict:
    return services.model_calls.take_tokens() if services.model_calls is not None else {}


def _account(run_id: str, services: Services, phase: str | None = None) -> None:
    """The phase's warehouse statements and model requests added to the run's cost, failed phase or
    not (report/cost.py ``account``: its own read and write counted), and, when the ask phase
    finishes, the run's asking window (review r2 R2-2: no other phase records or moves it; one that
    can't be computed is recorded as None, unknown, never kept stale). Nothing left to add (publish
    wrote its final count with the status) writes nothing. A count that can't be saved is logged and
    lost, never invented; the phase's outcome stands."""
    if services.statements is None:
        return
    calls, tokens = _taken_calls(services), _taken_tokens(services)
    if services.statements.count == 0 and not calls and not tokens:
        return
    from genie_one_eval.report import cost as costs

    window = costs.KEEP_WINDOW
    if phase == "ask":
        try:  # read before the count is taken, so it's in it
            window = costs.asking_window(services.store.observations(run_id), phase_end=services.now())
        except Exception as exc:  # noqa: BLE001 -- an unknown window is recorded as unknown
            log.warning("the asking window couldn't be read: %s", type(exc).__name__)
            window = None
    try:
        costs.account(services.store, run_id, services.statements, calls, window, tokens=tokens)
    except Exception as exc:  # noqa: BLE001 -- the cost count never changes a phase's outcome
        log.warning("the phase's cost counts weren't saved: %s", type(exc).__name__)


def run_all(run_id: str, config: RunConfig, services: Services) -> None:
    for phase in PHASES:
        run_phase(phase, run_id, config, services)


# --- phases --------------------------------------------------------------------


class QuestionSetChangedError(RuntimeError):
    pass



def _run_zone(run_id: str, config: RunConfig, s: Services) -> str:
    """The one zone a run pins (.2, lead's L7): a question set file's ``user_timezone``, or for a dataset
    (which carries none) the latest scope version's ``user_timezone``, read from the scope the run names. ``unset`` only
    when the source has none; a dataset whose scope can't be read stops prepare, so the run never records unset by
    accident (fail closed)."""
    from genie_one_eval.pins import run_timezone

    if not config.uses_dataset:
        return run_timezone(load_from_volume(s.files, config.question_set_ref).question_set.user_timezone)
    from genie_one_eval.store.ddl import SCOPES

    scope = _assume_scope(s.store.get_run(run_id) or {})
    if not scope:  # a dataset that names no scope has no zone source: its run pins none, honestly unset
        return run_timezone(None)
    try:
        rows = s.store.select(SCOPES, scope_id=scope)
        latest = max(rows, key=lambda r: int(r["version"])) if rows else None
        if latest is None:  # the scope defines no zone: the run pins none, recorded as unset
            return run_timezone(None)
        definition = json.loads(latest["definition_json"])
        zone = definition.get("user_timezone") if isinstance(definition, dict) else None
    except Exception:  # noqa: BLE001 -- the zone can't be read: stop before any ask
        raise PreflightError("user_timezone scope_unreadable") from None
    return run_timezone(zone)


def _record_identity_listing(run_id: str, s: Services) -> None:
    """uc 1.33: prepare lists the Genie Agents and dashboards the job's identity can
    see, as that identity, and writes the snapshot before any other work. Nothing called eval_identity_snapshot.record
    before this, so every run's listing was missing and every Genie Agent was named "Listing couldn't be read". A
    listing that fails is kept incomplete by record itself (never read as the identity's view); a failed write raises,
    so prepare stops before its other work, as the module's contract says."""
    from genie_one_eval import eval_identity_snapshot

    if s.identity_client is None or not s.eval_principal:
        return  # no identity to list as (a test double), or no principal the picker could match
    eval_identity_snapshot.record(s.store, client=s.identity_client, principal=s.eval_principal, recorded_by="prepare",
                                  run_ref=run_id, now=s.now)


def _prepare(run_id: str, config: RunConfig, s: Services) -> None:
    """Snapshot the question set once per run, then run the preflight.

    A re-run keeps the snapshot: it re-reads the file only to confirm it is unchanged, and
    refuses a changed file rather than mixing new questions with answers to the old ones. The
    preflight runs every time and is recorded in ``runs.config_json.preflight``.

    Order: the evaluation identity (run_phase, before this), the
    snapshot (with an experiment folder, every MLflow step, which fails the run on any error),
    then the history clear, the reference preflight and the probe. So an MLflow failure stops the
    run before any list, delete, probe or ask."""
    _record_identity_listing(run_id, s)  # uc 1.33: first, before any other work of prepare (the listing's own rule)
    run = s.store.get_run(run_id) or {}
    prepared = run.get("question_set_version")
    recorded_before = json.loads(run.get("config_json") or "{}")
    mlflow_errors = list(recorded_before.get("mlflow_errors") or [])
    # A re-run keeps the snapshot's context as recorded, like the question snapshot itself.
    context = {k: recorded_before[k] for k in CONTEXT_KEYS if k in recorded_before}
    if prepared and s.store.questions(run_id):
        # A prepared run keeps its question set, pinned or not: a different reference is refused
        # before anything is read, so the snapshot, scope and recorded config can't diverge.
        if run.get("question_set_ref") not in (None, config.question_set_ref):
            raise QuestionSetChangedError(
                f"the question set changed after this run was prepared (question_set_ref "
                f"{run['question_set_ref']} -> {config.question_set_ref}); the run keeps its snapshot; "
                "start a new run for the new set"
            )
        if config.experiment_folder and not _bound(run):
            # ADR-111 has no exception for a snapshot prepared without its MLflow binding (an earlier
            # YAML fallback at any step, or a no-folder snapshot retried with a folder; F-073 review
            # r1): it stops here, before any clear or ask, and keeps its questions: never re-pinned.
            raise PreflightError(f"{MLFLOW_UNAVAILABLE}:run {UNREGISTERED_SNAPSHOT}")
        if not (config.uses_dataset or run.get("mlflow_run_id")):
            # A YAML snapshot: confirm the file is unchanged. A dataset pin is its own snapshot.
            loaded = load_from_volume(s.files, config.question_set_ref)
            if loaded.version != prepared:
                raise QuestionSetChangedError(
                    f"the question set changed after this run was prepared (version {prepared[:12]} -> "
                    f"{loaded.version[:12]}); the run keeps its snapshot; start a new run for the new set"
                )
        # Every golden route is re-executed again; one that no longer runs stops
        # prepare, named, because the snapshot already holds its item and can't drop it.
        stored = [_question_from_row(r) for r in s.store.questions(run_id)]
        stop = run_keys.stop_reason(run_keys.recompute(stored, s.store.executor.execute))
        if stop:
            raise PreflightError(stop)
        if config.experiment_folder:
            _activate_recorded(run_id, s)  # a bound snapshot, kept: before the prompt sync (mlflow_conventions 1.14)
    elif config.experiment_folder:
        mlflow_errors, context = _snapshot_with_mlflow(run_id, config, s)
    elif RETEST in recorded_before:
        raise RetestRefused("retest no_experiment_folder")  # a retest pins its datasets in MLflow
    else:  # no MLflow (or with no experiment folder): the only path to the YAML snapshot
        _snapshot_yaml(run_id, load_from_volume(s.files, config.question_set_ref), s)
    # Saved with the history record if clearing stops the run, so a repair keeps the snapshot's context.
    snapshot = {**recorded_before, **context, **({"mlflow_errors": mlflow_errors} if mlflow_errors else {})}
    snapshot["user_timezone"] = _run_zone(run_id, config, s)  # AC-WI-M3-18.1, .2: the zone the run pins, or unset
    # ADR-118 (ID-5 item 4): clearing moves into the asking run, as the group; nothing is cleared as the app, and the
    # MCP probe is the group's too (the asking run's tasks record it in preflight.genie_one_mcp, not prepare).
    history = {"status": "skipped", "reason": "asking_run", "deleted": 0, "kept_recent": 0,
               "verify_attempts": None, "guard_at": None, "principal": None, "blocking_run_ids": []}
    questions = [_question_from_row(r) for r in s.store.questions(run_id)]
    # a re-run keeps the probe an asking run recorded (prepare doesn't probe, so it can't know a newer one)
    prior_preflight = recorded_before.get("preflight") if isinstance(recorded_before.get("preflight"), dict) else {}
    probe = prior_preflight.get("genie_one_mcp") if isinstance(prior_preflight.get("genie_one_mcp"), dict) else None
    preflight = {"reference_access": _reference_preflight(questions, s),
                 "genie_one_mcp": dict(probe or NOT_PROBED_YET), "genie_one_history": history}
    recorded = {**json.loads(config.to_json()), **context, "preflight": preflight}
    # The zone the run pins, as the snapshot set it: the ask reads it from this record, so a write without it stopped
    # every fresh pinned run with "user_timezone unrecorded" (found on dev).
    for kept in ("user_timezone",):
        recorded[kept] = snapshot[kept]
    # The pin (F-072 review r2), its display name (uc 1.36) and the router's retest record (uc 1.20).
    # asking_runs (uc 1.61): the asking runs the ask task made, so a repaired ask reads the run it made, never a second
    # PX2 (uc 1.81): the start's records prepare never writes: each persona's access and why none was read (grade derives
    # every persona's expectation from them; dropped here, every persona read access_unknown), and the benchmark key.
    for kept in (EVAL_PRINCIPAL, EVAL_PRINCIPAL_NAME, RETEST, "asking_runs", PERSONA_ACCESS, PERSONA_ACCESS_REASON,
                 BENCHMARK_KEY_FIELD):
        if kept in recorded_before:
            recorded[kept] = recorded_before[kept]
    mlflow_errors, prompts_record = _sync_prompts(mlflow_errors, s)
    if prompts_record:
        recorded["prompts"] = prompts_record  # Each pin, and the registry status it was sent under (uc 1.67)
    # No judge is registered in the experiment (mlflow_conventions judges.register retired); grade calls them.
    if mlflow_errors:
        recorded["mlflow_errors"] = mlflow_errors
    s.store.update_run(run_id, config_json=json.dumps(recorded, sort_keys=True))


def _assume_scope(run: dict) -> str | None:
    """uc 1.37: the run's scope for its Assume check: ``runs.scope_id`` when set, else the question set's scope."""
    return run.get("scope_id") or run.get("scope") or None


def _sync_prompts(mlflow_errors: list[str], s: Services) -> tuple[list[str], dict]:
    """Every runner prompt resolved (each missing pin registered once where the registry is on), and
    each pin's record (``config_json.prompts``: its ref, SHA-256 and registry status). Only a prompt_mismatch is
    an error (recorded, and the run goes on with its AI checks not evaluable); a registry that is off is the pin's
    own text, not an error (mlflow_conventions prompts.registry)."""
    if s.prompts is None:
        return mlflow_errors, {}
    from genie_one_eval.scorers.prompts.registry import PromptRegistryError, pins_record

    try:
        synced = s.prompts.sync(RUNNER_PROMPTS)
    except PromptRegistryError as exc:
        entry = f"{PROMPTS_STEP}: {exc.code}"
        return (mlflow_errors if entry in mlflow_errors else [*mlflow_errors, entry]), {}
    return mlflow_errors, pins_record(synced.values())


def _reference_preflight(questions: list[Question], s: Services) -> list[dict]:
    """``EXPLAIN`` each distinct read-only reference query as the app service principal: names
    and privileges are checked, no data row is read. The run continues either way."""
    by_sql: dict[str, tuple[str, str | None]] = {}
    out = []
    for q in questions:
        sql = (q.reference_sql or "").strip()
        if not sql or not is_read_only(sql):
            continue  # the row check reports these itself
        if sql not in by_sql:
            denied = False
            try:
                plan = s.store.executor.execute(f"EXPLAIN {sql}")
                message = next((str(r[0]) for r in plan.rows if r and PLAN_ERROR.match(str(r[0] or ""))), None)
            except SqlError as exc:
                message, denied = str(exc), exc.access_denied
            except Exception as exc:  # advisory: no failure here may stop the run
                message = f"{type(exc).__name__}: {exc}"
            # Only a status and an object named by the SQL are recorded, never the message.
            if message is None:
                by_sql[sql] = ("ok", None)
            elif denied or is_no_access(message):
                by_sql[sql] = ("no_access", no_access_object(message, sql))
            else:
                by_sql[sql] = ("failed", None)
        status, obj = by_sql[sql]
        out.append({"question_id": q.id, "status": status, "object": obj})
    return out


# The MCP probe is the asking group's, run by each asking task (group_ask.run_child). Prepare doesn't probe
# as the app; until an asking task records its probe, preflight.genie_one_mcp reads unknown, as an unprobed run does.
NOT_PROBED_YET = {"status": "unknown", "http_status": None, "tools": [], "probed_by": "asking_run"}


def _record_probe(run_id: str, probe: dict, s: Services) -> None:
    """The group's probe, as the asking task read it, written to ``preflight.genie_one_mcp`` (the record shape the app
    reads: status, http_status, tools). Nothing else in the record changes."""
    recorded = _recorded_config(run_id, s)
    preflight = recorded.get("preflight") if isinstance(recorded.get("preflight"), dict) else {}
    keep = {k: probe.get(k) for k in ("status", "http_status", "tools")}
    s.store.update_run(run_id, config_json=json.dumps({**recorded, "preflight": {
        **preflight, "genie_one_mcp": {**keep, "probed_by": "asking_run"}}}, sort_keys=True))


def _api_available(run_id: str, s: Services) -> bool:
    """The Genie One API is available when the same listing_check Setup's row and history clearing read says ok
    (one source), read with the job's client. No client: not available."""
    from genie_one_eval.targets.genie_one_api import listing_check

    if s.identity_client is None:
        return False
    status, _ = listing_check(s.identity_client, run_id=run_id)
    return status == "ok"


def _record_target(run_id: str, record: TargetRecord, s: Services) -> None:
    """runs.config_json.target (uc), written beside the rest of the run's record."""
    recorded = _recorded_config(run_id, s)
    s.store.update_run(run_id, config_json=json.dumps({**recorded, "target": record.as_doc()}, sort_keys=True))


def _snapshot_yaml(run_id: str, loaded, s: Services) -> None:
    qs = loaded.question_set
    s.store.upsert_questions(run_id, qs.kind, qs.questions)
    s.store.update_run(run_id, scope=qs.scope, question_set_version=loaded.version)


MLFLOW_UNAVAILABLE = "mlflow_unavailable"  # runs.error 'prepare: mlflow_unavailable:<step> <class>' (uc 1.11)
# The class named for a prepared snapshot with a folder set and no MLflow binding (F-073 review r1).
UNREGISTERED_SNAPSHOT = "UnregisteredSnapshot"


def _is_id(value) -> bool:
    return isinstance(value, str) and value.strip() != ""


def _bound(run: dict) -> bool:
    """A run row's MLflow binding: both its experiment and its run recorded."""
    return _is_id(run.get("mlflow_experiment_id")) and _is_id(run.get("mlflow_run_id"))


def _retest_identity(run_id: str, retest, s: Services) -> None:
    """A retest asks as each fix's before run did, an eval_sp's pinned principal included. The
    router can't see a principal rotated since (only this binding reads the scope), so one stops
    the run here as ``retest other_identity``, before any MLflow call or ask."""
    from genie_one_eval.verify.publish import identity_key

    own = identity_key(s.store.get_run(run_id) or {})
    for fix in retest.fixes:
        before = s.store.get_run(fix.before_run_id)
        if own is None or before is None or identity_key(before) != own:
            raise RetestRefused("retest other_identity")


def _snapshot_with_mlflow(run_id: str, config: RunConfig, s: Services) -> tuple[list[str], dict]:
    """The snapshot (MLflow practices §2 and §3, 03.3): the scope's experiment,
    the YAML imported into its version's dataset (question_set 1.3, written once), the dataset read
    once and pinned on the MLflow run (its tags and, mlflow_conventions 1.3, its input) and on
    ``runs`` (``question_set_version`` and ``config_json.dataset_ref``), then its records
    snapshotted into ``questions``.

    With a folder set MLflow is required: a failure at any step stops the
    run here, as ``mlflow_unavailable:<step> <exception class>`` (step ``experiment``,
    ``dataset_import`` for a YAML set, ``dataset_pin`` or ``run``), never its message, URL or stack
    text, and never a fall back to the YAML. Only the context snapshot is skipped and recorded
   ; its entry is the one returned for ``mlflow_errors``."""
    from genie_one_eval.datasets import mlflow_uc
    from genie_one_eval.scorers.run import open_run
    from genie_one_eval.tracing.experiment import activate, ensure_experiment, experiment_key_for, experiment_path

    retest = retests.recorded(_recorded_config(run_id, s))  # uc 1.20: the router's record, or None
    if retest is not None and not config.uses_dataset:
        raise RetestRefused("retest not_a_dataset")
    if retest is not None:
        _retest_identity(run_id, retest, s)
    loaded = None if config.uses_dataset else load_from_volume(s.files, config.question_set_ref)
    # runs.scope keeps what prepare has (the YAML's form, or a dataset ref's key). The names and tags are named from the
    # scope key <s> (question_set 1.4, mlflow_conventions 1.5). MX-1: the experiment is the benchmark's own key
    # (experiment_key_for), so a set's runs and its versions share it, and no other set's or scope's.
    scope = loaded.question_set.scope if loaded else dataset_scope(config.question_set_ref)
    shared = scope_key(scope)
    key = experiment_key_for(config.question_set_ref, _recorded_config(run_id, s))
    experiment_path(config.experiment_folder, key)  # refuses /Shared before any MLflow call
    errors: list[str] = []
    context: dict = {}
    retired_keys: dict[str, str] = {}
    benchmark = None  # A benchmark version's scope, read from benchmark_items
    rubric: list[str] = []  # uc 1.27: a benchmark version's rubric rules; a curated run has none
    contaminated: list[dict] | None = None  # uc 1.29: a benchmark run's contamination record, read once at a fresh prepare
    rows: list[dict] = []  # benchmark_items of the version's benchmark (any scope), when the name is a generated one
    awaiting: dict | None = None  # uc 1.30: the patterns skipped for approval, when any waited
    step = "experiment"
    try:
        experiment_id = ensure_experiment(config.experiment_folder, key)
        activate(experiment_id)  # before the dataset's, the pin's and the prompts' MLflow calls (mlflow_conventions 1.14)
        if loaded is not None:
            step = "dataset_import"
            # The YAML version's own dataset, written once (question_set 1.3); never the plain name.
            name = dataset_ref(config.catalog, config.schema, scope, loaded.question_set.kind, version=loaded.version)
            mlflow_uc.import_question_set(loaded.question_set, config.catalog, config.schema, experiment_id,
                                          version=loaded.version)
            # uc 1.55: the version's owners, with the version, written once. A Delta write,
            # not an MLflow step: its own failure is raised as it is, never mlflow_unavailable.
            step = None
            s.store.record_question_set_version(name, config.question_set_ref, loaded.version, loaded.question_set.owners)
        else:
            name = config.question_set_ref
        step = "dataset_pin"
        pinned = mlflow_uc.read_pinned(name)  # read once; the snapshot below is the pin
        if not pinned.questions:
            raise ValueError("the pinned dataset has no records")  # nothing to ask
        # AC-WI-M3G-11.3 (uc 1.26): the items' scope, or a named refusal before anything is asked. A Delta read, not an
        # MLflow step: step is None while it runs, so its own failure is raised as it is, never mlflow_unavailable.
        parts = benchmark_parts(name)
        step = None
        if parts is not None and _authored_version(pinned.questions):
            parts = None  # An authored version's records aren't benchmark_items; it runs with no scope
        if parts is not None:
            rows = s.store.benchmark_items_at(parts[1])
            benchmark = run_keys.benchmark_scope(name, pinned.questions, rows)
            rubric = _rubric_items(benchmark, s)  # uc 1.27: read before any ask, a version's rules as generated
        step = "dataset_pin"
        # A retest (uc 1.20) pins the set's must-never-break dataset too, and asks the fixes'
        # questions from this version plus all of that one's, each with its own kind.
        guard = mlflow_uc.read_pinned(retest.must_never_break_ref) if retest and retest.must_never_break_ref else None
        asked, guarded = retests.questions(retest, pinned, guard) if retest else (pinned.questions, [])
        if retest is not None:  # RT-1 (uc 1.64, the human approved these lines): the control and held-out companions
            asked = [*asked, *retest_control.companions(retest, pinned, guard, s.store)]
        if benchmark is not None:  # lane K (benchmark 1.29): a waiting pattern's items are never asked
            step = None  # the decisions' read is the store's own error, not an MLflow step's
            asked, awaiting = _awaiting_approval(benchmark, rows, asked, s)
            # benchmark 1.45: a follow_up is asked as a conversation (run_keys.with_stored_item), never held
            step = "dataset_pin"
        # AC-WI-M3G-11.1, .2: before any snapshot. A benchmark version's keys are its stored items' routes, and each asked
        # question takes its stored item's route, level, pattern and held-out flag (12.1; run 6 on dev graded route_match
        # not_built when only the SQL was taken); a curated run's are its own questions' golden routes.
        stored = None
        if benchmark is not None:
            step = None  # the stored items' parse is the store's own error, never an MLflow step's
            stored = run_keys.stored_items(rows, benchmark)
            step = "dataset_pin"
        checked = run_keys.recompute(asked, s.store.executor.execute,
                                     routes=None if stored is None else run_keys.routes_of(stored))
        asked = checked.kept if stored is None else [run_keys.with_stored_item(q, stored[q.id]) for q in checked.kept]
        retired_keys = checked.retired
        if benchmark is not None:  # Asked as usual; a question in its asset's context is recorded
            step = None  # a context read's own error, raised as it is, never an MLflow step's
            contaminated = _contamination(asked, rows, benchmark, s)
            step = "dataset_pin"
        from genie_one_eval.contracts import mlflow_conventions as conventions

        key = conventions.TagKey
        tags = {
            key.RUN_ID: run_id,
            key.SCOPE: shared,
            key.QUESTION_SET_VERSION: pinned.digest,
            key.DATASET_ID: pinned.dataset_id,
            key.EVAL_IDENTITY: s.eval_principal or config.kind,
            key.REPEATS: config.repeats,
            key.TARGET: conventions.GENIE_ONE_MCP,  # asks only through MCP
        }
        if guard is not None:  # mlflow_conventions 1.12: the second pinned dataset
            tags[key.MUST_NEVER_BREAK_VERSION] = guard.digest
            tags[key.MUST_NEVER_BREAK_DATASET_ID] = guard.dataset_id
        context, snapshot_error = _context_snapshot(run_id, shared, asked + guarded, experiment_id, s)
        if snapshot_error:
            errors.append(snapshot_error)  # skipped and recorded; the run continues
        else:
            # One source for the snapshot's ID (uc 1.8): config_json.context_snapshot, which the
            # trace and evaluate read; the run tag carries the same value.
            context["context_snapshot"] = context.pop("model_id")
            tags[key.CONTEXT_SNAPSHOT] = context["context_snapshot"]
        step = "run"
        mlflow_run_id = open_run(experiment_id, shared, run_id, tags, dataset=pinned.dataset)
        if not isinstance(mlflow_run_id, str) or not mlflow_run_id:
            raise ValueError("open_run returned no run ID")
    except PreflightError:
        raise  # a named refusal: a retest's (uc 1.20) or the benchmark_items one (uc 1.26), not an MLflow step's failure
    except Exception as exc:  # MLflow, its transport, or a refused record: the run stops here
        if step is None:
            raise  # the Delta read of the benchmark's items: its own error, not an MLflow step's
        raise PreflightError(f"{MLFLOW_UNAVAILABLE}:{step} {type(exc).__name__}") from None
    s.store.upsert_questions(run_id, pinned.kind, asked)
    if guarded:
        s.store.upsert_questions(run_id, "must_never_break", guarded)
    # The pinned name goes to config_json with question_set_version, in the same write (uc 1.12).
    context[DATASET_REF] = name
    recorded = json.loads((s.store.get_run(run_id) or {}).get("config_json") or "{}")
    # A benchmark run records its scope, scope version and benchmark version; a curated run, none
    benchmark_columns = {} if benchmark is None else {
        "scope_id": benchmark.scope_id, "scope_version": benchmark.scope_version,
        "benchmark_version": benchmark.benchmark_version}
    s.store.update_run(run_id, scope=scope, question_set_version=pinned.digest, **benchmark_columns,
                       mlflow_experiment_id=experiment_id, mlflow_run_id=mlflow_run_id,
                       config_json=json.dumps({**json.loads(config.to_json()), **recorded, DATASET_REF: name},
                                              sort_keys=True))
    context[RUN_KEYS] = {"retired": retired_keys}
    if rubric:  # uc 1.27: absent on a curated run or a version with none
        context[RUBRIC_ITEMS] = rubric
    if contaminated is not None:  # uc 1.29: a benchmark run's record, [] when nothing was found; kept on a re-run
        context[CONTAMINATED] = contaminated
    if awaiting:  # uc 1.30, 1.31: awaiting_approval and rejected, each absent when nothing was skipped for it
        context.update(awaiting)
    return errors, context


MIXED_ORIGIN = "benchmark_items mixed_origin"  # uc 1.45: a version mixing generated and authored records


def _authored_version(questions: list[Question]) -> bool:
    """ADR-112 §7 (mlflow_conventions datasets.benchmark origin): True when every record of a benchmark version came from
    Chat or CSV, so prepare's benchmark-scope, rubric, approval and contamination steps don't apply; False when every one
    is generated. A mix is refused (MIXED_ORIGIN) before anything is asked, until ADR-112 phase 2 builds it."""
    from genie_one_eval.datasets.mlflow_uc import AUTHORED_ORIGINS

    authored = [q for q in questions if q.provenance is not None and q.provenance.origin in AUTHORED_ORIGINS]
    if authored and len(authored) != len(questions):
        raise PreflightError(MIXED_ORIGIN)
    return bool(authored)


def _rule_item(row: dict) -> review_rule.Item:
    """Use the same validated stored item as grading, not the question's preview."""
    from genie_one_eval.generate.store import item_from_row

    return review_rule.member(item_from_row(row))


def _contamination(asked: list[Question], rows: list[dict], benchmark, s: Services) -> list[dict]:
    """AC-WI-M3G-30.4 (uc 1.29, 1.32): each asked question found in one of its golden route's asset contexts, read now
    as generate's gate reads them: a table's or view's comment and column comments (context_text), a hand-off agent's
    title and description (agent_context_text). A question's assets come from its benchmark item, since an MLflow-pinned
    question carries no golden route. A context that can't be read, or a check that can't decide, stops prepare as
    ``benchmark_items context_unreadable`` before any ask: it is never guessed as clean."""
    version = [r for r in rows if r["scope_id"] == benchmark.scope_id
               and int(r["benchmark_version"]) == benchmark.benchmark_version]
    assets = {r["item_id"]: [(a["kind"], a["ref"]) for a in json.loads(r["golden_route_json"])["asset_refs"]]
              for r in version if r.get("golden_route_json")}
    kinds = {ref: kind for item in assets.values() for kind, ref in item}
    refs = {item_id: [ref for _, ref in pairs] for item_id, pairs in assets.items()}
    needed = sorted({ref for q in asked for ref in refs.get(q.id, ())})
    if needed and s.metadata is None:
        raise PreflightError("benchmark_items context_unreadable")
    contexts = {}
    for ref in needed:
        try:
            text = (s.metadata.agent_context_text(ref) if kinds[ref] == "genie_agent"
                    else s.metadata.context_text(ref))
        except Exception:  # noqa: BLE001 -- a refused or failed read: the context is unknown, the class is never shown
            text = None
        contexts[ref] = text
    if any(text is None for text in contexts.values()):  # a table that doesn't exist reads as None too
        raise PreflightError("benchmark_items context_unreadable")
    return run_keys.contaminated(asked, refs, contexts)


def _awaiting_approval(benchmark, rows: list[dict], asked: list[Question],
                       s: Services) -> tuple[list[Question], dict | None]:
    """Skip the exact waiting members and all rejected members; record the two disjoint counts."""
    import re

    from genie_one_eval.contracts.benchmark import DECISIONS, PATTERN_ID_PATTERN
    from genie_one_eval.generate.store import store_refusal
    from genie_one_eval.store.ddl import BENCHMARK_DECISIONS

    version = [r for r in rows if r["scope_id"] == benchmark.scope_id
               and int(r["benchmark_version"]) == benchmark.benchmark_version]
    items = [_rule_item(r) for r in version]
    if len({i.item_id for i in items}) != len(items):
        raise PreflightError("benchmark_items listed_twice")
    # A retest can select just the waiting members of an otherwise runnable version.
    requested = {q.id for q in asked}
    runnable = [i for i in items if i.runnable and i.item_id in requested]
    if len(runnable) != len(requested):
        raise PreflightError("benchmark_items item_not_found")
    # Read rejection and proof together, from one snapshot. A pre-1.82 ledger lacks coverage_json.
    decisions: dict[str, review_rule.Decision] = {}
    try:
        for row in s.store.select(BENCHMARK_DECISIONS, scope_id=benchmark.scope_id):
            pid = row["pattern_id"]
            if (row["scope_id"] != benchmark.scope_id or not re.fullmatch(PATTERN_ID_PATTERN, pid)
                    or row["decision"] not in DECISIONS or not isinstance(row["decided_by"], str)
                    or not row["decided_by"] or row["decided_at"] is None or "reason" not in row or pid in decisions):
                raise ValueError
            decisions[pid] = review_rule.Decision(row["decision"], row.get("coverage_json"))
    except Exception:  # noqa: BLE001 -- no partial ledger and no upstream text
        raise store_refusal("benchmark_decisions: read failed", "decisions_unreadable") from None
    matched = {p: review_rule.decision_of(p, decisions) for p in {i.pattern_id for i in runnable}}
    skipped_waiting = [i for i in runnable if review_rule.pending(i, matched[i.pattern_id])]
    skipped_rejected = [i for i in runnable if (d := matched[i.pattern_id]) and d.decision == "reject"]
    if runnable and len(skipped_waiting) + len(skipped_rejected) == len(runnable):
        raise PreflightError(NOTHING_READY)
    left_out = {i.item_id for i in skipped_waiting + skipped_rejected}
    record = {}
    if skipped_waiting:
        record[AWAITING_APPROVAL] = {"pattern_ids": sorted({i.pattern_id for i in skipped_waiting}),
                                     "items": len(skipped_waiting)}
    if skipped_rejected:
        record[REJECTED] = {"pattern_ids": sorted({i.pattern_id for i in skipped_rejected}), "items": len(skipped_rejected)}
    return [q for q in asked if q.id not in left_out], record or None


def _rubric_items(benchmark, s: Services) -> list[str]:
    """uc 1.27: the rubric rules the benchmark version was generated with, from the one generate run
    that stored it (benchmark 1.26 GenerateSummary.rubric_items). A run whose generate summary can't be read is an
    error, raised before anything is asked: its rules are never guessed as none."""
    from genie_one_eval.contracts.benchmark import GenerateSummary

    rows = s.store.generate_runs_of_version(benchmark.scope_id, benchmark.benchmark_version)
    version = benchmark.benchmark_version
    while not rows and version > 1:  # benchmark.yaml §11: a curated version has no generate run of its own
        version -= 1
        rows = s.store.generate_runs_of_version(benchmark.scope_id, version)
    unreadable = PreflightError("benchmark_items summary_unreadable")  # uc 1.28: named, and nothing is asked
    if len(rows) != 1 or not rows[0].get("summary_json"):
        raise unreadable
    try:
        summary = GenerateSummary.model_validate_json(rows[0]["summary_json"])
    except ValueError:
        raise unreadable from None
    return list(summary.rubric_items or [])


def _context_snapshot(run_id: str, scope: str, questions: list[Question], experiment_id: str,
                      s: Services) -> tuple[dict, str | None]:
    """The scope's context snapshot: the manifest and its hash for ``config_json``, and
    the LoggedModel ID under ``model_id``; or, when MLflow fails, the manifest with the error to
    record (step and class only). Never raises: a snapshot failure doesn't stop the run."""
    from genie_one_eval.versions.snapshot import context_hash, context_manifest, ensure_snapshot

    def updated_at(fqn: str):
        meta = s.metadata.table(fqn) if s.metadata is not None else None
        return meta.updated_at if meta is not None else None

    manifest = context_manifest(questions, updated_at)  # an unreadable time is None, never an error
    context = {"context_manifest": manifest.as_json(), "context_hash": context_hash(manifest)}
    try:
        context["model_id"] = ensure_snapshot(scope, manifest, run_id, experiment_id)
    except Exception as exc:  # MLflow or its transport
        return context, f"prepare.snapshot: {error_text(exc)}"
    return context, None


def error_text(exc: BaseException) -> str:
    """An MLflow failure as recorded: its class, then its ``error_code`` when that is one of MLflow's
    ErrorCode names (``RestException PERMISSION_DENIED``); the class alone otherwise. Never the
    message, the response, a URL or anything else the exception holds (qa's live request).

    The code written is the allow-list's own string, never the object read: only a
    built-in ``str`` equal to a listed name is looked up; a subclass (a ``str`` Enum), any other
    type, or a code that can't be read is left out."""
    try:
        code = exc.error_code
    except Exception:  # not an MLflow error, or a code that can't be read: the class says what it is
        return type(exc).__name__
    canonical = _CANONICAL_CODES.get(code) if type(code) is str else None
    return type(exc).__name__ if canonical is None else f"{type(exc).__name__} {canonical}"


def _canonical_codes() -> dict[str, str]:
    from genie_one_eval.contracts.mlflow_conventions import ERROR_CODES

    return {code: code for code in ERROR_CODES}


_CANONICAL_CODES = _canonical_codes()


def _question_from_row(row: dict) -> Question:
    expectations = json.loads(row["expectations_json"] or "{}")
    expectations.pop("schema_version", None)
    return Question(id=row["question_id"], question=row["question"], persona=row["persona"] or "default", **expectations)


def _graded_questions(run_id: str, s: Services) -> list[Question]:
    """The run's questions as grade scores and diagnoses them. ``questions.expectations_json`` holds the question-set
    fields only, so a benchmark run's question (runs.benchmark_version, recorded at prepare) takes its generated
    item's route, level, pattern and held-out flag from its stored item, the source prepare read (mlflow_conventions
    1.25b): a version's rows are written once. A benchmark question with no stored item stops grade
    (run_keys.StoredItemMissing), never graded without its route; the stored items' parse is the store's own error.
    A retest's must-never-break questions are curated, and a curated run is unchanged."""
    rows = s.store.questions(run_id)
    questions = [_question_from_row(r) for r in rows]
    run = s.store.get_run(run_id) or {}
    if run.get("benchmark_version") is None:
        return questions
    scope = run_keys.BenchmarkScope(scope_id=run["scope_id"], scope_version=int(run["scope_version"]),
                                    benchmark_version=int(run["benchmark_version"]))
    stored = run_keys.stored_items(s.store.benchmark_items_at(scope.benchmark_version), scope)
    return [q if row.get("kind") == "must_never_break" else run_keys.stored_question(q, stored)
            for row, q in zip(rows, questions)]


def _record_api_target_unavailable(run_id: str, s: Services) -> None:
    """The run records that its asks fell back to MCP because the API preview is off (runs.config_json)."""
    recorded = _recorded_config(run_id, s)
    s.store.update_run(run_id, config_json=json.dumps({**recorded, "api_target": "api_target_unavailable"}, sort_keys=True))


def _persona_registry(run_id: str, s: Services) -> dict:
    """The run's scope's registered personas (uc personas), by persona_id. A registry that can't be read is empty, so
    every persona question is unavailable, never asked as the base identity (fail closed)."""
    from genie_one_eval import persona_ask
    from genie_one_eval.store.ddl import PERSONAS

    try:
        scope = _assume_scope(s.store.get_run(run_id) or {})
        if not scope and execution_limits.single_attempt():
            raise PreflightError("single_attempt: persona scope missing")
        rows = s.store.select(PERSONAS, scope_id=scope) if scope else []
        return {r["persona_id"]: persona_ask.PersonaRow(r["role_group"], bool(r.get("evaluation_only_confirmed_at")))
                for r in rows}
    except Exception:  # noqa: BLE001 -- unreadable: no persona is registered, so none is asked
        if execution_limits.single_attempt():
            raise PreflightError("single_attempt: persona registry unreadable") from None
        return {}


def _recorded_persona_access(run_id: str, s: Services) -> dict:
    """L5 (benchmark 1.68): each persona's asking group's read access, as the app recorded it at start
    (config_json.persona_access). A config that can't be read gives none: every persona is then unknown access."""
    try:
        return persona_access_of(_recorded_config(run_id, s))
    except ValueError:
        return {}


def _recorded_persona_access_reason(run_id: str, s: Services) -> str | None:
    """PX2 (uc 1.81): the start's code when it recorded no persona's access (config_json.persona_access_reason)."""
    try:
        return persona_access_reason_of(_recorded_config(run_id, s))
    except ValueError:
        return None


def _scope_row(run_id: str, s: Services) -> tuple[int, object, object] | None:
    """The run's scope version as stored: (version, its resolution, its definition), read once each time it's asked;
    None when the run has no scope or its row can't be read."""
    from genie_one_eval.store.ddl import SCOPES

    try:
        run = s.store.get_run(run_id) or {}
        scope, version = run.get("scope_id") or run.get("scope"), run.get("scope_version")
        if not scope or version is None:
            return None
        rows = s.store.select(SCOPES, scope_id=scope, version=version)
        if len(rows) != 1:
            return None
        return (int(version), json.loads(rows[0].get("resolved_assets_json") or "null"),
                json.loads(rows[0].get("definition_json") or "null"))
    except Exception:  # noqa: BLE001 -- an unreadable scope decides nothing (not evaluable), never a fail
        log.warning("grade: the run's scope couldn't be read")
        return None


def _scope_name(run_id: str, s: Services) -> str | None:
    """The name the run's scope version gives itself, for the report's scope line; None for a curated
    run, a scope with no name, or a row that can't be read (the report names the key then)."""
    row = _scope_row(run_id, s)
    definition = row[2] if row is not None else None
    name = definition.get("name") if isinstance(definition, dict) else None
    return name if isinstance(name, str) and name.strip() else None


def _scope_domains(run_id: str, s: Services) -> list:
    """The domains' owners resolve recorded on the run's scope version (scope 1.37 resolution.domain_owners; ADR-117
    Q1), as the resolving person saw them; none on a version resolved before."""
    row = _scope_row(run_id, s)
    owners = row[1].get("domain_owners") if row is not None and isinstance(row[1], dict) else None
    return owners if isinstance(owners, list) else []


def _run_scope(run_id: str, s: Services):
    """Lane Q26j (scope_match): the run's scope as scope_match reads it, from the scope version the run was
    prepared at: each resolved Genie Agent's and table, view or metric view's scope key, and the definition's domain
    tag keys. None when the run has no scope or its row can't be read: scope_match is then not evaluable (no_scope)."""
    from genie_one_eval.inventory import scope_key
    from genie_one_eval.scorers.scope_match import ScopeRefs

    row = _scope_row(run_id, s)
    if row is None:
        return None
    version, resolved, definition = row
    assets = resolved.get("assets") if isinstance(resolved, dict) else None
    if not isinstance(assets, list):
        return None
    refs = set()
    for a in assets:
        if not isinstance(a, dict) or not isinstance(a.get("ref"), str):
            continue
        kind = a.get("kind")
        key = scope_key("agent" if kind == "genie_agent" else "read", a["ref"], kind)
        if key is not None:
            refs.add(key)
    domains = definition.get("domains") if isinstance(definition, dict) else None
    keys = tuple(d["tag_key"] for d in domains or [] if isinstance(d, dict) and isinstance(d.get("tag_key"), str) and d["tag_key"])
    return ScopeRefs(version=int(version), refs=frozenset(refs), domains=keys)


def _run_agent_tables(run_id: str, s: Services):
    """CS-1 (diagnosis 1.29): each Genie Agent's tables and metric views, as the run's scope version's resolution
    recorded them (rules/sources.py agent_tables_of, the one reader). None when the run has no scope or its row can't
    be read: citation_match then keeps an agent to its own citation, as before."""
    from genie_one_eval.rules.sources import agent_tables_of

    row = _scope_row(run_id, s)
    if row is None or not isinstance(row[1], dict) or not isinstance(row[1].get("assets"), list):
        return None
    return agent_tables_of(row[1]["assets"])


def persona_asks(questions: list, repeats: int, registry: Mapping, stored: Mapping, scripted: Mapping,
                 prone: Iterable[str]) -> list[tuple[str, group_ask.Item]]:
    """L5 (benchmark 1.68, the human's persona model): each question's asks, once as base and once per registered persona
    (``registry``, the persona_id -> PersonaRow the scope's personas table holds). Each ask is (persona key, its Item);
    the caller picks the asking group (group_ask.group_for). A repeat the store already holds for that persona (a single)
    or a conversation it holds whole (scripted, by question, repeat and persona) is not asked again."""
    from genie_one_eval import group_ask  # local, as the other asking-group functions here import it

    keys = [BASE_PERSONA, *sorted(registry)]
    prone = set(prone)
    out: list[tuple[str, group_ask.Item]] = []
    for repeat in range(1, repeats + 1):
        for q in questions:
            for key in keys:
                if q.turns:
                    held = scripted.get((q.id, repeat, key), [])
                    if len(held) == len(q.turns) and all(o.status not in RETRY_STATUSES and o.status != "error"
                                                         for o in held):
                        continue
                    item = group_ask.Item(question_id=q.id, question=q.turns[0].question, repeat=repeat,
                                          order_sensitive=False, persona=key, alone=False,
                                          turns=tuple(t.question for t in q.turns), goal=q.goal or "",
                                          session_id=uuid.uuid4().hex)
                else:
                    done = stored.get((q.id, repeat, key))
                    if done is not None and done.status not in RETRY_STATUSES:
                        continue
                    item = group_ask.Item(question_id=q.id, question=q.question, repeat=repeat,
                                          order_sensitive=bool(q.order_sensitive), persona=key, alone=q.id in prone)
                out.append((key, item))
    return out


def _ask_as_groups(run_id: str, config: RunConfig, s: Services) -> None:
    """ADR-118 (ID-5 step A): the run's asks as its asking groups. One group at a time: each group's asking run is
    submitted, waited for and read by this task (the submitter and reader), and its observations are written here."""
    from genie_one_eval import group_ask
    from genie_one_eval.tracing.handoff import cited_agent

    single = execution_limits.single_attempt()
    if single:
        group_ask.check_single_config(config)
    _alone_groups(run_id, config, s)  # another run asking as one of these groups stops this one (ID-5 item 4)
    if (s.group_jobs is None or s.group_context is None) and callable(s.bind_groups):
        s.group_jobs, s.group_context = s.bind_groups()
    if s.group_jobs is None or s.group_context is None:
        raise RuntimeError("asking_groups: the asking runs' submitter isn't bound to this task")
    questions = [_question_from_row(r) for r in s.store.questions(run_id)]
    if not questions:
        raise RuntimeError("no questions for this run; run prepare first")
    by_id = {q.id: q for q in questions}
    singles = [q for q in questions if not q.turns]
    stored = {(o.question_id, o.repeat, o.persona or "base"): o for o in s.store.observations(run_id)}
    # A conversation's turns per (question, repeat); a session the store holds whole, with no error, stays
    scripted: dict[tuple[str, int, str], list[Observation]] = {}
    for o in s.store.scripted_turns(run_id):
        scripted.setdefault((o.question_id, o.repeat, o.persona or "base"), []).append(o)
    registry = _persona_registry(run_id, s)
    if single:
        if (stored or scripted or registry or len(questions) not in group_ask.SINGLE_QUESTION_COUNTS
                or len(by_id) != len(questions)
                or any(q.turns or q.personas or q.persona not in (BASE_PERSONA, "default") for q in questions)):
            raise group_ask.AskingError("single_attempt: expected fresh single questions without personas")
        prone = set(by_id)  # isolate every first ask; a citation must never trigger a second pass
    else:
        prone = _handoff_prone(run_id, singles, s)
    planned: dict[str, tuple[object, list]] = {}
    for key, item in persona_asks(questions, config.repeats, registry, stored, scripted, prone):
        group = group_ask.group_for(key, config, registry)
        planned.setdefault(group.group_id, (group, []))[1].append(item)
    guard_at = s.now().isoformat()
    # The run's target, owned here (the parent) and nowhere else. The record is written before the first ask
    # (initial mcp, or the switch a resumed run made); the switch decision is RunTargetSwitch's, once per run, and each
    # asking run is handed the target it asks through (a child never decides).
    recorded = _recorded_config(run_id, s)
    if single and ("target" in recorded or recorded.get("asking_runs", []) != []):
        raise group_ask.AskingError("single_attempt: previous asking intent or child recorded")
    record = TargetRecord.from_doc(recorded.get("target"))
    switch = RunTargetSwitch(record, available=lambda: _api_available(run_id, s))
    _record_target(run_id, record, s)
    for group, items in planned.values():  # one group's asking runs at a time
        order = {(i.question_id, i.repeat): n for n, i in enumerate(items)}  # the plan's order: which refusal is the first
        pending = items
        while pending:  # a repeat that cited an agent while asked with others is asked again, alone
            result = group_ask.ask_as_group(
                run_id=run_id, group=group, slices=group_ask.plan_slices(pending), config=config, store=s.store,
                jobs=s.group_jobs, ctx=s.group_context, guard_at=guard_at, now=s.now,
                viewer=(s.store.get_run(run_id) or {}).get("triggered_by") or None,  # ADR-118 step C: Can View
                target=record.current())
            # the group's MCP probe, as its tasks read it; a task that stopped on a missing probe names it in words
            probe = result.probe if result.probe is not None else group_ask.missing_probe(result.failure)
            if probe is not None:
                _record_probe(run_id, probe, s)
            if result.failure is None and result.history.get("status") != "cleared":
                raise group_ask.AskingError(f"asking run as {group.group_name}: its history wasn't cleared")
            # This asking run's refused repeats (a single, or a conversation with a refused turn), in the plan's
            # order, go to the run's one switch (run_target.RunTargetSwitch.settle). When the run is on the API after it,
            # each is asked again through the API in the next asking run, and every later asking run is submitted on the
            # API. A repeat MCP answered in this asking run (it was in flight when the refusal came) is kept, target mcp.
            refused = {(item.question_id, item.repeat) for item, obs_dict in result.asked if refuses(obs_dict)}
            refused |= {(item.question_id, item.repeat) for item, sess in result.sessions
                        if any(refuses(o) for o in sess.get("observations") or [])}
            if single and refused:
                raise group_ask.AskingError("single_attempt: MCP refused; fallback disabled")
            was = record.current()
            moved = set() if single else set(switch.settle(sorted(refused, key=lambda k: order[k])))
            if record.current() != was:
                _record_target(run_id, record, s)  # once: the run switches at most once
            again = []
            for item, obs_dict in result.asked:
                if (item.question_id, item.repeat) in moved:
                    continue
                obs = Observation.model_validate(obs_dict)
                # No trace here. The observation is final only at grade (the gateway join, the hand-off read, the result
                # re-hash), and grade's _synced builds each repeat's trace from that final observation, as the in-process path
                # does; a trace built now would disagree with it on every repeat by construction.
                s.store.upsert_observation(obs, created_at=s.now())
                if cited_agent(obs) and not item.alone:
                    again.append(_replace(item, alone=True))
            for raw in result.raws:
                if (raw["question_id"], int(raw["repeat"])) in moved:
                    continue
                payload = raw["raw"] if isinstance(raw["raw"], dict) else {"raw": raw["raw"]}
                s.store.write_raw(run_id, raw["question_id"], int(raw["repeat"]), payload)
            for item, sess in result.sessions:  # the session's trace and verdict are the app's: judged here
                if (item.question_id, item.repeat) in moved:  # re-asked through the API: judged when that ask lands
                    continue
                _finish_group_session(run_id, by_id[item.question_id], sess, judge=_session_judge(s),
                                      tracer=_session_tracer(run_id, config, s), s=s)
            if result.failure:  # the completed asks are kept above; the step fails with the words, and a re-run asks the rest
                raise group_ask.AskingError(result.failure)
            if single and again:
                raise group_ask.AskingError("single_attempt: second ask refused")
            if moved:  # the re-asks, through the API: each refused repeat of this asking run, as it was asked
                again += [i for i in pending if (i.question_id, i.repeat) in moved]
            pending = again


def _session_tracer(run_id: str, config: RunConfig, s: Services):
    """The live turn trace sink of a run's conversations: the run's experiment when it has one, else none."""
    from genie_one_eval.simulate.trace import EmitTracer, NullTracer

    experiment_id = (s.store.get_run(run_id) or {}).get("mlflow_experiment_id")
    return EmitTracer(experiment_id) if experiment_id and config.experiment_folder else NullTracer()


def _session_judge(s: Services):
    """The session judges; none configured: not evaluable, as the other AI checks are."""
    return s.session_judge if s.session_judge is not None else _NoSessionJudge()


def _finish_group_session(run_id: str, q: Question, sess: dict, *, judge, tracer, s: Services) -> None:
    """ADR-118 with ADR-113: one conversation asked as its group. The submitter writes the session's turn observations,
    then does the parts that stay on the app's side: each turn's live trace, and the session's verdict from the two
    session judges, written once."""
    from genie_one_eval.simulate.session import Scenario, SessionTurns, finish_session

    scenario = Scenario(question_id=q.id, persona=sess["persona"], goal=q.goal or "", opening=q.turns[0].question,
                        max_turns=len(q.turns))
    turns = SessionTurns(scenario=scenario, repeat=int(sess["repeat"]), session_id=sess["session_id"],
                         target=sess["target"], messages=list(sess["messages"]),
                         turns=[Observation.model_validate(o) for o in sess["observations"]], ended=sess["ended"])
    for obs in turns.turns:
        s.store.upsert_observation(obs, created_at=s.now())
    finish_session(turns, run_id=run_id, judge=judge, store=s.store, tracer=tracer)


def _alone_groups(run_id: str, config: RunConfig, s: Services) -> None:
    """ADR-118 (ID-5 item 4): no two in-progress runs share an asking group. The check reads each running run's
    ``config_json.asking_groups``; an unreadable run stops this one as ``runs_unread``, never as "nothing running"."""
    from datetime import timedelta

    from genie_one_eval.history import GUARD_WINDOW_S

    since = s.now() - timedelta(seconds=GUARD_WINDOW_S)
    try:
        others = s.store.runs_in_progress_for_groups([g.group_id for g in config.asking_groups], since=since,
                                                     exclude_run_id=run_id)
    except Exception:  # noqa: BLE001 - the store's SQL or a row that doesn't parse
        raise PreflightError(RUNS_UNREAD) from None
    if not isinstance(others, list):
        raise PreflightError(RUNS_UNREAD)
    if others:
        raise PreflightError(RUN_IN_PROGRESS)


class _NoSessionJudge:
    """No llm_endpoint (or no experiment folder): the session judges are not evaluable, as the other AI checks are."""

    def ask(self, prompt, traces, *, run_id: str):
        from genie_one_eval.scorers.ai import GraderError

        raise GraderError.because("no_llm_endpoint", "no session judge is configured")


def _handoff_prone(run_id: str, questions: list[Question], s: Services) -> set[str]:
    """The questions asked alone: a repeat cited a Genie Agent in the identity's
    previous finished run of the same question set version. Fail closed: with no previous run, a
    question it didn't ask, a repeat it stopped before an answer, or a read that fails, it's prone."""
    from genie_one_eval.tracing.handoff import cited_agent

    every = {q.id for q in questions}
    try:
        previous = s.store.previous_finished_run(run_id)
        if previous is None:
            return every
        seen: dict[str, list[Observation]] = {}
        for o in s.store.observations(previous["run_id"]):
            seen.setdefault(o.question_id, []).append(o)
    except (OSError, ValueError):
        return every
    return {q for q in every if not seen.get(q) or any(cited_agent(o) or o.completed_at is None for o in seen[q])}


def _trace_run(run_id: str, phase: str, s: Services):
    """The run's TraceRun, or None when the run has no MLflow experiment (or MLflow failed in
    prepare): then no trace is built and nothing imports MLflow.

    The snapshot's ID is read from ``config_json.context_snapshot`` only (uc 1.8). It may be absent
    only when the snapshot was skipped, which ``mlflow_errors`` then says (``prepare.snapshot: ...``).
    Absent otherwise, fail closed: ``<phase>.context_snapshot: missing`` is recorded and no trace is
    built or evaluated, never a trace with no model link."""
    run = s.store.get_run(run_id) or {}
    if not run.get("mlflow_experiment_id"):
        return None
    from genie_one_eval.tracing.build import TraceRun

    kinds = {r.get("kind") for r in s.store.questions(run_id)}
    config = json.loads(run.get("config_json") or "{}")
    model_id = config.get("context_snapshot")
    skipped = any(str(e).startswith(SNAPSHOT_SKIPPED) for e in config.get("mlflow_errors") or [])
    known = skipped if model_id is None else isinstance(model_id, str) and model_id != ""
    if not known:
        _record_mlflow_errors(run_id, [f"{phase}.context_snapshot: missing"], s)
        return None
    return TraceRun(
        run_id=run_id,
        scope=scope_key(run.get("scope") or ""),  # g1e.scope is the key <s> (mlflow_conventions 1.5)
        set_kind=kinds.pop() if len(kinds) == 1 else "",
        experiment_id=run["mlflow_experiment_id"],
        model_id=model_id,  # None only for a skipped snapshot: no mlflow.modelId
        source_run=run.get("mlflow_run_id") or None,  # mlflow.sourceRun: ask has no active run
        user=s.eval_principal or None,  # mlflow.trace.user: the asking identity's application ID, when read
    )


def _check_grade_time() -> None:
    if execution_limits.single_attempt():
        execution_limits.remaining_seconds()


def _grade_io(call: Callable, *args, **kwargs):
    """A blocking operation can cross expiry even when it fails. Refuse its result and any fallback."""
    if not execution_limits.single_attempt():
        return call(*args, **kwargs)
    execution_limits.remaining_seconds()
    try:
        return call(*args, **kwargs)
    finally:
        execution_limits.remaining_seconds()


def _grade_pause(s: Services, seconds: float) -> float:
    """A hand-off or trace wait must leave the next read inside the same window."""
    single = execution_limits.single_attempt()
    if single:
        seconds = min(seconds, execution_limits.remaining_seconds())
    (s.sleep or _sleep)(seconds)
    if single:
        execution_limits.remaining_seconds()
    return seconds


def _evaluate_within_window(call: Callable):
    """W63 bounds the worker wait; expiry also rules out accepting late results or falling back."""
    from genie_one_eval.contracts.mlflow_conventions import EVALUATE_BUDGET_S

    if not execution_limits.single_attempt():
        return _within(EVALUATE_BUDGET_S, call)
    budget = min(EVALUATE_BUDGET_S, execution_limits.remaining_seconds())
    try:
        evaluation = _within(budget, call)
    except execution_limits.ExecutionStopped:
        raise
    except Exception:
        execution_limits.remaining_seconds()
        raise
    execution_limits.remaining_seconds()
    return evaluation


def _synced(run_id: str, questions: dict, by_question: dict, trace_run, s: Services) -> dict:
    """The graded observations, each with a trace that holds its evidence as graded (W-08 part 2
    review r1 #2): a trace that failed or was never built is built; one that holds other evidence
    (a hand-off read later, a result fetched again) is replaced through ``replace_trace``, the one
    owner check, so another repeat's or run's trace is never retired; a trace in
    sync is left alone. The new trace's ID and status are saved on the stored observation. A
    refusal is recorded (``grade.trace_owner: <how>``) and the observation keeps its trace, which
    evaluate then leaves without Feedback. Called only inside ``_mlflow_after_scores``.

    P0 (dev run 14): the rebuilt traces are polled once for the whole run, as one batch with backoff, up to
    GRADE_SYNC_BUDGET_S in total, because Unity Catalog span ingestion lags (B28i). A rebuilt trace is handed on
    only once it holds its observation's evidence. One still missing its spans at the end is unlinked and recorded
    ``not_landed``; one that landed with other evidence is unlinked and recorded ``not_in_sync:<part>``. Judges never see
    a partial trace."""
    from collections import Counter
    from itertools import chain, repeat as backoff_tail

    from genie_one_eval.contracts.mlflow_conventions import GRADE_SYNC_BUDGET_S
    from genie_one_eval.tracing.build import (
        RebuildFailed,
        TraceOwnerError,
        end_time,
        in_sync,
        load_traces,
        mismatch_parts,
        record_trace,
        replace_trace,
        spans_landed,
    )

    single = execution_limits.single_attempt()
    if single and any(o.trace_id or o.trace_status for obs in by_question.values() for o in obs):
        raise PreflightError("single_attempt: trace repair refused")
    current = _grade_io(load_traces, [o.trace_id for obs in by_question.values() for o in obs
                                      if o.trace_status == "ok" and o.trace_id])
    stored = {(o.question_id, o.repeat, o.persona or "base"): o for o in _grade_io(s.store.observations, run_id)}
    errors: list[str] = []
    refused: Counter = Counter()  # the rebuilt traces that didn't land or landed different, counted by their words
    rows: dict[str, list] = {}  # per question, in order: an observation (final), or None until the batch wait decides
    pending: list[dict] = []  # the rebuilt traces still to land: each with its place in rows

    def save(o: Observation, candidate: Observation) -> Observation:
        update = {"trace_id": candidate.trace_id, "trace_status": candidate.trace_status}
        before = stored.get((o.question_id, o.repeat, o.persona or "base"))
        if before is not None and (before.trace_id, before.trace_status) != (update["trace_id"], update["trace_status"]):
            _grade_io(s.store.upsert_observation, before.model_copy(update=update), created_at=s.now())
        return candidate

    for qid, observations in by_question.items():
        q = questions.get(qid)
        rows[qid] = []
        for o in observations:
            trace = current.get(o.trace_id) if o.trace_status == "ok" and o.trace_id else None
            if q is None or in_sync(trace, o, q) or end_time(o) is None and o.trace_status == "failed":
                rows[qid].append(o)  # in sync, or a failed trace that can never be built (final)
                continue
            if o.trace_id:
                try:
                    new, retire_error = replace_trace(o, q, trace_run, trace)
                except TraceOwnerError as exc:  # not the repeat's own: nothing replaced or retired
                    errors.append(f"grade.trace_owner: {exc}")
                    rows[qid].append(o)
                    continue
                if isinstance(retire_error, RebuildFailed):  # The rebuild didn't land; the repeat is unlinked, recorded
                    errors.append(f"grade.trace_rebuild: {retire_error.error_class}")
                elif retire_error is not None:
                    errors.append(f"grade.trace_retire: {type(retire_error).__name__}")
            else:
                new = _grade_io(record_trace, o, q, trace_run)
            candidate = o.model_copy(update={"trace_id": new.trace_id, "trace_status": new.trace_status})
            if new.trace_status == "ok" and new.trace_id:
                pending.append({"o": o, "q": q, "candidate": candidate, "qid": qid, "place": len(rows[qid])})
                rows[qid].append(None)  # decided after the one batch wait below
            else:
                rows[qid].append(save(o, candidate))

    # One wait for the whole batch (GRADE_SYNC_BUDGET_S in total, not per trace), with backoff. Each poll reads every
    # trace still missing its evidence at once.
    schedule = chain((1.0, 2.0, 4.0, 8.0, 16.0), backoff_tail(32.0))
    waited, still, landed, read = 0.0, list(pending), [], {}
    budget = min(GRADE_SYNC_BUDGET_S, execution_limits.remaining_seconds()) if single else GRADE_SYNC_BUDGET_S
    while still:
        read = _grade_io(load_traces, [p["candidate"].trace_id for p in still])
        done = [p for p in still if in_sync(read.get(p["candidate"].trace_id), p["candidate"], p["q"])]
        landed += done
        still = [p for p in still if all(p is not d for d in done)]
        delay = next(schedule)
        if not still or waited >= budget:
            break
        waited += _grade_pause(s, min(delay, budget - waited))

    for p in landed:
        rows[p["qid"]][p["place"]] = save(p["o"], p["candidate"])
    for p in still:  # the budget ran out: each unlinked, with its reason
        got = read.get(p["candidate"].trace_id)
        if not spans_landed(got, p["candidate"], p["q"]):
            refused["not_landed"] += 1
        else:
            refused[f"not_in_sync:{'+'.join(mismatch_parts(got, p['candidate'], p['q']))}"] += 1
        rows[p["qid"]][p["place"]] = save(p["o"], p["o"].model_copy(update={"trace_id": None, "trace_status": "failed"}))
    errors += [f"grade.trace_rebuild: {key}: {n}" for key, n in sorted(refused.items())]
    _record_mlflow_errors(run_id, list(dict.fromkeys(errors)), s)
    return rows


def _mlflow_after_scores(run_id: str, config: RunConfig, questions: list[Question], by_question: dict,
                         scores: list, trace_run, s: Services, *, requests=None, regrade=None) -> list:
    """All of grade's MLflow work, once every Delta score is written (W-08 part 2 review r2 #1,
    decided past the cap): re-sync and retire traces, then ``mlflow.genai.evaluate`` and its
    Feedback. Execution stops propagate; MLflow errors are recorded in ``mlflow_errors`` as their step
    and exception class only (no message, so no token, URL or stack text), and grade goes on with
    the Delta scores as written. Rows are linked to a trace only by ``evaluate_run``, only where its
    Feedback landed on a verified trace in sync. With judges (``requests``), the AI checks' verdicts
    come back from evaluate and the regraded rows replace the first pass's, in Delta too; a failure
    anywhere leaves every asked AI check unjudged (``grader_error``), as evaluate's own failure does."""
    from genie_one_eval.scorers.run import evaluate_run, unjudged_rows

    step = "grade.resync"
    try:
        synced = _synced(run_id, {q.id: q for q in questions}, by_question, trace_run, s)
        step = "grade.evaluate"
        run = _grade_io(s.store.get_run, run_id) or {}
        evaluation = _evaluate_within_window(lambda: evaluate_run(
            mlflow_run_id=run.get("mlflow_run_id"), experiment_id=trace_run.experiment_id,
            model_id=trace_run.model_id, questions=questions,
            observations=[o for obs in synced.values() for o in obs], scores=scores,
            llm_endpoint=config.llm_endpoint, requests=requests, judge=s.judge, regrade=regrade))
    except execution_limits.ExecutionStopped:
        raise
    except Exception as exc:  # MLflow or its transport, at any step: contained, named, never raised
        _check_grade_time()
        if isinstance(exc, PreflightError) and execution_limits.single_attempt():
            raise
        _record_mlflow_errors(run_id, [f"{step}: {type(exc).__name__}"], s)
        _check_grade_time()
        if requests is None or not requests.asked or regrade is None:
            return scores
        unjudged = unjudged_rows(scores, requests, regrade, f"{step} failed")
        _grade_io(s.store.upsert_scores, unjudged)
        return unjudged
    changed = list(evaluation.scores) if requests is not None and requests.asked else [
        r for r in evaluation.scores if r.trace_id]
    if changed:
        _grade_io(s.store.upsert_scores, changed)
    _record_mlflow_errors(run_id, list(evaluation.errors), s)
    return evaluation.scores


def _record_handoff_access(run_id: str, observations: list, s: Services) -> None:
    """W75 (uc): ``config_json.preflight.handoff_access``, each Genie Agent the run's hand-offs reached with its
    read's status (tracing.handoff.handoff_access_record), which Setup's app_sp.genie_agents.can_manage row reads. A
    run with no hand-off writes nothing; a re-grade replaces it with what it read. A failed write never fails the grade."""
    from genie_one_eval.tracing.handoff import handoff_access_record

    record = handoff_access_record(observations)
    if not record:
        return
    try:
        run = s.store.get_run(run_id) or {}
        recorded = json.loads(run.get("config_json") or "{}")
        preflight = recorded.get("preflight") if isinstance(recorded.get("preflight"), dict) else {}
        if preflight.get("handoff_access") == record:
            return
        recorded["preflight"] = {**preflight, "handoff_access": record}
        s.store.update_run(run_id, config_json=json.dumps(recorded, sort_keys=True))
    except Exception:  # noqa: BLE001 - Setup's row reads unknown until the next grade writes it
        log.warning("the run's hand-off access record wasn't written", exc_info=True)


def _record_trace_table(run_id: str, s: Services) -> None:
    """TS-1 (uc 1.74): ``config_json.preflight.trace_table``, the object this grade read Genie One's turns from (None
    when off), so a person can see the next run followed the setting. A failed write never fails the grade."""
    try:
        run = s.store.get_run(run_id) or {}
        recorded = json.loads(run.get("config_json") or "{}")
        preflight = recorded.get("preflight") if isinstance(recorded.get("preflight"), dict) else {}
        if "trace_table" in preflight and preflight["trace_table"] == s.trace_table:
            return
        recorded["preflight"] = {**preflight, "trace_table": s.trace_table}
        s.store.update_run(run_id, config_json=json.dumps(recorded, sort_keys=True))
    except Exception:  # noqa: BLE001 - the run still grades; the record says nothing until the next grade
        log.warning("the run's trace table record wasn't written", exc_info=True)


def _record_trace_arrival(run_id: str, seen, s: Services) -> None:
    """L2c (uc 1.78): ``config_json.preflight.trace_arrival``, what this grade's trace read saw (unified_trace.arrival_record):
    the newest span of the engine's asks it returned, and whether a Genie One turn was among them. Setup's trace row reads
    the newest run's record, so it never scans the view. Nothing is written when the trace table is off or no read
    answered; a re-grade writes only a changed record. A failed write never fails the grade."""
    from genie_one_eval.tracing.unified_trace import arrival_record

    if s.trace_table is None or seen.last is None:
        return
    record = arrival_record(seen.last, s.trace_table)
    try:
        run = s.store.get_run(run_id) or {}
        recorded = json.loads(run.get("config_json") or "{}")
        preflight = recorded.get("preflight") if isinstance(recorded.get("preflight"), dict) else {}
        if preflight.get("trace_arrival") == record:
            return
        recorded["preflight"] = {**preflight, "trace_arrival": record}
        s.store.update_run(run_id, config_json=json.dumps(recorded, sort_keys=True))
    except Exception:  # noqa: BLE001 - Setup's row reads the run before this one until the next grade writes it
        log.warning("the run's trace arrival record wasn't written", exc_info=True)


def _record_mlflow_errors(run_id: str, errors: list[str], s: Services) -> None:
    """Append each new entry to ``config_json.mlflow_errors`` once."""
    if not errors:
        return
    run = _grade_io(s.store.get_run, run_id) or {}
    recorded = json.loads(run.get("config_json") or "{}")
    before = list(recorded.get("mlflow_errors") or [])
    added = [e for e in errors if e not in before]
    if added:
        recorded["mlflow_errors"] = before + added
        _grade_io(s.store.update_run, run_id, config_json=json.dumps(recorded, sort_keys=True))




def _reference(sql: str | None, s: Services) -> ReferenceResult | None:
    if not sql:
        return None
    if not is_read_only(sql):
        return ReferenceResult(error="reference_sql is not a single read-only statement; it was not run")
    try:
        result = s.store.executor.execute(sql)
    except SqlError as exc:
        if exc.access_denied or is_no_access(str(exc)):
            return ReferenceResult(error=str(exc), no_access=True, object=no_access_object(str(exc), sql))
        return ReferenceResult(error=str(exc))
    # A missing schema would let any equal-length answer match on zero columns.
    # A valid zero-row result still has its schema.
    if result.incomplete is not None or not result.columns or not has_result_shape(result):
        return ReferenceResult(error="The reference query returned an incomplete result.")
    return ReferenceResult(columns=result.columns, rows=result.rows)


def _page_ids(questions: list[Question], by_question: dict[str, list]) -> set[str]:
    """Every Page grade looks up: expected and cited, as written and as owners name them (no backticks)."""
    refs = [src.ref for q in questions for src in q.expected_sources if src.kind == "page"]
    refs += [c.ref for obs in by_question.values() for o in obs for c in o.citations if c.kind == "page"]
    return {r for ref in refs for r in (ref, ref.replace("`", "").strip())}


def _grade(run_id: str, config: RunConfig, s: Services) -> None:
    from genie_one_eval.map.path import with_events

    by_question: dict[str, list] = {}
    joined = _joined(s.store.observations(run_id), s, run_id=run_id)  # its kind and asking groups: the run's own row
    trace_run = _trace_run(run_id, "grade", s)
    for o in joined:
        by_question.setdefault(o.question_id, []).append(o)
    # First pass: each reference runs once, and large results are re-hashed by its spec, and each
    # observation's path is built (map/path.py with_events), so the whole run's observations are final
    # before any check reads them across questions: route_match reads the path on a first grade too.
    graded: list[tuple[Question, ReferenceResult | None]] = []
    all_questions = _graded_questions(run_id, s)  # a benchmark question with its stored item's fields (1.25b)
    for q in all_questions:
        observations = by_question.get(q.id)
        if not observations:
            continue
        reference = _reference(q.reference_sql, s)
        # benchmark 1.35 key_facts: a generated item's expected facts, from the key just read; in memory only
        # (all_questions, as stored, is what MLflow's expectations and the reading's question list keep)
        q = with_key_facts(q, reference)
        by_question[q.id] = [with_events(_rehashed(o, q, reference, s), s.lineage) for o in observations]
        graded.append((q, reference))
    if s.system_tables is not None:
        page_ids = _page_ids([q for q, _ in graded], by_question)
        try:
            s.system_tables.prefetch_pages(page_ids)
        except Exception:  # noqa: BLE001 -- a speed-up only: each Page lookup then reads its own
            log.warning("grade: the Pages prefetch failed for %d Pages; each is read on its own", len(set(page_ids)))
    # The first pass records what each AI check would ask its judge: the judges run inside
    # evaluate, on the traces, and the second pass replays their verdicts through the same cascade.
    from genie_one_eval.scorers.judges import MemoMetadata, Replay, Requests

    requests = Requests() if s.judge is not None else None
    run_observations = tuple(o for obs in by_question.values() for o in obs)
    # The run's one tag read: the cited assets and the expected ones the run map shows, built before both the checks and the map.
    from genie_one_eval.map import graph as map_graph

    map_names = map_graph.data_asset_names([q for q, _ in graded], run_observations)  # the map's own data assets
    tags = s.tags(certification_assets(run_observations, map_names)) if s.tags is not None else None
    ctx = SlotContext(
        run_id=run_id,
        llm_endpoint=config.llm_endpoint,
        rubric_items=_recorded_rubric_items(run_id, s),
        persona_access=_recorded_persona_access(run_id, s),  # L5 (benchmark 1.68): each persona's group's access
        persona_access_reason=_recorded_persona_access_reason(run_id, s),  # Why the start recorded none
        grader=requests,
        metadata=MemoMetadata(s.metadata) if s.metadata is not None else None,
        eval_principal=s.eval_principal,
        run_observations=run_observations,
        references={q.id: reference for q, reference in graded},
        baseline=_baseline(run_id, s),
        page_audit=s.system_tables,
        tags=tags,
        scope=_run_scope(run_id, s),  # Scope_match's scope
        agent_tables=_run_agent_tables(run_id, s),  # CS-1 (diagnosis 1.29): an agent's tables, from the same scope row
    )
    scores = []
    for q, reference in graded:
        # The checks, then the step slots in design order, then the repeat-0 verdicts.
        scores += grade_by_persona(q, by_question[q.id], reference, ctx)  # uc 1.41: each persona's rows are its own
    # Each conversation per turn, on the turn's own scores key, then its verdict
    turn_rows, verdicts, conversations = _grade_conversations(run_id, all_questions, ctx, s)
    # Delta first, from Delta evidence alone: no MLflow call comes before this write (AC-WI-M2-24.5,
    # review r2 #1). Everything MLflow does for the run follows, behind one boundary.
    _grade_io(s.store.upsert_scores, scores + turn_rows + verdicts)
    observations = list(ctx.run_observations)
    if trace_run is not None:
        def regrade(answers: dict) -> list:
            again = _replace(ctx, grader=Replay(requests, answers))
            return [row for q, reference in graded
                    for row in grade_by_persona(q, by_question[q.id], reference, again)]

        as_stored = {q.id: q for q in all_questions}  # evaluate's expectations column: never the key's facts
        # A conversation's turns are judged on their own traces, behind the same boundary (after the Delta
        # write) and before the questions' evaluate, so the run's tags are the questions' evaluate's, written last
        verdicts = _judge_conversation_turns(run_id, config, conversations, trace_run, s) or verdicts
        scores = _mlflow_after_scores(run_id, config, [as_stored[q.id] for q, _ in graded], by_question, scores,
                                      trace_run, s,
                                      requests=requests, regrade=regrade if requests is not None else None)
        # The copies the reading saves again carry each repeat's trace as stored now, whatever the
        # boundary got through (never a trace it retired).
        def key(o):
            return (o.question_id, o.repeat, o.persona or "base")

        stored = {key(o): {"trace_id": o.trace_id, "trace_status": o.trace_status}
                  for o in s.store.observations(run_id)}
        joined, observations = ([o.model_copy(update=stored[key(o)]) if key(o) in stored else o for o in group]
                                for group in (joined, observations))
    # JUDGE-1 (uc 1.75): grade calibrates nothing; judge quality is the release test's (a fixed hand-labelled set).
    # A conversation's verdict is the one row its figures read; its turn rows count in none
    _read_the_run(all_questions, [q for q, _ in graded], joined, observations, scores + verdicts, ctx, s,
                  trace_run=trace_run, planned_repeats=config.repeats)
    # CV1 (item C): a conversation has no plain asks, so it is no graded question above; its map entry is its turns'
    _map_the_run(run_id, [q for q, _ in graded] + [q for q in all_questions if q.turns], s, ctx.tags)


@dataclass
class _GradedTurn:
    """One turn's first pass, kept for its judges' pass: the turn as its question, its observations as
    graded, its reference, its own context and requests, and its rows."""

    conversation: Question
    question_turn: int
    question: Question
    observations: list
    reference: object
    ctx: SlotContext
    requests: object
    rows: list


@dataclass
class _GradedConversations:
    turns: list = field(default_factory=list)  # _GradedTurn, in conversation then turn order
    sessions: dict = field(default_factory=dict)  # question_id -> (its question, scorers.conversation.sessions_of)

    def turn_rows(self) -> list:
        return [r.model_copy(update={"turn": t.question_turn}) for t in self.turns for r in t.rows]


def _grade_conversations(run_id: str, questions: list[Question], ctx: SlotContext,
                         s: Services) -> tuple[list, list, "_GradedConversations"]:
    """Each conversation's turn rows (each turn its own question, on its own reference) and its verdict
    (scorers.conversation), one path for an authored and a generated one. Its sessions are the run's scripted turns.
    Each turn has its own requests (the first pass of its AI checks), so its judges are asked on its own trace
    in ``_judge_conversation_turns``, the same judges and the same rule as a single question's; no request of one turn
    is ever another's."""
    from genie_one_eval.map.path import with_events
    from genie_one_eval.scorers.conversation import grade_conversation, sessions_of
    from genie_one_eval.scorers.judges import Requests

    graded = _GradedConversations()
    conversations = [q for q in questions if q.turns]
    if not conversations:
        return [], [], graded
    asked = s.store.scripted_turns(run_id)
    turn_rows, verdicts = [], []
    for q in conversations:
        def grade_turn(turn_q: Question, observations: list, turn: int, q=q) -> list:
            reference = _reference(turn_q.reference_sql, s)
            turn_q = with_key_facts(turn_q, reference)
            ready = [with_events(_rehashed(o, turn_q, reference, s), s.lineage) for o in observations]
            requests = Requests() if isinstance(ctx.grader, Requests) else ctx.grader
            turn_ctx = _replace(ctx, references={q.id: reference}, grader=requests)
            rows = grade_by_persona(turn_q, ready, reference, turn_ctx)
            graded.turns.append(_GradedTurn(q, turn, turn_q, ready, reference, turn_ctx, requests, rows))
            return rows

        graded.sessions[q.id] = (q, sessions_of(q.id, asked))
        rows = grade_conversation(q, graded.sessions[q.id][1], grade_turn, run_id=run_id)
        turn_rows += [r for r in rows if r.turn]
        verdicts += [r for r in rows if not r.turn]
    return turn_rows, verdicts, graded


def _judge_conversation_turns(run_id: str, config: RunConfig, graded: "_GradedConversations", trace_run,
                              s: Services) -> list:
    """Lane M21 (the same judges and the same HG1 rule as a single question's): each turn whose AI checks
    asked a judge is judged inside ``mlflow.genai.evaluate`` on its own turn's traces (built here when missing, and
    saved on the stored turn), and its rows are the second pass over the judges' answers. Then each conversation's
    verdict again, over the judged rows. Contained as grade's MLflow work is: a failure is recorded in mlflow_errors as
    its step and class, and the turn keeps its first pass. Returns the new verdicts (none when nothing was judged)."""
    from collections import Counter
    from functools import partial

    from genie_one_eval.scorers.conversation import conversation_verdicts
    from genie_one_eval.scorers.judges import Replay
    from genie_one_eval.scorers.run import evaluate_run
    from genie_one_eval.tracing.build import record_trace

    judging = [t for t in graded.turns if s.judge is not None and t.requests is not None and t.requests.asked]
    if not judging:
        return []
    run = _grade_io(s.store.get_run, run_id) or {}
    stored = {(o.question_id, o.repeat, o.persona or "base", o.turn): o
              for o in _grade_io(s.store.scripted_turns, run_id)}
    # Each evaluate sees only one turn. A trace claimed by two turns is proof of neither,
    # even when the question and answer were identical. Leave the recorded links untouched.
    claims = Counter(o.trace_id for turn in graded.turns for o in turn.observations if o.trace_id)
    errors: list[str] = []
    for t in judging:
        step = "grade.turn_trace"
        try:
            traced = []
            for o in t.observations:
                if o.trace_id and claims[o.trace_id] > 1:
                    o = o.model_copy(update={"trace_id": None, "trace_status": "failed"})
                elif not (o.trace_status == "ok" and o.trace_id):
                    built = _grade_io(record_trace, o, t.question, trace_run)
                    before = stored.get((o.question_id, o.repeat, o.persona or "base", t.question_turn))
                    if before is not None and built.trace_id:
                        _grade_io(s.store.upsert_observation, before.model_copy(update={
                            "trace_id": built.trace_id, "trace_status": built.trace_status}), created_at=s.now())
                    o = o.model_copy(update={"trace_id": built.trace_id, "trace_status": built.trace_status})
                traced.append(o)
            step = "grade.turn_evaluate"

            def regrade(answers: dict, t=t, traced=traced) -> list:
                again = _replace(t.ctx, grader=Replay(t.requests, answers))
                return grade_by_persona(t.question, traced, t.reference, again)

            # W63 leaves a timed-out worker running. Bind this turn before dispatching it.
            evaluate_turn = partial(
                evaluate_run,
                mlflow_run_id=run.get("mlflow_run_id"), experiment_id=trace_run.experiment_id,
                model_id=trace_run.model_id, questions=[t.question], observations=traced,
                scores=t.rows, llm_endpoint=config.llm_endpoint, requests=t.requests,
                judge=s.judge, regrade=regrade)
            evaluation = _evaluate_within_window(evaluate_turn)
            t.rows = list(evaluation.scores)
            errors += list(evaluation.errors)
        except execution_limits.ExecutionStopped:
            raise
        except Exception as exc:  # noqa: BLE001 -- MLflow or its transport: contained, named by class, never raised
            _check_grade_time()
            errors.append(f"{step}: {type(exc).__name__}")
    _record_mlflow_errors(run_id, list(dict.fromkeys(errors)), s)
    turn_rows = graded.turn_rows()
    verdicts = []
    for q_id, (q, sessions) in graded.sessions.items():
        mine = [r for r in turn_rows if r.question_id == q_id]
        verdicts.extend(conversation_verdicts(q, mine, sessions, run_id=run_id))
    _grade_io(s.store.upsert_scores,
              [r for r in turn_rows if any(r.question_id == t.conversation.id for t in judging)] + verdicts)
    return verdicts


def _map_the_run(run_id: str, questions: list[Question], s: Services, tags=None) -> None:
    """uc 1.38: the run's map, built from the observations as the reading stored them
    (their path and missing sources) and the run scope's domains, upserted for scope run, so a re-grade overwrites
    it. One containment boundary like grade's calibration: a failure never fails grade; it is recorded in
    mlflow_errors as its step and exception class, and no snapshot is written. api 1.78: ``questions`` are the graded
    ones (a benchmark question with its stored item's holdout), and ``tags`` is the reader the source checks read, so
    the certified and deprecated marks come from the run's one tag read, never a second."""
    from genie_one_eval.map import graph

    try:
        domains = graph.scope_domains(s.store, run_id)
        # CV1 (item C): a conversation's turns are the map's observations too, each with the path it observed
        from genie_one_eval.map.path import with_events

        observations = [*s.store.observations(run_id),
                        *(with_events(o, s.lineage) for o in s.store.scripted_turns(run_id))]
        titles = graph.run_asset_titles(s.store, run_id)  # api 1.95: names
        built = graph.build_run_map(run_id, questions, observations, domains, now=s.now(), tags=tags, titles=titles)
        s.store.upsert_map_snapshot(graph.snapshot_row(built, s.now()))
    except Exception as exc:  # noqa: BLE001 -- the map never fails grade
        _record_mlflow_errors(run_id, [f"grade.map: {type(exc).__name__}"], s)
        return
    # F-162 (uc 1.49): the estate map beside it, for a run with a scope; its own boundary, so a failure keeps the run map.
    try:
        assets = graph.scope_assets(s.store, run_id)
        if assets is not None:
            estate = graph.build_estate_map(run_id, questions, observations, domains, assets, now=s.now(), tags=tags,
                                            titles=titles)
            s.store.upsert_map_snapshot(graph.snapshot_row(estate, s.now()))
    except Exception as exc:  # noqa: BLE001 -- the estate map never fails grade
        _record_mlflow_errors(run_id, [f"grade.map_estate: {type(exc).__name__}"], s)



def firewall_corpus(questions: list[Question], stored: list, graded: list, references: dict):
    """The leakage firewall's corpus, built here and nowhere else in grade (W-08 review r1 #2b):
    every question of the run, and the union of every sample grade has seen. ``stored`` are the
    observations as saved (every retained result, a hand-off's included); ``graded`` are grade's
    copies, where ``_rehashed`` drops a stale hand-off result or a result whose fetch came back
    incomplete, and replaces a result with the one fetched again. A sample dropped or replaced on
    one side is still on the other, so no sample leaves the protection. From F-049 it is
    ``recommend/corpus.build_corpus``'s (the one list); one that can't be built is returned as its
    ``CorpusUnavailable``, which refuses every text of the run, never a narrower corpus."""
    from genie_one_eval.recommend.corpus import CorpusUnavailable, build_corpus

    try:
        return build_corpus(questions, [*stored, *graded], references)
    except CorpusUnavailable as no:
        return no
    except Exception:  # noqa: BLE001 -- a read that failed while building it: fail closed
        return CorpusUnavailable("read_failed")


def _draft_trace(trace_run, llm_endpoint: str | None, drafter=None):
    """recommend's ``trace`` for one run: each draft attempt as one ``draft_trace``
    (``tracing/draft.trace_draft``, which never raises), or None with no MLflow for the run. The draft prompt's
    registry status is the drafter's last draft's, when it has one."""
    if trace_run is None or not trace_run.experiment_id:
        return None
    from genie_one_eval.tracing.draft import trace_draft

    def trace(**kw) -> None:  # read at each attempt: the drafter's last draft is the one this trace records
        trace_draft(run_id=trace_run.run_id, scope=trace_run.scope, experiment_id=trace_run.experiment_id,
                    grader_model=llm_endpoint, source_run=trace_run.source_run, model_id=trace_run.model_id,
                    prompt_registry=drafter.registry if drafter is not None else None, **kw)

    return trace


def _persona_action_groups(run: dict, observations: list[Observation], ctx: SlotContext) -> dict[tuple[str, str], str]:
    """An access suggestion needs the group recorded at start *and* the same identity on every
    attempt of that question. A later change to a persona cannot redirect a prior run's advice."""
    if not ctx.persona_access:
        return {}
    try:
        groups = _asking_groups(run)
    except (AttributeError, KeyError, TypeError, ValueError):
        return {}
    by_name = {g.group_name: g.group_id for g in groups}
    if len(by_name) != len(groups) or len(set(by_name.values())) != len(groups):
        return {}  # the run doesn't give an unambiguous name and ID
    asked: dict[tuple[str, str], set] = {}
    for obs in observations:
        if obs.persona and obs.persona != BASE_PERSONA:
            asked.setdefault((obs.question_id, obs.persona), set()).add((obs.run_id, obs.run_as, obs.identity))
    verified = {}
    for (qid, persona), attempts in asked.items():
        access = ctx.persona_access.get(persona)
        if access and access.role_group in by_name:
            name = access.role_group
            if attempts == {(ctx.run_id, name, by_name[name])}:
                verified[qid, persona] = name
    return verified


def _complete_asks(run: dict, observations: list[Observation], planned_repeats: int | None) -> set[tuple[str, str]]:
    """Allow advice only for the exact run-start plan, per question and asker.

    A missing repeat can be absent from both observations and scores. Neither the number
    of visible judgments nor the overall run status proves this particular group is complete.
    """
    repeats = run.get("repeats")
    if not isinstance(repeats, int) or isinstance(repeats, bool) or repeats < 1:
        return set()
    if planned_repeats is not None and repeats != planned_repeats:
        return set()
    attempts: dict[tuple[str, str], list[Observation]] = {}
    for o in observations:
        attempts.setdefault((o.question_id, o.persona or BASE_PERSONA), []).append(o)
    return {
        key for key, group in attempts.items()
        if len(group) == repeats
        and all(o.run_id == run.get("run_id") and not o.turn and o.status == "completed" for o in group)
        and sorted(o.repeat for o in group) == list(range(1, repeats + 1))
    }


def _read_the_run(all_questions: list[Question], graded: list[Question], joined: list, observations: list,
                  scores: list, ctx: SlotContext, s: Services, trace_run=None, *, planned_repeats: int | None = None) -> None:
    """The run's reading, after its scores are written: one diagnosis
    per placed miss, each observation's path and missing sources, and one recommendation per
    diagnosis that passed the leakage firewall (or a ``recommendation`` / ``leakage`` score).

    Written in grade, where the references are already read: the firewall's corpus and a
    Benchmark fix's evidence need their rows. The diagnoses, the recommendations and the
    ``recommendation`` scores are each replaced for the run in one statement, so a
    re-grade's reading is exactly what it produced: a miss that turned into a pass leaves nothing."""
    from genie_one_eval.attribution.rules import diagnose_run
    from genie_one_eval.map.path import with_events, with_missing
    from genie_one_eval.recommend import recommend
    from genie_one_eval.rules.contamination import excluded_questions

    pinned = {q.id: q for q in all_questions}
    diagnoses, unplaced = diagnose_run(graded, scores, observations, ctx, pinned=pinned)
    s.store.replace_diagnoses(ctx.run_id, diagnoses)  # The run's set, replaced
    if unplaced:
        log.info("%d questions have no diagnosis: %s", len(unplaced), sorted(set(unplaced.values())))
    # Each stored observation, the joined one or the error grade saved when a result fetch failed (that
    # save must stand), never grade's re-hashed copy otherwise, gets the path the checks read (built in the
    # first pass, so lineage is read once) and its missing sources, now the diagnoses are known.
    by_id = {q.id: q for q in graded}
    diagnosis_of = {(d.question_id, d.persona or "base"): d for d in diagnoses}  # uc 1.41: per persona
    graded_obs = {(o.question_id, o.repeat, o.persona or "base"): o for o in observations}
    for o in joined:
        q = by_id.get(o.question_id)
        if q is None:
            continue
        g = graded_obs.get((o.question_id, o.repeat, o.persona or "base"))
        base = g if g is not None and g.status == "error" and o.status != "error" else o
        read = g if g is not None and g.path is not None else with_events(base, s.lineage)
        built = with_missing(base.model_copy(update={"path": read.path, "path_reasons": read.path_reasons}), q,
                             diagnosis_of.get((o.question_id, o.persona or "base")))
        if built != base:
            s.store.upsert_observation(built, created_at=s.now())
    corpus = firewall_corpus(all_questions, joined, observations, ctx.references)
    owners = s.owners
    if owners is not None:
        # A domain's owners as this run's scope version recorded them; nothing guessed when absent.
        from genie_one_eval.recommend.owners import StoredDomainOwners

        owners = _replace(owners, domain_owners=StoredDomainOwners(_scope_domains(ctx.run_id, s)))
    owner = owners.owner_ref if owners is not None else None
    from genie_one_eval.recommend.artifact import LeverContext

    levers = LeverContext(metadata=s.metadata, domains=s.domains, eval_principal=s.eval_principal,
                          questions=pinned,
                          asking_groups={p: r.role_group for p, r in _persona_registry(ctx.run_id, s).items()})  # ADR-118
    # The key wrong verdicts of a generated run, read from the scores already written (no model
    # call); each becomes its item's generated_benchmark_fix evidence, which the next generate retires from.
    from genie_one_eval.scorers.reference_wrong import generated_fix_evidence, key_verdicts

    run = s.store.get_run(ctx.run_id) or {}
    base_scores = [row for row in scores if (row.persona or "base") == "base"]
    fixes: dict[str, dict] = {}
    if run.get("benchmark_version") is not None:
        fixes = generated_fix_evidence(key_verdicts(base_scores, all_questions), scope_id=run.get("scope_id"),
                                       scope_version=int(run["scope_version"]),
                                       benchmark_version=int(run["benchmark_version"]))
    # uc 1.41, amended by ADR-120 P6: a persona's access diagnoses (grant, revoke) are recommended, one per
    # asking group and asset; its other categories stay out, so a persona's miss proposes no change to the agent.
    from genie_one_eval.recommend import recommendable

    # Retain every diagnosis and every question in the leakage corpus. Only clean evidence
    # can choose a change or supply a generated benchmark's next-version retirement.
    excluded, _ = excluded_questions(run)
    complete = _complete_asks(run, observations, planned_repeats)
    eligible = [d for d in diagnoses if d.run_id == ctx.run_id and d.question_id not in excluded
                and (d.question_id, d.persona or BASE_PERSONA) in complete]
    base_diagnoses = recommendable(eligible, levers.asking_groups,
                                  asked_as=_persona_action_groups(run, observations, ctx))
    base_observations = [o for o in observations if (o.persona or "base") == "base"]
    rec_errors: list[str] = []  # A recommendation that can't be built is recorded by class and the grade goes on
    recommendations, refused = recommend(base_diagnoses, all_questions, base_observations, base_scores, ctx.references,
                                         owner=owner, corpus=corpus, lever_context=levers, drafter=s.drafter,
                                         trace=_draft_trace(trace_run, ctx.llm_endpoint, s.drafter),
                                         generated_fixes=fixes, errors=rec_errors)
    if rec_errors:
        _record_mlflow_errors(ctx.run_id, list(dict.fromkeys(rec_errors)), s)
    # Freeze before any external change, using only the evidence already read for this grade.
    from genie_one_eval.verify.direct_effect import with_predictions

    recommendations = with_predictions(recommendations, run, all_questions, base_scores, base_observations)
    s.store.replace_recommendations(ctx.run_id, recommendations)
    s.store.replace_recommendation_scores(ctx.run_id, refused)  # written even when empty


def _joined(observations: list, s: Services, *, run_id: str) -> list:
    """The run's observations with hand-offs read (before any row check sees them)
    and the system tables joined (a re-run fills what was pending). Each changed
    observation is saved, so the next grade starts from it. Observation 1.32: then the asking group's earlier
    runs' pending joins are completed (_complete_earlier_joins)."""
    from genie_one_eval.tracing.handoff import attach_handoffs, still_unread

    def read(given: list) -> tuple[list, bool]:
        reader, others = s.conversations, []
        if reader is not None:
            try:
                others = _other_runs(run_id, s)
            except Exception:  # another run can't be ruled out: nothing is claimed now, the next grade reads again
                log.warning("the evaluation identity's other runs unread; hand-offs left for the next grade", exc_info=True)
                reader = None
        return attach_handoffs(given, reader, other_runs=others), reader is not None

    out, readable = read(observations)
    # HANDOFF-REREAD: a hand-off still unread may be one Genie Agent is still writing;
    # wait briefly and read again, recording each wait on what was unread at it.
    for wait in REREAD_WAITS_S:
        unread = [i for i, o in enumerate(out) if still_unread(o)]
        if not (readable and unread):
            break
        wait = _grade_pause(s, wait)
        for i in unread:
            out[i] = out[i].model_copy(update={"handoff_waits_s": [*(out[i].handoff_waits_s or []), wait]})
        out, readable = read(out)
    if readable:  # W75 (uc): what this grade's hand-off reads found, per agent, for Setup's row
        _record_handoff_access(run_id, out, s)
    _record_trace_table(run_id, s)  # TS-1 (uc 1.74): the trace table this grade read, or None when off
    from genie_one_eval.tracing.unified_trace import SeenSpans

    seen = SeenSpans(s.trace_reader) if s.trace_reader is not None else None  # L2c: what the trace read saw
    out = _fill_joins(out, s, seen)
    if seen is not None:
        _record_trace_arrival(run_id, seen, s)
    for before, after in zip(observations, out):
        if after != before:
            s.store.upsert_observation(after, created_at=s.now())
    _complete_earlier_joins(run_id, s)
    return out


def _fill_joins(observations: list, s: Services, trace_reader=None) -> list:
    """The system tables' join (fill_gateway), then the trace table's (fill_trace; observation 1.30, the primary source
    of the turn and its tool calls, off unless set; 1.32, TT-1: a joined trace establishes the calls). One fill, for a
    run's own observations and for an earlier run's pending ones. No known principal: "" matches no requester, so the
    window fallback attaches nothing."""
    from genie_one_eval.tracing.gateway_join import fill_gateway
    from genie_one_eval.tracing.unified_trace import fill_trace

    out = fill_gateway(observations, s.system_tables, eval_identity=s.eval_principal or "")
    reader = trace_reader if trace_reader is not None else s.trace_reader  # L2c: a grade passes the reader that records
    return fill_trace(out, reader, eval_identity=s.eval_principal or "", now=s.now())


# Observation 1.32 (option a): a run's grade also completes the still-pending joins of the same asking group's
# earlier runs, since nothing else re-runs their grade. Bounded so a grade's reads stay small: the earlier runs that
# started within EARLIER_JOIN_DAYS before this run (the system tables ingest within hours, and the trace table
# within its hour; a week covers a gap between runs, a weekend included), the newest EARLIER_JOIN_RUNS of them (each is
# up to three system-table reads and one trace read).
EARLIER_JOIN_DAYS = 7
EARLIER_JOIN_RUNS = 5


def _aware(value) -> datetime | None:
    """A run row's time as an aware datetime (the store returns it as a time or as ISO text); None when unknown."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return value if isinstance(value, datetime) and value.tzinfo is not None else None


def _join_pending(obs) -> bool:
    """Whether an observation's join may still fill: its system-table join pending (or never made), or its trace's."""
    gateway_pending = obs.gateway is None or obs.gateway.join_status == "pending"
    return gateway_pending or (obs.trace is not None and obs.trace.join_status == "pending")


def _complete_earlier_joins(run_id: str, s: Services) -> None:
    """Fill the pending observations of the asking group's earlier runs (the bound above) through ``_fill_joins`` and
    upsert only what changed. Only the join's fields change, and their run's scores
    keep what its own grade decided: a score is its grade's reading, and right_tool's tool_calls_unobserved already
    says the calls weren't observed then. A failure here is logged and never fails this run's grade; the next grade
    tries again."""
    if s.system_tables is None and s.trace_reader is None:
        return
    from datetime import timedelta

    try:
        run = s.store.get_run(run_id) or {}
        start = _aware(run.get("started_at"))
        if start is None:
            return
        since = start - timedelta(days=EARLIER_JOIN_DAYS)
        earlier = [(at, r) for r in s.store.runs_sharing_asker(run)
                   if (at := _aware(r.get("started_at"))) is not None and since <= at < start]
        for _, row in sorted(earlier, key=lambda p: p[0], reverse=True)[:EARLIER_JOIN_RUNS]:
            pending = [o for o in s.store.observations(row["run_id"]) if _join_pending(o)]
            if not pending:
                continue
            for before, after in zip(pending, _fill_joins(pending, s)):
                if after != before:
                    s.store.upsert_observation(after, created_at=s.now())
    except Exception:  # noqa: BLE001 - the earlier runs' joins never fail this run's grade
        log.warning("an earlier run's pending joins weren't completed; the next grade tries again", exc_info=True)


def _other_runs(run_id: str, s: Services) -> list:
    """Every other run that asked as the run's own kind, and for a group run as one of its asking groups (ID-5
    item 5): its agent conversations are listed with this run's (ADR-011 amendment). A start or finish that isn't a time
    is unknown."""
    from genie_one_eval.tracing.handoff import RunWindow

    def at(value):
        return value if isinstance(value, datetime) and value.tzinfo is not None else None

    run = s.store.get_run(run_id) or {}
    return [RunWindow(at(r.get("started_at")), at(r.get("finished_at")))
            for r in s.store.runs_sharing_asker(run) if r.get("run_id") != run_id]


def _baseline(run_id: str, s: Services):
    """The freshness baseline, or None for a first run (``no_baseline``)."""
    from genie_one_eval.scorers.freshness import baseline_from

    earlier = s.store.baseline_run(run_id)
    return baseline_from(earlier, [r for r in s.store.scores(earlier["run_id"])
                                   if (r.get("persona") or "base") == "base"]) if earlier else None


def _rehashed(obs, q: Question, reference: ReferenceResult | None, s: Services):
    """The observation with any large result the ask couldn't hash by the reference's spec
    (the reference failed then) fetched again and hashed with it, so rounding to the
    reference's scale decides at any row count.

    A hand-off item is never fetched: the MCP target can't fetch it again, and a hash made without
    the reference's spec can't tell rounding from a real difference. Fail closed: such an item, or
    one whose fetch comes back with no complete result, has no result for the row check (only an
    independent match on another item passes; otherwise not evaluable), never ``rows_differ``."""
    if obs.status == "error":
        return obs
    handoff_items = {i.item_id for i in obs.query_items if i.source == "handoff"}
    stale = {r.item_id for r in obs.result if r.item_id in handoff_items and needs_rehash(r, reference, q.order_sensitive)}
    if stale:
        log.warning("a large hand-off result can't be re-hashed; it is left out of the row check")
        obs = obs.model_copy(update={"result": [r for r in obs.result if r.item_id not in stale]})
    if s.target is None or not (obs.conversation_id and obs.response_id):
        return obs
    results, changed = [], False
    for r in obs.result:
        if r.item_id not in handoff_items and needs_rehash(r, reference, q.order_sensitive):
            fetched = s.target.fetch_result(
                conversation_id=obs.conversation_id,
                response_id=obs.response_id,
                item_id=r.item_id,
                identity=obs.identity,
                run_id=obs.run_id,
                question_id=obs.question_id,
                repeat=obs.repeat,
                order_sensitive=q.order_sensitive,
                spec=reference_spec(reference.columns, reference.rows),
            )
            if isinstance(fetched, ObservationError):
                # The N1 rule at grade: the fetch error fails the repeat, the evidence stays, and
                # the error observation is saved so publish counts it.
                failed = obs.model_copy(update={"status": "error", "error": fetched})
                s.store.upsert_observation(failed, created_at=s.now())
                return failed
            changed = True
            if fetched is None:
                continue  # no complete result now: its old hash can't tell rounding from a difference
            r = fetched
        results.append(r)
    return obs.model_copy(update={"result": results}) if changed else obs


@dataclass(frozen=True)
class _Results:
    run: dict
    questions: list
    observations: list
    scripted_turns: list
    scores: list
    diagnoses: list
    status: str
    error: str | None


def _read_results(run_id: str, config: RunConfig, s: Services, run: dict) -> _Results:
    questions = s.store.questions(run_id)
    expected = len(questions) * config.repeats
    observations = s.store.observations(run_id)
    scripted_turns = s.store.scripted_turns(run_id)
    # CV1 (problem A): a conversation's repeat is judged by its turns, one unit with its plain asks (rules/asks.py).
    units = ask_units(observations, scripted_turns)
    answered, errored_count = tally(units)
    if answered == 0:
        status, error = RunStatus.FAILED, f"ask: all {expected} repeats errored"
    elif errored_count or len(units) < expected:
        status, error = RunStatus.PARTIAL, None
    else:
        status, error = RunStatus.SUCCEEDED, None
    # A run whose MCP route's guardrail refused repeats, and which didn't switch to the API, names the guardrail
    # and its owner in its error. A run that switched carries the switch in its record (runs.config_json.target).
    record = TargetRecord.from_doc(_recorded_config(run_id, s).get("target"))
    if record.switched_to is None and any(refuses(o) for o in observations):
        error = f"ask: {refused_words()}"
    return _Results(
        run=run, questions=questions, observations=observations, scripted_turns=scripted_turns,
        scores=s.store.scores(run_id), diagnoses=s.store.diagnoses(run_id), status=status, error=error,
    )


def _plan_publication(
    run_id: str, s: Services, results: _Results, *, published_at: datetime, replay: bool = False,
) -> tuple[PublishedRun, list[dict], list[dict], list[dict]]:
    """Compute the sealed decision without staging, billing or writing any outputs."""
    from genie_one_eval.rules.publication_proofs import verification_payload
    from genie_one_eval.rules.published_results import (
        bind_verifications,
        build_publication,
    )
    from genie_one_eval.store.ddl import RECOMMENDATIONS
    from genie_one_eval.verify import publish as verify

    run = results.run
    scores = results.scores
    if any(q.get("kind") == "conversation" for q in results.questions):
        scores = [*scores, *s.store.turn_scores(run_id)]
    observations = [*results.observations, *results.scripted_turns]
    # Keep the same stored bytes for the publication proof and the report.
    proposals = s.store.select(RECOMMENDATIONS, run_id=run_id)
    published = build_publication(
        run={**run, "run_id": run_id}, questions=results.questions, scores=scores,
        observations=observations, diagnoses=results.diagnoses, recommendations=proposals,
        published_at=published_at, status=results.status,
    )
    if replay:
        # A delivery retry is not another retest. Retain the original proof times.
        rows = []
        proofs = verification_payload(json.loads(run["publication_meta_json"])["verification_proofs"],
                                      run_id, run["publication_id"])
    else:
        rows, proofs = verify.plan_verifications(
            run_id, s, results.status, published=published,
            candidate_inputs=(results.questions, results.scores, observations),
        )
    if proofs:
        published = bind_verifications(published, proofs)
    return published, proposals, rows, proofs


def _publish(
    run_id: str,
    config: RunConfig,
    s: Services,
    *,
    prior_run: dict,
    supersede_prior: str | None = None,
) -> None:
    from genie_one_eval.store.publication import PublicationError

    run = s.store.get_run(run_id) or {}
    if prior_run.get("publication_required_version") != run.get("publication_required_version"):
        if run and run.get("publication_required_version") is None and prior_run.get("publication_id") is None:
            # Keep an interrupted first publish unavailable on the next read, never legacy.
            s.store.update_run(run_id, publication_required_version=prior_run["publication_required_version"])
        raise PublicationError("publication_marker_changed")
    _finish(run_id, config, s, _read_results(run_id, config, s, run),
            prior_run=prior_run, supersede_prior=supersede_prior)


def _finish(
    run_id: str,
    config: RunConfig,
    s: Services,
    results: _Results,
    *,
    prior_run: dict,
    supersede_prior: str | None = None,
) -> None:
    """The run's cost and its Markdown report, then one write of ``cost_json`` with the
    status. The count is final (F-041 review r1 P1-1): after billing, count the remaining verification
    and commit statements ahead so the report and ``cost_json`` carry the same value. A report that
    can't be written fails publish before that write (A-38), so a repair keeps the phase's counts."""
    from genie_one_eval.report import cost as costs
    from genie_one_eval.report import markdown
    from genie_one_eval.rules import answer as answer_rule
    from genie_one_eval.rules.publication_proofs import report_digest
    from genie_one_eval.store.publication import (
        PublicationError,
        check_publication_schema_compatibility,
        commit_publication,
        measure_revisions,
        publication_pending,
        stage_and_verify_publication,
        staged_revision,
        verify_outputs,
    )
    from genie_one_eval.store.writer import MERGE_BATCH
    from genie_one_eval.verify import publish as verify

    run, status, error = results.run, results.status, results.error
    question_rows, observations = results.questions, results.observations
    questions = [r["question_id"] for r in question_rows]
    # uc 1.41: the report's figures are the base asks'; a persona's rows are read by their own readers
    scores = [r for r in results.scores if (r.get("persona") or "base") == "base"]
    must_publish = run.get("publication_required_version") is not None
    recommendations = [] if must_publish else s.store.recommendations(run_id)
    diagnoses = [d for d in results.diagnoses if (d.persona or "base") == "base"]
    scope_name = _scope_name(run_id, s)  # Read with the others, before the count is taken
    finished_at = s.now()  # the Genie window's end and the run's finished_at, even on repair

    # The first prepare owns the decision. A flag change cannot backfill an
    # unmarked run or downgrade a marked run, including on publish-only repair.
    published: PublishedRun | None = None
    proposal_records: list[dict] | None = None
    publication_commit: dict = {}
    verification_rows: list[dict] = []
    proofs: list[dict] = []
    baselines: dict[str, str] = {}
    prior_batches: set[str] = set()
    if must_publish:
        check_publication_schema_compatibility(s.store)
        # V2 hashes verified_at. Rebuild with the original clock and require the exact same sealed ID.
        resume = None
        if prior_run.get("phase") == "publish":
            resume = staged_revision(s.store, run_id, prior=prior_run)
            if resume:
                supersede_prior = prior_run.get("publication_id")
        if supersede_prior is not None:
            # An explicit regrade can have older immutable batches. No other
            # new batch may appear while we build and stage this replacement.
            prior_batches = measure_revisions(s.store, run_id)
        published, proposal_records, verification_rows, proofs = _plan_publication(
            run_id, s, results, published_at=resume[1] if resume else finished_at,
            replay=run.get("publication_id") is not None and supersede_prior is None,
        )
        if resume and published.publication_id != resume[0]:
            raise PublicationError("staged_publication_changed")
        # No verification or report write until the final revision has staged whole.
        publication_commit = stage_and_verify_publication(
            s.store, published, supersede_publication_id=supersede_prior,
        )
        if run.get("publication_id") == published.publication_id:
            verify_outputs(s.store, run_id, publication_commit, proofs)
            if supersede_prior == published.publication_id and publication_pending(
                s.store, published, expected_publication_id=supersede_prior, prior_batches=prior_batches,
            ):
                # Only a regrade opened the phase. Close it against the same ID;
                # the original report, cost, finish time and proofs stay sealed.
                commit_publication(s.store, run_id, publication_commit, expected_publication_id=supersede_prior,
                                   status=status, error=error)
            return
        baselines = {pin["before_run_id"]: pin["before_publication_id"] for pin in proofs}
    else:
        verify.verify(run_id, s, status)  # before taking the count (AC-WI-UX2-19.3 to 19.6)

    counter = s.statements
    recorded: list[int] = []

    def publish_statements() -> int:
        # A peek, not a take: if the report can't be written, the phase's accounting still has them.
        remaining = 1  # final run update
        if must_publish:
            remaining += 4  # staged batches, target, exact verdict set (including empty), commit read-back
        if verification_rows:
            remaining += len(baselines) + len(range(0, len(verification_rows), MERGE_BATCH))
        recorded.append(counter.count + remaining if counter is not None else 0)
        return recorded[0]

    calls = s.model_calls.counts.copy() if s.model_calls is not None else {}
    tokens = dict(s.model_calls.tokens) if s.model_calls is not None else {}
    cost = costs.run_cost(run={**run, "run_id": run_id}, questions=len(questions), repeats=config.repeats, calls=calls,
                          billing=s.billing, statements=publish_statements, finished_at=finished_at,
                          asked_at=[o.asked_at for o in observations], other_runs=s.store.eval_sp_runs, tokens=tokens)
    text = markdown.render(run={**run, "run_id": run_id}, questions=questions, repeats=config.repeats,
                           observations=observations, scores=scores, diagnoses=diagnoses,
                           recommendations=recommendations, cost=cost,
                           answer_checks=answer_rule.checks_of(question_rows),
                           judge_trusted=True,  # JUDGE-1: no per-run calibration; a judge's verdict counts
                           scope_name=scope_name,
                           published=published, proposal_records=proposal_records)
    if published is not None and not publication_pending(
        s.store, published, expected_publication_id=supersede_prior, prior_batches=prior_batches,
    ):
        winner = s.store.get_run(run_id) or {}
        if winner.get("publication_id") != published.publication_id:
            raise PublicationError("publication_target_changed")
        verify_outputs(s.store, run_id, winner, proofs)
        return
    if published is not None:
        meta = json.loads(publication_commit["publication_meta_json"])
        meta.update(output_version=1, report_sha256=report_digest(text.encode()))
        publication_commit["publication_meta_json"] = json.dumps(meta, sort_keys=True)
        markdown.write(s.store, run_id, text, meta)
        if verification_rows:
            for before_id, revision in baselines.items():
                before = s.store.get_run(before_id) or {}
                if (before.get("status") not in verify.READY or before.get("publication_id") != revision
                        or before.get("publication_required_version") != published.schema_version):
                    raise PublicationError("verification_baseline_changed")
            s.store.stage_verifications([dict(r, publication_id=published.publication_id) for r in verification_rows])
        verify_outputs(s.store, run_id, publication_commit, proofs)
        commit_publication(
            s.store,
            run_id,
            publication_commit,
            expected_publication_id=supersede_prior,
            cost_json=json.dumps(cost, sort_keys=True),
            status=status,
            error=error,
            finished_at=finished_at,
        )
    else:
        markdown.write(s.store, run_id, text)
        s.store.update_run(
            run_id,
            cost_json=json.dumps(cost, sort_keys=True),
            status=status,
            error=error,
            finished_at=finished_at,
        )
    # Written: what the counts held is in cost_json now, and nothing is added after.
    _taken_calls(s)
    _taken_tokens(s)
    if counter is not None and (taken := counter.take()) != recorded[0]:
        log.warning("publish ran %d statements, %d counted: the count is off", taken, recorded[0])


_PHASES = {"prepare": _prepare, "ask": _ask_as_groups, "grade": _grade, "publish": _publish}
