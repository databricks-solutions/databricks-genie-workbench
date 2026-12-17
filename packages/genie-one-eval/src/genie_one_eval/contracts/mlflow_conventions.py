"""Every MLflow name the engine writes or reads (contract package/mlflow_conventions.yaml@1.5).

From 1.5 ``<scope>`` in every name and tag value here is the scope key ``<s>`` (``contracts.run.scope_key``).

The one module that spells them. Every other module imports its names from here:
``tests/unit/test_wi_m2_34_conventions.py`` compares each constant below with the contract, and
fails on a ``g1e.`` key, an ``mlflow.`` metadata key, or (in ``tracing/``) a span name written as
a literal anywhere else. A placeholder in angle brackets (``<agent_id>``) is filled by the helper
next to it, never by an f-string elsewhere.

MLflow's own metadata keys are written here as text, matching ``TraceMetadataKey`` in MLflow
3.11.1 (``TRACE_METADATA`` names the attribute; the test checks each against the install): this
module imports no MLflow, so ``contracts/`` stays free of it (the allowlist gives it no row).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Any

MLFLOW_VERSION = "3.17.2"

# --- run tags (contract: run.tags) -----------------------------------------------------------------
RUN_ID = "g1e.run_id"
SCOPE = "g1e.scope"
QUESTION_SET_VERSION = "g1e.question_set_version"
DATASET_ID = "g1e.dataset_id"
EVAL_IDENTITY = "g1e.eval_identity"
REPEATS = "g1e.repeats"
TARGET = "g1e.target"
CONTEXT_SNAPSHOT = "g1e.context_snapshot"
SCORER_VERSIONS = "g1e.scorer_versions"
GRADER_MODEL = "g1e.grader_model"
PROMPTS = "g1e.prompts"
MUST_NEVER_BREAK_VERSION = "g1e.must_never_break_version"  # 1.12: a retest's second pinned dataset
MUST_NEVER_BREAK_DATASET_ID = "g1e.must_never_break_dataset_id"
RUN_TAGS: tuple[str, ...] = (RUN_ID, SCOPE, QUESTION_SET_VERSION, DATASET_ID, EVAL_IDENTITY, REPEATS, TARGET,
                             CONTEXT_SNAPSHOT, SCORER_VERSIONS, GRADER_MODEL, PROMPTS,
                             MUST_NEVER_BREAK_VERSION, MUST_NEVER_BREAK_DATASET_ID)
RUN_NAME = "g1e-<scope>-<run_id[:8]>"
# run.input: the pinned evaluation dataset, logged by scorers/run.py with this call and context
RUN_INPUT_CALL = "log_input"
RUN_INPUT_CONTEXT = "evaluation"


def run_name(scope: str, run_id: str) -> str:
    return RUN_NAME.replace("<scope>", scope).replace("<run_id[:8]>", run_id[:8])


# --- experiment.trace_location ------------------------------------
# Every experiment the app or the jobs create is bound to UnityCatalog(<catalog>, <control schema>, TRACE_TABLE_PREFIX),
# so all share one table set: MLflow makes TRACE_TABLES from the prefix (spans is the trace table).
TRACE_TABLE_PREFIX = "g1e_trace"
TRACE_TABLES: tuple[str, ...] = tuple(f"{TRACE_TABLE_PREFIX}_otel_{kind}"
                                      for kind in ("spans", "logs", "metrics", "annotations"))
FRESH_NAMES = 6  # <key>, then <key>.2 to <key>.6 (experiment.trace_location.names; experiment.key)
# MLflow's own setting: the SQL warehouse it provisions UC trace tables and reads UC traces through.
TRACING_WAREHOUSE_SETTING = "MLFLOW_TRACING_SQL_WAREHOUSE_ID"
# Grade's trace sync, once per run, in total: every rebuilt trace is polled until it holds its observation's
# evidence, up to this many seconds. Unity Catalog span ingestion lags up to a minute (the B28i note), and the
# read-back budget of 0.5 s and 1.0 s reads before the spans land (dev run 14, 12534fe6 at da662c149: every part of every
# rebuilt trace differed, empty on read-back). A trace still missing its spans at the end is unlinked (not_landed).
GRADE_SYNC_BUDGET_S = 90.0
# The one evaluate call in grade is bounded in total (dev run 17, 55a99984: every scorer timed out
# after MLflow's 300 s default, the grade ran 2 h 3 min to TIMEDOUT and publish never ran). Past this, the call is
# abandoned and recorded as grade.evaluate: TimeoutError; the scorer timeout itself is unchanged. Half the grade task's
# 2-hour timeout, so the run still finishes and publishes.
EVALUATE_BUDGET_S = 1800.0
# W63 root cause: before mlflow.genai.evaluate, grade warms the lazy imports MLflow's own harness warms, on
# the main thread (mlflow.genai.evaluation.harness _warmup_databricks_sdk; mlflow.telemetry.client
# _DATABRICKS_SDK_WARM_UP_MODULES). Without it, a judge thread's registry lookup and the scorers' telemetry imports invert the
# import-hook and import locks, and about 15 threads deadlock.
WARM_UP_MODULES: tuple[str, ...] = ("databricks.sdk", "mlflow.genai.scorers.job", "mlflow.utils.databricks_utils",
                                    "mlflow.server.jobs.utils")
# Each judge call is bounded in this process. Not sent in the body: judges.sampling.request_bounds stays empty.
JUDGE_CALL_BUDGET_S = 120.0


# --- targets (contract: targets) -------------------------------------------------------------------
GENIE_ONE_MCP = "genie_one_mcp"
GENIE_ONE_API = "genie_one_api"  # 1.50: the API ask (the 5.2 persona path); a live trace records which was used
TARGETS: tuple[str, ...] = (GENIE_ONE_MCP, GENIE_ONE_API)

# --- trace tags and metadata (contract: trace) -------------------------------------------------------
QUESTION_ID = "g1e.question_id"
REPEAT = "g1e.repeat"
PERSONA = "g1e.persona"
SET_KIND = "g1e.set_kind"
AGENT_TAG = "g1e.agent.<agent_id>"
STATUS = "g1e.status"
OBSERVATION_SCHEMA_VERSION = "g1e.observation_schema_version"
TRACE_TAGS: tuple[str, ...] = (RUN_ID, QUESTION_ID, REPEAT, SCOPE, PERSONA, SET_KIND, TARGET, AGENT_TAG, STATUS,
                               OBSERVATION_SCHEMA_VERSION)


def agent_tag(agent_id: str) -> str:
    """One tag per Genie Agent: ``g1e.agent.<agent_id>`` (32 hex, lower case), value ``"true"``."""
    return AGENT_TAG.replace("<agent_id>", agent_id.lower())


AGENT_TAG_VALUE = "true"

MODEL_ID = "mlflow.modelId"
SOURCE_RUN = "mlflow.sourceRun"
TRACE_USER = "mlflow.trace.user"
# trace metadata; set by a Chat 3 live ask (the chat session, TraceRun.session) and by a scripted conversation's live turn
# trace (the simulated session's ID, 1.50); an observation trace sets none
TRACE_SESSION = "mlflow.trace.session"
# key -> the TraceMetadataKey attribute that holds it in MLflow 3.11.1
TRACE_METADATA: dict[str, str] = {MODEL_ID: "MODEL_ID", SOURCE_RUN: "SOURCE_RUN", TRACE_USER: "TRACE_USER",
                                  TRACE_SESSION: "TRACE_SESSION"}

# --- spans (contract: trace.spans, trace.document) ----------------------------------------------------
SPAN_ROOT = "genie_one.ask"
SPAN_POLL = "poll.<poll_index>"
SPAN_CITATIONS = "citations"
SPAN_HANDOFF = "handoff"
SPAN_SQL = "sql.<item_id>"
SPAN_TURN = "genie_one.turn"  # 1.29: Genie One's turn, carrying the tools it can call (mlflow.chat.tools)
SPAN_TOOL = "<tool>"  # 1.29: one per tool Genie One called on its own, named for the MCP tool
# span name -> SpanType member name, in the contract's order (1.29: poll and sql are steps, CHAIN, not TOOL)
SPANS: dict[str, str] = {SPAN_ROOT: "CHAIN", SPAN_POLL: "CHAIN", SPAN_CITATIONS: "RETRIEVER", SPAN_HANDOFF: "AGENT",
                         SPAN_SQL: "CHAIN", SPAN_TURN: "CHAT_MODEL", SPAN_TOOL: "TOOL"}
# MLflow's span attribute that lists the tools a CHAT_MODEL or LLM span can call (MLflow's
# SpanAttributeKey.CHAT_TOOLS in 3.17.2; read by genai/utils/trace_utils.py extract_available_tools_from_trace)
CHAT_TOOLS = "mlflow.chat.tools"
# the ``mlflow.``-prefixed attributes that are evidence, not MLflow's bookkeeping (tracing/build.py fingerprints)
EVIDENCE_ATTRIBUTES: tuple[str, ...] = (CHAT_TOOLS,)
# MLflow reads the tool a TOOL span ran from its inputs (trace_utils.py:197-203): inputs.call.tool_name
TOOL_CALL_KEY = "call"
TOOL_NAME_KEY = "tool_name"
TOOL_SEQ_ATTRIBUTE = "seq"  # the tool span's 1-based position in the observation's list, so order survives equal times
# 1.29: genie.turn's outputs.tool_calls, whether the tool spans are the calls made (observed) or not yet (partial, unknown)
TURN_TOOL_CALLS = "tool_calls"
TURN_TOOL_CALLS_STATES: tuple[str, ...] = ("observed", "partial", "unknown")
ROOT_ERROR_STATUSES: tuple[str, ...] = ("error", "failed")  # the root span's state is ERROR for these
DOC_URI = "doc_uri"  # the key MLflow's trace utilities read
DOC_KIND = "kind"
DOC_UPDATED_AT = "updated_at"
DOCUMENT_METADATA: tuple[str, ...] = (DOC_URI, DOC_KIND, DOC_UPDATED_AT)
# 1.30 (trace.document.result_row): the answer's result rows on the citations span, behind one setting, off
# unless it is exactly "true"; at most RESULT_ROWS_CAP rows per ask. The experiment's read must match the run's
# viewers before it is turned on for a shared experiment.
RESULT_ROWS_SETTING = "G1E_TRACE_RESULT_ROWS"
RESULT_ROWS_CAP = 20
DOC_KIND_RESULT_ROW = "query_result"
DOC_ITEM_ID = "item_id"


def poll_span(poll_index: int) -> str:
    return SPAN_POLL.replace("<poll_index>", str(poll_index))


def sql_span(item_id: str) -> str:
    return SPAN_SQL.replace("<item_id>", item_id)


# --- the AI drafter's trace (contract 1.1: draft_trace) ----------------------------
RECOMMENDATION_ID = "g1e.recommendation_id"
LEVER = "g1e.lever"
DRAFT_STATUS = "g1e.draft_status"
DRAFT_REASON = "g1e.draft_reason"
PROMPT = "g1e.prompt"  # <prompt_id>@<version>; also a Feedback metadata key
PROMPT_REGISTRY = "g1e.prompt_registry"
PROMPT_REGISTRY_REGISTERED = "registered"
PROMPT_REGISTRY_OFF = "off"
PROMPT_REGISTRY_STATUSES: tuple[str, ...] = (PROMPT_REGISTRY_REGISTERED, PROMPT_REGISTRY_OFF)
DRAFT_TRACE_TAGS: tuple[str, ...] = (RUN_ID, SCOPE, RECOMMENDATION_ID, LEVER, DRAFT_STATUS, DRAFT_REASON, PROMPT,
                                     PROMPT_REGISTRY, GRADER_MODEL)
DRAFT_TRACE_METADATA: tuple[str, ...] = (SOURCE_RUN, MODEL_ID)
SPAN_DRAFT = "recommend.draft"
SPAN_DRAFT_TEXT = "draft_text"
SPAN_GATE = "gate"
DRAFT_SPANS: dict[str, str] = {SPAN_DRAFT: "CHAIN", SPAN_DRAFT_TEXT: "CHAT_MODEL", SPAN_GATE: "GUARDRAIL"}

# --- assessments (contract: assessments) -------------------------------------------------------------
FEEDBACK_VALUES: tuple[str, ...] = ("pass", "fail", "not_evaluable", "uncalibrated")
FEEDBACK_SOURCE: dict[str, str] = {"exact": "CODE", "decision": "CODE", "ai": "LLM_JUDGE", "human": "HUMAN"}
CHECK_ID = "g1e.check_id"
SCORER_VERSION = "g1e.scorer_version"
EVALUATION_ID = "g1e.evaluation_id"
REASON = "g1e.reason"
PROMPT_HASH = "g1e.prompt_hash"
PROMPT_URI = "g1e.prompt_uri"  # 1.9: the registry version the judge read
VERDICT = "g1e.verdict"  # 1.9: the judge's answer; the Feedback value stays the row's outcome
PROBABILITY = "g1e.probability"
# assessments.human_verdict (1.26, Chat 3): a person's Right or Wrong on a live ask, an assessment with a HUMAN source,
# never a Feedback of the checks above (charter C3r); tracing/verdict.py writes it.
HUMAN_VERDICT_NAME = "g1e.human_verdict"
HUMAN_VERDICT_VALUES: tuple[str, ...] = ("right", "wrong")
# 1.44: assessments.human_verdict.acknowledged_for, how long a write MLflow acknowledged is
# laid over its read before that read alone counts (read_your_writes)
HUMAN_VERDICT_ACKNOWLEDGED_FOR_S = 900
# Feedback metadata key -> the grader kind it is only for (None: every Feedback)
FEEDBACK_METADATA: dict[str, str | None] = {CHECK_ID: None, SCORER_VERSION: None, EVALUATION_ID: None, REASON: None,
                                            GRADER_MODEL: "ai", PROMPT: "ai", PROMPT_HASH: "ai", PROMPT_URI: "ai",
                                            PROMPT_REGISTRY: "ai", VERDICT: "ai", PROBABILITY: "decision"}
# 1.32: expected_response, the correctness judge's (judges.correctness); not a question-set record's.
EXPECTATION_NAMES: tuple[str, ...] = ("expected_facts", "reference_sql", "expected_sources", "expected_route",
                                      "expected_response", "expected_tool_calls")  # 1.112: expected_tool_calls

# --- datasets, the LoggedModel, prompts (contract: datasets, logged_model, prompts) -------------------
DATASET_NAME = "<catalog>.genie_one_eval.dataset_<scope>[__v<sha8>][__must_never_break]"  # 1.4: a YAML version's
DATASET_INPUTS: tuple[str, ...] = ("question", "question_id")
DATASET_EXPECTATIONS: tuple[str, ...] = ("expected_facts", "reference_sql", "expected_sources", "expected_route")
DATASET_RECORD_TAGS: tuple[str, ...] = ("set_kind", "persona", "owner")
LOGGED_MODEL_KIND = "external"
LOGGED_MODEL_NAME = "g1e-<scope>"
LOGGED_MODEL_PARAMS: tuple[str, ...] = ("context_hash", "asset_count", "page_count", "agent_count")
FIRST_RUN_ID = "g1e.first_run_id"
LOGGED_MODEL_TAGS: tuple[str, ...] = (SCOPE, FIRST_RUN_ID)
PROMPT_IDS: tuple[str, ...] = ("context_sufficiency", "groundedness", "correctness", "reference_wrong", "draft_text",
                               "plan_brief", "phrase_question", "route_sql", "round_trip_sql", "question_quality",
                               "repair_question", "handoff_question", "rubric", "phrase_cross_asset",
                               "round_trip_cross_asset", "intent_clarify", "simulated_user", "goal_check",
                               "knowledge_retention", "conversation_completeness",
                               "phrase_follow_up")  # 1.9: the generators' prompts too; 1.19; 1.23: rubric; 1.25; 1.26; 1.50; 1.40
# 1.9 prompts.registry: a prompt's Unity Catalog name, and the tags that find a pin's version.
# 1.10: Unity Catalog refuses a prompt tag key with a dot (INVALID_PARAMETER_VALUE), so these two aren't g1e. keys.
PROMPT_NAME = "<catalog>.<schema>.<prompt_id>"
PROMPT_VERSION_TAG = "g1e_version"
PROMPT_SHA256_TAG = "g1e_sha256"
PROMPT_VERSION_TAGS: tuple[str, ...] = (PROMPT_VERSION_TAG, PROMPT_SHA256_TAG)
PROMPT_REGISTRY_UNAVAILABLE = "prompt_registry_unavailable"
PROMPT_REGISTRY_FEATURE_DISABLED = "prompt_registry_feature_disabled"
PROMPT_MISMATCH = "prompt_mismatch"
PROMPT_ERRORS: tuple[str, ...] = (PROMPT_REGISTRY_UNAVAILABLE, PROMPT_REGISTRY_FEATURE_DISABLED, PROMPT_MISMATCH)
JUDGE_ROUTE = "gateway"  # 1.9 judges.route

# 1.15 gateway_tags and token_usage: what each model call tells the gateway. scorers/ai.py builds
# the header, from llm_route.request_tags's output plus these keys; nothing else does.
GATEWAY_TAG_HEADER = "Databricks-Ai-Gateway-Request-Tags"
GATEWAY_TAG_KEYS: tuple[str, ...] = ("application", "component", "run_id", "job", "scope", "purpose", "prompt")
GATEWAY_JOBS: tuple[str, ...] = ("generate", "evaluate")
GATEWAY_PURPOSES: tuple[str, ...] = ("plan_brief", "phrase", "corroborate", "round_trip", "repair", "quality", "judge",
                                     "draft", "simulate")
# judges.sampling: the sampling parameters a model accepts, read proven. A parameter
# is sent to a model only when ACCEPTED names it for that model and REFUSED doesn't; a model no entry names gets none.
# (family, model pattern, params). Anthropic Claude Opus 5.x refuses temperature (dev, 2026-12-07: BAD_REQUEST, "does not
# support the temperature parameter"). Nothing is proven as accepted, so none is listed. REQUEST_BOUNDS are a call's bound,
# not a sampling parameter, and go to every model.
SAMPLING_REFUSED: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("anthropic", r"claude-opus-5(-|$)", ("temperature",)),
)
SAMPLING_ACCEPTED: tuple[tuple[str, str, tuple[str, ...]], ...] = ()
REQUEST_BOUNDS: tuple[str, ...] = ()  # 1.51: none goes in the body; the model refuses inputs it doesn't define


def sampling_params(model: str | None, wanted: Mapping[str, Any]) -> dict[str, Any]:
    """The part of ``wanted`` a model may take (judges.sampling): a request bound always; a sampling parameter only where an
    accepted entry names it for ``model`` and no refused entry does. A model no entry names gets no sampling parameter."""
    name = model or ""
    refused = {p for _, pattern, params in SAMPLING_REFUSED if re.search(pattern, name) for p in params}
    accepted = {p for _, pattern, params in SAMPLING_ACCEPTED if re.search(pattern, name) for p in params}
    return {k: v for k, v in wanted.items() if k in REQUEST_BOUNDS or (k in accepted and k not in refused)}


PURPOSE_OF_KIND: dict[str, str] = {
    "generate_plan": "plan_brief", "generate_phrase": "phrase", "generate_corroborate": "corroborate",
    "generate_round_trip": "round_trip", "generate_repair": "repair", "generate_quality": "quality",
    "ai": "judge", "draft": "draft", "simulate_user": "simulate", "simulate_goal": "simulate",
}
# 1.50: the live per-turn trace of a scripted conversation (simulate_trace). Not
# genie_one.turn, which is the observation trace's CHAT_MODEL child (SPAN_TURN, 1.29).
SIMULATE_TRACE_NAME = "genie_one.scripted_turn"
SESSION_ID = "g1e.session_id"
TURN = "g1e.turn"
SIMULATE_TRACE_TAGS: tuple[str, ...] = (RUN_ID, SESSION_ID, TURN, PERSONA, QUESTION_ID, TARGET)
SIMULATE_SPANS: dict[str, str] = {SIMULATE_TRACE_NAME: "CHAIN"}  # the turn's root span: a chain, no child
TAGS_INVALID = "tags_invalid"  # a value off the lists: refused before the call is sent
TOKENS_UNKNOWN = "unknown"  # token_usage.unknown: never 0
TOKEN_USAGE_ATTRIBUTE = "mlflow.chat.tokenUsage"  # SpanAttributeKey.CHAT_USAGE
TOKEN_KEYS: tuple[str, ...] = ("input_tokens", "output_tokens", "total_tokens")  # its keys, and uc 1.24 cost_json.tokens'
COST_NEVER_SET: tuple[str, ...] = ("mlflow.llm.cost", "mlflow.trace.cost")

# 1.16 generate_trace: one trace per item a generate run stored.
JOB = "g1e.job"
GENERATE_JOB = "generate"
GENERATE_RUN_ID = "g1e.generate_run_id"
SCOPE_VERSION = "g1e.scope_version"
BENCHMARK_VERSION = "g1e.benchmark_version"
ITEM_ID = "g1e.item_id"
CELL_ID = "g1e.cell_id"
PATTERN_ID = "g1e.pattern_id"
KEY_STRENGTH = "g1e.key_strength"
QUALIFICATION = "g1e.qualification"
FIRST_REASON = "g1e.first_reason"  # an excluded item only
GENERATE_TRACE_TAGS: tuple[str, ...] = (JOB, GENERATE_RUN_ID, SCOPE, SCOPE_VERSION, BENCHMARK_VERSION, ITEM_ID,
                                        CELL_ID, PATTERN_ID, KEY_STRENGTH, QUALIFICATION, FIRST_REASON)
SPAN_GENERATE_ITEM = "generate.item"
SPAN_GENERATE_CALL = "generate.<purpose>"
SPAN_GENERATE_ROUTE_SQL = "generate.route_sql"
GENERATE_SPANS: dict[str, str] = {SPAN_GENERATE_ITEM: "CHAIN", SPAN_GENERATE_CALL: "CHAT_MODEL",
                                  SPAN_GENERATE_ROUTE_SQL: "TOOL"}
GENERATE_CALL_PURPOSES: tuple[str, ...] = ("corroborate", "phrase", "round_trip", "repair", "quality")
GENERATE_CALL_ATTRIBUTES: tuple[str, ...] = ("purpose", "prompt", "prompt_sha256", "prompt_registry", "model", "attempts",
                                             TOKEN_USAGE_ATTRIBUTE)


def prompt_name(catalog: str, schema: str, prompt_id: str) -> str:
    return PROMPT_NAME.replace("<catalog>", catalog).replace("<schema>", schema).replace("<prompt_id>", prompt_id)


def logged_model_name(scope: str) -> str:
    return LOGGED_MODEL_NAME.replace("<scope>", scope)


# MLflow 3.11.1's ErrorCode names (mlflow.protos.databricks_pb2.ErrorCode), as text: an MLflow error's
# error_code is recorded beside its class only when it is one of these, never anything else from the
# exception (test_wi_m2_25_error_codes checks the copy against the install).
ERROR_CODES: frozenset[str] = frozenset({
    "INTERNAL_ERROR", "TEMPORARILY_UNAVAILABLE", "IO_ERROR", "BAD_REQUEST", "SERVICE_UNDER_MAINTENANCE",
    "WORKSPACE_TEMPORARILY_UNAVAILABLE", "DEADLINE_EXCEEDED", "CANCELLED", "RESOURCE_EXHAUSTED", "ABORTED",
    "NOT_FOUND", "ALREADY_EXISTS", "UNAUTHENTICATED", "INVALID_PARAMETER_VALUE", "ENDPOINT_NOT_FOUND",
    "MALFORMED_REQUEST", "INVALID_STATE", "PERMISSION_DENIED", "FEATURE_DISABLED", "CUSTOMER_UNAUTHORIZED",
    "REQUEST_LIMIT_EXCEEDED", "RESOURCE_CONFLICT", "UNPARSEABLE_HTTP_ERROR", "NOT_IMPLEMENTED", "DATA_LOSS",
    "INVALID_STATE_TRANSITION", "COULD_NOT_ACQUIRE_LOCK", "RESOURCE_ALREADY_EXISTS", "RESOURCE_DOES_NOT_EXIST",
    "QUOTA_EXCEEDED", "MAX_BLOCK_SIZE_EXCEEDED", "MAX_READ_SIZE_EXCEEDED", "PARTIAL_DELETE",
    "MAX_LIST_SIZE_EXCEEDED", "DRY_RUN_FAILED", "RESOURCE_LIMIT_EXCEEDED", "DIRECTORY_NOT_EMPTY",
    "DIRECTORY_PROTECTED", "MAX_NOTEBOOK_SIZE_EXCEEDED", "MAX_CHILD_NODE_SIZE_EXCEEDED", "SEARCH_QUERY_TOO_LONG",
    "SEARCH_QUERY_TOO_SHORT", "MANAGED_RESOURCE_GROUP_DOES_NOT_EXIST", "PERMISSION_NOT_PROPAGATED",
    "DEPLOYMENT_TIMEOUT", "GIT_CONFLICT", "GIT_UNKNOWN_REF", "GIT_SENSITIVE_TOKEN_DETECTED",
    "GIT_URL_NOT_ON_ALLOW_LIST", "GIT_REMOTE_ERROR", "PROJECTS_OPERATION_TIMEOUT", "IPYNB_FILE_IN_REPO",
    "INSECURE_PARTNER_RESPONSE", "MALFORMED_PARTNER_RESPONSE", "METASTORE_DOES_NOT_EXIST", "DAC_DOES_NOT_EXIST",
    "CATALOG_DOES_NOT_EXIST", "SCHEMA_DOES_NOT_EXIST", "TABLE_DOES_NOT_EXIST", "SHARE_DOES_NOT_EXIST",
    "RECIPIENT_DOES_NOT_EXIST", "STORAGE_CREDENTIAL_DOES_NOT_EXIST", "EXTERNAL_LOCATION_DOES_NOT_EXIST",
    "PRINCIPAL_DOES_NOT_EXIST", "PROVIDER_DOES_NOT_EXIST", "METASTORE_ALREADY_EXISTS", "DAC_ALREADY_EXISTS",
    "CATALOG_ALREADY_EXISTS", "SCHEMA_ALREADY_EXISTS", "TABLE_ALREADY_EXISTS", "SHARE_ALREADY_EXISTS",
    "RECIPIENT_ALREADY_EXISTS", "STORAGE_CREDENTIAL_ALREADY_EXISTS", "EXTERNAL_LOCATION_ALREADY_EXISTS",
    "PROVIDER_ALREADY_EXISTS", "CATALOG_NOT_EMPTY", "SCHEMA_NOT_EMPTY", "METASTORE_NOT_EMPTY",
    "PROVIDER_SHARE_NOT_ACCESSIBLE",
})


# --- typed names (trace review r2, decided past the cap) ------------------------------------------
# ``tracing/emit.py`` is the one module that calls MLflow's span and tag API, and it takes only
# these: a SpanName or TagKey member, or a Patterned built from one. Anything else (a str however
# it was bound) raises ConventionError there, so a name off the contract fails every test that
# reaches it. The strings above stay for reading and search filters.


class ConventionError(TypeError):
    """A span name or tag key that isn't one of the mirror's members."""


class SpanName(Enum):
    ROOT = SPAN_ROOT
    POLL = SPAN_POLL
    CITATIONS = SPAN_CITATIONS
    HANDOFF = SPAN_HANDOFF
    SQL = SPAN_SQL
    TURN = SPAN_TURN  # 1.29
    TOOL = SPAN_TOOL  # 1.29: patterned, <tool>
    # the AI drafter's trace (draft_trace, contract 1.1)
    DRAFT = SPAN_DRAFT
    DRAFT_TEXT = SPAN_DRAFT_TEXT
    GATE = SPAN_GATE
    # a generate run's item trace (generate_trace, contract 1.16)
    GENERATE_ITEM = SPAN_GENERATE_ITEM
    GENERATE_CALL = SPAN_GENERATE_CALL
    GENERATE_ROUTE_SQL = SPAN_GENERATE_ROUTE_SQL
    # a scripted conversation's live turn trace (simulate_trace, contract 1.50)
    SIMULATE_TURN = SIMULATE_TRACE_NAME


class TagKey(Enum):
    # run tags
    RUN_ID = RUN_ID
    SCOPE = SCOPE
    QUESTION_SET_VERSION = QUESTION_SET_VERSION
    DATASET_ID = DATASET_ID
    EVAL_IDENTITY = EVAL_IDENTITY
    REPEATS = REPEATS
    TARGET = TARGET
    CONTEXT_SNAPSHOT = CONTEXT_SNAPSHOT
    SCORER_VERSIONS = SCORER_VERSIONS
    GRADER_MODEL = GRADER_MODEL
    PROMPTS = PROMPTS
    MUST_NEVER_BREAK_VERSION = MUST_NEVER_BREAK_VERSION
    MUST_NEVER_BREAK_DATASET_ID = MUST_NEVER_BREAK_DATASET_ID
    # trace tags
    QUESTION_ID = QUESTION_ID
    REPEAT = REPEAT
    PERSONA = PERSONA
    SET_KIND = SET_KIND
    SESSION_ID = SESSION_ID  # 1.50: a scripted conversation's session (simulate_trace)
    TURN = TURN
    AGENT = AGENT_TAG
    STATUS = STATUS
    OBSERVATION_SCHEMA_VERSION = OBSERVATION_SCHEMA_VERSION
    # trace metadata
    MODEL_ID = MODEL_ID
    SOURCE_RUN = SOURCE_RUN
    TRACE_USER = TRACE_USER
    TRACE_SESSION = TRACE_SESSION
    # the AI drafter's trace
    RECOMMENDATION_ID = RECOMMENDATION_ID
    LEVER = LEVER
    DRAFT_STATUS = DRAFT_STATUS
    DRAFT_REASON = DRAFT_REASON
    PROMPT = PROMPT
    PROMPT_REGISTRY = PROMPT_REGISTRY
    # the LoggedModel
    FIRST_RUN_ID = FIRST_RUN_ID
    # a generate run's item trace
    JOB = JOB
    GENERATE_RUN_ID = GENERATE_RUN_ID
    SCOPE_VERSION = SCOPE_VERSION
    BENCHMARK_VERSION = BENCHMARK_VERSION
    ITEM_ID = ITEM_ID
    CELL_ID = CELL_ID
    PATTERN_ID = PATTERN_ID
    KEY_STRENGTH = KEY_STRENGTH
    QUALIFICATION = QUALIFICATION
    FIRST_REASON = FIRST_REASON


# each patterned member -> its placeholder
PATTERNS: dict[SpanName | TagKey, str] = {SpanName.POLL: "<poll_index>", SpanName.SQL: "<item_id>",
                                          SpanName.TOOL: "<tool>", TagKey.AGENT: "<agent_id>",
                                          SpanName.GENERATE_CALL: "<purpose>"}


@dataclass(frozen=True)
class Patterned:
    """A patterned span name or tag key: its member and the part that fills the placeholder,
    checked on construction: ``poll.<n>`` takes an int, ``sql.<item_id>`` and ``g1e.agent.<agent_id>``
    a non-empty str (the observation contract gives the IDs no other form), ``generate.<purpose>`` one of
    GENERATE_CALL_PURPOSES."""

    member: SpanName | TagKey
    part: int | str

    def __post_init__(self):
        if self.member not in PATTERNS:
            raise ConventionError(f"{self.member!r} has no placeholder")
        if self.member is SpanName.POLL:
            ok = type(self.part) is int and self.part >= 0
        elif self.member is SpanName.GENERATE_CALL:
            ok = self.part in GENERATE_CALL_PURPOSES
        else:
            ok = type(self.part) is str and self.part != ""
        if not ok:
            raise ConventionError(f"{self.member.name}: {self.part!r} doesn't fill {PATTERNS[self.member]}")

    @property
    def text(self) -> str:
        return self.member.value.replace(PATTERNS[self.member], str(self.part))


def poll_span_name(poll_index: int) -> Patterned:
    return Patterned(SpanName.POLL, poll_index)


def sql_span_name(item_id: str) -> Patterned:
    return Patterned(SpanName.SQL, item_id)


def tool_span_name(tool: str) -> Patterned:
    """A tool Genie One called on its own: the span is named for the MCP tool (a non-empty str)."""
    return Patterned(SpanName.TOOL, tool)


def agent_tag_key(agent_id: str) -> Patterned:
    return Patterned(TagKey.AGENT, agent_id.lower())


def generate_call_span_name(purpose: str) -> Patterned:
    return Patterned(SpanName.GENERATE_CALL, purpose)


def _text(name, kind: type[Enum], label: str) -> str:
    if isinstance(name, kind) and name not in PATTERNS:
        return name.value
    if isinstance(name, Patterned) and isinstance(name.member, kind):
        return name.text
    raise ConventionError(f"not a {label}: {name!r}")


def span_text(name: SpanName | Patterned) -> str:
    """The span name MLflow is given; raises ConventionError for anything but a member."""
    return _text(name, SpanName, "SpanName")


def tag_text(key: TagKey | Patterned) -> str:
    """The tag or metadata key MLflow is given; raises ConventionError for anything but a member."""
    return _text(key, TagKey, "TagKey")

# 1.24 curator_labels: a label is drafted by an AI and counts once a person confirms it.
LABEL_DRAFTED_BY = "ai"
LABEL_CONFIRMED_BY = "human"
LABEL_KEYS: dict[str, str] = {"drafted_by": "g1e.drafted_by", "confirmed_by": "g1e.confirmed_by",
                              "reviewer": "g1e.reviewer", "model": "g1e.label_model", "flipped": "g1e.label_flipped"}
LABEL_DRAFTED_FILE: tuple[str, ...] = ("item_id", "check", "value", "evidence", "model")
LABEL_SCHEMAS: dict[str, str] = {"facts_match": "g1e_label_facts", "citation_match": "g1e_label_sources",
                                 "context_sufficiency": "g1e_label_sufficiency", "groundedness": "g1e_label_groundedness",
                                 "failure_category": "g1e_label_failure_category"}
REVIEW_QUEUE_NAME = "g1e_review_<scope_id>_<YYYYMMDDTHHMMZ>"
REVIEW_QUEUE_MIN_MLFLOW = "3.14.0"

