"""The engine's tables and volumes (contract uc/genie_one_eval.yaml@1.19).

DDL is additive only: ``ensure_tables()`` creates what's missing and appends new
columns as nullable. It never drops, renames, retypes or replaces anything, so it
is safe to run at the start of every job. It fails closed on what it can't read
for certain: a DESCRIBE that errors, comes back incomplete or empty, or lists a
column twice or with no type stops it, and so does an existing column whose type
isn't the contract's (``DdlError``, naming it). It never "fixes" a column.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from genie_one_eval.store.sql import SqlExecutor, ident, literal


@dataclass(frozen=True)
class Col:
    name: str
    type: str
    nullable: bool = True
    comment: str = ""


@dataclass(frozen=True)
class Table:
    name: str
    primary_key: tuple[str, ...]
    columns: tuple[Col, ...]
    comment: str = ""
    # uc 1.40: a nullable key column and the value a null stands for (contract key_nulls). The MERGE matches
    # coalesce(col, value) on both sides, so a legacy null row is the value's row.
    key_nulls: tuple[tuple[str, str], ...] = ()

    def null_value(self, key: str) -> str | None:
        return dict(self.key_nulls).get(key)

    def col(self, name: str) -> Col:
        return next(c for c in self.columns if c.name == name)


RUNS = Table(
    "runs",
    ("run_id",),
    (
        Col("run_id", "STRING", False, "uuid4, written by the router before the job starts."),
        Col("scope", "STRING", True, "Question set scope; filled by prepare."),
        Col("question_set_ref", "STRING", False, "Volume path of the YAML file (M1)."),
        Col("question_set_version", "STRING", True, "SHA-256 of the YAML file bytes, or a pin's version (question_set 1.8); filled by prepare."),
        Col("status", "STRING", False, "queued | running | succeeded | partial | failed | cancelled."),
        Col("phase", "STRING", True, "prepare | ask | grade | publish; null before the job starts."),
        Col("triggered_by", "STRING", False, "Caller identity."),
        Col("eval_identity", "STRING", False, "'app' in M1."),
        Col("repeats", "INT", False, "Asks per question."),
        Col("config_json", "STRING", True, "RunConfig as JSON, schema_version 1."),
        Col("job_run_id", "BIGINT", True, "Jobs API run ID."),
        Col("mlflow_experiment_id", "STRING", True, "Null in M1."),
        Col("mlflow_run_id", "STRING", True, "Null in M1."),
        Col("started_at", "TIMESTAMP", False, "When the run row was written (UTC)."),
        Col("finished_at", "TIMESTAMP", True, "When publish finished or the run failed (UTC)."),
        Col("cost_json", "STRING", True, "Null in M1."),
        Col("error", "STRING", True, "Phase failure as '<phase>: <message>'."),
        # 1.16 (M3-G): filled by prepare for a benchmark run; null for a curated set.
        Col("scope_id", "STRING", True, "The scope definition a benchmark run ran (package/scope.yaml)."),
        Col("scope_version", "INT", True, "The scopes.version the benchmark was generated from."),
        Col("benchmark_version", "INT", True, "The benchmark_items.benchmark_version the run asked."),
        # 1.84 (Task 2A): versioned authoritative evaluation publication columns (additive, nullable).
        Col("publication_required_version", "INT", True, "Positive publication schema version set by prepare when publication is required."),
        Col("publication_id", "STRING", True, "Committed content-derived SHA-256 publication digest, set atomically with final status."),
        Col("publication_meta_json", "STRING", True, "Publication metadata JSON, schema_version 1."),
    ),
    "One evaluation run of one question set.",
)

QUESTIONS = Table(
    "questions",
    ("run_id", "question_id"),
    (
        Col("run_id", "STRING", False, "Run."),
        Col("question_id", "STRING", False, "Question id from the set."),
        Col("kind", "STRING", False, "Set kind: target | must_never_break."),
        Col("question", "STRING", False, "Question text."),
        Col("expectations_json", "STRING", True, "Expectations as JSON with schema_version 1."),
        Col("persona", "STRING", True, "'default' until M3."),
    ),
    "The question set as it was when the run started.",
)

OBSERVATIONS = Table(
    "observations",
    # uc 1.39: a persona's ask is its own observation; uc 1.50: so is a turn
    ("run_id", "question_id", "repeat", "persona", "turn"),
    (
        Col("run_id", "STRING", False, "Run."),
        Col("question_id", "STRING", False, "Question."),
        Col("repeat", "INT", False, "1-based repeat number."),
        Col("status", "STRING", False, "completed | incomplete | failed | error."),
        Col("latency_ms", "BIGINT", True, "Ask to final poll, ms."),
        Col("observation", "STRING", False, "Observation JSON, schema_version 1."),
        Col("created_at", "TIMESTAMP", False, "Write time (UTC)."),
        # 1.16 (M3-A): copied from the Observation (package/observation.yaml 1.7); null on and rows.
        Col("persona", "STRING", True, "The persona_id that asked, or base."),
        Col("run_as", "STRING", True, "The authorization identity the audit join reads (the persona's role group)."),
        # uc 1.50: copied from the Observation's turn; null for an ask outside a scripted conversation (read as 0).
        Col("turn", "INT", True, "The 1-based turn of a scripted conversation, or null (read as 0)."),
    ),
    "Everything recorded for one ask.",
    # uc 1.40: rows from before 5.2 have no persona and read as base; uc 1.50: a row with no turn is a plain ask, 0
    key_nulls=(("persona", "base"), ("turn", "0")),
)

SCORES = Table(
    "scores",
    # uc 1.41: a persona's score is its own; uc 1.56: so is a conversation turn's
    ("run_id", "question_id", "repeat", "check_id", "persona", "turn"),
    (
        Col("run_id", "STRING", False, "Run."),
        Col("question_id", "STRING", False, "Question."),
        Col("repeat", "INT", False, "Repeat number; 0 for the combined verdict."),
        Col("check_id", "STRING", False, "M1: rows_match | citation_match."),
        Col("outcome", "STRING", False, "pass | fail | not_evaluable | uncalibrated."),
        Col("reason", "STRING", True, "Reason code for not_evaluable or fail."),
        Col("grader_kind", "STRING", False, "exact in M1."),
        Col("probability", "DOUBLE", True, "Null for exact checks."),
        Col("grader_ref", "STRING", True, "Scorer id and version."),
        Col("evidence_json", "STRING", True, "Evidence with schema_version 1."),
        Col("trace_id", "STRING", True, "M2: the MLflow trace this score was assessed on; null for M1 rows."),
        # 1.41 (5.2 step 2): copied from the observation; null on rows from before 5.2, which read as base.
        Col("persona", "STRING", True, "The persona whose observation this grades; base for the evaluation identity."),
        # uc 1.56: a conversation turn's rows carry their turn; every other row is null (read as 0).
        Col("turn", "INT", True, "The 1-based conversation turn this row grades, or null (read as 0)."),
    ),
    "Check outcomes.",
    key_nulls=(("persona", "base"), ("turn", "0")),  # uc 1.41; uc 1.56: a null turn is 0, a question's own row
)

# M2. The JSON columns' shapes are contracts/diagnosis.py and contracts/recommendation.py.
DIAGNOSES = Table(
    "diagnoses",
    ("run_id", "question_id", "persona"),  # uc 1.41
    (
        Col("run_id", "STRING", False, "Run."),
        Col("question_id", "STRING", False, "Question."),
        Col("step", "INT", False, "Path step 1-6 that placed the diagnosis."),
        Col("category", "STRING", False, "Category ID (package/diagnosis.yaml)."),
        Col("owner_role", "STRING", False, "Owner role ID."),
        Col("asset_ref", "STRING", True, "<kind>:<ref>; null when no asset is involved."),
        Col("reason", "STRING", False, "One plain sentence with the evidence."),
        Col("confidence", "STRING", False, "The tier that decided the step: exact | ai."),
        Col("provisional", "BOOLEAN", False, "True on every M2 row."),
        Col("inconsistent", "BOOLEAN", False, "Repeats disagreed, or failed at different steps."),
        Col("secondary_json", "STRING", True, "Later failures, schema_version 1."),
        # 1.41 (5.2 step 2): whose asks the diagnosis reads; null on rows from before 5.2 reads as base.
        Col("persona", "STRING", True, "The persona whose asks this diagnosis reads; base for the evaluation identity."),
    ),
    "The rule-based diagnosis of a missed question.",
    key_nulls=(("persona", "base"),),  # uc 1.41
)

RECOMMENDATIONS = Table(
    "recommendations",
    ("recommendation_id",),
    (
        Col("recommendation_id", "STRING", False, "SHA-256 hex of run_id|lever|target_ref|category."),
        Col("run_id", "STRING", False, "Run."),
        Col("theme_id", "STRING", True, "Null until themes (M4)."),
        Col("lever", "STRING", False, "Lever ID (package/recommendation.yaml)."),
        Col("action", "STRING", False, "Action ID."),
        Col("target_ref", "STRING", False, "<kind>:<ref> of the asset to change."),
        Col("owner_role", "STRING", False, "Owner role ID."),
        Col("owner_ref", "STRING", False, "Owner principal, or platform_admin:<reason code>."),
        Col("proposed_content", "STRING", False, "The artifact text after the leakage firewall."),
        Col("evidence_json", "STRING", False, "Evidence, schema_version 1."),
        Col("expected_effect_json", "STRING", False, "Questions that should flip, schema_version 1."),
        Col("reach", "STRING", False, "asset | domain | workspace."),
        Col("prerequisites_json", "STRING", False, "Prerequisites, schema_version 1."),
        Col("confidence", "STRING", False, "Likely | Possible in M2."),
        Col("verification_status", "STRING", False, "pending in M2."),
        Col("rank_score", "DOUBLE", True, "Null until ranking (M3)."),
    ),
    "One owner, one action, its artifact and its label.",
)

# M3-A.
PERSONAS = Table(
    "personas",
    ("scope_id", "persona_id"),
    (
        Col("scope_id", "STRING", False, "The scope slug (package/scope.yaml)."),
        Col("persona_id", "STRING", False, "Slug, unique in the scope; base is reserved."),
        Col("name", "STRING", False, "Display name."),
        Col("role_group", "STRING", False, "The RBAC role group the evaluation identity assumes (ADR-038)."),
        Col("description", "STRING", True, "Free text."),
        Col("domains_json", "STRING", False, "Domain refs in the scope, schema_version 1; [] for an outsider."),
        Col("expect_defaults_json", "STRING", True, "Domain -> expect (answer | partial | refusal), schema_version 1."),
        Col("setup_status_json", "STRING", True, "Last setup probe, schema_version 1; the app never runs its SQL."),
        Col("created_by", "STRING", False, "Caller identity."),
        Col("updated_at", "TIMESTAMP", False, "Last write (UTC)."),
        Col("evaluation_only_confirmed_at", "TIMESTAMP", True,
            "1.39 (AC-WI-M3-21.4, ADR-038): when an admin confirmed the role group is evaluation-only; a shared group runs only after."),
    ),
    "The persona registry (design §6.17, ADR-038). The app never creates a group or grants anything.",
)

MEMORY_RESULTS = Table(
    "memory_results",
    ("run_id", "persona", "scenario_id"),
    (
        Col("run_id", "STRING", False, "Run."),
        Col("persona", "STRING", False, "persona_id, or base."),
        Col("scenario_id", "STRING", False, "The question_id whose memory_scenario ran; '-' for isolation only."),
        Col("isolation_ok", "BOOLEAN", True, "False when an answer cites another role's conversation."),
        Col("cross_role_citations", "INT", True, "Count of those citations."),
        Col("recall_rate", "DOUBLE", True, "Share of expected_recall terms in the probe answer."),
        Col("recall_helped", "INT", True, "Probes that recalled and passed."),
        Col("recall_hurt", "INT", True, "Probes that recalled and failed."),
        Col("carry_over_changed", "INT", True, "Answers that differ between the cleared and the opt-out run."),
        Col("carry_over_cited_earlier", "INT", True, "Changed answers citing a conversation from the earlier run."),
        Col("cleared", "BOOLEAN", True, "The persona role's Genie One history was cleared."),
        # uc 1.53: appended, nullable; a row from before reads [] and null.
        Col("isolation_question_ids_json", "STRING", True, "The questions citing another role's conversation (JSON list)."),
        Col("recall_reason", "STRING", True, "Why recall is not evaluable: probe_errored, or null."),
    ),
    "Persona memory, reported and never scored (ADR-041, design §6.15).",
)

# M3-G. The JSON columns' shapes are contracts/scope.py and contracts/benchmark.py.
SCOPES = Table(
    "scopes",
    ("scope_id", "version"),
    (
        Col("scope_id", "STRING", False, "The scope slug (package/scope.yaml)."),
        Col("version", "INT", False, "1 on create, +1 on each save."),
        Col("definition_json", "STRING", False, "ScopeDefinition, schema_version 1."),
        Col("resolved_assets_json", "STRING", True, "Resolution, schema_version 1; null until resolved."),
        Col("readiness_json", "STRING", True, "Readiness, schema_version 1; null until resolved."),
        Col("plan_json", "STRING", True, "The saved Plan, schema_version 1; null until a plan is saved."),
        Col("created_by", "STRING", False, "Caller identity."),
        Col("created_at", "TIMESTAMP", False, "Write time (UTC)."),
    ),
    "A scope: domains and assets resolved to a closed list (ADR-043, design §6.18 steps 1 and 2). "
    "Shapes: package/scope.yaml.",
)

BENCHMARK_ITEMS = Table(
    "benchmark_items",
    ("scope_id", "benchmark_version", "item_id"),
    (
        Col("scope_id", "STRING", False, "Scope."),
        Col("benchmark_version", "INT", False, "1 on the first generate, +1 on each."),
        Col("item_id", "STRING", False, "Deterministic item ID (package/benchmark.yaml)."),
        Col("scope_version", "INT", False, "The scopes.version generated from."),
        Col("question", "STRING", False, "The phrased question."),
        Col("restatement", "STRING", False, "Plain restatement built from the route, no model call."),
        Col("item_kind", "STRING", False, "keyed | out_of_scope | ambiguous | follow_up | persona."),
        Col("expect", "STRING", False, "answer | partial | refusal | clarify | no_data."),
        Col("golden_route_json", "STRING", True, "GoldenRoute, schema_version 1; null for out_of_scope."),
        Col("key_strength", "STRING", False, "governed | trusted | corroborated | routing | draft (ADR-044)."),
        Col("provenance", "STRING", False, "Provenance as JSON, schema_version 1."),
        Col("pattern_id", "STRING", False, "Canonical concept and shape; review decides by it."),
        Col("qualification_json", "STRING", False, "Every gate check's outcome, schema_version 1."),
        Col("holdout", "BOOLEAN", False, "In the seeded held-out slice; never used to rank fixes."),
        Col("review", "STRING", False, "auto_qualified | reviewed (ADR-045)."),
        Col("retired_reason", "STRING", True, "route_failed | key_wrong | rotated | stale | over_target | rejected; null while live."),
        Col("created_at", "TIMESTAMP", False, "Write time (UTC)."),
        Col("turns_json", "STRING", True, "A follow_up item's turns 2 to n, schema_version 1; null otherwise."),
        Col("correction_json", "STRING", True, "uc 1.47 (GT1): a person's correction of the item's ground truth; null when none."),
    ),
    "Generated benchmark items (design §6.18 step 6). Shapes: package/benchmark.yaml. Names workspace assets, "
    "so never exported to git (PRD-NFR-6, WI-M3G-20).",
)

BENCHMARK_DECISIONS = Table(
    "benchmark_decisions",
    ("scope_id", "pattern_id"),
    (
        Col("scope_id", "STRING", False, "Scope."),
        Col("pattern_id", "STRING", False, "Pattern."),
        Col("decision", "STRING", False, "approve | reject | edit."),
        Col("reason", "STRING", True, "Free text from the reviewer."),
        Col("decided_by", "STRING", False, "The deciding user."),
        Col("decided_at", "TIMESTAMP", False, "Decision time (UTC)."),
        Col("coverage_json", "STRING", True, "Versioned member fingerprints (benchmark 1.74); null proves nothing."),
    ),
    "The decision ledger: a rejected pattern isn't generated again (PRD-F2.10).",
)

GENERATE_RUNS = Table(
    "generate_runs",
    ("generate_run_id",),
    (
        Col("generate_run_id", "STRING", False, "uuid4, written by the router before the job starts."),
        Col("scope_id", "STRING", False, "Scope."),
        Col("scope_version", "INT", False, "The scope version generated from."),
        Col("plan_version", "INT", False, "The plan version generated from."),
        Col("benchmark_version", "INT", True, "The version written; null until the store step."),
        Col("status", "STRING", False, "queued | running | succeeded | partial | failed | cancelled."),
        Col("phase", "STRING", True, "resolve | plan | route | phrase | qualify | store; null before the job starts."),
        Col("triggered_by", "STRING", False, "Caller identity."),
        Col("job_run_id", "BIGINT", True, "Jobs API run ID."),
        Col("summary_json", "STRING", True, "GenerateSummary, schema_version 1 (package/benchmark.yaml)."),
        Col("started_at", "TIMESTAMP", False, "When the router wrote the row (UTC)."),
        Col("finished_at", "TIMESTAMP", True, "When it finished or failed (UTC)."),
        Col("error", "STRING", True, "'<phase>: <reason code> <exception class>'; never a message."),
        Col("kind", "STRING", True, "uc 1.51 (lane B7): null for a generate run; curate for a curated save's hold."),
        Col("plan_json", "STRING", True, "uc 1.59 (lane M24j): the Plan the run started from, as stored at start; "
                                         "null before uc 1.59 and on a curated save's hold."),
        Col("config_json", "STRING", True, "uc 1.65 (lane B28t, ADR-118 AU-4 decision 1): {schema_version, "
                                           "asking_groups: [{group_name, group_id, source}], asking_runs?}, the groups the "
                                           "run's agent hand-off questions are asked as; null on runs that asked nothing."),
    ),
    "A generate run, read like a run (AC-WI-M3G-10.1). Its status values are runs.status's.",
)

# 1.19 (UX v2's set): baselines and fix_applications are written only by the backend, which
# bootstraps them with these columns; verifications is written by publish.
BASELINES = Table(
    "baselines",
    ("question_set_key", "set_kind", "set_at"),
    (
        Col("question_set_key", "STRING", False, "The set's scope key, <s> of the run's runs.scope."),
        Col("set_kind", "STRING", False, "target | must_never_break."),
        Col("run_id", "STRING", False, "The baseline run, succeeded or partial."),
        Col("set_by", "STRING", False, "Caller identity."),
        Col("set_at", "TIMESTAMP", False, "When it was set (UTC)."),
    ),
    "The baseline someone chose for a question set; the newest set_at wins.",
)

FIX_APPLICATIONS = Table(
    "fix_applications",
    ("recommendation_id", "applied_at"),
    (
        Col("recommendation_id", "STRING", False, "recommendations.recommendation_id."),
        Col("applied_by", "STRING", False, "Caller identity."),
        Col("applied_at", "TIMESTAMP", False, "When it was marked applied (UTC)."),
        Col("before_run_id", "STRING", True, "The set's last finished run before it; null when none."),
        Col("proposal_hash", "STRING", True, "The recorded proposal and members; absent on older applications."),
    ),
    "A recommendation marked applied; the newest applied_at wins.",
)

LEGACY_VERIFICATIONS = Table(
    "verifications",
    ("recommendation_id", "retest_run_id"),
    (
        Col("recommendation_id", "STRING", False, "recommendations.recommendation_id."),
        Col("retest_run_id", "STRING", False, "The run that verified it."),
        Col("before_run_id", "STRING", False, "The run it's compared with."),
        Col("improved", "INT", False, "The fix's questions wrong before and right now."),
        Col("regressed", "INT", False, "The fix's questions right before and wrong now."),
        Col("changed", "INT", False, "improved + regressed."),
        Col("p_value", "DOUBLE", True, "One-sided exact sign test; null when changed is 0."),
        Col("must_never_break_breaks", "STRING", False, "{schema_version: 1, question_ids: [...], status, unproven_ids: [...]}."),
        Col("result", "STRING", False, "verified | no_effect | regressed | not_enough_evidence."),
        Col("verified_at", "TIMESTAMP", False, "When publish wrote it (UTC)."),
        # 1.64: the control, held-out, Inferred and repeatability parts of the verdict; null before 1.64.
        Col("detail_json", "STRING", True, "The verdict's control, held-out, Inferred and repeatability parts, schema_version 1."),
    ),
    "A fix's verdict from rows_match over the questions evaluable in both runs.",
)
VERIFICATIONS = replace(
    LEGACY_VERIFICATIONS,
    primary_key=(*LEGACY_VERIFICATIONS.primary_key, "publication_id"),
    key_nulls=(("publication_id", "legacy"),),
    columns=(*LEGACY_VERIFICATIONS.columns[:-1],
             Col("publication_id", "STRING", True, "Committed verifying revision; null for prior writers."),
             LEGACY_VERIFICATIONS.columns[-1]),
)

# 1.25: written only by the generate job, which creates it before its first write.
GENERATE_PROGRESS = Table(
    "generate_progress",
    ("generate_run_id",),
    (
        Col("generate_run_id", "STRING", False, "generate_runs.generate_run_id."),
        Col("progress_json", "STRING", False, "GenerateProgress, schema_version 1 (package/benchmark.yaml 1.16)."),
        Col("updated_at", "TIMESTAMP", False, "When the job wrote it (UTC)."),
    ),
    "What a generate run has decided so far; generating never reads it.",
)

# uc 1.33: what the evaluation identity could see of Genie Agents and dashboards when a
# generate run or a run started, written only by those jobs as that identity; append-only.
EVAL_IDENTITY_SNAPSHOTS = Table(
    "eval_identity_snapshots",
    ("snapshot_id",),
    (
        Col("snapshot_id", "STRING", False, "uuid4, written by the job."),
        Col("principal", "STRING", False, "The evaluation identity's application ID, as current_user.me() confirmed it."),
        Col("recorded_by", "STRING", False, "generate | prepare."),
        Col("run_ref", "STRING", False, "The generate_run_id or run_id that took it."),
        Col("recorded_at", "TIMESTAMP", False, "When the listing finished (UTC)."),
        Col("complete", "BOOLEAN", False, "Both lists (Genie spaces, Lakeview dashboards) read whole."),
        Col("error_class", "STRING", True, "The failed list's error class, never the message; null when complete."),
    ),
    "One listing of the Genie Agents and dashboards the evaluation identity can open (uc 1.33).",
)
EVAL_IDENTITY_ASSETS = Table(
    "eval_identity_assets",
    ("snapshot_id", "kind", "ref"),
    (
        Col("snapshot_id", "STRING", False, "eval_identity_snapshots.snapshot_id."),
        Col("kind", "STRING", False, "genie_agent | dashboard."),
        Col("ref", "STRING", False, "The Genie space ID or the dashboard ID."),
        Col("title", "STRING", True, "Its title as listed, for the picker; null when the listing gave none."),
    ),
    "What one evaluation-identity snapshot saw (uc 1.33). Names asset IDs and titles: never exported to git.",
)

# uc 1.34: each AI judge's calibration on a run, written by grade, read by the scorecard's judge_trust.
CALIBRATIONS = Table(
    "calibrations",
    ("run_id", "judge"),
    (
        Col("run_id", "STRING", False, "runs.run_id."),
        Col("judge", "STRING", False, "The AI judge's check_id (package/diagnosis.yaml check_ids)."),
        Col("scope_id", "STRING", True, "The run's scope; null on a curated run."),
        Col("scope_version", "INT", True, "The run's scope version; null on a curated run."),
        Col("status", "STRING", False, "calibrated | uncalibrated."),
        Col("reason", "STRING", True, "One of package/benchmark.yaml calibration.reasons when uncalibrated; null when calibrated."),
        Col("pairs", "INT", False, "Pairs counted, planted ones included."),
        Col("planted", "INT", False, "Of those, planted wrong answers."),
        Col("kappa", "DOUBLE", True, "Cohen's kappa; null when it can't be computed."),
        Col("computed_at", "TIMESTAMP", False, "When grade computed it (UTC)."),
    ),
    "Each AI judge's agreement with the value-level exact check on one run (uc 1.34).",
)

# uc 1.35: the Setup page's Owners setting, written only by the admin owner routes.
SCOPE_OWNER_ENTRIES = Table(
    "scope_owner_entries",
    ("entry_id",),
    (
        Col("entry_id", "STRING", False, "uuid4, written by the add route."),
        Col("domain_id", "STRING", False, "The Domains API's domain ID when the entry was added."),
        Col("tag_key", "STRING", False, "The domain's tag key at that time; what the entry matches by."),
        Col("principal_kind", "STRING", False, "user | group | service_principal."),
        Col("principal", "STRING", False, "The principal's ID."),
        Col("added_by", "STRING", False, "The admin who added it, from the forwarded user header."),
        Col("added_at", "TIMESTAMP", False, "When it was added (UTC)."),
        Col("expires_at", "TIMESTAMP", True, "Optional expiry; an end sets it to the end time."),
        Col("ended_by", "STRING", True, "The admin who ended it; null while it isn't ended."),
        Col("ended_at", "TIMESTAMP", True, "When it was ended (UTC); null while it isn't."),
    ),
    "The Setup page's Owners setting (uc 1.35, ADR-039 source 3); rows are never deleted.",
)

# uc 1.37: the evaluation job's last Assume check per scope and persona, upserted at prepare.
PERSONA_ASSUME_CHECKS = Table(
    "persona_assume_checks",
    ("scope_id", "persona_id"),
    (
        Col("scope_id", "STRING", False, "The persona's scope (personas.scope_id)."),
        Col("persona_id", "STRING", False, "The persona (personas.persona_id)."),
        Col("role_group", "STRING", False, "The role group checked, so a renamed group is never read as checked."),
        Col("status", "STRING", False, "ok, missing (the mint was refused) or unknown (the check couldn't run)."),
        Col("reason", "STRING", True, "assume_refused or group_not_found with missing; check_failed:<ErrorClass> with unknown."),
        Col("run_id", "STRING", False, "The run whose prepare checked it."),
        Col("checked_at", "TIMESTAMP", False, "When it was checked (UTC)."),
    ),
    "The evaluation job's last Assume check per scope and persona (uc 1.37); upserted, never deleted.",
)

# uc 1.38: the run's map as grade built it, one row per run and map scope.
MAP_SNAPSHOTS = Table(
    "map_snapshots",
    ("run_id", "scope"),
    (
        Col("run_id", "STRING", False, "The run."),
        Col("scope", "STRING", False, "run (F-160); estate (F-162)."),
        Col("graph_json", "STRING", False, "api 1.77 RunMap's graph, questions and reason as JSON, schema_version 1."),
        Col("created_at", "TIMESTAMP", False, "When grade built it (UTC)."),
    ),
    "A run's map as grade built it (uc 1.38); upserted by grade, overwritten by a re-grade, never deleted.",
)

# uc 1.45: one row per authored benchmark, written only by the app; its versions are MLflow datasets.
BENCHMARKS = Table(
    "benchmarks",
    ("benchmark_id",),
    (
        Col("benchmark_id", "STRING", False, "The benchmark key: the <key> of its dataset names."),
        Col("name", "STRING", False, "The name a person gave it."),
        Col("owner", "STRING", False, "The creator, from the forwarded user header."),
        Col("source", "STRING", False, "authored (a generated benchmark has no row)."),
        Col("scope_id", "STRING", True, "Null for an authored benchmark."),
        Col("latest_version", "INT", True, "The newest version a save wrote; null before the first."),
        Col("created_at", "TIMESTAMP", False, "When it was created (UTC)."),
        Col("updated_at", "TIMESTAMP", True, "When a save last wrote a version (UTC)."),
        Col("origin_counts_json", "STRING", True, "uc 1.48 (lane B5): the latest version's questions by origin."),
    ),
    "An authored benchmark (uc 1.45, ADR-112); its versions are the datasets benchmark_<key>__b<N>; never deleted.",
)

# uc 1.55: a YAML version's owners, recorded by prepare when it imports the version
# to its dataset, written once; the app's Redactor reads a dataset-pinned run's owners from it at each view.
QUESTION_SET_VERSIONS = Table(
    "question_set_versions",
    ("dataset_ref",),
    (
        Col("dataset_ref", "STRING", False, "The version's dataset."),
        Col("question_set_ref", "STRING", False, "The YAML file the version was imported from."),
        Col("question_set_version", "STRING", False, "The file's SHA-256, whose first 8 hex the dataset's name carries."),
        Col("owners_json", "STRING", False, "The version's owners as a JSON array; [] when the file lists none."),
        Col("recorded_at", "TIMESTAMP", False, "When prepare recorded it (UTC)."),
    ),
    "A YAML question-set version's owners (uc 1.55, OW-1); inserted at import, written once, never deleted.",
)

# X.next (uc grant_runs, ADR-119 decision 6): each run of a scope's grant statements as the person who ran
# them. Written only by the app's service principal (backend/services/genie_one_eval_grant_runs.py); append-only.
GRANT_RUNS = Table(
    "grant_runs",
    ("grant_run_id",),
    (
        Col("grant_run_id", "STRING", False, "A UUID per run."),
        Col("run_by", "STRING", False, "The caller, from the forwarded user header, as triggered_by is."),
        Col("run_at", "TIMESTAMP", False, "When the run started (UTC)."),
        Col("scope_id", "STRING", False, "The scope the statements were generated for."),
        Col("scope_version", "INT", False, "The resolved version the statements were generated from."),
        Col("statements_json", "STRING", False, "The statements run, in request order: id, asset_ref, privilege, "
                                                "securable_type, securable, grantee, sql."),
        Col("results_json", "STRING", False, "Each statement's own result: statement_id, status, reason, ask_owner."),
    ),
    "ADR-119 decision 6 (lane H1d): each run of a scope's generated GRANT statements as the person who ran them. "
    "Append-only; no token, no row data, no warehouse result.",
)

# uc 1.74: the app's own settings, one home for each (genie_one_eval.app_settings, the one
# rule: the newest row per key). Written by the app's service principal and the installer; append-only.
APP_SETTINGS = Table(
    "app_settings",
    ("setting_key", "set_at"),
    (
        Col("setting_key", "STRING", False, "The setting: trace_table."),
        Col("value", "STRING", True, "What a person set, as catalog.schema.name; null when off."),
        Col("reads", "STRING", True, "trace_table: the object the app reads (the filtered view over a table, or the "
                                     "named view); null when off."),
        Col("source", "STRING", False, "app (Settings), app_yaml (app.yaml's value saved once) or installer."),
        Col("set_by", "STRING", False, "The caller as triggered_by is, app.yaml, or the installing admin."),
        Col("set_at", "TIMESTAMP", False, "When it was saved (UTC); the newest per setting_key wins."),
    ),
    "uc 1.74 (lane TS1, the human's TS-1): the app's own settings; append-only, the newest row per key wins.",
)

# uc 1.84: versioned, staged, integrity-verified authoritative evaluation results.
QUESTION_EVALUATION_RESULTS = Table(
    "question_evaluation_results",
    ("run_id", "publication_id", "question_id", "asker_ref"),
    (
        Col("run_id", "STRING", False, "Evaluation run ID (runs.run_id)."),
        Col("publication_id", "STRING", False, "Content-derived SHA-256 hex digest for this immutable publication batch."),
        Col("question_id", "STRING", False, "Question ID (questions.question_id)."),
        Col("asker_ref", "STRING", False, "'base' or 'persona:<persona_id>'."),
        Col("policy_version", "STRING", False, "Authoritative evaluation policy version."),
        Col("answer_basis", "STRING", True, "rows_match | facts_match | correctness | conversation | persona_outcome | null."),
        Col("answer_outcome", "STRING", True, "Authoritative answer verdict: pass | fail | null."),
        Col("counts_in_accuracy", "BOOLEAN", False, "True iff this row contributes to main base accuracy denominator."),
        Col("non_verdict_reason", "STRING", True, "Closed code explaining why answer_outcome is null or excluded from accuracy."),
        Col("inclusion_reason", "STRING", True, "Closed cohort inclusion code."),
        Col("all_checks_outcome", "STRING", True, "Combined outcome across all applicable checks: pass | fail | not_evaluable | null."),
        Col("coverage", "STRING", False, "Review evidence coverage: complete | partial | unavailable."),
        Col("incomplete", "BOOLEAN", False, "True when asks or checks were incomplete or errored."),
        Col("blocked", "BOOLEAN", False, "True when review evidence is blocked or unreadable."),
        Col("held_out", "BOOLEAN", False, "True when the question is a held-out benchmark item."),
        Col("primary_review", "STRING", True, "Primary review direction: improve_benchmark | investigate | null."),
        Col("findings_json", "STRING", False, "JSON array of closed ReviewReason dicts."),
        Col("proposal_ids_json", "STRING", False, "Sorted JSON array of linked recommendation_ids."),
        Col("no_proposal_reason", "STRING", True, "Closed code when proposal_ids_json is empty."),
        Col("evidence_refs_json", "STRING", False, "JSON object holding pinned check, trace, attempt and turn IDs only."),
        Col("published_at", "TIMESTAMP", False, "UTC timestamp when this publication batch was staged."),
    ),
    "uc 1.84 (Task 2A): versioned authoritative per-question evaluation decisions, visible only via committed runs.publication_id.",
)

RUN_EVALUATION_RESULTS = Table(
    "run_evaluation_results",
    ("run_id", "publication_id", "cohort", "asker_ref", "measure_id"),
    (
        Col("run_id", "STRING", False, "Evaluation run ID (runs.run_id)."),
        Col("publication_id", "STRING", False, "Content-derived SHA-256 hex digest for this immutable publication batch."),
        Col("cohort", "STRING", False, "Population cohort: overall | level:* | holdout | must_never_break | control | persona:<id>."),
        Col("asker_ref", "STRING", False, "'base' or 'persona:<persona_id>'."),
        Col("measure_id", "STRING", False, "Measure ID (answer_accuracy, source_quality, consistency, conversation_quality, fix_confidence, context_readiness)."),
        Col("policy_version", "STRING", False, "Authoritative evaluation policy version."),
        Col("status", "STRING", False, "Measure status: computed | no_evaluable | not_run | unknown."),
        Col("numerator", "INT", True, "Passing question count; null when denominator is 0."),
        Col("denominator", "INT", False, "Evaluable question count in this cohort."),
        Col("total", "INT", False, "Total member question count in this cohort."),
        Col("value", "DOUBLE", True, "numerator / denominator when denominator > 0; null when denominator == 0."),
        Col("coverage", "STRING", False, "Cohort evidence coverage: complete | partial | unavailable."),
        Col("unknown_reason", "STRING", True, "Closed code explaining why value is null when denominator == 0 or status != computed."),
        Col("member_question_ids_json", "STRING", False, "Sorted JSON array of distinct member question_ids."),
        Col("published_at", "TIMESTAMP", False, "UTC timestamp when this publication batch was staged."),
    ),
    "uc 1.84 (Task 2A): versioned authoritative run-level cohort measures, visible only via committed runs.publication_id.",
)

TABLES: tuple[Table, ...] = (RUNS, QUESTIONS, OBSERVATIONS, SCORES, DIAGNOSES, RECOMMENDATIONS, PERSONAS,
                             MEMORY_RESULTS, SCOPES, BENCHMARK_ITEMS, BENCHMARK_DECISIONS, GENERATE_RUNS,
                             BASELINES, FIX_APPLICATIONS, VERIFICATIONS, GENERATE_PROGRESS,
                             EVAL_IDENTITY_SNAPSHOTS, EVAL_IDENTITY_ASSETS, CALIBRATIONS,
                             SCOPE_OWNER_ENTRIES, PERSONA_ASSUME_CHECKS,
                             MAP_SNAPSHOTS, BENCHMARKS,  # uc 1.33, 1.34, 1.35, 1.37, 1.38, 1.45
                             QUESTION_SET_VERSIONS,  # uc 1.55
                             GRANT_RUNS, APP_SETTINGS,  # uc 1.63; uc 1.74
                             QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS)  # uc 1.84

# The full contract is for an explicitly approved storage migration. Normal
# job bootstrap must not install publication storage, even with the writer on.
PUBLICATION_RUN_COLUMNS = tuple(c for c in RUNS.columns if c.name.startswith("publication_"))
RUNTIME_TABLES = tuple(
    replace(t, columns=tuple(c for c in t.columns if c not in PUBLICATION_RUN_COLUMNS)) if t is RUNS
    else LEGACY_VERIFICATIONS if t is VERIFICATIONS else t
    for t in TABLES if t not in (QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS)
)
# The publication storage, added while publishing is on (app_settings publication_writer, on by default): by the app at
# startup, and by a single installation's runner at prepare if it's still missing. Full columns: runs' and
# verifications' publication columns, and both results tables.
PUBLICATION_STORAGE: tuple[Table, ...] = (RUNS, VERIFICATIONS, QUESTION_EVALUATION_RESULTS, RUN_EVALUATION_RESULTS)
VOLUMES: tuple[tuple[str, str], ...] = (
    ("question_sets", "Question-set YAML files placed by a person (M1)."),
    ("raw", "Raw final poll payload per observation."),
)


def _col_sql(c: Col, *, allow_not_null: bool) -> str:
    not_null = " NOT NULL" if (allow_not_null and not c.nullable) else ""
    comment = f" COMMENT {literal(c.comment)}" if c.comment else ""
    return f"{ident(c.name)} {c.type}{not_null}{comment}"


def table_name(catalog: str, schema: str, table: str) -> str:
    return f"{ident(catalog)}.{ident(schema)}.{ident(table)}"


class DdlError(RuntimeError):
    """The existing schema can't be evolved additively, or can't be read for certain. Names the table or
    column; ``ensure_tables()`` stops before any ALTER of that table."""


def existing_columns(executor: SqlExecutor, full_name: str) -> dict[str, str]:
    """``{column name lower-cased: data_type upper-cased}`` from DESCRIBE TABLE, or DdlError.

    Every row of the column list must be complete: a result marked incomplete, an empty list, a
    column with no type or one listed twice is refused, never read as "missing" or "matching".
    """
    result = executor.execute(f"DESCRIBE TABLE {full_name}")
    if result.incomplete is not None:
        raise DdlError(f"{full_name}: describe incomplete")
    labels = [c.get("name") for c in result.columns]
    if (not all(isinstance(label, str) and label.strip() for label in labels)
            or len(set(labels)) != len(labels) or any(len(row) != len(labels) for row in result.rows)):
        raise DdlError(f"{full_name}: malformed description")
    rows = result.dicts()
    # Managed Delta can append this empty clustering section to plain DESCRIBE.
    # Only the exact terminal pair is metadata. Never stop at the first '#' row.
    if rows[-2:] == [
        {"col_name": "# Clustering Information", "data_type": "", "comment": ""},
        {"col_name": "# col_name", "data_type": "data_type", "comment": "comment"},
    ]:
        rows = rows[:-2]
    columns: dict[str, str] = {}
    for row in rows:
        name = row.get("col_name")
        # The engine uses unpartitioned tables and plain DESCRIBE. Treat an unexpected
        # section or an interrupted list as unknown, never as missing trailing columns.
        if not isinstance(name, str) or not name.strip() or name.strip().startswith("#"):
            if not columns:
                break
            raise DdlError(f"{full_name}: interrupted description")
        if name != name.strip():
            raise DdlError(f"{full_name}: ambiguous column name")
        data_type = (row.get("data_type") or "").strip()
        if not data_type:
            raise DdlError(f"{full_name}.{name}: type unknown")
        if name.lower() in columns:
            raise DdlError(f"{full_name}.{name}: listed twice")
        columns[name.lower()] = data_type.upper()
    if not columns:
        raise DdlError(f"{full_name}: describe empty")
    return columns


def ensure_tables(executor: SqlExecutor, catalog: str, schema: str, tables: tuple[Table, ...] = TABLES) -> list[str]:
    """Create the schema, volumes and tables if missing, then append any new columns.

    Returns the columns added, as ``table.column``. Every table is read and checked before any
    column is added, so an existing column of another type than the contract's (DdlError, naming
    it) or an unreadable table alters no column, though tables checked before it may have been
    created. Columns the contract doesn't name are left as they are. Read back each changed
    table before advancing. A restart re-evaluates the remaining work from storage.
    """
    executor.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(catalog)}.{ident(schema)}")
    for name, comment in VOLUMES:
        executor.execute(f"CREATE VOLUME IF NOT EXISTS {table_name(catalog, schema, name)} COMMENT {literal(comment)}")
    pending = []
    for t in tables:
        full = table_name(catalog, schema, t.name)
        cols = ", ".join(_col_sql(c, allow_not_null=True) for c in t.columns)
        executor.execute(f"CREATE TABLE IF NOT EXISTS {full} ({cols}) USING DELTA COMMENT {literal(t.comment)}")
        have = existing_columns(executor, full)
        for c in t.columns:
            found = have.get(c.name.lower())
            if found is not None and found != c.type.upper():
                raise DdlError(f"{t.name}.{c.name}: type {found} is not the contract's {c.type}")
        missing = [c for c in t.columns if c.name.lower() not in have]
        if missing:
            pending.append((t, full, missing))
    added = []
    for t, full, missing in pending:
        # New columns are always nullable, appended at the end (contract rule).
        new = ", ".join(_col_sql(c, allow_not_null=False) for c in missing)
        executor.execute(f"ALTER TABLE {full} ADD COLUMNS ({new})")
        observed = existing_columns(executor, full)
        if any(observed.get(c.name.lower()) != c.type.upper() for c in t.columns):
            raise DdlError(f"{t.name}: upgrade not confirmed")
        added += [f"{t.name}.{c.name}" for c in missing]
    return added
