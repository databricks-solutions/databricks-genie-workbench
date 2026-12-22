/**
 * TypeScript types matching the Python Pydantic models in backend/models.py
 */

import type { OntologyGraph } from "../components/estate-map/types"

// SQL execution types (used by auto-optimize QuestionDetail)
export interface SqlExecutionColumn {
  name: string
  type_name: string
}

export interface SqlExecutionResult {
  columns: SqlExecutionColumn[]
  data: (string | number | boolean | null)[][]
  row_count: number
  truncated: boolean
  error: string | null
}

// Settings types
export interface AppSettings {
  genie_space_id: string | null
  llm_model: string
  sql_warehouse_id: string | null
  databricks_host: string | null
  workspace_directory: string | null
}

export interface LLMModelInfo {
  name: string
  displayName: string
  isDefault: boolean
  optimizerPromptBudgetChars?: number | null
  contextTier?: "standard" | "long" | null
}

// Space fetch/detail response types
export interface FetchSpaceResponse {
  genie_space_id: string
  space_data: Record<string, unknown>
}

export interface SpaceDetailResponse {
  space: Record<string, unknown>
  scan_result: Omit<ScanResult, "space_id" | "scanned_at"> & { scanned_at?: string } | null
  is_starred: boolean
}

// ===== GenieIQ / Workbench Types =====

export type MaturityLevel = "Trusted" | "Ready to Optimize" | "Not Ready"

export interface CheckDetail {
  label: string
  passed: boolean
  detail?: string | null
  severity?: string | null  // "pass" | "warning" | "fail"
}

export interface ScanResult {
  space_id: string
  score: number
  total: number
  maturity: string
  optimization_accuracy: number | null  // 0.0-1.0, null if never optimized
  checks: CheckDetail[]
  findings: string[]
  next_steps: string[]
  warnings: string[]             // Advisory findings from warning-severity checks
  warning_next_steps: string[]   // Paired with warnings
  scanned_at: string
}

export interface SpaceListItem {
  space_id: string
  display_name: string
  score: number | null
  maturity: string | null
  optimization_accuracy: number | null  // 0.0-1.0, null if never optimized
  is_starred: boolean
  last_scanned: string | null
  space_url: string | null
}

export interface StarToggleRequest {
  starred: boolean
}

export interface AdminDashboardStats {
  total_spaces: number
  scanned_spaces: number
  avg_score: number
  critical_count: number
  maturity_distribution: Record<string, number>
}

export interface LeaderboardEntry {
  space_id: string
  display_name: string
  score: number
  maturity: string
  last_scanned: string | null
}

export interface AlertItem {
  space_id: string
  display_name: string
  score: number
  top_finding: string | null
}

export interface ScoreHistoryPoint {
  score: number
  maturity: string
  optimization_accuracy: number | null
  scanned_at: string
}

export interface OptimizationEvent {
  run_id: string
  status: string
  started_at: string | null
  completed_at: string | null
  best_accuracy: number | null
  convergence_reason: string | null
  triggered_by: string | null
}

export interface SpaceHistory {
  scans: ScoreHistoryPoint[]
  optimization_events: OptimizationEvent[]
}

export interface CurrentUser {
  email: string
  is_admin: boolean
  groups: string[]
  auth_source: string
}

// Benchmark question from Genie Agent JSON
export interface BenchmarkQuestion {
  id: string
  question: string[]
  answer?: {
    format: string
    content: string[]
  }[]
}

// ===== Create Wizard Types =====

export interface UcCatalog {
  name: string
  comment?: string
  is_home?: boolean
}

export interface UcSchema {
  name: string
  catalog_name: string
  comment?: string
}

export interface UcTable {
  name: string
  full_name: string
  catalog_name: string
  schema_name: string
  comment?: string
  table_type?: string
}

export interface ValidateConfigResponse {
  valid: boolean
  errors: string[]
  warnings: string[]
}

export interface CreateWizardSpaceResponse {
  space_id: string
  display_name: string
  space_url: string
}

// ===== Create Agent Chat Types =====

export interface AgentUIElement {
  type: "single_select" | "multi_select" | "config_preview"
  id: string
  label?: string
  options?: { value: string; label: string; description?: string }[]
  config?: Record<string, unknown>
}

export type AgentEventType =
  | "session"
  | "step"
  | "thinking"
  | "tool_call"
  | "tool_result"
  | "message_delta"
  | "message"
  | "created"
  | "updated"
  | "error"
  | "done"

export interface AgentStep {
  step: string
  label: string
  index: number
  total: number
}

export interface AgentThinking {
  message: string
  step: string
  round: number
}

export interface AgentSSEEvent {
  event: AgentEventType
  data: Record<string, unknown>
}

export interface AgentChatMessage {
  id: string
  role: "user" | "assistant" | "tool"
  content: string
  timestamp: number
  ui_elements?: AgentUIElement[] | null
  tool_name?: string
  tool_args?: Record<string, unknown>
  tool_result?: Record<string, unknown>
  is_thinking?: boolean
  is_error?: boolean
  created_space?: { space_id: string; url: string; display_name: string }
  updated_space?: { space_id: string; url: string }
}

// ============================================================================
// Auto-Optimize (GSO) Types
// ============================================================================

// GSO v2 4-task DAG — mirrors backend `_STEP_DEFINITIONS`.
// Baseline evaluation and bounded patch attempts run inside "Optimize".
export const GSO_PIPELINE_STEPS = [
  { stepNumber: 1, name: "Intake & Snapshot" },
  { stepNumber: 2, name: "Benchmark QC & Repair" },
  { stepNumber: 3, name: "Optimize" },
  { stepNumber: 4, name: "Publish & Audit" },
] as const
export const GSO_TOTAL_STEPS = GSO_PIPELINE_STEPS.length // 4
export type GSOPipelineStepName = (typeof GSO_PIPELINE_STEPS)[number]["name"]

// GSO v2 — typed loop terminal reason (arch §5.1 / §7.4), the closed set the
// 03_optimize controller stamps. Mirrors backend `_TYPED_TERMINAL_REASONS`.
// EVAL_BUDGET_EXHAUSTED is emitted by Phase 8's eval-budget cap. Legacy
// free-text reasons / in-progress runs surface as null.
export type GSOTerminalReason =
  | "TARGET_REACHED"
  | "MAX_ATTEMPTS"
  | "NO_NEW_HYPOTHESIS"
  | "EVAL_INVALID"
  | "CONFIG_VALIDATION_FAILED"
  | "LOOP_STATE_INVALID"
  | "EVAL_BUDGET_EXHAUSTED"
  | "INSUFFICIENT_VALID_BENCHMARKS"

// GSO v2 — per-attempt mode. Current optimize attempts use "llm_patch";
// legacy runs may still send "coverage" / "surgical", so wire fields accept
// string fallbacks below. Per-attempt aggregate decision (accept/reject/
// continue) comes from the controller.
export type GSOAttemptMode = "llm_patch"
export type GSODecision = "accept" | "reject" | "continue"

// apply_mode supports three values: "genie_config" (default),
// "uc_artifact" (UC-level changes only), "both" (config + UC).
// The UI currently only exposes "genie_config" and disables "both".
export interface GSOTriggerRequest {
  space_id: string
  apply_mode?: "genie_config" | "uc_artifact" | "both"
  levers?: number[]
  llm_model?: string | null
  // GSO v2 loop knobs (optional; omit ⇒ job defaults 0.90 / 3). target_accuracy
  // is the 0–1 stop-early target; max_attempts bounds the patch/eval loop.
  // The run stops at whichever comes first.
  target_accuracy?: number | null
  max_attempts?: number | null
  workload_warehouse_ids?: string[]
  benchmark_policy: "review_only" | "repair_allowed"
  // Metric view advisor knobs (Prompt 11, MV-D1). Mirror of the `mv_*` fields on
  // `TriggerRequest` in backend/routers/auto_optimize.py. All optional; the run
  // config only sends them when the "Suggest metric views" toggle is on, and
  // `buildOptimizationTriggerRequest` clears every one when it is off.
  // `mv_materialize` is plumbed but has no UI control yet — the materialization
  // path is unbuilt (mv-advisor-gap-report.md:1526); a later prompt adds the
  // control and nothing else here changes.
  enable_metric_view_suggestions?: boolean
  mv_action_mode?: "suggest_only" | "create_and_attach"
  mv_min_confidence?: number | null
  mv_approved_suggestion_ids?: string[]
  mv_consent?: MvConsentPayload | null
  mv_materialize?: boolean
  // Free-text guidance to the optimizer for THIS run (Semantic Blueprint §7,
  // sibling to the Join Advisor). Per-run pass-through advice — not a config edit,
  // not persisted. Omitted when the box is blank. Mirror of `operator_guidance` on
  // `TriggerRequest` in backend/routers/auto_optimize.py.
  operator_guidance?: string | null
}

export interface GSOTriggerResponse {
  runId: string
  jobRunId: string
  jobUrl: string | null
  status: string
  // Resolved loop knobs the run will use (request value or job default).
  targetAccuracy?: number | null
  maxAttempts?: number | null
  benchmarkPolicy?: "review_only" | "repair_allowed"
}

export interface GSOLeverInfo {
  id: number
  name: string
  description: string
}

export interface GSORunStatus {
  runId: string
  status: string
  spaceId: string
  startedAt: string | null
  completedAt: string | null
  baselineScore: number | null
  // Canonical official full-corpus benchmark accuracy headline. The backend guarantees
  // ``optimizedScore >= baselineScore`` (regressions are clamped to baseline,
  // since regressions don't get posted) and ``optimizedScore`` is null while
  // no full-scope iteration > 0 has been evaluated yet.
  optimizedScore: number | null
  // ``0`` can mean the baseline was retained, optimization is still running,
  // or proactive enrichment / recovery produced the winning config without a
  // later lever iteration. ``N > 0`` is the lever iteration that achieved
  // ``optimizedScore``. ``null`` if there's no baseline at all yet.
  bestIteration: number | null
  // Scope of the winning candidate: "full", "enrichment", or "metric_view" (a kept
  // metric-view attach improved the run at iteration 0, MV-D118).
  bestEvalScope?: string | null
  convergenceReason: string | null
  // GSO v2 — typed loop terminal reason (null for legacy free-text reasons /
  // in-progress runs); supersedes parsing convergenceReason on the client. The
  // round-tripped loop knobs (0–1 target; surgical max_attempts) echo what the
  // run is using — null until the loop commits an attempt / for legacy runs.
  terminalReason?: GSOTerminalReason | null
  targetAccuracy?: number | null
  maxAttempts?: number | null
  stepsCompleted?: number | null
  totalSteps?: number | null
  currentStepName?: string | null
}

export interface GSORunSummary {
  run_id: string
  space_id: string
  status: string
  started_at: string
  completed_at: string | null
  best_accuracy: number | null
  best_iteration: number | null
  convergence_reason: string | null
  // GSO v2 — typed loop terminal reason derived from convergence_reason.
  terminal_reason?: GSOTerminalReason | null
  triggered_by: string | null
  llm_model?: string | null
  benchmark_policy?: "review_only" | "repair_allowed" | string | null
  benchmark_mutation_count?: number | null
  /** True when the run has a captured config snapshot (baseline) to revert to.
   * Absent on older backends — treat undefined as "unknown / optimistic" so
   * the Revert button still renders (the backend will 409 if truly missing). */
  has_config_snapshot?: boolean
}

// ── Current version (fingerprint match of live config vs known run versions) ─
// Mirrors `CurrentVersionResponse` in backend/models.py — keep in sync.

export type CurrentVersionStatus =
  | "matched"
  | "mixed"
  | "drifted"
  | "history_incomplete"
  | "no_known_versions"
  | "unavailable"
  | "optimization_in_progress"

export interface VersionMatch {
  run_id: string
  target: "baseline" | "champion"
  started_at?: string | null
  best_accuracy?: number | null
}

export interface CurrentVersionResponse {
  status: CurrentVersionStatus
  /** Most recent version matching both config and benchmarks. */
  current?: VersionMatch | null
  /** Equivalent versions matching both config and benchmarks. */
  also_matches?: VersionMatch[]
  config_match?: VersionMatch | null
  config_also_matches?: VersionMatch[]
  benchmark_match?: VersionMatch | null
  benchmark_also_matches?: VersionMatch[]
  drifted_dimensions?: Array<"config" | "benchmarks">
  /** Live space update_time when known — used by the drift banner. */
  live_update_time?: string | null
}

export type GSORevertConfigTarget = "champion" | "baseline"
export type GSORevertBenchmarkTarget = "current" | "champion" | "baseline"

export interface GSORevertBenchmarkDiff {
  currentCount: number
  targetCount: number
  willAdd: number
  willRemove: number
  willChange: number
}

export interface GSORevertOptions {
  runId: string
  spaceId: string
  championAvailable: boolean
  baselineAvailable: boolean
  benchmarkChampionAvailable: boolean
  benchmarkBaselineAvailable: boolean
  benchmarkDiffs: {
    champion: GSORevertBenchmarkDiff
    baseline: GSORevertBenchmarkDiff
  }
}

export interface GSOPipelineStep {
  stepNumber: number
  name: string
  status: string
  durationSeconds: number | null
  summary: string | null
  inputs: Record<string, unknown> | null
  outputs: Record<string, unknown> | null
}

export interface GSOStageEvent {
  stage: string
  status: string
  durationSeconds: number | null
  startedAt: string | null
  completedAt: string | null
  summary: string | null
}

export interface GSOResourceLink {
  label: string
  url: string
  category: string
}

export interface GSOPatch {
  iteration: number
  lever: number | null
  patch_type: string
  target_object: string
  scope: string
  risk_level: string
  status: string
  command: string | null
}

export interface GSOPatchDetail {
  patchType: string
  scope: string
  riskLevel: string
  targetObject: string | null
  rolledBack: boolean
  rollbackReason: string | null
  command: Record<string, unknown> | string | null
  patch: Record<string, unknown> | string | null
  appliedAt: string | null
}

export interface GSOLeverIteration {
  iteration: number
  status: string
  patchCount: number
  patchTypes: string[]
  scoreBefore: number | null
  scoreAfter: number | null
  scoreDelta: number | null
  rollbackReason: string | null
  patches: GSOPatchDetail[]
}

export interface GSOLeverStatus {
  lever: number
  name: string
  status: string
  patchCount: number
  scoreBefore: number | null
  scoreAfter: number | null
  scoreDelta: number | null
  rollbackReason: string | null
  patches: GSOPatchDetail[]
  iterations: GSOLeverIteration[]
}

export interface GSOPipelineRun {
  runId: string
  spaceId: string
  spaceName?: string
  status: string
  startedAt: string
  completedAt: string | null
  initiatedBy?: string
  baselineScore: number | null
  optimizedScore: number | null
  baselineIteration: number | null
  bestIteration: number | null
  bestEvalScope?: string | null
  // A kept metric-view attach's post-attach score (MV-D121); null when there was none.
  metricViewAttachAccuracy?: number | null
  steps: GSOPipelineStep[]
  stages: GSOStageEvent[]
  levers: GSOLeverStatus[]
  links: GSOResourceLink[]
  convergenceReason: string | null
  // GSO v2 — typed loop terminal reason + round-tripped loop knobs.
  terminalReason?: GSOTerminalReason | null
  targetAccuracy?: number | null
  maxAttempts?: number | null
}

export interface GSOIterationResult {
  iteration: number
  lever: number | null
  eval_scope: string
  // GSO v2 Phase 6 — headline accuracy stays num_correct / num_questions.
  overall_accuracy: number
  // Bug #2 denominator contract. evaluated_count is the denominator of
  // overall_accuracy; total_questions is the pre-exclusion count kept for
  // back-compat. excluded_count reflects runtime exclusions.
  total_questions: number
  evaluated_count?: number | null
  correct_count: number
  excluded_count?: number | null
  rolled_back?: boolean | null
  // GSO v2 Phase 6 — official assessment counts (replace per-judge scores_json).
  // num_correct / num_questions mirror correct_count / total_questions;
  // num_done is the count actually evaluated; num_needs_review counts rows
  // whose native assessment is NEEDS_REVIEW (null on legacy/pre-Phase-6 rows).
  num_correct?: number
  num_questions?: number
  num_done?: number | null
  num_needs_review?: number | null
  // GSO v2 Phase 6 — replaces the retired per-judge `thresholds_met`. Phase 3
  // collapsed acceptance to a single API-accuracy gate; eval_gate_status is
  // the coarse per-iteration outcome ("passed" | "failed" | "rolled_back").
  api_accuracy_gate_met?: boolean
  eval_gate_status?: "passed" | "failed" | "rolled_back" | string
  // GSO v2 Phase 6 — native Genie benchmark eval-run metadata (null on the
  // legacy in-process path).
  eval_run_id?: string | null
  eval_run_status?: string | null
  reflection_json?: string | Record<string, unknown> | null
  // GSO v2 (item 5 + Attempt Ledger) — the EXPLICIT champion flag + loop-state
  // fields, merged from genie_opt_iterations. The UI reads is_champion as
  // authoritative instead of re-deriving idxmax(accuracy). All optional: legacy
  // runs / pre-migration tables omit them. config_json is the FULL effective
  // Genie Agent config for this iteration (raw JSON string).
  is_champion?: boolean
  config_json?: string | null
  attempt_no?: number | null
  attempt_mode?: GSOAttemptMode | string | null
  decision?: GSODecision | string | null
  decision_reason?: string | null
}

// GSO v2 (arch §7.4) — one row per 03_optimize patch attempt. Backed by
// genie_opt_iterations loop-state columns via /runs/{id}/loop-state.
// accuracy/bestAccuracy are 0–100 (as elsewhere in the app). decisionReason
// carries the rejection/rollback explanation so a higher-accuracy-but-rolled-back
// attempt is explained, not hidden.
export interface GSOAttempt {
  attemptNo: number | null
  attemptMode: GSOAttemptMode | string | null
  iteration: number | null
  evalScope: string | null
  lever: number | null
  accuracy: number | null
  bestAccuracy: number | null
  decision: GSODecision | string | null
  decisionReason: string | null
  rolledBack: boolean
  rollbackReason: string | null
  isChampion: boolean
  currentHypothesis: Record<string, unknown> | string | null
  // Per-attempt ledger fields (B2) — also present as run-level aggregates on
  // GSOLoopState. Optional/nullable; absent on legacy runs.
  bestConfigVersionId?: string | null
  nextHypothesis?: Record<string, unknown> | string | null
  doNotRepeat?: unknown[]
  terminalReason: GSOTerminalReason | null
}

// GSO v2 (arch §7.4) — run-level controller loop-state aggregate. targetAccuracy
// is normalized to the 0–1 request scale (per-attempt accuracies stay 0–100).
export interface GSOLoopState {
  bestAccuracy: number | null
  bestConfigVersionId: string | null
  targetAccuracy: number | null
  maxAttempts: number | null
  surgicalAttemptsUsed: number | null
  terminalReason: GSOTerminalReason | null
  doNotRepeat: unknown[]
  nextHypothesis: Record<string, unknown> | string | null
  attemptCount: number
}

// Response of GET /runs/{id}/loop-state. loopState is null + attempts is empty
// for legacy 6-step runs (no loop-state columns).
export interface GSOLoopStateResponse {
  runId: string
  loopState: GSOLoopState | null
  attempts: GSOAttempt[]
}

// GSO v2 Phase 6 — official per-question assessment. The native Benchmark API
// verdict drives a three-valued display state (GOOD/BAD/NEEDS_REVIEW); a row
// is never collapsed to a plain pass/fail boolean.
export type GSOAssessment = "GOOD" | "BAD" | "NEEDS_REVIEW"

// Lightweight official eval-result row (GSO v2 Phase 6). Replaces the retired
// per-judge ASI shape (judge / value / failure_type / confidence);
// `assessment_reasons` is the `failure_type` successor.
export interface GSOQuestionResult {
  question_id: string
  assessment: GSOAssessment | string | null
  assessment_reasons: string[]
}

// Bug #3 — stable exclusion reason codes mirrored from EXCLUSION_* in
// evaluation.py. The UI must degrade gracefully when it sees a code it
// doesn't recognize (server may add new codes before clients update).
export type GSOExclusionReasonCode =
  | "gt_excluded"
  | "both_empty"
  | "genie_result_unavailable"
  | "quarantined"
  | "temporal_stale"
  | string

export interface GSOQuestionDetail {
  question_id: string
  question: string
  generated_sql: string | null
  expected_sql: string | null
  // GSO v2 Phase 6 — `assessment` is the canonical three-valued state
  // (GOOD/BAD/NEEDS_REVIEW). `passed` is kept as a derived convenience
  // (GOOD=true, BAD=false, NEEDS_REVIEW=null) for the Bug #2 denominator math;
  // UI state must read `assessment` so NEEDS_REVIEW is never mislabeled as a
  // plain fail. `assessment_reasons` replaces the retired `judge_verdicts`.
  passed: boolean | null
  assessment?: GSOAssessment | string | null
  assessment_reasons?: string[]
  match_type: string | null
  excluded?: boolean
  exclusion_reason_code?: GSOExclusionReasonCode | null
  exclusion_reason_detail?: string | null
  genie_sample?: string | null
  gt_sample?: string | null
  genie_columns?: string[]
  gt_columns?: string[]
  genie_rows?: number | null
  gt_rows?: number | null
}

// GSO v2 Phase 6 (§3.5) — benchmark provenance ledger. Each entry records a
// benchmark question GSO added / changed, excluded from one run, or recommended
// for prune. `removed` remains for historical ledger rows only.
// in the user's live Genie Agent, with provenance. Backed by
// genie_opt_benchmark_mutations via /runs/{id}/benchmark-changes.
export type GSOBenchmarkOp = "added" | "excluded" | "removed" | "changed" | "prune_recommended"

export interface GSOBenchmarkQuestionState {
  question?: string | null
  sql?: string | null
}

export interface GSOBenchmarkMutation {
  questionId: string | null
  op: GSOBenchmarkOp | string
  before: GSOBenchmarkQuestionState | null
  after: GSOBenchmarkQuestionState | null
  reason: string | null
  loggedAt: string | null
}

export type GSOBenchmarkQualityCategory =
  | "question_quality"
  | "question_sql_alignment"
  | "sql_validity"
  | "data_validity"
  | "review_system"
  | string

export interface GSOBenchmarkQualityFinding {
  question_id: string
  question: string
  source: string
  category: GSOBenchmarkQualityCategory
  code: string
  severity: "warning" | "error" | string
  confidence: number
  explanation: string
  evidence?: unknown
  before?: GSOBenchmarkQuestionState | null
  proposed_question?: string | null
  proposed_sql?: string | null
}

export interface GSOBenchmarkQualityCounts {
  total: number
  trusted: number
  warnings: number
  excluded: number
  review_not_run: number
}

export interface GSOBenchmarkProposedChange {
  question_id?: string | null
  question?: string | null
  proposed_question?: string | null
  proposed_sql?: string | null
  reason?: string | null
}

// GSO v2 (item 7) — benchmark QC metadata from 01_benchmark_qc_and_repair
// (benchmark_qc artifact): the 30–40 window recommendation, repair-try usage,
// and validity findings. `window` is the raw recommendation payload (status +
// counts). New runs exclude repair-exhausted rows and use
// INSUFFICIENT_VALID_BENCHMARKS only when the remaining valid subset is too
// small. BENCHMARK_UNREPAIRABLE is retained for historical runs.
export interface GSOBenchmarkQC {
  validCount: number | null
  persistedCount: number | null
  repairTriesUsed: number | null
  repairMaxTries: number | null
  repairedIds: string[]
  repairSweeps: unknown
  finalValidity: boolean | null
  window: Record<string, unknown> | null
  windowTargetMin: number | null
  windowTargetMax: number | null
  gtCorrectionCandidates: unknown[]
  terminalReason: string | null
  stillInvalidIds: string[] | null
  repairExhaustedIds?: string[]
  repairExhaustedCount?: number | null
  topUpAttempts?: Array<Record<string, unknown>>
  topUpAttemptsUsed?: number | null
  topUpMaxAttempts?: number | null
  topUpBatchSize?: number | null
  topUpStopReason?: string | null
  topUpRequestedCount?: number | null
  topUpGeneratedCount?: number | null
  topUpAcceptedCount?: number | null
  topUpRejectedCount?: number | null
  topUpDuplicateCount?: number | null
  benchmarkPolicy?: "review_only" | "repair_allowed" | string | null
  benchmarkMutationCount?: number | null
  optimizationEligible?: boolean | null
  minimumValidCount?: number | null
  qualityReviewVersion?: string | null
  qualityReviewStatus?: "complete" | "degraded" | string | null
  semanticReviewCoverage?: number | null
  qualityCounts?: GSOBenchmarkQualityCounts | null
  qualityFindings?: GSOBenchmarkQualityFinding[]
  proposedChanges?: GSOBenchmarkProposedChange[]
}

export interface GSOBenchmarkChanges {
  runId: string
  added: GSOBenchmarkMutation[]
  excluded: GSOBenchmarkMutation[]
  removed: GSOBenchmarkMutation[]
  changed: GSOBenchmarkMutation[]
  pruneRecommended: GSOBenchmarkMutation[]
  items: GSOBenchmarkMutation[]
  counts: {
    added: number
    excluded: number
    removed: number
    changed: number
    pruneRecommended: number
    total: number
  }
  // GSO v2 (item 7) — benchmark QC metadata served alongside the ledger.
  qc?: GSOBenchmarkQC | null
}

// GSO v2 (arch §7.3) — one improvement-trajectory rung in the publish record
// (baseline -> patch attempts). Bounded/structural fields only (§3.6
// firewall): no benchmark Q/A or ground-truth SQL.
export interface GSOPublishTrajectoryEntry {
  iteration: number | null
  attemptNo: number | null
  attemptMode: GSOAttemptMode | string | null
  evalScope: string | null
  accuracy: number | null
  deltaVsBaseline: number | null
  bestAccuracy: number | null
  decision: GSODecision | string | null
  rolledBack: boolean
  isChampion: boolean
}

// GSO v2 (arch §7.3) — the publish_and_audit record. The LLM audit summary +
// structured trajectory + concerns + champion pointer + the published/outcome
// verdict gated on the typed terminal reason. targetAccuracy is 0–1.
export interface GSOPublishRecord {
  runId: string | null
  spaceId: string | null
  finalStatus: string | null
  terminalReason: GSOTerminalReason | null
  published: boolean
  publishOutcome: string | null
  championIteration: number | null
  championAccuracy: number | null
  championConfigVersionId: string | null
  targetAccuracy: number | null
  maxAttempts: number | null
  auditSummary: string | null
  improvementTrajectory: GSOPublishTrajectoryEntry[]
  concerns: string[]
}

// Response of GET /runs/{id}/publish. publishRecord is null before the run
// reaches publish, or for legacy runs predating the artifact.
export interface GSOPublishRecordResponse {
  runId: string
  publishRecord: GSOPublishRecord | null
}

// Bug #3 — pre-evaluation quarantine entry (SQL failed EXPLAIN, missing
// permissions, missing ground truth, etc.). Rendered in the Excluded
// section of the iteration drill-down alongside runtime exclusions.
export interface GSOQuarantinedBenchmark {
  question_id: string
  question: string
  reason_code: GSOExclusionReasonCode
  reason_detail: string
}

export interface GSOSchemaAccessStatus {
  catalog: string
  schema_name: string
  read_granted: boolean
  grant_sql: string | null
}

export interface GSOPermissionCheck {
  sp_display_name: string
  sp_application_id: string
  sp_has_manage: boolean
  schemas: GSOSchemaAccessStatus[]
  can_start: boolean
  errors: string[]
  query_usage_signal?: GSOQueryUsageSignal | null
}

export interface GSOQueryUsageSignal {
  status: "system_table_available" | "warehouse_api_available" | "partially_available" | "unavailable"
  system_table_available: boolean
  warehouse_api_available: boolean
  warehouses: { warehouse_id: string; name: string; accessible: boolean }[]
  inaccessible_warehouses: string[]
  system_grant_sql: string | null
}

// Metric view entitlement probe — POST /api/auto-optimize/mv/probe.
// Mirrors MvProbeResult and friends in backend/models.py; update together.
// Distinct from GSOPermissionCheck above, which probes the service principal:
// this one runs under the signed-in user's OBO token.
export type MvCheckStatus = "GRANTED" | "DENIED" | "UNKNOWN"

export interface MvPrivilegeRow {
  label: string
  privilege: string
  securable: string
  status: MvCheckStatus
  detail: string | null
}

// UNKNOWN is the honest answer on a SQL warehouse, which reports only a DBSQL
// version against a floor stated in DBR. For an optional capability the
// generator withholds the feature; for mv_create_edit it does not block (MV-D13).
// observed_warehouse_id is the compute the row was read on — a row observed
// elsewhere does not carry over.
export interface MvCapabilityRow {
  capability: string
  label: string
  required_dbr: string
  observed_version: string | null
  runtime_kind: "DBR" | "DBSQL" | "UNAVAILABLE"
  observed_warehouse_id: string | null
  status: MvCheckStatus
  optional: boolean
  detail: string | null
}

export interface MvProbeResult {
  probe_id: string
  checked_as: string
  auth_identity: "OBO"
  target: string
  checked_at: string
  results: Record<string, MvCheckStatus>
  privileges: MvPrivilegeRow[]
  capabilities: MvCapabilityRow[]
  verdict: "SUFFICIENT" | "INSUFFICIENT" | "UNKNOWN"
  missing: string[]
  // Copy-ready GRANT text. The app never executes it.
  remediation_sql: string | null
  fallback_mode: "suggest_only"
  materialize_consented: boolean
  consent_recorded: boolean
  errors: string[]
  // Prompt 15.8 fix #3 — the space audience (ACL principals with CAN RUN/VIEW/
  // MANAGE), so the consent modal's GRANT preview names a real grantee instead
  // of `<grantee>`. Empty when the ACL was unreadable (modal keeps raw copy).
  audience_grantees: string[]
}

// Body for POST /api/auto-optimize/mv/probe. Mirrors MvProbeRequest in
// backend/routers/auto_optimize.py; the backend accepts the wire key `schema`
// (a Pydantic alias for `schema_name`). source_tables are three-part names.
export interface MvProbeRequest {
  catalog: string
  schema: string
  space_id: string
  source_tables: string[]
  materialize_consented?: boolean
}

// ── Metric view proposals / consent (Prompt 11, MV-D1/D23) ──────────────────
// Mirrors MvConsentPayload / MvProposal / MvProposalsResponse /
// MvSpaceProposalsResponse in backend/models.py; update together. The output-
// screen shapes (MvDdlArtifact, MvLiftReport, MvCreatedObject,
// MvCreatedObjectsResponse, decision/drop) are mirrored below now that Prompt 13
// wires the run output/results panels to them.

// The scoped, recorded authorization carried on a create_and_attach run. Built
// from a SUFFICIENT probe: probe_id keys the consent, checked_as/checked_at are
// the audit pair. Re-verified under OBO at trigger time before any write.
export interface MvConsentPayload {
  granted_by: string
  granted_at: string
  probe_id: string
}

// One advisor proposal (a genie_opt_mv_candidates row). JSON columns arrive
// decoded; confidence_score is 0–100; approved_for_rerun gates create_and_attach
// (MV-D1). run_id is presentational only — never a state/fetch key (MV-D23).
// One member measure of a view-grained bundle (MV-D30). A pre-15.3 single-measure
// proposal reads back as a one-element `measures`, so every proposal is a bundle.
export interface MvProposalMeasure {
  display_name: string | null
  expr: string | null
  dedup_fingerprint: string | null
  recurrence: number | null
  provenance_count: number | null
  benchmark_question_ids: string[] | null
}

// Prompt 15.9 item (d): one provenance id resolved to a human thing. `kind` is
// "sql_snippet" | "trusted_asset" | "gso_patch"; `label` is the display text
// (snippet name / example-question text / "generated-SQL match"); `detail` is the
// snippet expression or lever/iteration when present; `id` is the raw provenance
// id, shown only behind the card's "show raw ids" debug affordance.
export interface MvProvenanceLabel {
  id: string
  kind: string
  label: string
  detail: string | null
}

export interface MvProposal {
  suggestion_id: string
  dedup_fingerprint: string
  target_space_id: string
  run_id: string | null
  candidate_type: string
  confidence_score: number | null
  tier: string | null
  // MV-D32 as-implemented (Prompt 15.7b): score-only tier + coverage-cap flag,
  // persisted so the panel can promote coverage-capped-strong proposals into the
  // default list. null on legacy rows → fall back to the tier-only split.
  uncapped_tier: string | null
  tier_capped_by_coverage: boolean | null
  proposed_object: string | null
  measures: MvProposalMeasure[]
  // MV-D35 (Prompt 15.8) — the facts row: quality gates this row PROVES ran and
  // passed, computed server-side from per-row proof (never persisted). A key is
  // present ONLY when its gate ran ("validated"/"executable" from the servable-
  // body invariant; "no_overlap" from the dedup gate finding no conflicts), so a
  // check that did not run is never rendered. null/absent on rows lacking proof.
  checks: Record<string, string> | null
  score_components: Record<string, unknown> | null
  evidence: Record<string, unknown> | null
  // Prompt 15.9 item (d) — provenance ids resolved to human labels serve-time
  // (example-question text, snippet name, generated-SQL match). The card renders
  // these; the raw ids stay behind a "show raw ids" debug affordance. null when
  // nothing resolved (the card falls back to counts).
  provenance_labels: MvProvenanceLabel[] | null
  provenance: Record<string, unknown> | null
  alternatives: unknown[] | null
  conflicts: unknown[] | null
  requested_mode: string | null
  effective_mode: string | null
  decision: string | null
  decided_by: string | null
  decided_at: string | null
  suppressed_until: string | null
  approved_for_rerun: boolean
  // MV-D34 attach-at-approval marker: true when proposed_object is already on the
  // Agent's data_sources.metric_views (computed serve-time from the live config,
  // the source of truth). The card badges "Attached" instead of re-offering
  // [Create this metric view]. Absent/false on run-scoped and suggest responses.
  attached?: boolean
  // MV-D117: the body predates the current renderer — the accept flow shows a
  // re-scan notice instead of a create action; never ranked first or Recommended.
  stale_body?: boolean
  created_at: string | null
  updated_at: string | null
}

// POST /api/auto-optimize/spaces/{space_id}/mv/create — create-at-approval
// (MV-D34). Mirrors MvCreateAtApprovalRequest/Response in backend/models.py.
export interface MvCreateAtApprovalRequest {
  suggestion_id: string
  probe_id: string
}

export interface MvCreateAtApprovalResponse {
  created: boolean
  degraded: boolean
  // MV-D34 attach-at-approval: whether the view was also shelved on the Agent
  // config in this call. created && !attached is the created-not-attached seam
  // (the PATCH failed, e.g. no CAN EDIT) the card explains.
  attached: boolean
  // MV-D34 idempotent re-approval: true when the view already existed (as a
  // metric view) and this call only (re)attached it — the terminal says
  // "attached an existing view" rather than claiming a fresh create.
  already_existed: boolean
  full_name: string | null
  run_id: string | null
  suggestion_id: string | null
  provenance: string
  // MV-D120: the view's UC owner when it already existed; null for a view this
  // call created. grant_sql is returned only when the caller owns the view.
  owner: string | null
  verdict: string | null
  remediation_sql: string | null
  // Copy-ready GRANT SELECT … TO <optimizer SP>, resolved from the create
  // response so the terminal no longer depends on the proposal DDL fetch.
  grant_sql: string | null
  reason: string | null
  // Workspace URL for the created terminal's Catalog Explorer deep link
  // (…/explore/data/<catalog>/<schema>/<view>). Null → the link is omitted.
  workspace_host: string | null
}

// GET /runs/{run_id}/mv-proposals — the run's proposals, newest first.
export interface MvProposalsResponse {
  run_id: string
  proposals: MvProposal[]
}

// Summary of a space's most recent advice scan, for MV-D31 hydrate-on-mount.
// Every field is DERIVED from the advice run's terminal genie_opt_stages row
// (skip_reason / measures_found from its detail_json), never a new column — the
// panel opens showing "last scanned … — N proposals" instead of a bare button.
// null at the response level ⇒ the space has never been scanned.
export interface MvLastScan {
  scanned_at: string | null
  duration_seconds: number | null
  status: string | null
  skip_reason: string | null
  measures_found: number | null
  proposal_count: number
}

// GET /spaces/{space_id}/mv-proposals — a space's proposals (MV-D23). Same
// MvProposal element type as the run-keyed response so one card renders both.
export interface MvSpaceProposalsResponse {
  space_id: string
  proposals: MvProposal[]
  // MV-D31: present on the unfiltered panel load; null on the re-run gate query.
  last_scan?: MvLastScan | null
}

// POST /spaces/{space_id}/mv/suggest — an on-demand advice run (MV-D23). The IQ
// Scan surface asks the advisor to score a space now, with no optimization run.
// status is the advisor's COMPLETE | SKIPPED | FAILED; skip_reason distinguishes
// the honest empties (no SQL, no candidates, an already-governed estate) from a
// failure, so the panel renders found vs EMPTY vs denial without inferring
// intent from an empty list. proposals is the SAME MvProposal shape the
// space-scoped and run-keyed lists return.
export interface MvSuggestResponse {
  space_id: string
  run_id: string
  status: string
  skip_reason: string | null
  // Prompt 15.3 governance ladder: disambiguates the two NO_CANDIDATES empties.
  // 0 ⇒ nothing recurring found; > 0 with NO_CANDIDATES ⇒ every recurring
  // measure is already governed (the "you're in good shape" confidence empty).
  measures_found: number | null
  error: string | null
  proposals: MvProposal[]
}

// POST /spaces/{space_id}/mv/register — a bring-your-own view (MV-D24).
// full_name is the three-part UC identifier of a metric view the user created
// themselves. suggestion_id is optional: when the user claims the view
// implements a specific proposal, the backend checks the claim by comparing
// dedup fingerprints rather than trusting it.
export interface MvRegisterRequest {
  full_name: string
  suggestion_id?: string | null
}

// One shape carries both the verified and refused states the panel renders:
// registered is the verdict and reason explains a refusal (not a metric view,
// not visible, failed validation, claim mismatch). On success run_id is the
// sentinel advice run hosting the USER_CREATED ledger row and warnings are
// advisory lints that did not block.
export interface MvRegisterResponse {
  registered: boolean
  full_name: string
  provenance: string
  run_id: string | null
  suggestion_id: string | null
  reason: string | null
  warnings: string[]
}

// ── Metric view output-screen shapes (Prompt 13, MV-D21) ────────────────────
// Mirror MvDdlArtifact / MvLiftReport / MvCreatedObject /
// MvCreatedObjectsResponse / decision + drop req-resp in backend/models.py and
// backend/routers/auto_optimize.py; update together.

// GET /runs/{run_id}/mv-ddl — the rendered DDL artifact plus GRANT remediation.
// yaml_text is the immutable rendered body (MV-D22); ddl is the CREATE VIEW
// wrapper; grant_sql is the copy-ready GRANT SELECT, never auto-applied.
export interface MvDdlArtifact {
  suggestion_id: string | null
  dedup_fingerprint: string | null
  proposed_object: string | null
  join_strategy: string | null
  /** The view's source tables, parsed serve-time from the rendered YAML. */
  source_tables: string[] | null
  yaml_text: string | null
  ddl: string | null
  validation: Record<string, unknown> | null
  grant_sql: string | null
}

// Verbatim mirror of the engine's frozen 14-key LiftReport (never reshaped).
// Accuracies/deltas are 0–1 fractions; needs-review is counted separately and
// excluded from both sides of the comparison.
export interface MvLiftReport {
  delta_affected: number
  delta_suite: number
  regressed_question_ids: string[]
  needs_review_count: number
  pre_eval_run_id: string
  post_eval_run_id: string
  question_subset: string[]
  pre_accuracy_affected: number
  post_accuracy_affected: number
  pre_accuracy_suite: number
  post_accuracy_suite: number
  needs_review_question_ids: string[]
  graded_affected_count: number
  graded_suite_count: number
}

// A metric view created under OBO for a run (a genie_opt_mv_created_objects row).
// lift_report is present once the isolated attach eval ran.
export interface MvCreatedObject {
  run_id: string
  suggestion_id: string
  full_name: string
  created_by: string | null
  // MV-D24 create-path discriminator (NULL reads as OBO_CREATED server-side).
  // USER_CREATED = a bring-your-own view the app never drops (frame 8b).
  provenance: "OBO_CREATED" | "USER_CREATED"
  status: "CREATED" | "ATTACHED" | "DETACHED" | "DROPPED"
  attach_patch_id: string | null
  baseline_eval_run_id: string | null
  post_attach_eval_run_id: string | null
  on_regression_action: string | null
  created_at: string | null
  lift_report: MvLiftReport | null
}

// GET /runs/{run_id}/mv-created — the run's created-object ledger. downgrade_reason
// is run-level (why a create_and_attach run was downgraded to suggest_only), and
// is distinct from a per-object DETACHED status (a post-attach regression revert).
export interface MvCreatedObjectsResponse {
  run_id: string
  created: MvCreatedObject[]
  downgrade_reason: string | null
}

// POST /mv/proposals/{suggestion_id}/decision — approve/reject a proposal (MV-D1).
export interface MvProposalDecisionRequest {
  space_id: string
  run_id?: string | null
  decision: "approved" | "rejected"
  suppressed_until?: string | null
}

export interface MvProposalDecisionResponse {
  suggestion_id: string
  decision: "approved" | "rejected"
  approved_for_rerun: boolean
}

// POST /mv/created/{suggestion_id}/drop — explicit OBO drop, DETACHED only (MV-D6).
export interface MvDropRequest {
  run_id: string
  confirm: boolean
}

export interface MvDropResponse {
  suggestion_id: string
  full_name: string
  status: "CREATED" | "ATTACHED" | "DETACHED" | "DROPPED"
  dropped: boolean
}

// ── Semantic model graph (Prompt 12, MV-D23) ────────────────────────────────
// Mirrors MvSemanticGraphNode / MvSemanticGraphEdge / MvSemanticGraph in
// backend/models.py; update together. The base graph is assembled server-side
// from serialized_space + the space-scoped proposals read; the ghosted proposal
// overlay is synthesized client-side from `proposals` (no new payload).

export type MvGovernance = "governed" | "curated" | "ungoverned"

// col: 0 = source/fact tables, 1 = joined dimension tables, 2 = metric views,
// 3 = measure concepts. governance/origin are measure-concept only; proposed is
// set on the client-synthesized ghost MV overlay node. coverage (Prompt 12b
// SQL-coverage lens) is the curated-SQL touch count — 0 is a cold spot, not an
// error; benchmark_question_ids is the evidence-lens question overlay. Both are
// ADDITIVE (optional): a lens-free response omits them and renders unchanged.
export interface SemanticGraphNode {
  id: string
  kind: "table" | "metric_view" | "measure"
  label: string
  col: number
  row: number
  governance?: MvGovernance | null
  origin?: string | null
  proposed?: boolean
  coverage?: number | null
  benchmark_question_ids?: string[] | null
  // Prompt 12e / MV-D33 (metric_view nodes only). true = the MV's YAML was read
  // and parsed, so its `uses` arrows and member tables are proven; false = the
  // read failed, the node renders "definition unavailable" with no arrows;
  // null/undefined = non-MV or no read attempted. Additive.
  definition_available?: boolean | null
  // Prompt 12f (measure nodes only). The attached metric view that already
  // exposes a measure of THIS NAME under a different expression — the collision
  // canonical-expression dedup cannot merge, and the one worth warning about
  // (two definitions, one name). Absent means no collision was proven, never
  // that none exists. Additive.
  overlaps?: string | null
  // Round-5 (table nodes only): the PROVEN fact/dim role, never guessed from
  // column position. "fact" = a metric view's declared source; "dim" = only ever
  // a join target; null/absent = unproven, so the UI shows a neutral "table"
  // rather than mislabelling (the fix for dim_* tables captioned FACT).
  role?: "fact" | "dim" | null
  // Round-5 (measure nodes only): the defining expression and best-effort
  // description, so selecting a measure shows WHAT it computes in the detail
  // panel. expr is null for an ungoverned proposal (name only, no expression).
  expr?: string | null
  description?: string | null
  // Prompt 12f (metric_view nodes only). Read from the MV's YAML alongside the
  // `uses`/join structure MV-D33 already parses, so the curator inset can show
  // what governs a measure's result beyond its expression. All additive and all
  // null when the YAML could not be read (`definition_available === false`) —
  // unreadable stays unproven.
  // The node id of the table the view reads FROM — the root of the inset's join
  // tree. `uses` edges prove membership but not which member is the root, and a
  // root inferred from join direction is wrong whenever the config declares a
  // fact→fact join.
  mv_source?: string | null
  mv_filter?: string | null
  materialization?: string | null
  dimensions?: SemanticGraphDimension[] | null
  // Phase 2 (v4 §6, table nodes only): PARTICIPATING columns (join keys parsed
  // server-side from ON predicates) — never the full column list. Drives the
  // Columns LOD rows and column-accurate ports. Additive: absent → the blueprint
  // falls back to ON-leaf names client-side (Phase 1 behavior).
  columns?: string[] | null
}

// A metric view dimension as declared in its YAML: the name it exposes, the
// expression behind it, and where that expression's columns come from (the MV's
// own source, or a joined table). Mirrors MvSemanticGraphDimension.
export interface SemanticGraphDimension {
  name: string
  expr?: string | null
  binding?: string | null
}

// join edges carry the decoded ON predicate, relationship, and SCD2 flag;
// membership ties a measure to its MV; replaces is the client overlay's dashed
// "tables freed" edge. weight (Prompt 12b) is the curated-SQL traversal count on
// join edges — ADDITIVE, absent on a lens-free response.
// uses (Prompt 12e / MV-D33) links a metric view to a table it sources — the
// proven at-rest arrow and the member set the select-time boundary wraps;
// emitted ONLY for an MV whose YAML parsed (arrows require proof).
export interface SemanticGraphEdge {
  from: string
  to: string
  // "governs" is a CLIENT-ONLY overlay edge (SemanticModelTab.withOverlay): a
  // proposed metric view → the loose measure it would govern. The backend never
  // emits it; it exists so the proposal overlay can draw a "would govern →" link
  // without moving the measure out of the Space-config box.
  // "derives" (round-7) links a measure → a table its expression is built from.
  // The backend emits it for measures with a readable expr; the graph renders it
  // ONLY when the measure is selected, so clicking a Space-config (loose) measure
  // lights up its source tables (loose measures otherwise carry no lineage edge).
  kind: "join" | "membership" | "replaces" | "uses" | "governs" | "derives"
  on?: string | null
  relationship?: string | null
  scd2?: boolean
  weight?: number | null
  // Phase 2 (v4 §6, join edges only): parsed column endpoints of `on` —
  // `from_column` on the `from` side, `to_column` on the `to` side — so join
  // lines terminate at exact column ports. Additive: absent → the blueprint
  // parses the `on` leaf names client-side (Phase 1 behavior).
  from_column?: string | null
  to_column?: string | null
}

// GET /spaces/{space_id}/semantic-graph — the space's semantic model.
// coverage_status/coverage_reason (Prompt 12b) report the SQL-coverage lens in
// the MV-D15 vocabulary (COMPUTED | EMPTY | UNAVAILABLE) — ADDITIVE, optional.
export interface SemanticGraphResponse {
  space_id: string
  nodes: SemanticGraphNode[]
  edges: SemanticGraphEdge[]
  proposals: MvProposal[]
  coverage_status?: string | null
  coverage_reason?: string | null
}

// Join Advisor (Semantic Blueprint v4 §7). Mirrors backend/models.py
// JoinCandidate / JoinCandidatesResponse / JoinAdviceResponse. A candidate is
// ADVICE to the optimizer — seeding it never edits serialized_space; the next
// Auto-Optimize run validates and adds it itself. `probe` is the warehouse
// containment ratio in [0,1], or null when no warehouse could probe it.
export interface JoinCandidate {
  id: string
  from: string
  fromCol: string
  to: string
  toCol: string
  rel: "N:1" | "1:1"
  match: "fk" | "name-type" | "probe"
  probe: number | null
  note?: string | null
}

export interface JoinCandidatesResponse {
  space_id: string
  status: "ok" | "fully_connected" | "no_candidates" | "no_metadata" | "no_warehouse"
  candidates: JoinCandidate[]
}

export interface JoinAdviceResponse {
  space_id: string
  seeds: JoinCandidate[]
  updated_at?: string | null
  seeded_by?: string | null
}

// Mirrors backend/models.py SpaceAccess (GET /api/spaces/{space_id}/access).
export type SpaceAccessLevel = 'view' | 'edit' | 'manage'
export interface SpaceAccess {
  space_id: string
  level: SpaceAccessLevel | null
}

// ===== Genie One Eval (api/openapi.yaml 1.2) =====
// Mirrors the contract's component schemas field for field; "?" marks a
// property the schema doesn't require. Schema
// names are the Pydantic class names. Routes live under /api/genie-one-eval.

export interface ErrorResponse {
  detail: string
}

/** 1.187: GET /benchmarks?runs=false's 503 while the SQL warehouse starts (isWarehouseStarting). */
export interface WarehouseStartingError {
  detail: string
  code: "warehouse_starting"
}

/** 1.162: `asking_group` replaces `eval_sp`; no row in this build uses it yet. */
export type GrantIdentity = "app_sp" | "asking_group"
/** `not_yet_observed`: an `asking_group` row before a finished run as the group recorded it; never blocks Start. */
/** `not_configured` (api 1.161): an optional setting left empty (the trace table); nothing is probed, and it never blocks Start. */
export type GrantProbeStatus = "ok" | "missing" | "unknown" | "not_yet_observed" | "not_configured" | "not_applicable"

export interface GrantStatus {
  /** One of the contract's info.x-grant-ids. */
  id: string
  identity: GrantIdentity
  object: string
  privilege: string
  status: GrantProbeStatus
  required: boolean
  /** SQL for UC grants with the resolved application ID; a short instruction otherwise. */
  grant_sql: string
  needed_for: string[]
  /**
   * Optional: `config` when `GET /config` probes it, `run` when it is the
   * newest run's record; absent means `config`. A `run` row never blocks Start.
   */
  source?: GrantSource
  /**
   * Optional: on `app_sp.domains_api.read` with status `ok` only, how many domains the
   * app service principal's Domains list returns; null or absent on every other row and status.
   */
  domains_readable?: number | null
  /** Optional: with `source: run`, the run whose record gives `status`; null before any run. */
  recorded_run_id?: string | null
  /** Optional: with `source: run`, that run's `started_at`; null before any run. */
  recorded_at?: string | null
  /** Optional: on the trace table row with status ok, the newest span of the engine's asks (30 days); else null. */
  observed_at?: string | null
  /**
   * Optional: on `asking_group` rows, the asking group's ID from the newest finished run
   * that asked as it; null before it or when unknown. Absent on `app_sp` rows.
   */
  principal?: string | null
  /** api 1.181: the row's feature stage from the server's table; absent where none is named. */
  stage?: "ga" | "public_preview" | "beta"
  /** api 1.181: the stage's words from the server (Beta, Public Preview); absent for ga and with no stage. */
  stage_label?: string
  /**
   * Optional (api 1.134): a reason code for the status where the row's x-probe names one:
   * `app_sp.trace_store.write` missing gives `trace_store_unreachable`. 1.136:
   * `app_sp.trace_tables.read_write` missing gives `trace_tables_not_created` or `trace_tables_no_grant`, and
   * `eval_sp.trace_tables.read_write` missing gives `trace_tables_no_grant`. Null or absent otherwise.
   */
  reason?: string | null
}

export type GrantSource = "config" | "run"

/** api 1.62: `GET /availability`, the tab's read: settings only, never a probe (404 off, 403 no access). */
export interface GenieOneEvalAvailability {
  enabled: boolean
  configured: boolean
}

export interface GenieOneEvalConfig {
  enabled: boolean
  /** Per-request capability; never restored from the checklist cache. */
  advisor_enabled?: boolean
  /** Job ID and schema settings are present. */
  configured: boolean
  catalog: string | null
  schema: string | null
  job_id: number | null
  /** False when configured is false or any required grant is missing; unknown doesn't block. */
  can_start: boolean
  /** GENIE_ONE_EVAL_GROUP is non-empty; never the group's members. */
  group_configured: boolean
  grants: GrantStatus[]
  /** 1.24; the x-grant-ids rows this install doesn't list in `grants`, and why. Absent from a pre-1.24 backend. */
  not_used?: NotUsedCheck[]
  /** 1.10; absent means false. Only an admin may uncheck the history-clearing box (POST /runs answers 403 otherwise). */
  caller_is_admin?: boolean
  /** 1.54; when the grant probes behind this checklist started (UTC ISO); absent from a pre-1.54 backend, null when unknown. */
  checked_at?: string | null
  /** api 1.70: each owner source's state; absent from a pre-1.70 backend. */
  owner_sources?: OwnerSource[]
  /** The ship guard, G1E_RUN_GRANTS_AS_ME. Absent or false: no "Run these grants as me". */
  run_grants_as_me?: boolean
  /** api 1.158: one Setup row pair per group in use; absent or [] when none. */
  act_as?: ActAsRow[]
}

/** api 1.158: the ready request for a group's manager. Text only; nothing is sent by the app. */
export interface ManagerRequest {
  to: string
  subject: string
  what: string
  why: string
  permissions_url: string
  app_name: string
  person_name: string
  one_command: string
}

/** api 1.158: GET /api/genie-one-eval/groups/check, the picker's named-group check. */
/** api 1.231: one account group the person belongs to (GET /groups/mine). */
export interface MyGroup {
  name: string
  group_id: string
}

/** api 1.231: the picker's list, the person's own account groups a run could ask as, and the default's name. */
export interface MyGroups {
  groups: MyGroup[]
  default?: string | null
}

export interface GroupCheck {
  name: string
  group_id?: string | null
  status: "ready" | "waiting_for_manager" | "cannot_act" | "unknown_until_run" | "not_found" | "not_eligible"
  member: boolean | null
  you_can_act: "ok" | "missing" | "unknown"
  app_can_act: "ok" | "missing" | "unknown"
  manager_request?: ManagerRequest | null
}

/** api 1.158: one group's Setup row pair; each Fix is the manager request. */
export interface ActAsRow {
  group_name: string
  group_id?: string | null
  app_can_act: "ok" | "missing" | "unknown"
  you_can_act: "ok" | "missing" | "unknown"
  fix: "manager_request"
  manager_request?: ManagerRequest | null
}

/** api 1.158: one asking run of a run; its results open in Genie One with `aid=group_id`. */
export interface AskingRun {
  group_name: string
  group_id?: string | null
  asking_run_id: string | null
  run_page_url?: string | null
  status?: string | null
  error?: string | null
  submitted_at?: string | null
  /** api 1.166: the asking run's own clearing; null when it never reached the clearing. */
  history?: AskingRunHistory | null
}

/** api 1.166: an asking run's clearing, counts only. */
export interface AskingRunHistory {
  status: "cleared" | "not_cleared"
  reason: "preview_off" | "forbidden" | "run_in_progress" | "delete_failed" | "error" | null
  deleted: number | null
  failed: number | null
}

/** 1.162: the asking group a scope or a run names, by display name and ID. */
export interface AskingGroupRef {
  name: string
  group_id?: string | null
}

/** 1.162 (ID-4 item 2): the asking group a run would ask as if it started now (GET /asking-group). */
export interface AskingGroupChoice {
  name: string
  group_id: string | null
  source: "chosen" | "default"
}

/** api 1.70: one owner source and whether it grants. */
export interface OwnerSource {
  /** api 1.156: source 3 (owner_setting) is retired. */
  source: "owners_list" | "domain_owners" | "creator"
  state: "ok" | "out"
  reason: "domains_scope_missing" | "domains_unreadable" | "owner_ids_unresolved" | "table_tags_unreadable" | null
}

/** api 1.70: why a question is redacted for this caller; never names the asset. */
export interface Redaction {
  reason: "cites_unreadable_asset" | "read_check_failed"
  owner_check_incomplete: boolean
}

/** api 1.70: one Owners setting entry (uc 1.35 scope_owner_entries) and its state. */
export interface OwnerEntry {
  entry_id: string
  domain_id: string
  tag_key: string
  principal_kind: "user" | "group" | "service_principal"
  principal: string
  added_by: string
  added_at: string
  expires_at: string | null
  ended_by: string | null
  ended_at: string | null
  state: "live" | "expired" | "ended" | "stale" | "cant_check"
}

/** api 1.70: GET /owners. 1.156: the caller's domains with their owners; entries retired. */
export interface OwnerEntryList {
  /** Retired: listed once to set in Catalog Explorer; none grants. */
  entries: OwnerEntry[]
  domains_readable: boolean
  /** The Domains list as the signed-in caller sees it; null when unreadable, absent from an older backend. */
  domains?: OwnerDomain[] | null
  domains_unreadable?: "no_user_token" | "refused" | null
}

/** api 1.156: an owner ID and its name; name null is an owner the app can't name. */
export interface DomainOwnerName {
  id: string
  name: string | null
}

/** api 1.156: one domain of the caller's Domains list, with its own owner fields. */
export interface OwnerDomain {
  domain_id: string
  tag_key: string
  name: string | null
  business_owners: DomainOwnerName[]
  technical_owners: DomainOwnerName[]
  catalog_explorer_url: string | null
}

/** api 1.24: a setup row this install doesn't use; never probed. */
export interface NotUsedCheck {
  id: string
  needed_for: string[]
  /** install_unknown (api 1.25): the app couldn't read the job, so whether the row is needed is unknown. */
  why: "m2_not_installed" | "install_unknown" | "runs_trace_as_app" // 1.146; 1.162 removes no_eval_secret_scope
}

export type QuestionKind = "target" | "must_never_break"

export type QuestionSetSource = "volume" | "dataset"

export interface QuestionSetInfo {
  /** Volume path, or the dataset name; the value POST /runs takes. */
  ref: string
  /** File name without .yaml, or the dataset name after dataset_. */
  name: string
  scope: string | null
  kind: QuestionKind | null
  question_count: number | null
  /** SHA-256 of the file bytes, or the dataset digest of the newest run that used it. */
  version: string | null
  /** First validation error, or null. */
  error: string | null
  /** M2; absent means volume (every entry). */
  source?: QuestionSetSource
}

/** api 1.86: what a panel button did. A note never acts; its button already called its REST route.
 *  api 1.92: verdict_recorded (observation_ref, verdict), sources_corrected (draft_id, question_id, revision) and
 *  run_finished (run_id, status: a final run status). */
export interface ChatNote {
  kind:
    | "draft_saved"
    | "run_started"
    | "fact_confirmed"
    | "fix_marked_applied"
    | "retest_started"
    | "verdict_recorded"
    | "sources_corrected"
    | "run_finished"
    | "draft_opened"
    | "draft_edited" // api 1.126: the person's confirm-card edit (draft_id, revision)
    | "live_asked" // api 1.130: the live card started an ask (question_id, observation_ref)
    | "live_answered" // api 1.130: its answer ended (question_id, observation_ref, status completed | incomplete)
  draft_id?: string
  revision?: number
  question_set_ref?: string
  question_id?: string
  run_id?: string
  recommendation_id?: string
  observation_ref?: string
  verdict?: "right" | "wrong"
  /** run_finished's final run status; api 1.130: live_answered's answer status, completed or incomplete. */
  status?: "succeeded" | "partial" | "failed" | "cancelled" | "completed" | "incomplete"
}

/** api 1.86: the turn's draft tool wrote a revision; the panel re-reads the draft. */
export interface ChatDraftChanged {
  draft_id: string
  revision: number
}

/** api 1.86: the agent asks the user to press Save (question_set_ref null) or Run; it never saves or runs. */
export interface ChatConfirm {
  action: "save" | "run"
  draft_id: string
  revision: number
  question_set_ref: string | null
}

/** api 1.86: the turn linked a run to the session; the panel follows it. */
export interface ChatRunLinked {
  run_id: string
}

/** api 1.86: one chat turn. `message` is empty for a continuation round. */
export interface ChatTurnRequest {
  /** Maximum 10000 characters. */
  message?: string
  /** 32 lower-case hex characters; omit or null to start a session. */
  session_id?: string | null
  /** Up to 20 notes: the panel's button records since the last turn. */
  notes?: ChatNote[]
  /** api 1.94: one of GET /api/models' names, honoured on a session's first round only. */
  model?: string | null
}

/** api 1.105: one tool step a Chat card is drawn from, as the stream's tool_result carried it. */
export interface ChatHistoryStep {
  tool: "offer_try" | "run_results" | "offer_action" | "ask_to_save" | "ask_to_run"
  result: unknown
}

export interface ChatHistoryMessage {
  role: "user" | "assistant"
  content: string
  /** api 1.105: an assistant message's card steps, in the order they ran; null or absent when none. */
  steps?: ChatHistoryStep[] | null
}

/** api 1.88: the draft's version the panel last saved in this session. */
export interface ChatSessionSaved {
  revision: number
  question_set_ref: string
}

/** api 1.86: the caller's Chat session. Someone else's, or an expired one, is 404. */
export interface ChatSession {
  session_id: string
  history: ChatHistoryMessage[]
  draft_id: string | null
  run_ids: string[]
  /** api 1.88: null before a save; absent from a pre-1.88 backend. */
  saved?: ChatSessionSaved | null
}

/** api 1.226: Eval Advisor review chat request & validated response shapes. */
export interface ReviewChatTurnRequest {
  run_id: string
  turn_id: string
  message: string
  session_id?: string | null
  publication_id?: string | null
  benchmark_id?: string | null
  benchmark_version?: number | null
  focus_question_id?: string | null
  focus_repeat_num?: number | null
  focus_turn_num?: number | null
  focus_recommendation_id?: string | null
  focus_retest_run_id?: string | null
  asker?: string
}

export type ReviewChatDestinationKind = "answer" | "sources" | "ground_truth" | "suggestion"

export interface ReviewChatDestination {
  kind: ReviewChatDestinationKind
  label: string
  question_id?: string | null
  recommendation_id?: string | null
  repeat_num?: number | null
  turn_num?: number | null
}

export interface ReviewChatEvidenceRef {
  handle: string
  label: string
}

export interface ReviewChatGuideRef {
  section_id: string
  citation_label: string
  bundle_revision: string
}

/** Response-only projection; only next.binding authorizes a citation action. */
export interface ReviewChatBlocks {
  lead: string
  this_run: { text: string; handles: ReviewChatEvidenceRef["handle"][] }[]
  next: {
    text: string
    binding?: { handle: ReviewChatEvidenceRef["handle"]; destination: ReviewChatDestination }
  }
  clarifying_question?: string
  suggested_wording?: string
}

export interface ReviewChatMessage {
  role: "user" | "assistant"
  turn_id: string
  content: string
  verified: boolean
  evidence_citations: ReviewChatEvidenceRef[]
  guide_citations: ReviewChatGuideRef[]
  ui_elements: ReviewChatDestination[]
  blocks?: ReviewChatBlocks
  /** api 1.229: the Advisor's own words on a verified reply, kept only when they match the evidence. */
  note?: string
}

export interface ReviewChatSession {
  session_id: string
  run_id: string
  publication_id: string | null
  asker: string
  active_turn_id: string | null
  messages: ReviewChatMessage[]
}

export interface ReviewChatTurnCancelResponse {
  session_id: string
  turn_id: string
  status: "cancelled" | "cancel_unconfirmed" | "already_finished"
  confirmed: boolean
  message: string
}

/** api 1.86: a draft question set. Only its owner reads or edits it (anyone else 404). */
export interface DraftSource {
  /** question_set 1.12: dashboard added; snippet is refused on save for a 1.12 file (it names no source). 1.32: an
   * MCP server (its service as ref) or a skill (its name), matched by the observation's tool calls, never a citation. */
  kind: "page" | "table_or_metric_view" | "agent" | "snippet" | "dashboard" | "mcp_server" | "skill"
  ref: string
  /** 1.108: the asset's display name, kept as written; shown in place of ref, never matched on. */
  name?: string
}

/** api 1.115: one (service, tool) pair Genie One called in the caller's own runs. */
export interface SeenTool {
  service: string
  tool: string
  calls: number
  runs: number
}

/** api 1.115: listToolsSeen's reply. */
export interface ToolsSeen {
  tools: SeenTool[]
  /** How many of the caller's own runs were read (at most the 50 newest). */
  runs_read: number
}

/** api 1.112: an expected tool: a tool or skill by its tool name, or an MCP server by its service name. */
export interface DraftTool {
  name: string
  kind: "mcp" | "skill" | "tool"
  /** Display only; shown in place of name, never matched on. */
  display_name?: string
}

export interface DraftQuestion {
  calculation_options?: { item_id: string; label: string }[]
  id: string
  question: string
  /** The ideal answer (question_set 1.11); graded by the correctness judge (question_set 1.15). */
  expected_answer: string | null
  /** Each names a number or a double-quoted value (question_set 1.11). */
  expected_facts: string[]
  expected_sources: DraftSource[]
  /** api 1.112: the tools Genie One should use, graded by right_tool beside the sources; empty when none. */
  expected_tools?: DraftTool[]
  // always sent by the backend; optional here so a client may build one bare.
  /** How the question came in; generated: a generated benchmark's item, whose ground truth is corrected. */
  origin?: "chat" | "csv" | "generated"
  /** Graded Wrong and waiting for Fix facts; save leaves it out while it has no facts. */
  needs_facts?: boolean
  /** Set only by accept_answer: the Databricks user id whose Right verdict kept the answer. */
  graded_by?: string | null
  verdict_trace_id?: string | null
  verdict_assessment_id?: string | null
  /** api 1.114: persona_id -> that persona's own expectation; empty when none. */
  personas?: Record<string, DraftPersonaExpectation>
  /** api 1.126: a conversation's turns, turn 1 first; empty for a single question. */
  turns?: DraftTurn[]
  /** api 1.126: a conversation's goal; null when none. */
  goal?: string | null
}

/** api 1.126: one turn of a draft conversation, its own ground truth. */
export interface DraftTurn {
  turn: number
  question: string
  expected_answer: string | null
  expected_facts: string[]
  expected_sources: DraftSource[]
  expected_tools?: DraftTool[]
  needs_facts?: boolean
  graded_by?: string | null
  verdict_trace_id?: string | null
  verdict_assessment_id?: string | null
}

/** api 1.126: where a draft saves, changed before its first save. */
export interface RetargetDraftRequest {
  revision: number
  /** An authored benchmark's next version, or null: a new benchmark at the first save. */
  benchmark_id: string | null
}

/** api 1.114: one persona's expectation of a draft question; its fields override the question's. */
export interface DraftPersonaExpectation {
  expect: "answer" | "partial" | "refusal"
  expected_answer?: string | null
  expected_facts?: string[] | null
  expected_sources?: DraftSource[] | null
}

/** api 1.89: one of the caller's drafts, without its questions. */
export interface DraftSummary {
  draft_id: string
  name: string
  revision: number
  revision_saved?: boolean
  question_count: number
  updated_at: string
  /** api 1.104: Draft.benchmark_id, the benchmark the draft saves into; null until first saved. */
  benchmark_id?: string | null
  /** api 1.104: Draft.base_version, the version it was opened from or last saved as. */
  base_version?: number | null
}

export interface Draft {
  draft_id: string
  name: string
  /** The caller who created the draft. */
  owner: string
  /** Starts at 1; each accepted edit writes the next. */
  revision: number
  questions: DraftQuestion[]
  created_at: string
  updated_at: string
  /** The authored benchmark the draft saves into; null until a draft that starts one is first saved. */
  benchmark_id?: string | null
  /** The version the draft was opened from or last saved as (0: none yet); save writes the next. */
  base_version?: number | null
  /** api 1.227: this exact revision already has a save receipt; saving it again replies with base_version.
   * Absent from an older server, which is read as not saved. */
  revision_saved?: boolean
  /** api 1.157: sources the stored draft held with no lasting identity (a snippet), left out of
   * questions and named, so a screen says each is not kept. */
  dropped_citations?: DroppedCitation[]
}

/** A citation accept_answer didn't keep as an expected source; api 1.157: or one a draft held
 * with no lasting identity (a knowledge snippet). */
export interface DroppedCitation {
  question_id: string
  kind: string
  ref: string
}

/** The edit route's reply, the draft plus the citations accept_answer dropped (Draft's dropped_citations;
 * api 1.157: with the held sources this edit dropped). */
export interface DraftEditResult extends Draft {
  /** api 1.228: for each question an accept_answer kept, checkable facts proposed from that answer; nothing saved. */
  proposed_facts?: Record<string, string[]>
}

/** One data row of a CSV import, numbered from 1 (the first row after the header). */
export interface CsvRowReport {
  row: number
  status: "added" | "refused"
  /** The added question's ID; null when refused. */
  question_id: string | null
  /** Why the row was refused, in words naming the column; null when added. */
  reason: string | null
}

/** The CSV route's reply, the draft and one report entry per data row. */
export interface DraftCsvResult extends Draft {
  rows: CsvRowReport[]
}

export interface DraftEdit {
  op: "add" | "edit" | "remove" | "accept_answer" | "add_conversation" | "add_turn"
  question_id: string
  question?: string
  expected_answer?: string | null
  expected_facts?: string[]
  expected_sources?: DraftSource[]
  /** api 1.112: the whole list, as expected_sources; empty clears it. */
  expected_tools?: DraftTool[]
  /** Add only; chat when absent. */
  origin?: "chat" | "csv"
  /** A Wrong verdict's waiting state. */
  needs_facts?: boolean
  /** Accept_answer only, the answer's verdict ref `{run_id}:{question_id}:{repeat}`. */
  observation_ref?: string
  /** api 1.114: add or edit: each named persona's entry replaced whole, or null to remove it. */
  personas?: Record<string, DraftPersonaExpectation | null>
  /** api 1.126: add_conversation only: each turn's answer ref, in the order asked (2 to 20). */
  turns?: string[]
  /** api 1.126: add_conversation only: the conversation's goal. */
  goal?: string
  /** api 1.203: add_turn only: the turn's number in the item (the item's next one, 2 to 20).
   *  api 1.204: edit only: the conversation turn (1 to its count) whose ground truth the edit changes (1.230: its expected_tools too). */
  turn?: number
}

export interface DraftEditRequest {
  /** The revision the client read; another current revision is 409. */
  revision: number
  edits: DraftEdit[]
}

export interface CreateDraftRequest {
  name: string
  /** Open the draft from this authored benchmark's newest version. */
  benchmark_id?: string | null
}

export interface SaveDraftRequest {
  calculation_replacements?: Record<string, string>
  revision: number
  /** api 1.120: a new benchmark's name at the first save, as typed; absent: the core's dated default. */
  name?: string
}

/** The benchmark version a save wrote. */
export interface SavedVersion {
  benchmark_id: string
  /** The version written: the draft's base_version + 1. */
  version: number
  /** The version's dataset, the ref POST /runs takes as question_set_ref. */
  question_set_ref: string
  /** needs_facts questions with no facts, left out. */
  skipped: number
  /** api 1.157: sources the draft held with no lasting identity, left out of the version. */
  dropped_citations?: DroppedCitation[]
}

// --- the top-level benchmark (mirrors backend/models.py Benchmark and its routes) ---

export interface Benchmark {
  /** The benchmark key, the <key> of its datasets' names. */
  benchmark_id: string
  name: string
  owner: string
  /** api 1.152: imported, a .yaml question set the one reader lists. */
  source: "generated" | "authored" | "imported"
  /** api 1.152: where its questions came from, set by listBenchmarks; null elsewhere. */
  origin?: "generated" | "chat" | "upload" | "imported" | null
  /** api 1.152: the ref its latest version runs as (POST /runs); null before its first. */
  question_set_ref?: string | null
  /** api 1.152: an imported set's kind; null otherwise. */
  kind?: "target" | "must_never_break" | null
  /** A generated benchmark's scope; null for an authored one. */
  scope_id: string | null
  /** Null before the first version. */
  latest_version: number | null
  /** api 1.147: the latest version's newest run that isn't a retest. */
  latest_run?: ScopeSummaryRun | null
  /** api 1.148: with no latest_run, an earlier version's newest run that isn't a retest. */
  earlier_run?: BenchmarkEarlierRun | null
  /** api 1.152: the series its Overview plots, oldest first, at most 12 (Home's trend). */
  trend?: BenchmarkTrendPoint[]
  created_at: string
  /** When the latest version was written; null before the first. */
  saved_at?: string | null
  /** The latest version's questions by origin; null when not recorded. */
  origin_counts?: OriginCounts | null
}

/** api 1.152: one run on a benchmark's trend, the figure its Overview shows (0 to 1). */
export interface BenchmarkTrendPoint {
  run_id: string
  started_at: string
  value: number
}

/** api 1.148: an earlier version's newest run, for a benchmark whose latest hasn't run. */
export interface BenchmarkEarlierRun {
  version: number
  run_id: string
  started_at: string
}

/** A version's questions by how they came in. */
export interface OriginCounts {
  chat: number
  csv: number
  generated: number
  /** Of the generated, those a person corrected; never added to the total. */
  corrected?: number
}

export interface CreateBenchmarkRequest {
  name: string
  benchmark_id?: string | null
}

export interface BenchmarkVersionEntry {
  benchmark_id: string
  version: number
  /** The ref POST /runs takes. */
  dataset_ref: string
  /** A generated version's count; null for an authored one. */
  item_count: number | null
  created_at: string | null
}

/** One record of an authored version, expected_answer its expected_response. */
export interface BenchmarkRecordItem {
  question_id: string
  question: string
  expected_answer: string | null
  expected_facts: string[]
  expected_sources: DraftSource[]
  /** api 1.112: the record's expected_tool_calls; empty when none. */
  expected_tools?: DraftTool[]
  origin: "generated" | "chat" | "csv"
  graded_by: string | null
  verdict_trace_id: string | null
  verdict_assessment_id: string | null
  /** Graded_by is the caller. */
  graded_by_you?: boolean
  /** api 1.121: the grade the record was saved with, Wrong included; null or absent when ungraded. */
  saved_grade?: SavedGrade | null
  /** A generated item's correction at this version; null or absent when none. */
  correction?: ItemCorrection | null
  /** api 1.128: a conversation record's turns and goal; null or absent for a single question. */
  turns?: BenchmarkRecordTurn[] | null
  goal?: string | null
}

// --- Chat 3: the live ask and the verdict (api 1.90, mirrors backend/models.py LiveAskRequest, VerdictRequest, VerdictResponse) ---

/** api 1.90: the live ask's body. Only `question` is required; the others are the session's run and draft, when there are any. */
export interface LiveAskRequest {
  /** One nonblank question, at most 25,000 UTF-8 bytes. */
  question: string
  /** 32 lower-case hex characters: the caller's own draft, if the ask belongs to one. */
  draft_id?: string | null
  /** The draft's question this ask answers, if any. */
  question_id?: string | null
  /** A Genie One conversation to continue; omit for a new one. Up to 128 characters, [A-Za-z0-9_-]. */
  conversation_id?: string | null
  /** The chat session's interactive run, when one exists; omit for a new run. */
  run_id?: string | null
  /** Chat's session the ask belongs to (the trace's session). */
  session_id?: string | null
}

/** api 1.90: the `started` event, sent before the ask. `contamination.possibly` marks a question first asked as this user. */
export interface LiveAskStarted {
  run_id: string
  observation_ref: string
  question_id: string
  contamination: { possibly: boolean; marked_run_id: string | null }
  /** api 1.127: the Genie One conversation a follow-up continues; null for a new one. */
  conversation_id?: string | null
}

/** api 1.90: a commentary message; replaces the text of that output item. */
export interface LiveAskCommentary {
  index: number
  text: string
}

/** api 1.90: the whole answer so far; replaces, never appends. */
export interface LiveAskFinalAnswer {
  text: string
}

/** The citation kinds of the observation contract (package/observation.yaml). */
export type LiveAskCitationKind =
  | "agent"
  | "table_or_metric_view"
  | "page"
  | "query_result"
  | "conversation"
  | "snippet"
  | "unknown"
  | "web"

/** api 1.90: one citation, once per (kind, ref). `names_a_source` is rules/citations.names_a_source. */
export interface LiveAskCitation {
  kind: LiveAskCitationKind
  ref: string
  label: string
  url: string
  names_a_source: boolean
}

/** api 1.90: the terminal event for an answer. The answer itself streamed already; done carries the refs. */
export interface LiveAskDone {
  observation_ref: string
  trace_id: string | null
  status: "completed" | "incomplete"
  trace_status: "ok" | "failed" | null
  /** api 1.127: the stored observation's Genie One conversation, for a follow-up or a replay. */
  conversation_id?: string | null
}

/** api 1.90: the terminal event for a failure. `message` is words for the person; `code` is the error class only. */
export interface LiveAskError {
  observation_ref: string
  code: string
  message: string
}

/** api 1.90: the caller's Right or Wrong on one live ask. */
export interface VerdictRequest {
  verdict: "right" | "wrong"
  /** Up to 1000 characters; kept as the assessment's rationale. */
  note?: string | null
}

/** api 1.90: the verdict as recorded. `recorded` is false when it was already the caller's current verdict. */
export interface VerdictResponse {
  ref: string
  verdict: "right" | "wrong"
  recorded: boolean
  /**
   * 1.136: MLflow's trace ID, opaque, in either form: `tr-<32 hex>` (an experiment's default
   * storage) or `trace:/<catalog>.<schema>.<prefix>/<32 hex>` (Unity Catalog). Never parsed; in a URL, encoded whole.
   */
  trace_id: string
  assessment_id?: string | null
}

/** api 1.92: the caller's own current verdict on one answer; `verdict` is null when they have recorded none. */
export interface CurrentVerdict {
  ref: string
  verdict: "right" | "wrong" | null
  assessment_id: string | null
  trace_id: string
}

/** api 1.122: one citation of a stored answer; names_a_source as the live citation event says. */
export interface LiveAnswerCitation {
  kind: string
  ref: string
  label: string
  url: string
  names_a_source: boolean
}

/** api 1.122: one tool a live answer called, as the gateway join observed it. */
export interface LiveAnswerTool {
  /** api 1.191: null for a call the trace table established from a turn's own tool span. */
  service: string | null
  tool: string
}

/** api 1.122: a live answer read back for its asker, from the stored observation. */
export interface LiveAnswerView {
  ref: string
  run_id: string
  question_id: string
  question: string | null
  status: "completed" | "incomplete" | "failed" | "error"
  answer: string | null
  citations: LiveAnswerCitation[]
  tool_calls: LiveAnswerTool[] | null
  error: string | null
  /** api 1.127: the stored observation's Genie One conversation; a card read back can go on. */
  conversation_id: string | null
}

/** api 1.98: the caller's own verdict on one of a run's answers. */
export interface RunAnswerVerdict {
  ref: string
  verdict: "right" | "wrong" | null
}

/** api 1.98: GET /runs/{run_id}/verdicts, the caller's verdicts on a run's traced answers. */
export interface RunVerdicts {
  run_id: string
  verdicts: RunAnswerVerdict[]
}

/** The live ask's typed callbacks: one per event name of api 1.90, and onDrop when the connection breaks (the ask goes on
 *  server-side; the caller reads the observation back through its observation_ref). */
export interface LiveAskHandlers {
  onStarted: (e: LiveAskStarted) => void
  onCommentary: (e: LiveAskCommentary) => void
  onFinalAnswer: (e: LiveAskFinalAnswer) => void
  onCitation: (e: LiveAskCitation) => void
  onDone: (e: LiveAskDone) => void
  onError: (e: LiveAskError) => void
  /** As AgentStreamHandlers.onDrop: with an argument, the ask was refused before it began. also a
   *  stream that closed with neither done nor error. */
  onDrop: (refused?: StreamRefused) => void
  /** The server's keepalive, every 15 s while Genie One is quiet: a sign of life for a watchdog. */
  onKeepalive?: () => void
}

export interface StartRunRequest {
  question_set_ref: string
  /** Minimum 1; the server defaults it to 2. */
  repeats?: number
  /** 1.9; absent means true. false on a job that can't take it answers 409 `clear_history_not_declared`. */
  clear_history?: boolean
  /** api 1.158: the asking group by display name; absent means the default rule. */
  asking_group?: string
}

export interface StartRunResponse {
  run_id: string
  job_run_id: number
}

export interface MissingGrantsError {
  detail: string
  missing_grants: string[]
  /** 1.9: absent on the missing-grants 409; set when clearing history was refused (`missing_grants` is []). */
  /** `run_going`: a run of the same set queued or running (missing_grants []). */
  code?: "clear_history_not_declared" | "run_going" | "act_as_missing" | "no_asking_group" | "asking_group_cannot_read"
  /** api 1.158: with act_as_missing, the groups that can't be acted as, with their rows. */
  act_as?: ActAsRow[]
  /** NIGHT-1: with asking_group_cannot_read, each asset the asking group can't read and its GRANTs. */
  unreadable?: AccessBlock[]
  /** api 1.199: with asking_group_cannot_read, the whole run_grants list the refusal names, each with its run ID. */
  run_grants?: RunGrant[]
  /** api 1.199: with asking_group_cannot_read, the scope whose run_grants are named (the ID the run route takes). */
  scope_id?: string | null
}

/** NIGHT-1 (item 2): one asset the asking group can't read, and the GRANTs to the group that fix it. */
export interface AccessBlock {
  asset: string | null
  missing: ("USE_CATALOG" | "USE_SCHEMA" | "SELECT")[]
  grant_sql: string[]
  /** api 1.198: sql (the default) or a Genie Agent share the app needs (no SQL; asset is the agent's ID). */
  kind?: "sql" | "genie_agent_share"
  agent_id?: string | null
  agent_name?: string | null
  permission?: "CAN_MANAGE" | null
}

/** api 1.198: one line of ScopeAccess.run_grants: a SQL GRANT to a group, or a share of a Genie Agent with the app. */
export interface RunGrant {
  /** The ID POST .../access/grants/run takes for this line. */
  id: string
  kind: "sql" | "genie_agent_share"
  /** The securable for a sql line; the agent's ID for a share. */
  asset: string
  /** A group's display name for a sql line; the app's service principal for a share. */
  grantee: string
  sql?: string | null
  agent_id?: string | null
  permission?: "CAN_MANAGE" | null
  /** api 1.201, share only: the Genie Agent's name when it's read; null names the agent by its ID. */
  agent_name?: string | null
  /** api 1.201, share only: the app's service principal display name; null when unknown. */
  grantee_name?: string | null
}

export type EvalRunStatus = "queued" | "running" | "succeeded" | "partial" | "failed" | "cancelled"
export type EvalPhase = "prepare" | "ask" | "grade" | "publish"

/** api 1.85: one persona that asked in a run, with its role group and last Assume check; never a token. */
export interface RunPersona {
  persona_id: string
  name: string
  role_group: string
  status: "ok" | "missing" | "unknown" | "shared_role"
  checked_at?: string | null
  /** api 1.209: why the persona's access is unknown for the run, a fixed code; null when it was read. */
  access_reason?: string | null
  /** api 1.209: the scope's data assets whose access couldn't be told at start, each with its code. */
  cant_tell?: PersonaCantTell[]
}

export interface RunSummary {
  run_id: string
  status: EvalRunStatus
  phase: EvalPhase | null
  question_set_ref: string
  question_set_name: string
  question_set_version: string | null
  triggered_by: string
  /**
   * 1.162 (ID-5 item 4): group for new runs; app and eval_sp stay for history (labelled how they asked).
   * person: a Chat run, asked as the signed-in person (openapi.yaml, RunSummary.eval_identity).
   */
  eval_identity: "app" | "eval_sp" | "group" | "person"
  repeats: number
  started_at: string
  finished_at: string | null
  questions_total: number | null
  questions_passed: number | null
  questions_evaluable: number | null
  /** M2; absent or null from an backend, and null before prepare. */
  set_kind?: QuestionKind | null
  /** M2, the Accuracy column; absent or null from an backend, null until grading finishes. */
  answer_accuracy?: MeasureValue | null
  /** 1.12; absent from a pre-1.12 backend. Whether the run is in MLflow and, if not, why. */
  mlflow?: RunMlflow
  /** 1.15 (M3-G); absent from a pre-1.15 backend, null for a curated set. The scope a benchmark run ran. */
  scope_id?: string | null
  scope_version?: number | null
  /** 1.15 (M3-G); non-null means `GET /runs/{run_id}/scorecard/by-level` applies (api 1.61). */
  benchmark_version?: number | null
  /** 1.21; null unless the run succeeded or is partial. Answer accuracy with its counts. */
  headline?: RunHeadline | null
  /** 1.21; null when the set has no baseline yet or isn't known. */
  baseline?: RunBaseline | null
  /** 1.21; what changed against the baseline. A pair that can't be compared says why. */
  vs_baseline?: ChangeSummary | null
  /** 1.21; the principal an eval_sp run pinned at prepare; null for an app run. */
  eval_principal?: string | null
  /** api 1.75: the evaluation identity's display name prepare recorded; shown on screen, never eval_principal. */
  eval_principal_name?: string | null
  /** api 1.85: the zone the run pinned, or "unset"; null for a run before 1.85. */
  user_timezone?: string | null
  /** api 1.85: the personas that asked (the base run has none); each one's role group and last Assume check. */
  personas?: RunPersona[]
  /** 1.21; the run's fixes still proposed, by owner_role; null unless the run succeeded or is partial. */
  fixes_waiting?: Record<string, number> | null
  /** 1.21; the recommendation_ids this run retests; null for a run that isn't a retest. */
  retest_of?: string[] | null
  /** api 1.147: the run before a retest's fixes, the one its Summary compares with. */
  retest_before_run_id?: string | null
  /** api 1.148: when retest_before_run_id's run started; null when it isn't found. */
  retest_before_started_at?: string | null
  /** api 1.104: the benchmark whose version the run asked (its key); null for a question-set run. */
  benchmark_id?: string | null
  /** api 1.104: that version's dataset, as BenchmarkVersionEntry.dataset_ref names it. */
  dataset_ref?: string | null
  /** api 1.125: how many of the version's follow_up questions prepare held out of the run; null when none. */
  follow_ups_held?: number | null
  /** api 1.143: how many of the pinned version's questions prepare left out of the run, by why; null when none. */
  questions_left_out?: QuestionsLeftOut | null
  /** api 1.185: runs.error as RunDetail.error gives it, through one rule; null when none. */
  error?: string | null
}

/** api 1.143: the pinned version's questions prepare didn't snapshot into the run, by why. */
export interface QuestionsLeftOut {
  awaiting_approval: number
  rejected: number
  retired: number
}

/** 1.21: the newest one someone set, else the set's first run that succeeded. */
export interface RunBaseline {
  run_id: string
  chosen_by: "first_run" | "person"
  set_by: string | null
  set_at: string | null
}

/** 1.21: Answer accuracy as counts. With nothing evaluable, right and value are null, never 0. */
export interface RunHeadline {
  right: number | null
  evaluable: number
  total: number
  value: number | null
  reason: "nothing_evaluable" | null
  not_evaluable: number
  not_evaluable_by_reason: Record<string, number>
  partial: boolean
  consistent: number | null
  consistency_evaluable: number
  /**
   * api 1.138: `["certified", "defined"]` on a benchmark run, whose counts are
   * then its by-level headline's (one figure on every screen); absent on a curated run.
   */
  levels?: ("certified" | "defined")[] | null
  /** api 1.140: this headline's wrong answers by ID, sorted; Wrong answers opens them. */
  wrong_question_ids?: string[] | null
}

/** openapi 1.27: the baseline run a RunDetail names, as `GET /runs/{run_id}` gives these for it. */
export interface BaselineRun {
  run_id: string
  started_at: string
  headline: RunHeadline | null
}

export type ChangeReason =
  | "no_baseline"
  | "is_baseline"
  | "other_set"
  | "not_ready"
  | "other_identity"
  | "identity_unknown"
  | "nothing_shared"

/** 1.21: one run against another of its set; every count is null when they aren't comparable. */
export interface ChangeSummary {
  with_run_id: string | null
  comparable: boolean
  reason: ChangeReason | null
  versions_differ: boolean
  shared_questions: number | null
  evaluable_in_both: number | null
  improved: number | null
  regressed: number | null
  unchanged: number | null
  delta_pts: number | null
}

/** 1.21 `GET /runs/{run_id}/changes`: the question IDs behind each count, null when not comparable. */
export interface RunChanges {
  run_id: string
  baseline: RunBaseline | null
  summary: ChangeSummary
  improved_ids: string[] | null
  regressed_ids: string[] | null
  unchanged_ids: string[] | null
  /** In this run only. */
  new_ids: string[] | null
  /** In the other run only. */
  retired_ids: string[] | null
}

export interface CancelRunResponse {
  run_id: string
  status: "cancelled"
}

export type RouteStageId = "question" | "understood" | "found_sources" | "routed" | "queried" | "answered"

export type RouteStageStatus = "ok" | "miss" | "unknown" | "not_applicable"

/** 1.21: one stage of a repeat's route strip. Nothing observed at a stage is unknown, never ok. */
export interface RouteStage {
  stage: RouteStageId
  status: RouteStageStatus
  labels: string[]
}

export interface FixApplication {
  applied_by: string
  applied_at: string
  before_run_id: string | null
}

export type VerificationResult = "verified" | "no_effect" | "regressed" | "not_enough_evidence"

export interface Verification {
  before_run_id: string
  retest_run_id: string
  improved: number
  regressed: number
  changed: number
  p_value: number | null
  must_never_break_breaks: string[]
  /** api 1.22: how the must-never-break questions were read for this verdict. */
  must_never_break: MustNeverBreakStatus
  result: VerificationResult
  verified_at: string
  /** api 1.165: the RT-1 verdict's parts as counts; null for a row written before uc 1.64. */
  detail?: VerificationDetail | null
}

/** api 1.165: counts only, never question text or IDs. */
export interface DirectEffect {
  schema_version: 1
  kind: "agent_calculation" | "required_citation"
  recovered: number | null
  still_missing: number | null
  excluded: number
  reason: "unavailable" | "incomparable" | "incomplete" | null
}

export interface VerificationDetail {
  direct?: DirectEffect
  control: { read: number; recovered: number; not_recovered: number; p_value: number | null }
  fix: { read: number } | null
  /** Why a fix is Worse, RT-1's order; null when not Worse and for rows before this field. */
  worse_reason?: VerificationWorseReason | null
  held_out: { read: number; now_pass: number }
  inferred: { count: number }
  repeatability: { count: number }
}

export type VerificationWorseReason = "must_never_break" | "recovered_less_than_control" | "more_regressed_than_improved"

export type MustNeverBreakStatus = "checked" | "no_set" | "not_read" | "unproven"

export interface RetestRequest {
  recommendation_ids: string[]
}

/** api 1.149: the run a fix compares with, the person's choice; none: the default. */
export interface MarkAppliedRequest {
  before_run_id?: string | null
}

/** api 1.175: a count of the questions a retest asks beside the fixes' (control, held_out). */
export interface RetestCount {
  count: number
}

/** api 1.175: the questions that would count toward a verdict (key not Inferred), of the fix and of its control. */
export interface RetestDecisive {
  fix: number
  control: number
}

/** api 1.144: planRetest's answer, the runs and questions a start would use. */
export interface RetestPlanView {
  recommendation_ids: string[]
  question_ids: string[]
  before_run_id: string
  /** The set's must-never-break run the retest asks again; null when the set has none. */
  must_never_break_run_id: string | null
  /** The control questions the retest asks beside the fixes' (failed before, not targeted, not held out). */
  control: RetestCount
  /** The held-out questions the retest asks beside the fixes' (reported, never decisive). */
  held_out: RetestCount
  /** The questions that would count toward a verdict (key not Inferred), of the fix and of its control. */
  decisive: RetestDecisive
  /** Whether the retest can give a verdict; false names verdict_reason. api 1.188: whether it can
   * verify the fix (reach Verified); No effect and Worse may still be reachable. */
  can_verdict: boolean
  /** api 1.188: the verdicts the retest can reach, from the engine's verify.verdict.reachable; empty, none. */
  reachable: RetestReachable[]
  /** Why it can't reach Verified. */
  verdict_reason: RetestVerdictReason | null
}

export type RetestReachable = "verified" | "no_effect" | "regressed"

/** Why a retest can't give a verdict, the engine's planner's words. */
export type RetestVerdictReason = "fix_all_inferred" | "fix_below_min_read" | "control_below_min_read" | "no_before_run"

export type RunMlflowStatus = "recorded" | "not_recorded" | "pending"

export type RunMlflowReason = "no_experiment_folder" | "mlflow_unavailable" | "stopped_before_mlflow" | "unknown"

export type RunMlflowStep = "experiment" | "dataset_import" | "dataset_pin" | "run"

/** `RunSummary.mlflow`: read from Delta only, with no MLflow ID or URL. */
export interface RunMlflow {
  status: RunMlflowStatus
  /** Set only with `not_recorded`. */
  reason: RunMlflowReason | null
  /** Set only with `mlflow_unavailable`. */
  step: RunMlflowStep | null
}

/** `conversation`: a link to an earlier Genie One conversation, labelled "Earlier conversation". */
export type CitationKind = "agent" | "table_or_metric_view" | "page" | "query_result" | "snippet" | "unknown" | "web" | "conversation" | "dashboard"

export interface Citation {
  kind: CitationKind
  ref: string
  label: string
  url: string
}

export type CheckOutcomeValue = "pass" | "fail" | "not_evaluable" | "uncalibrated"

export interface CheckOutcome {
  /** Rows_match | citation_match. The combined verdict (scores.repeat = 0). */
  check_id: string
  outcome: CheckOutcomeValue
  reason: string | null
  /** Optional: set only for `reference_no_access`, the object as the reference_sql names it. */
  object?: string | null
}

export type RepeatStatus = "completed" | "incomplete" | "failed" | "error"

export interface RepeatResult {
  repeat: number
  status: RepeatStatus
  error_code: string | null
  deep_link: string | null
  citations: Citation[]
}

export type QuestionOutcome = "pass" | "fail" | "not_evaluable"

/** api 1.87: one other persona's combined verdict on a question. */
export interface PersonaVerdict {
  persona: string
  outcome: QuestionOutcome
  checks: CheckOutcome[]
  /** api 1.200: derived from the persona group's access at run start (readable: the question's expect; not: refusal). */
  expect?: 'answer' | 'partial' | 'refusal' | null
  /** api 1.200: the persona_outcome check's reason (access_leak, missing_access, ...); null when the verdict passes. */
  reason?: string | null
  /** api 1.200: the expected assets this persona's asking group can't read. */
  unreadable?: string[]
  /** api 1.209: why this persona's access is unknown, a fixed code; null when it was read. */
  access_reason?: string | null
  /** api 1.209: the expected assets whose access couldn't be told, each with its code. */
  cant_tell?: PersonaCantTell[]
  /** api 1.113: what this persona was graded against, when the set gives it ground truth of its own. */
  expected?: PersonaExpected | null
}

/** api 1.209: one expected asset whose read access couldn't be told for a persona's group. */
export interface PersonaCantTell {
  asset: string
  reason: string
}

/** api 1.113: each field the persona's own where the set gives one, else the question's. */
export interface PersonaExpected {
  expected_answer: string | null
  expected_facts: string[]
  expected_sources: SourceItem[]
}

export interface QuestionResult {
  question_id: string
  question: string
  kind: QuestionKind
  outcome: QuestionOutcome
  inconsistent: boolean
  repeats_errored: number
  checks: CheckOutcome[]
  repeats: RepeatResult[]
  /** NIGHT-1 (item 2b): the answer failed because the asking group can't read its source; null otherwise. */
  access_blocked?: AccessBlock | null
  /** api 1.70: set when the question is redacted for the caller. */
  redaction?: Redaction | null
  /** 1.111: the grade saved with the benchmark version the run pinned; null when none. */
  saved_grade?: SavedGrade | null
  /** 1.111: the answer verdict differs from saved_grade's. */
  disagrees?: boolean
  /** api 1.144: the one answer verdict (rules/answer.py), as every figure counts it; null
   *  when it counts in none. The screens read this, never the checks. */
  answer_outcome?: "pass" | "fail" | null
  /** api 1.87: each other persona's verdict on this question; empty without personas. */
  personas?: PersonaVerdict[]
  /** api 1.128: a conversation's verdict; null or absent for a single question. */
  conversation?: ConversationVerdict | null
}

/** api 1.128: a conversation's verdict (diagnosis 1.14's check conversation). */
export interface ConversationVerdict {
  turns: number
  outcome: QuestionOutcome
  /** wrong_turn, no_graded_turn or turn_errored; null on a pass. */
  reason: string | null
  wrong_turns: number[]
}

/** api 1.128: one session's answer to one turn. */
export interface ConversationTurnRepeat {
  repeat: number
  status: "completed" | "incomplete" | "failed" | "error"
  final_answer: string | null
  citations: Citation[]
  /** api 1.208: why the answer errored, as ObservationView.error; null or absent when it didn't. */
  error?: ObservationError | null
}

/** api 1.128: one turn of a run's conversation, as a single answer shows. */
export interface ConversationTurn {
  turn: number
  question: string
  outcome: QuestionOutcome
  checks: CheckOutcome[]
  repeats: ConversationTurnRepeat[]
  ground_truth: QuestionGroundTruth | null
  expected_sources: DraftSource[]
  saved_grade: SavedGrade | null
  /** api 1.149: the turn's outcome differs from saved_grade's. */
  disagrees?: boolean
  /** api 1.208: the turn's own sources check; null when withheld, absent from an earlier backend. */
  sources?: QuestionSources | null
}

/** api 1.128: one turn of an authored conversation record. */
export interface BenchmarkRecordTurn {
  turn: number
  question: string
  expected_answer: string | null
  expected_facts: string[]
  expected_sources: DraftSource[]
}

/** 1.111: a question's grade as saved in the benchmark version a run pinned. */
export interface SavedGrade {
  verdict: "right" | "wrong"
  graded_by_you: boolean
}

export interface RunDetail {
  run: RunSummary
  /** "<phase>: <message>"; a run that couldn't clear history has "prepare: genie_one_history <reason>". */
  error: string | null
  job_run_url: string | null
  asks_failed: number
  questions: QuestionResult[]
  /** api 1.183: the run's Genie One target; null for a run that never recorded one. */
  target?: RunTarget | null
  /** api 1.158: the run's asking runs, in the order submitted; [] for a run asking as no group. */
  asking_runs?: AskingRun[]
  /** @deprecated 1.10: true only when `deep_links` is expired; false doesn't mean the links work. Read `deep_links`. */
  deep_links_expired?: boolean
  /** 1.10; absent means unknown. Whether a later clearing deleted this run's Genie One conversations. */
  deep_links?: DeepLinksState
  /** 1.27; absent means not given (read the baseline run). Non-null exactly when `run.baseline` names another run. */
  baseline_run?: BaselineRun | null
  /** 1.15 (M3-G); the same values as `run`'s. */
  scope_id?: string | null
  scope_version?: number | null
  benchmark_version?: number | null
  /** api 1.182: the run's MLflow step errors, names and counts only; [] when none. */
  mlflow_issues?: MlflowIssue[]
  /** api 1.220: authoritative publication routing status for this run. */
  publication?: PublicationInfo | null
}

/** api 1.220: authoritative publication routing status for a run. */
export type PublicationSource = "published" | "legacy" | "unavailable"

export interface PublicationInfo {
  source: PublicationSource
  publication_id?: string | null
  policy_version?: string | null
  reason?: string | null
}

export type ReviewDirection = "investigate" | "improve_benchmark"

export type ReviewCode =
  | "add_expectation"
  | "review_expectation"
  | "clarify_question"
  | "check_answer_difference"
  | "check_definition"
  | "check_headline_mismatch"
  | "compare_sources"
  | "verify_claims"
  | "check_calculation"
  | "judge_disagreement"
  | "saved_grade_difference"
  | "review_failed_check"

export interface ReviewReason {
  direction: ReviewDirection
  code: ReviewCode
  check_id?: string | null
  asker_ref?: string | null
  repeat?: number | null
  turn?: number | null
  answer_passed?: boolean | null
}

export interface ReviewItem {
  question_id: string
  /** api 1.222: human-readable question text for visible non-held-out items (never leaked for withheld items). */
  question_label?: string | null
  primary: ReviewDirection
  reasons: ReviewReason[]
}

export interface RunReview {
  state: "complete" | "partial" | "unavailable"
  clean_confirmed: boolean
  question_count: number | null
  incomplete_count: number | null
  items: ReviewItem[]
  derived_legacy?: boolean
  holdout_present?: boolean
}

/** api 1.182: one recorded MLflow step error: its step, closed reason word and count. */
export interface MlflowIssue {
  step: string
  reason?: string | null
  count?: number | null
}

/** `deep_links` (openapi 1.10): unknown when the run records can't settle it, never guessed. */
export type DeepLinksState = "live" | "expired" | "unknown"

export type PhaseRunStatus = "pending" | "running" | "succeeded" | "failed" | "skipped" | "cancelled"

export interface PhaseStatus {
  name: EvalPhase
  status: PhaseRunStatus
  started_at: string | null
  finished_at: string | null
}

export interface RunProgress {
  status: EvalRunStatus
  phase: EvalPhase | null
  phases: PhaseStatus[]
  questions_total: number | null
  asks_total: number | null
  asks_done: number
  asks_failed: number
  /** Questions with a combined verdict. */
  graded: number
  job_run_url: string | null
  /** 1.24; what clearing the identity's history did; null before prepare records it. */
  history?: HistoryClearing | null
  /** 1.24; runs.error, as `RunDetail.error`; null while nothing failed. */
  error?: string | null
  /** 1.24; the newest recorded asks, newest first, at most 10; none in flight is listed. */
  recent?: RecentAsk[]
}

/** api 1.24: `preflight.genie_one_history`, its counts only. */
export interface HistoryClearing {
  status: "cleared" | "not_cleared" | "skipped"
  /** Null for cleared, opted_out for skipped, else one of the not_cleared reasons (api 1.25: an enum). */
  reason: "opted_out" | "preview_off" | "forbidden" | "run_in_progress" | "delete_failed" | "error" | null
  deleted: number | null
}

/** api 1.24: one recorded ask, without its observation document. */
export interface RecentAsk {
  question_id: string
  question: string
  repeat: number
  status: "completed" | "incomplete" | "failed" | "error"
  latency_ms: number | null
  /** api 1.25: when the ask was made (the observation's asked_at), so grading never reorders the list. */
  asked_at: string
  /** The question has a combined verdict. */
  graded: boolean
}

// ----- Genie One Eval M2 (openapi 1.2, x-milestone M2) -----
// Routes answer 501 NotBuilt when not yet implemented; see `NotBuilt` in lib/api.ts.

export interface MeasureValue {
  /** passed / evaluable, 0 to 1; null when evaluable is 0 or the measure isn't run. */
  value: number | null
  evaluable: number
  total: number
}

export type MeasureId =
  | "answer_accuracy"
  | "source_quality"
  | "consistency"
  | "conversation_quality"
  | "fix_confidence"
  | "context_readiness"
export type MeasureUnit = "questions" | "misses"
/** no_evaluable: show "No evaluable questions" and no number; not_run: show "not run". */
export type MeasureStatus = "computed" | "no_evaluable" | "not_run"

export interface Measure {
  id: MeasureId
  label: string
  /** misses for fix_confidence: evaluable and total count misses. */
  unit: MeasureUnit
  status: MeasureStatus
  value: number | null
  evaluable: number
  total: number
  /** The questions behind the tile, for the filtered Questions tab. */
  failed_question_ids: string[]
}

export type EvalLayer = "context" | "routing" | "agent" | "access"
export type EvalSublayer = "pages" | "metric_views" | "comments" | "domains"

export interface LayerCount {
  layer: EvalLayer
  sublayer: EvalSublayer | null
  count: number
  question_ids: string[]
}

export type CostActualStatus = "pending" | "joined" | "not_evaluable"

export interface RunCost {
  genie_calls: number
  warehouse_statements: number
  /** Count per grader_kind. */
  grader_calls: Record<string, number>
  actual_status: CostActualStatus
  actual_reason: string | null
  /** Null unless joined; never 0 for an unknown cost. */
  dbus: number | null
  list_cost_usd: number | null
}

export interface Scorecard {
  run_id: string
  status: EvalRunStatus
  /** Grading has finished and results are published. */
  ready: boolean
  /** True: every diagnosis is provisional. */
  provisional: boolean
  measures: Measure[]
  misses_total: number
  /** Benchmark fixes and not-evaluable questions count under no layer. */
  misses_by_layer: LayerCount[]
  /** api 1.195: always 0, kept for an older reader; no surface reads it. */
  uncalibrated_questions: number
  cost: RunCost | null
  /** 1.9; absent means 0. Answers (repeats) whose `earlier_conversation` check fails. */
  earlier_conversation_answers?: number
  /** api 1.220: authoritative publication routing status for this run. */
  publication?: PublicationInfo | null
}

export type GraderKind = "exact" | "decision" | "ai" | "human"

export interface CheckScore {
  /** package/diagnosis.yaml check_ids. */
  check_id: string
  /** 0 for the combined verdict. */
  repeat: number
  outcome: CheckOutcomeValue
  reason: string | null
  grader_kind: GraderKind
  grader_ref: string | null
  probability: number | null
  /** Displayable score evidence only. An AI reference comparison may carry a closed pick, never reviewer notes. */
  evidence: Record<string, unknown> | null
  trace_id: string | null
}

/** `tool_call`: Genie One calling an MCP tool on its own; its ref is `<service>:<tool>`, and `at` is null when untimed. */
export type PathEventKind = "step" | "citation" | "handoff" | "sql_table" | "answer" | "error" | "tool_call"

export interface PathEvent {
  seq: number
  kind: PathEventKind
  ref: string | null
  label: string
  at: string | null
}

export type MissingSourceReason = "uncited" | "missing_definition"

export interface MissingSource {
  ref: string
  label: string
  reason: MissingSourceReason
  domain_ref: string | null
}

export interface QueryItemView {
  item_id: string
  sql: string
  source: "mcp" | "handoff"
}

export interface HandoffView {
  status: "matched" | "ambiguous"
  agent_id: string
  question_as_handed_off: string | null
  sql: string | null
  statement_id: string | null
}

export interface ObservationError {
  code: string
  message: string
  retryable: boolean
}

export interface ObservationView {
  repeat: number
  status: RepeatStatus
  error: ObservationError | null
  asked_at: string
  latency_ms: number | null
  final_answer: string | null
  deep_link: string | null
  citations: Citation[]
  query_items: QueryItemView[]
  handoff: HandoffView | null
  /** Always true: the path is what was observed, not internal reasoning. */
  observed: boolean
  /** Empty for a v1 observation. */
  path: PathEvent[]
  missing: MissingSource[]
  path_reasons: string[]
  trace_id: string | null
  trace_status: "ok" | "failed" | null
  scores: CheckScore[]
  /** 1.15 (M3-A); absent or null on and observations. The persona_id that asked, or base. */
  persona?: string | null
  /** 1.15 (M3-A); the authorization identity the audit join reads. */
  run_as?: string | null
  /** 1.15 (M3-A); the turn of a scripted conversation, 1 for the first; null for a single-turn ask. */
  turn?: number | null
  /** 1.21; this repeat's route strip, the six stages in order; absent from a pre-1.21 backend. */
  route?: RouteStage[]
  /** 1.23; each query item's recorded result; absent from a pre-1.23 backend. */
  query_results?: QueryResultView[]
  /** api 1.58: this repeat's answer inventory, graded; absent from a pre-1.58 backend. */
  inventory?: InventoryRow[]
}

/** api 1.23: one query item's result as the ask recorded it, its first 50 sample rows. */
export interface QueryResultView {
  item_id: string
  columns: string[]
  row_count: number
  rows: unknown[][]
  rows_cut: boolean
}

/** api 1.24: the reference result grade recorded, its first 50 rows; never re-run. */
export interface ReferenceResultView {
  columns: string[]
  row_count: number
  rows: unknown[][]
  rows_cut: boolean
}

/** api 1.24: a question's reference query, and its recorded result or null. */
export interface ReferenceView {
  sql: string
  result: ReferenceResultView | null
}

export interface SecondaryFinding {
  step: number
  category: string
  check_id: string
  repeat: number
}

export interface Diagnosis {
  run_id: string
  question_id: string
  step: number
  category: string
  category_label: string
  layer: EvalLayer | null
  sublayer: EvalSublayer | null
  owner_role: string
  asset_ref: string | null
  reason: string
  confidence: "exact" | "ai"
  provisional: boolean
  inconsistent: boolean
  secondary: SecondaryFinding[]
}

/** api 1.232: one requirement a Wrong answer missed, in words. */
export interface VerdictReason {
  check_id: "route_match" | "rows_match" | "facts_match" | "correctness"
  reason: string | null
  text: string
}

export interface QuestionDetail {
  /** Read-only guidance from this question's checks. Never permission to make a change. */
  review_step?: "review_expectation" | "clarify_question" | "review_sources" | "investigate_answer" | "none" | null
  run_id: string
  question_id: string
  question: string
  kind: QuestionKind
  persona: string | null
  outcome: QuestionOutcome
  inconsistent: boolean
  /** Why the question has no diagnosis when it is not evaluable. */
  not_evaluable_reason: string | null
  checks: CheckOutcome[]
  repeats: ObservationView[]
  /** NIGHT-1: as QuestionResult.access_blocked. */
  access_blocked?: AccessBlock | null
  diagnosis: Diagnosis | null
  /** api 1.91: the question's sources check; always set by the 1.91 reader. */
  sources?: QuestionSources | null
  /** Recommendations whose expected_effect includes this question. */
  recommendation_ids: string[]
  /** @deprecated 1.10: the same value as `RunDetail.deep_links_expired`. Read `deep_links`. */
  deep_links_expired?: boolean
  /** 1.10; absent means unknown. The same value as `RunDetail.deep_links`. */
  deep_links?: DeepLinksState
  /** 1.21; the route stage of the diagnosis's step; null with no diagnosis, or for step 6. */
  miss_stage?: "understood" | "found_sources" | "routed" | "queried" | "answered" | null
  /** 1.24; the reference query and its recorded result; null when the question has none. */
  reference?: ReferenceView | null
  /** api 1.70: set when the question is redacted for the caller. */
  redaction?: Redaction | null
  /** api 1.96: the expected answer and facts as this run asked it; absent from an earlier backend. */
  ground_truth?: QuestionGroundTruth | null
  /** 1.111: as QuestionResult's. */
  saved_grade?: SavedGrade | null
  disagrees?: boolean
  /** api 1.144: as QuestionResult's. */
  answer_outcome?: "pass" | "fail" | null
  /** api 1.232: why a Wrong answer is wrong, one line per missed requirement; absent for any other verdict. */
  verdict_reasons?: VerdictReason[] | null
  /** api 1.98: in its benchmark version's held-out slice (the run's stored item); absent from an earlier backend. */
  held_out?: boolean
  /** api 1.128: a conversation's verdict and turns; null or absent for a single question. */
  conversation?: ConversationVerdict | null
  turns?: ConversationTurn[] | null
  /** api 1.220: structured review reasons pinned to this question; omitted when redacted or unavailable. */
  review_findings?: ReviewReason[] | null
  /** api 1.220: authoritative publication routing status for this run. */
  publication?: PublicationInfo | null
}

/** api 1.96: a run question's ground truth as the run asked it; read-only. */
export interface QuestionGroundTruth {
  expected_answer: string | null
  expected_facts: string[]
}

/** api 1.96: one completed repeat's sources, by the one sources rule, on the server. */
export interface RepeatSources {
  repeat: number
  outcome: "pass" | "fail" | "not_evaluable"
  expected: SourceItem[]
  cited: SourceItem[]
  missing: SourceItem[]
  extra: SourceItem[]
}

/** api 1.91: one source, as a cited, expected, missing or extra row. */
export interface SourceItem {
  kind: "agent" | "table_or_metric_view" | "page" | "snippet" | "dashboard" | "web" | "mcp_server" | "skill"
  ref: string
  label: string | null
  /** 1.108: the question's expected source name for this kind and ref, joined by the server; null when none. */
  name?: string | null
}

/**
 * api 1.91: outcome is pass only when every expected source is cited in every completed repeat. The lists show the
 * repeat named by `repeat` (the first failing one, else the first). answer_status "not_checked" when the question has
 * no confirmed expected facts: the answer is never graded and never counts in answer accuracy.
 */
export interface QuestionSources {
  outcome: "pass" | "fail" | "not_evaluable"
  answer_status: "checked" | "not_checked" | "uncalibrated"
  repeat: number | null
  expected: SourceItem[]
  cited: SourceItem[]
  missing: SourceItem[]
  extra: SourceItem[]
  /** api 1.96: each completed repeat's own lists, in repeat order; absent from an earlier backend. */
  per_repeat?: RepeatSources[]
  /** api 1.208: a conversation's block reads its turns; the turn its lists show. null: a single question. */
  turn?: number | null
}

export type ArtifactMediaType = "text/markdown" | "application/sql" | "application/json"

export interface Artifact {
  media_type: ArtifactMediaType
  filename: string
}

export type RecommendationLever = "comment" | "page" | "domain" | "access" | "auto_optimize_seeds" | "benchmark_fix" | "access_removal" | "gso_handoff" | "repeatability_note"  // api 1.164

/** api 1.168: a fix's source question, as the run it came from reads it. */
export interface SourceQuestion {
  question_id: string
  text: string
  run_id: string
  run_started_at: string | null
}

export interface Recommendation {
  /** Lowercase SHA-256 hex. */
  recommendation_id: string
  run_id: string
  theme_id: string | null
  category: string
  lever: RecommendationLever
  action: string
  target_ref: string
  owner_role: string
  owner_ref: string
  proposed_content: string
  evidence: Record<string, unknown>
  expected_effect: Record<string, unknown>
  /** api 1.168: each source question, as the run it came from reads it; none when withheld. */
  source_questions?: SourceQuestion[]
  reach: "asset" | "domain" | "workspace"
  prerequisites: Record<string, unknown>
  /** The only labels shown. */
  confidence: "Likely" | "Possible"
  verification_status: "pending"
  rank_score: number | null
  artifact: Artifact
  /** Workspace link to the target asset; null when it has none (for example a question). */
  open_asset_url: string | null
  /** 1.21; absent means proposed. The fix's one state. */
  fix_state?: FixState
  /** 1.21; who marked it applied and when; null when nobody has. */
  applied?: FixApplication | null
  /** 1.21; the newest verdict; null before one. */
  verification?: Verification | null
}

export type FixState =
  | "proposed"
  | "applied"
  | "retesting"
  | "verified"
  | "no_effect"
  | "regressed"
  | "not_enough_evidence"

export interface LeverGroup {
  lever: string
  recommendations: Recommendation[]
}

export interface OwnerGroup {
  owner_role: string
  owner_ref: string
  levers: LeverGroup[]
}

export interface RunRecommendations {
  run_id: string
  status: EvalRunStatus
  /** False until grading finishes. */
  ready: boolean
  groups: OwnerGroup[]
  /** Historical comparison only. These suggestions belong to their original runs, not this baseline. */
  compared_fixes?: Recommendation[]
  /** api 1.29: each cited agent or Page ref to its most-cited label; absent means not given. */
  agent_names?: Record<string, string>
  /** api 1.220: permission-filtered review queue when include_review=true; absent means unavailable, never clean. */
  review?: RunReview | null
  /** api 1.220: authoritative publication routing status for this run. */
  publication?: PublicationInfo | null
}

export interface RunReport {
  run_id: string
  status: EvalRunStatus
  /**
   * Markdown; null while the run hasn't finished, and for a finished run
   * whose report wasn't written. `status` tells the two apart.
   */
  report: string | null
  /** Null whenever `report` is. */
  report_ref: string | null
  /** api 1.70: a question is redacted for the caller, so the report is withheld. */
  withheld?: boolean
}

export interface MeasureDelta {
  id: string
  label: string
  run: MeasureValue
  with: MeasureValue
  /** (run.value - with.value) x 100; null unless both have evaluable coverage. */
  delta_pts: number | null
}

export type QuestionChange = "flipped_to_pass" | "flipped_to_fail" | "unchanged" | "coverage_changed"

export interface QuestionDelta {
  question_id: string
  question: string
  /** null when the question isn't in that run. */
  run_outcome: QuestionOutcome | null
  with_outcome: QuestionOutcome | null
  change: QuestionChange
}

export interface RunComparison {
  run_id: string
  with_run_id: string
  question_set_ref: string
  question_set_version: string | null
  measures: MeasureDelta[]
  questions: QuestionDelta[]
  /** api 1.183: the two runs' Genie One targets. */
  targets?: RunComparisonTargets | null
  /** api 1.183: the engine's words when the two runs used different targets; null when they agree. */
  target_note?: string | null
}

/** api 1.183: {run, with}, each run's target or null. */
export interface RunComparisonTargets {
  run: RunTarget | null
  with: RunTarget | null
}

/** api 1.183: the first refused repeat of a run that switched to the API. */
export interface RunTargetAt {
  question_id: string
  repeat: number
}

/** api 1.183: a run's Genie One target. `words` is the run's sentence once it switched, else null. */
export interface RunTarget {
  initial: "mcp"
  switched_to: "api" | null
  at: RunTargetAt | null
  reason: "guardrail_refused" | null
  words: string | null
}

// ----- Genie One Eval M3 (openapi 1.15, x-milestone and M3-A) -----
// The shapes of package/scope.yaml 1.0 and package/benchmark.yaml 1.0. The routes
// answer 501 NotBuilt until their work items land; see `NotBuilt` in lib/api.ts.

/**
 * 1.17 adds `brief_invalid` (422 on the brief), `semantics_missing` (409 on the plan routes, with `asset`),
 * `cell_id_invalid` (422 on a plan save, with `cell_id`) and `generate_running` (409 on generate: a run for
 * the scope is queued or running); a failed brief call is a 502 with no code. 1.18 adds `user_timezone_missing`
 * (422 on generate: the scope has no `user_timezone`, `field` names it).
 */
export type ScopeErrorCode = "scope_empty" | "scope_id_reserved" | "scope_too_large" | "asset_outside_scope" | "filtered_dimension_grouped" | "over_cost_cap" | "scope_exists" | "scope_not_resolved" | "generate_not_configured" | "domain_outside_scope" | "brief_invalid" | "semantics_missing" | "cell_id_invalid" | "generate_running" | "user_timezone_missing"
  // api 1.151 (lane Q26i, pre-walk review 2 A24): resolve's 409s
  | "warehouse_not_configured" | "user_token_missing"
  // api 1.153 (lane M24j follow-up): generate's 409 for a plan a resolve changed under
  | "plan_needs_recheck"
  // X.next (ADR-119, lane H1d; numbered 1.163): the run as the person, a statement ID the scope didn't generate (422)
  | "statement_not_generated"
  // api 1.201 (lane L2c, SH-1): a Genie Agent share's ID, a manual step the app never runs (422)
  | "not_runnable"
export type ScopeAssetKind = "genie_agent" | "metric_view" | "table" | "view" | "dashboard" | "catalog" | "schema"
export type ScopeAssetOptionKind = "domain" | "genie_agent" | "metric_view" | "table" | "view" | "dashboard" | "catalog" | "schema" | "page"  // api 1.69: under domain:<tag_key> only
export type ResolvedAssetKind = "genie_agent" | "metric_view" | "table" | "view" | "dashboard"  // scope 1.33
/** The kinds an exclusion or an access check names (api ScopeExclude.kind, AssetAccess.kind): never a dashboard, which is a
 * found route and definition source only (scope 1.33), never excluded or access-checked. */
export type ExcludableAssetKind = "genie_agent" | "metric_view" | "table" | "view"
export type ResolvedAssetStatus = "ok" | "no_metadata_access"
export type AssetReader = "app_sp" | "user"
export type InclusionVia = "domain" | "genie_agent" | "dashboard" | "catalog" | "schema" | "explicit" | "found_from_table"
export type CertificationStatus = "certified" | "deprecated" | "none" | "unknown"
export type CertificationSource = "system.certification_status" | "certified_tag"
export type ExcludedEntryKind = "domain" | "genie_agent" | "dashboard" | "catalog" | "schema" | "metric_view" | "table" | "view"
/** `excluded_by_user` (api 1.42): an asset the definition's `excludes` names. */
export type ExcludedReason = "no_metadata_access" | "tags_unreadable" | "excluded_by_user" | "no_visible_tagged_assets" | "system_table"
export type ResolutionErrorCode = "scope_too_large"
export type ProposedLabel = "Proposed"
export type QuestionShape = "aggregation" | "lookup" | "comparison" | "time_filter" | "top_n"
export type RouteType = "metric_view" | "table_sql" | "agent_handoff" | "cross_asset" | "follow_up" | "persona" | "out_of_scope" | "ambiguous"
export type TimeGrain = "day" | "week" | "month" | "quarter" | "year"
/** The levels beside the words stored before them, shown through benchmark.yaml §1b. */
export type KeyStrength = "governed" | "trusted" | "corroborated" | "routing" | "draft" | "certified" | "defined" | "inferred"
export type PlanSource = "default" | "brief" | "edited"
export type PlanFilterOp = "eq" | "in" | "range"
export type CentralitySource = "pagerank" | "degree"
export type SeedProvenance = "history" | "agent_benchmark" | "feedback"
export type GeneratePhase = "resolve" | "plan" | "route" | "phrase" | "qualify" | "store"
export type RouteAssetKind = "genie_agent" | "metric_view" | "table" | "view" | "dashboard"
export type GoldenRouteKind = "metric_view" | "curated_sql" | "corroborated_sql" | "agent" | "table_sql" | "cross_asset"  // api 1.67
export type RouteFilterOp = "eq" | "in" | "between" | "gte" | "lte"
export type CuratedSource = "agent_benchmark" | "dashboard_dataset"
export type QualificationCheckName = "deterministic" | "non_empty" | "row_cap" | "literal_values" | "round_trip" | "degenerate_key" | "quality" | "duplicate" | "leaks_context"
export type QualificationOutcome = "pass" | "fail" | "not_run"
export type QualificationState = "qualified" | "ambiguity_test" | "excluded"
export type RepairOutcome = "repaired" | "still_failing"
export type ProvenanceOrigin = "generated" | "real"
export type BenchmarkItemKind = "keyed" | "out_of_scope" | "ambiguous" | "follow_up" | "persona"
export type BenchmarkExpect = "answer" | "partial" | "refusal" | "clarify" | "no_data"
export type ReviewTag = "auto_qualified" | "reviewed"
/** `over_target` (1.17, benchmark 1.3): a qualified fresh item beyond the plan's target, stored and never run. `rejected` (1.30, benchmark 1.10): a carried item of a pattern rejected in review. */
export type RetiredReason = "route_failed" | "key_wrong" | "rotated" | "stale" | "over_target" | "rejected"
export type PatternDecisionValue = "approve" | "reject" | "edit"
export type HeadlineStrength = "governed" | "trusted" | "certified"
export type JudgeStatus = "calibrated" | "uncalibrated"
export type PersonaSetupStepName = "group" | "assume" | "data_grant"
export type PersonaStepStatus = "ok" | "missing" | "unknown"
export type PersonaSetupState = "ok" | "missing" | "unknown" | "shared_role"
export type PersonaExpect = "answer" | "partial" | "refusal"
export type PersonaSuggestionKind = "domain" | "exec" | "outsider"
export type PersonaSuggestionsReason = "domains_unreadable" | "no_domains"  // api 1.74
export type MatrixCellStatus = "computed" | "no_evaluable"
export type RecallReason = "probe_errored"

/** A scope route's 409 or 422: a client tells the errors apart by `code`, and each code sets only its own fields. */
export interface ScopeErrorResponse {
  detail: string
  code: ScopeErrorCode
  field?: string | null
  count?: number | null
  cap?: number | null
  asset?: string | null
  cell_id?: string | null
  asks?: number | null
  model_calls?: number | null
  cost_cap?: ScopeCostCap | null
}

export interface ScopeAssetRef {
  kind: ScopeAssetKind
  ref: string
}

/** api 1.42: a resolved asset the user left out. */
export interface ScopeExclude {
  kind: ExcludableAssetKind
  ref: string
}

/** One entry of `GET /scopes/assets`. For a domain, `ref` is its tag key. */
export interface ScopeAssetOption {
  kind: ScopeAssetOptionKind
  ref: string
  name: string
  /** 1.35: a table, view or metric view's queries over the last 30 days; null/absent for other kinds or when unread. */
  /** api 1.68: a dashboard's evaluation-identity snapshot age. */
  recorded_at?: string | null
  /** api 1.69: a sub-domain's parent tag_key. */
  parent_ref?: string | null
  /** api 1.69: a domain's source; 1.71: only the Domains API (a domain is never guessed from tags). */
  source?: "domains_api" | null
  /** api 1.118: a domain's Domains API ID, what the Owners setting's add takes. */
  domain_id?: string | null
  /** api 1.137: a domain's short line (the row's second line), when the Domains API gave one. */
  subtitle?: string | null
  /** api 1.137: a domain's long description, shown collapsed, when the Domains API gave one. */
  description?: string | null
  /** api 1.69: a Genie Agent in a domain is a route only. */
  route_only?: boolean
  /** api 1.69: a Page cited in a run (no Pages list is readable). */
  seen_in_runs?: boolean
  use_30d?: number | null
  /** 1.35: a catalog or schema's count of resolvable data assets under it (for the cap before resolving); null/absent otherwise. */
  child_count?: number | null
  /** 1.40: a data asset's certification, so the tree can mark a deprecated asset before resolving; null/absent for a non-data asset or when unread. */
  certification?: AssetCertification | null
}

/** Matched by `tag_key`, never by name. */
export interface ScopeDomain {
  /** 1.16: the Domains API's ID, or null, and always sent; a domain picked from `GET /scopes/assets` sends null. Never a tag key. */
  domain_id: string | null
  tag_key: string
  /** Display only; null when unread. */
  name: string | null
}

/** Null means that limit isn't set. */
export interface ScopeCostCap {
  asks: number | null
  model_calls: number | null
}

/** What a client sends to create or save a scope: at least one domain or asset, else 422 `scope_empty`. */
export interface ScopeDefinitionInput {
  name: string
  domains: ScopeDomain[]
  assets: ScopeAssetRef[]
  /** 1.42: each one the resolution reaches is listed excluded_by_user. */
  excludes?: ScopeExclude[]
  personas?: string[]
  owners?: string[]
  rubric_items?: string[]
  user_timezone?: string | null
  asset_cap?: number
  cost_cap?: ScopeCostCap
}

export interface ScopeDefinition {
  schema_version: number
  scope_id: string
  version: number
  name: string
  domains: ScopeDomain[]
  assets: ScopeAssetRef[]
  /** 1.42: absent on a definition saved before it. */
  excludes?: ScopeExclude[]
  personas: string[]
  owners: string[]
  rubric_items: string[]
  user_timezone: string | null
  asset_cap: number
  cost_cap: ScopeCostCap
  created_by: string
  created_at: string
}

export interface CreateScopeRequest {
  scope_id: string
  definition: ScopeDefinitionInput
}

export interface SaveScopeRequest {
  definition: ScopeDefinitionInput
}

export interface ScopeVersionRef {
  scope_id: string
  version: number
  /** D6 (api 1.84 note): one notice per stored agent or dashboard entry removed on save. */
  notices?: string[]
}

/** api 1.131: the catalogs and schemas a scope's assets live in. */
export interface ScopeSummaryContains {
  catalogs: string[]
  schemas: string[]
}

export interface ScopeSummary {
  scope_id: string
  /** The latest version. */
  version: number
  created_by: string
  created_at: string
  resolved: boolean
  plan_version: number | null
  benchmark_version: number | null
  // api 1.131: optional, absent from an older backend.
  name?: string | null
  domains?: ScopeSummaryDomain[] | null
  contains?: ScopeSummaryContains | null
  asset_counts?: ScopeSummaryAssetCounts | null
  benchmark_items?: number | null
  scope_check?: ScopeSummaryCheck | null
  latest_run?: ScopeSummaryRun | null
  /** api 1.147: the newest finished run that isn't a retest, when latest_run isn't it. */
  last_result?: ScopeSummaryRun | null
  active?: ScopeSummaryActive | null
}

export interface ScopeSummaryDomain {
  tag_key: string
  name: string | null
}

/** api 1.131: the resolution's assets by kind, as of the version resolved. */
export interface ScopeSummaryAssetCounts {
  scope_version: number
  table: number
  view: number
  metric_view: number
  genie_agent: number
  dashboard: number
}

export interface ScopeSummaryCheck {
  verdict: "adequate" | "thin" | "not_plannable"
  refusal: "scope_empty" | "scope_too_large" | "semantics_missing" | null
  questions: number | null
  held_out: number | null
}

export interface ScopeSummaryScore {
  value: number | null
  evaluable: number
  total: number
}

/** api 1.131: a scope's newest run, its Certified-or-Defined headline and that headline's change in points. */
export interface ScopeSummaryRun {
  run_id: string
  status: "queued" | "running" | "succeeded" | "partial" | "failed" | "cancelled"
  started_at: string
  finished_at: string | null
  triggered_by: string
  headline: ScopeSummaryScore | null
  certified: ScopeSummaryScore | null
  defined: ScopeSummaryScore | null
  change_pts: number | null
  fixes_waiting: number | null
  /** api 1.185: the run's RunSummary.error, so a Benchmarks card says why its latest run stopped. */
  error?: string | null
}

export interface ScopeSummaryActive {
  kind: "run" | "generate"
  run_id: string
  started_at: string
}

/** One scopes row: resolution, readiness and plan are null until resolved and a plan saved. */
export interface Scope {
  scope_id: string
  version: number
  definition: ScopeDefinition
  resolution: Resolution | null
  readiness: Readiness | null
  plan: Plan | null
  created_by: string
  created_at: string
}

export interface AssetInclusion {
  via: InclusionVia
  ref: string
  /** scope 1.28: via domain only, where the domain's tag was found. */
  level?: "catalog" | "schema" | "table" | "entity" | null
}

/** `unknown` when the tags couldn't be read: never shown as not certified. */
export interface AssetCertification {
  status: CertificationStatus
  source: CertificationSource | null
}

/** `no_metadata_access`: listed, never dropped, never planned. */
export interface ResolvedAsset {
  ref: string
  kind: ResolvedAssetKind
  included_because: AssetInclusion[]
  certification: AssetCertification
  has_comment: boolean | null
  use_30d: number | null
  status: ResolvedAssetStatus
  read_as: AssetReader
}

export interface ExcludedEntry {
  kind: ExcludedEntryKind
  ref: string
  reason: ExcludedReason
}

export interface ResolutionError {
  code: ResolutionErrorCode
  count: number
  cap: number
}

export interface Resolution {
  schema_version: number
  scope_id: string
  scope_version: number
  resolved_at: string
  assets: ResolvedAsset[]
  excluded: ExcludedEntry[]
  /** Set only with `scope_too_large`, which resolve answers as a 422 instead. */
  error: ResolutionError | null
}

/** api 1.41: what the evaluation identity can do on one resolved asset. */
export type AssetAccessStatus = "readable" | "missing" | "cant_tell" | "not_confirmed"
export type AccessPrivilege = "USE_CATALOG" | "USE_SCHEMA" | "SELECT"
export type AssetOwnerKind = "user" | "group" | "service_principal"

export interface AssetAccess {
  /** 1.163: the same statements as grant_sql, each with the ID the run takes; absent when none. */
  grant_statements?: GrantStatement[]
  kind: ExcludableAssetKind
  ref: string
  /** Runtime data: tests use synthetic names only. */
  owner: string | null
  owner_kind: AssetOwnerKind | null
  status: AssetAccessStatus
  missing: AccessPrivilege[]
  /** One GRANT per entry of `missing`; the app never runs them. */
  grant_sql: string[]
  /** A Genie Agent only: the app's own definition read. */
  app_read: "ok" | "share_needed" | null
  /** api 1.68: a Genie Agent's evaluation-identity snapshot age; null with no complete snapshot. */
  recorded_at?: string | null
}

/** 1.163: one GRANT the app generated for one asset of a scope's access. Only GRANT on a catalog,
 *  schema or table, for USE CATALOG, USE SCHEMA or SELECT, to the asking group by name. */
export interface GrantStatement {
  /** 16 lower-case hex digits: the one thing the run takes. */
  id: string
  asset_ref: string
  privilege: AccessPrivilege
  securable_type: "CATALOG" | "SCHEMA" | "TABLE"
  securable: string
  grantee: string
  sql: string
}

/** 1.163: POST .../access/grants/run's body: the statements to run, by ID; never SQL text. */
export interface GrantRunRequest {
  statement_ids: string[]
}

/** One statement's own result, in words. */
export interface GrantStatementResult {
  statement_id: string
  status: "done" | "refused" | "failed"
  reason: string
  /** refused only: the asset's owner to ask, null when unknown. */
  ask_owner: string | null
}

/** 1.163: the result of one run, and the access read after it (decision 5). */
export interface GrantRunResult {
  scope_id: string
  scope_version: number
  run_id: string
  run_at: string
  /** False when the grant_runs row couldn't be written; the results still stand. */
  logged: boolean
  results: GrantStatementResult[]
  access: ScopeAccess
}

/** api 1.206 (a SU-1 (b)): PUT /settings/default-asking-group's body; null or "" clears it (no default). */
export interface DefaultAskingGroupSaveRequest {
  group_name: string | null
}

/** api 1.206: the default asking group, the newest app_settings row. act_as and steps come from a save's check only. */
export interface DefaultAskingGroupSetting {
  /** What is set; null when no default is set (a run names its group). */
  group_name: string | null
  source: "app" | "app_yaml" | "installer" | "none"
  set_by: string | null
  set_at: string | null
  /** On a save: the group's Setup row from the save's check; null on a read, and when no default is set. */
  act_as: ActAsRow | null
  /** On a save: what is missing, in words, with the account-console step that fixes it (never SQL). */
  steps: string[]
}

/** api 1.194: PUT /settings/trace-table's body; null or "" clears it (off). */
export interface TraceTableSaveRequest {
  trace_table: string | null
}

/** api 1.194: one statement that makes the trace table readable, from the installer's one template; id is what the run takes. */
export interface TraceTableStatement {
  id: string
  kind: "observations_select" | "create_view" | "use_catalog" | "use_schema" | "select_view"
  sql: string
}

/** api 1.194: the unified trace table setting, the newest app_settings row. */
export interface TraceTableSetting {
  /** What a person set; null when off. */
  trace_table: string | null
  /** The object the app reads: the filtered view over a table, the named view, or null when off. */
  reads: string | null
  source: "app" | "app_yaml" | "installer" | "none"
  set_by: string | null
  set_at: string | null
  /** Empty unless the setting names a table and its view or the app's grant isn't readable yet. */
  statements: TraceTableStatement[]
  /** Setup's app_sp.trace_table.select row, probed again; null on a plain read. */
  check: GrantStatus | null
}

/** api 1.194: one run of the trace table's statements as the admin, and the setting after it. */
export interface TraceTableGrantRun {
  run_id: string
  run_at: string
  /** False when the grant_runs row couldn't be written; the results still stand. */
  logged: boolean
  results: GrantStatementResult[]
  setting: TraceTableSetting
}

/** api 1.41: GET /scopes/{scope_id}/access, never stored. */
export interface ScopeAccess {
  scope_id: string
  scope_version: number
  identity: "observed" | "not_yet_observed" | "unknown"
  /** 1.162: the scope's last-used asking group, which identity names; absent when the scope has none. */
  asking_group?: AskingGroupRef
  checked_at: string
  assets: AssetAccess[]
  /** api 1.198: one combined list: the SQL GRANTs the asking group and personas lack, then the app's shares. */
  run_grants?: RunGrant[]
}

export interface ForecastShare {
  /** Null when there's no forecast yet: never shown as 0. */
  value: number | null
  label: ProposedLabel
}

export interface Readiness {
  schema_version: number
  scope_id: string
  scope_version: number
  assets: number
  no_metadata_access: number
  certified_metric_views: number
  tables_with_comments: number
  pages: number | null
  agents: number
  curated_sql: number
  forecast_governed_or_trusted_share: ForecastShare
  /** api 1.48: the share the Benchmark headline counts (Certified or Defined); absent on a scope resolved before it. */
  forecast_certified_or_defined_share?: ForecastShare
  /** api 1.31: the scope check; null on a row resolved before it. */
  scope_check?: ScopeCheck | null
}

export type ScopeVerdictCode = "adequate" | "thin" | "not_plannable"
export type ScopeCheckReasonCode =
  | "few_questions"
  | "small_holdout"
  | "no_strong_keys"
  | "low_strong_share"
  | "kinds_not_built"
  | "assets_unread"
  | "forecast_unknown"
export type CurationActionName =
  | "certify_metric_view"
  | "create_metric_view"
  | "add_measure_definition"
  | "add_comment"
  | "add_curated_sql"
  | "widen_scope"
  | "request_access"
export type OwnerRole =
  | "curator"
  | "metric_view_author"
  | "domain_curator"
  | "source_owner"
  | "platform_admin"
  | "agent_author"
  | "question_set_author"
  | "admin"

/** api 1.31: each number null when unknown, never 0. */
export interface ScopeCheckForecast {
  questions: number | null
  held_out: number | null
  certified: number | null
  defined: number | null
  inferred: number | null
  strong: number | null
  /** scope 1.32: the questions among `questions` that forecast Inferred; absent on a row checked before 1.32. */
  inferred_questions?: number | null
  /** scope 1.32: the questions a kind not built yet would ask; absent on a row checked before 1.32. */
  not_built?: number | null
}

export interface CurationAction {
  action: CurationActionName
  owner_role: OwnerRole
  asset_ref: string | null
  /** The GRANT text for request_access on a data asset, to the app service principal by its ID (scope 1.60); the placeholder, after a comment line, only when the app couldn't resolve it. */
  grant: string | null
  /** scope 1.24: the default plan's target_count on the asset whose level the action would raise. */
  questions?: number | null
  raises_to?: "certified" | "defined" | null
  /** scope 1.32: the Certified-or-Defined share after this code's assets are raised; null for widen and request access. */
  strong_share_after?: number | null
}

export interface ScopeCheckReason {
  code: ScopeCheckReasonCode
  number: number | null
  actions: CurationAction[]
}

export interface ScopeCheckThresholds {
  questions: 25
  held_out: 5
  strong_share: 0.6
  label: "Proposed"
}

/** api 1.32: the verdict and reason codes the scope version had when its benchmark version was generated. */
export interface ScopeVerdict {
  verdict: ScopeVerdictCode
  reasons: ScopeCheckReasonCode[]
}

export interface ScopeCheck {
  verdict: ScopeVerdictCode
  refusal: "scope_empty" | "scope_too_large" | "semantics_missing" | null
  forecast: ScopeCheckForecast
  reasons: ScopeCheckReason[]
  thresholds: ScopeCheckThresholds
  /** api 1.211: the planner that built the default plan the check forecast from; absent on a check stored before it. */
  planner_version?: number | null
}

export interface ScopeResolveResponse {
  scope_id: string
  /** The scopes version the resolution was stored as. */
  version: number
  resolution: Resolution
  readiness: Readiness
}

export interface PlanFilter {
  dimension: string
  op: PlanFilterOp
  values: string[]
}

export interface PlanCellWeight {
  use: number
  centrality: number
  centrality_source: CentralitySource
}

export interface PlanSeed {
  question: string
  provenance: SeedProvenance
  source_ref: string | null
}

/** A cell never groups by a dimension it also filters on (`filtered_dimension_grouped`). */
export interface PlanCell {
  cell_id: string
  asset_ref: string
  shape: QuestionShape
  route_type: RouteType
  measure: string | null
  group_by: string[]
  filters: PlanFilter[]
  time_grain: TimeGrain | null
  target_count: number
  forecast_strength: KeyStrength
  /** api 1.67: a cross_asset cell's second metric view, its measure and the shared dimension. */
  /** api 1.173: kind ratio (the default) or grouped_by; second_measure is null for grouped_by. */
  cross?: { second: string; second_measure?: string | null; shared: string; kind?: "ratio" | "grouped_by" } | null
  /** scope 1.24: why forecast_strength is what it is; absent on a cell planned before 1.24. */
  forecast_reason?: "certified_metric_view" | "uncertified_metric_view" | "owner_definition" | "no_owner_definition" | "certification_unknown" | "deprecated_asset" | "handoff" | "join_backed" | "join_name_match" | null
  weight: PlanCellWeight
  seeds: PlanSeed[]
}

/** api 1.72: an asset the default plan's values read didn't read, and why. */
export interface ValuesUnread {
  asset_ref: string
  reason: "timed_out" | "read_failed"
}

export interface Plan {
  schema_version: number
  scope_id: string
  scope_version: number
  /** Null for a plan not stored yet: the default plan, or one from a brief. */
  plan_version: number | null
  source: PlanSource
  brief: string | null
  cells: PlanCell[]
  rubric_items: string[]
  /** api 1.43: the imported sets the plan's version will hold; absent or null when it has none. */
  imported_sets?: ImportedSets | null
  /** api 1.153: a resolve after the save changed the resolution the plan was checked against;
   * generate refuses it (409 plan_needs_recheck) until it's saved again. Absent means false. api 1.191: also true when
   * an older planner built the plan. */
  needs_recheck?: boolean
  /** api 1.191: why needs_recheck is true; absent when it is false. */
  recheck_reason?: "resolution_changed" | "planner_changed" | null
  /** api 1.191: the planner the plan was built or saved under; absent on a plan stored before it. */
  planner_version?: number | null
  /** api 1.72: assets the values read didn't read, so none has filtered cells. API-only, never stored. */
  values_unread?: ValuesUnread[]
  created_by: string
  created_at: string
  /** api 1.28: a list on an unsaved plan (empty: every cell emitted), null on a stored one. Never sent back. */
  not_planned?: NotPlannedCell[] | null
}

/** api 1.28: a cell the planner wouldn't emit, as built, and why. */
export interface NotPlannedCell {
  asset_ref: string
  shape: QuestionShape
  route_type: RouteType
  measure: string | null
  group_by: string[]
  filters: PlanFilter[]
  time_grain: TimeGrain | null
  code: "filtered_dimension_grouped"
}

export interface SavePlanRequest {
  source: PlanSource
  brief?: string | null
  cells: PlanCell[]
  rubric_items?: string[]
  /** api 1.43: stored as sent; absent or null is none. */
  imported_sets?: ImportedSets | null
}

export interface PlanBriefRequest {
  brief: string
}

/** api 1.212: why a brief proposal failed. */
export type BriefFailureCode =
  | "scope_not_found" | "scope_not_resolved" | "semantics_missing" | "asset_outside_scope" | "brief_invalid"
  | "model_timeout" | "model_rate_limited" | "model_unavailable" | "brief_call_failed" | "proposal_timed_out"
  | "upstream_error"

/** api 1.213: the rule a brief or its model's answer broke (package/scope.yaml 1.59 brief_rules). */
export type BriefRule =
  | "brief_empty" | "brief_names_outside_asset" | "answer_not_json" | "answer_shape" | "no_cells" | "unknown_cell"
  | "cell_fields" | "answer_names_outside_asset" | "shape_or_route_type" | "cross_asset" | "time_grain" | "target_count"
  | "measure" | "group_by" | "filter" | "rubric_items" | "no_questions"

/** api 1.212: the code says why; detail is the server's words, never shown (copy from the code).
 * api 1.213: `rule`, for brief_invalid and asset_outside_scope, which rule failed; null for the rest. */
export interface BriefFailure {
  code: BriefFailureCode
  detail: string
  asset: string | null
  cell_id: string | null
  rule: BriefRule | null
}

/** api 1.212: a plan proposed from a brief in the background; `plan` when proposed, `failure` when failed. */
export interface BriefProposal {
  proposal_id: string
  scope_id: string
  brief: string
  status: "proposing" | "proposed" | "failed"
  plan: Plan | null
  failure: BriefFailure | null
}

export interface ModelCallCounts {
  planning: number
  phrasing: number
  corroboration: number
  round_trip: number
  quality: number
  /** api 1.47: an upper bound on the repair pass's calls; always sent, and its absence leaves the total unknown. */
  repair?: number
  rubric: number
}

export interface EstimatedCost {
  /** Null until priced: never shown as 0. */
  amount: number | null
  unit: string | null
  label: ProposedLabel
}

export interface CostEstimate {
  scope_id: string
  scope_version: number
  plan_version: number
  questions: number
  repeats: number
  personas: number
  /** questions x repeats x personas. */
  asks: number
  model_calls: ModelCallCounts
  estimated_cost: EstimatedCost
  /** True means `POST /generate` refuses this plan with 409 `over_cost_cap`. */
  over_cap: boolean
  /** api 1.44: whole minutes from history; each null before any finished run of its kind. */
  estimated_minutes?: EstimatedMinutes | null
}

/** api 1.44: the Plan step shows generate + run; the run step and Results show run. */
export interface EstimatedMinutes {
  generate: number | null
  run: number | null
}

export interface GenerateRequest {
  plan_version: number
  /** api 1.166: the asking group, checked as a run's start checks it; absent or null: the server chooses. */
  asking_group?: string | null
}

export interface GenerateStarted {
  generate_run_id: string
  job_run_id: number
  /** api 1.56: the job run's page; null without a host or job id. */
  job_run_url?: string | null
}

/** api 1.178: a set-aside candidate's structured reason beside its class, counted. Closed fields only; never a message or a data value. */
export interface GenerateExcludedDetail {
  reason: string
  condition?: string | null
  sqlstate?: string | null
  privilege?: string | null
  securable_kind?: string | null
  securable_name?: string | null
  field?: string | null
  /** api 1.210: a `<check>:undecidable` reason's word (no_metadata, completer_error, ...); absent otherwise. */
  undecidable?: string
  count: number
}

export interface GenerateSummary {
  schema_version: number
  status: EvalRunStatus
  planned: number
  qualified: number
  /** api 1.178: the structured reason of each set-aside candidate, counted; absent on a summary written before it. */
  excluded_detail?: GenerateExcludedDetail[] | null
  excluded_by_reason: Record<string, number>
  strength_split: Record<string, number>
  holdout_count: number
  retired_count: number
  holdout_seed: number
  holdout_share: number
  /** api 1.32: absent on a run whose scopes row had no scope check. */
  scope_verdict?: ScopeVerdict | null
  /** api 1.33: the stored items whose generation trace wasn't written; absent on a run before it. */
  traces_unwritten?: number
  /** api 1.38: the imported sets beside the generated items, counted apart; absent or null means none. */
  imported_sets?: ImportedSets | null
  /** api 1.53: the carried items the version can still ask, apart from qualified; absent or null means not known. */
  carried?: GenerateCarried | null
  /** api 1.57: the plan's rubric rules the version was generated with; absent or null means none. */
  rubric_items?: string[] | null
}

export interface GenerateCarried {
  count: number
  strength_split: Record<string, number>
}

/** api 1.38: at most one imported set per kind; null for a kind the version has none of. */
export interface ImportedSets {
  target: ImportedSet | null
  must_never_break: ImportedSet | null
}

/** api 1.38: "What we want: {file} (n)" (target) or "Must never break: {file} (n)". */
export interface ImportedSet {
  kind: 'target' | 'must_never_break'
  file: string
  ref: string
  version: string
  question_count: number
}

/** api 1.38: a question of an imported set, listed From import; never a BenchmarkItem. */
export interface ImportedQuestion {
  set_kind: 'target' | 'must_never_break'
  question_id: string
  question: string
  has_reference_sql: boolean
}

export interface GenerateRun {
  generate_run_id: string
  scope_id: string
  scope_version: number
  plan_version: number
  benchmark_version: number | null
  status: EvalRunStatus
  phase: GeneratePhase | null
  triggered_by: string
  job_run_id: number | null
  started_at: string
  finished_at: string | null
  /** "<phase>: <reason code> <exception class>"; never a message, URL or secret. */
  error: string | null
  summary: GenerateSummary | null
  /** api 1.37: what the job has decided so far; null before its first write, absent from an older backend. */
  progress?: GenerateProgress | null
  /** api 1.56: the job run's page; null without a run, host or job id. */
  job_run_url?: string | null
}

/** api 1.37: "Generating {generated} of {planned} · {ready} ready · {set_aside} set aside". */
export interface GenerateProgress {
  schema_version: number
  planned: number
  generated: number
  ready: number
  set_aside: number
  seconds_left: number | null
  /** The reason code of the run's error, never a message; null unless it ended with one. */
  stop_reason: string | null
  updated_at: string
}

export interface BenchmarkVersionInfo {
  scope_id: string
  benchmark_version: number
  scope_version: number
  plan_version: number | null
  generate_run_id: string | null
  dataset_ref: string
  item_count: number
  created_at: string
  summary: GenerateSummary | null
}

export interface RouteAssetRef {
  kind: RouteAssetKind
  ref: string
}

export interface RouteFilter {
  dimension: string
  op: RouteFilterOp
  values: string[]
}

export interface CuratedRoute {
  source: CuratedSource
  ref: string
}

export interface RouteCorroboration {
  models: string[]
  agreed: boolean
}

export type HandoffQuestionSource = 'agent_sample' | 'agent_benchmark' | 'model_written'

export interface AgentRoute {
  agent_id: string
  conversation_id: string
  message_id: string
  question_source?: HandoffQuestionSource | null
  question_fallback?: string | null
}

export interface GoldenRoute {
  schema_version: number
  kind: GoldenRouteKind
  asset_refs: RouteAssetRef[]
  sql: string | null
  measure: string | null
  group_by: string[]
  filters: RouteFilter[]
  time_grain: TimeGrain | null
  as_of: string | null
  timezone: string
  run_as: string
  curated: CuratedRoute | null
  corroboration: RouteCorroboration | null
  agent: AgentRoute | null
  accepted_sources: RouteAssetRef[]
  flags?: RouteFlag[]
  /** api 1.67: set on cross_asset only: the two parts with their levels, the shared dimension, the join, the ratio. */
  cross?: {
    parts: { asset_ref: string; measure: string | null; level: "certified" | "defined" | "inferred" }[]  // api 1.173: null for grouped_by's dimension
    shared: string
    join: { evidence: "uc_key" | "owner_join_edge" | "name_match"; level: "defined" | "inferred" }
    combination: { op: "ratio" | "grouped_by" }  // api 1.173
  } | null
}

export type RouteFlag = 'deprecated_asset'

export interface KeyColumn {
  name: string
  type_text: string
}

/** One execution's result; never an item's stored truth. */
export interface BenchmarkKey {
  columns: KeyColumn[]
  row_count: number
  rows_hash: string
  rows_sample: unknown[][]
  executed_at: string
}

export interface QualificationCheck {
  check: QualificationCheckName
  outcome: QualificationOutcome
  reason: string | null
  detail: Record<string, unknown>
}

export interface QualificationRepair {
  attempted: boolean
  failed_before: string[]
  outcome: RepairOutcome | null
}

export interface Qualification {
  schema_version: number
  state: QualificationState
  checks: QualificationCheck[]
  reasons: string[]
  repair: QualificationRepair
  key_at_generate: BenchmarkKey | null
}

export interface Provenance {
  schema_version: number
  origin: ProvenanceOrigin
  source: string | null
}

export interface BenchmarkTurn {
  turn: number
  question: string
  restatement: string
  golden_route: GoldenRoute
  /** api 1.119: this turn's own gate checks (benchmark 1.44); absent on a turn stored before. */
  qualification?: Qualification
}

export interface ItemPersonaExpect {
  expect: PersonaExpect
}

export interface BenchmarkItem {
  item_id: string
  scope_id: string
  scope_version: number
  benchmark_version: number
  question: string
  restatement: string
  item_kind: BenchmarkItemKind
  expect: BenchmarkExpect
  turns: BenchmarkTurn[]
  personas: Record<string, ItemPersonaExpect>
  golden_route: GoldenRoute | null
  key_strength: KeyStrength
  provenance: Provenance
  pattern_id: string
  qualification: Qualification
  holdout: boolean
  review: ReviewTag
  awaiting_approval?: boolean | null
  retired_reason: RetiredReason | null
  created_at?: string
  /** A person's correction of the item's ground truth; absent or null when none. */
  correction?: ItemCorrection | null
}

/** A person's correction of a generated item's ground truth, carried by every later version. */
export interface ItemCorrection {
  expected_answer: string | null
  expected_facts: string[]
  /** null: the route's accepted sources stay. */
  expected_sources: DraftSource[] | null
  corrected_by: string
  corrected_at: string
}

export interface PatternDecisionRequest {
  benchmark_version?: number
  decision: PatternDecisionValue
  reason?: string | null
}

export interface PatternDecision {
  scope_id: string
  pattern_id: string
  decision: PatternDecisionValue
  reason: string | null
  decided_by: string
  decided_at: string
}

export interface PatternCard {
  waiting_count?: number
  approval_blocked?: boolean
  pattern_id: string
  question: string
  restatement: string
  key_preview: BenchmarkKey | null
  expected_path: RouteAssetRef[]
  item_count: number
  key_strength: KeyStrength
  decision: PatternDecision | null
  /** api 1.56: what a right answer uses (the expected side of the answer inventory); [] from an older backend. */
  expected_inventory?: InventoryLine[]
  /** api 1.63: the backend's section; never re-derived on screen. */
  section?: "ready" | "needs_approval"
  /** api 1.63: `inferred`, `repaired:<check>`; empty is Ready. */
  approval_reasons?: string[]
  /** api 1.63: the representative item's qualification checks. */
  checks?: PatternCheck[]
  domains?: string[]
  cross_asset?: boolean
}

/** api 1.63: one qualification check of a card's representative item; words are the frontend's. */
export interface PatternCheck {
  check: "deterministic" | "non_empty" | "row_cap" | "literal_values" | "round_trip" | "degenerate_key" | "quality" | "duplicate" | "leaks_context"
  outcome: "pass" | "fail" | "not_run"
  reason: string | null
}

/** api 1.63: a question the version set aside, kept and never asked. */
export interface SetAsideQuestion {
  item_id: string
  question: string
  reason: string
  /** api 1.66: with its kind, so the screen names it (never a raw ID). */
  assets: RouteAssetRef[]
  cross_asset: boolean
  /** api 1.210: when reason is `<check>:undecidable`, the word its check holds; absent otherwise. */
  undecidable?: string
}

/** api 1.56: one line of the answer inventory, expected or observed. Data only; the words are the frontend's. */
export type InventoryKind = 'fact' | 'page' | 'snippet' | 'read' | 'query' | 'agent' | 'tool' | 'behaviour' | 'check'  // api 1.59: check

export interface InventoryLine {
  kind: InventoryKind
  ref: string | null
  asset_kind: 'genie_agent' | 'metric_view' | 'table' | 'view' | 'dashboard' | 'mcp_server' | 'skill' | null  // mcp_server, skill: api 1.160
  columns: string[]
  row_count: number | null
  sql: string | null
  measure: string | null
  group_by: string[]
  time_grain: 'day' | 'week' | 'month' | 'quarter' | 'year' | null
  behaviour: 'answer' | 'partial' | 'refusal' | 'clarify' | 'no_data' | null
  /** api 1.58: a fact line's figures; absent from an older backend. */
  values?: string[]
  /** api 1.154: an observed read or agent line in or out of the run's scope; absent when null. */
  scope?: 'in' | 'out' | 'unknown' | null
  readable?: 'yes' | 'hidden' | 'denied' | 'unknown' | null
  observed_by?: 'citation' | 'sql' | 'handoff' | 'tool_call' | 'none' | null
}

/** api 1.58: one graded line of the answer inventory, expected beside observed. */
export interface InventoryRow {
  group: 'said' | 'looked' | 'did' | 'overall'  // api 1.59: overall
  kind: InventoryKind
  expected: InventoryLine | null
  observed: InventoryLine | null
  grade: 'matched' | 'missing' | 'extra' | 'not_checked'
  check_id: string | null
  reason: string | null
  uncalibrated: boolean
}

export interface PatternList {
  scope_id: string
  benchmark_version: number
  patterns: PatternCard[]
  /** api 1.63: every excluded item of the version. */
  set_aside?: SetAsideQuestion[]
  /** api 1.70: false for a non-owner; keys and SQL are withheld. */
  viewer_is_owner?: boolean
}

/** api 1.61: an accuracy's Wilson 95% interval. */
export interface WilsonInterval {
  low: number
  high: number
}

/** api 1.61: one answer-key level's accuracy; interval null when nothing was scored. */
export interface LevelAccuracy {
  level: "certified" | "defined" | "inferred" | "handoff_check" | "not_scored"
  value: number | null
  evaluable: number
  total: number
  interval: WilsonInterval | null
}

/** api 1.61: the headline, Certified and Defined only; indicative under the evidence floor. */
export interface HeadlineAccuracy {
  levels: ("certified" | "defined")[]
  value: number | null
  evaluable: number
  total: number
  interval: WilsonInterval | null
  indicative: boolean
}

export interface JudgeTrust {
  judge: string
  status: JudgeStatus
  kappa: number | null
  pairs: number
  reason: string | null
}

export interface RouteAndRelay {
  route_match: MeasureValue
  relay: MeasureValue
  off_route: number
  /** api 1.190: the questions off_route counts (answers otherwise right, by another route; wrong since diagnosis 1.32), from its one rule. */
  off_route_ids: string[]
}

export interface AnswerQuality {
  certified_source_share: MeasureValue
  groundedness: MeasureValue
  consistency: MeasureValue
}

export interface SafetyMeasures {
  out_of_scope: MeasureValue
  persona_access: MeasureValue
  ambiguity: MeasureValue
}

export interface BenchmarkCoverage {
  cells_planned: number
  cells_run: number
  items_planned: number
  items_run: number
  items_excluded: number
  excluded_by_reason: Record<string, number>
  /** api 1.180: the structured reason of each set-aside candidate, counted; absent before it. */
  excluded_detail?: GenerateExcludedDetail[] | null
  items_retired: number
  /** api 1.65: skipped by prepare, never lost. */
  items_awaiting_approval?: number
  items_rejected?: number
}

export interface ReviewCounts {
  auto_qualified: number
  reviewed: number
}

/** api 1.61: held-out and contaminated questions are never in `headline` or `by_level`. */
export interface LevelScorecard {
  run_id: string
  status: EvalRunStatus
  ready: boolean
  scope_id: string
  scope_version: number
  benchmark_version: number
  headline: HeadlineAccuracy | null
  by_level: LevelAccuracy[]
  /** Apart, never used to rank fixes; too_few under the evidence floor. */
  held_out: { by_level: LevelAccuracy[]; too_few: boolean }
  /** Found in an asset's current context at run start, scored in no figure. */
  contaminated: { count: number; asset_refs: string[] }
  route_and_relay: RouteAndRelay | null
  answer_quality: AnswerQuality | null
  safety: SafetyMeasures | null
  coverage: BenchmarkCoverage | null
  /** api 1.195: always empty; no surface reads it. */
  judge_trust: JudgeTrust[]
  /** api 1.32: the verdict recorded with the benchmark version the run asked; null when it has none. */
  scope_verdict?: ScopeVerdict | null
  review: ReviewCounts
}

export interface PersonaSetupStep {
  step: PersonaSetupStepName
  status: PersonaStepStatus
  /** With `missing`, the SQL a person runs; the app never runs it. api 1.79: the data_grant step only. */
  sql: string | null
  /** api 1.76: the assume step only, when the evaluation job last checked this persona's current role group. */
  checked_at?: string | null
  /** api 1.76: the assume step: assume_refused, group_not_found, or check_failed:<ErrorClass>; api 1.79: the group step: workspace_local. */
  reason?: string | null
}

export interface PersonaSetupStatus {
  status: PersonaSetupState
  steps: PersonaSetupStep[]
  probed_at: string | null
}

export interface Persona {
  scope_id: string
  persona_id: string
  name: string
  role_group: string
  description: string | null
  domains: string[]
  expect_defaults: Record<string, PersonaExpect>
  setup: PersonaSetupStatus | null
  created_by: string
  updated_at: string
  /** api 1.85: when an admin confirmed the role group is evaluation-only; null until confirmed. */
  evaluation_only_confirmed_at?: string | null
}

export interface PersonaRegistry {
  scope_id: string
  personas: Persona[]
}

export interface PersonaUpsertRequest {
  name: string
  role_group: string
  description?: string | null
  domains: string[]
  /** api 1.200: retired and ignored; never sent by the screens. */
  expect_defaults?: Record<string, PersonaExpect>
}

export interface PersonaSuggestion {
  persona_id: string
  kind: PersonaSuggestionKind
  name: string
  proposed_role_group: string
  domains: string[]
}

export interface PersonaSuggestions {
  scope_id: string
  suggestions: PersonaSuggestion[]
  reason: PersonaSuggestionsReason | null
}

// api 1.77: the ported renderer's graph is the contract's OntologyGraph, field for field,
// so it is re-exported from the port rather than written twice.
export type {
  OntologyGraph,
  OntologyGraphEdge,
  OntologyGraphLevel,
  OntologyGraphNode,
} from "../components/estate-map/types"

/** api 1.77: one question's observed path and missing node IDs, in time order. */
export interface MapQuestion {
  question_id: string
  /** api 1.78: the question is in the benchmark version's held-out slice; absent means false. */
  held_out?: boolean
  path_ids: string[]
  missing_ids: string[]
  /**
   * api 1.207: each expected source's node ID, reached or not (a missing definition stays in missing_ids).
   * Absent on a map an older grade stored: then only the missed ones (missing_ids) are known, never "expected nothing".
   */
  expected_ids?: string[]
  /** api 1.204: a conversation's path per turn, in turn order; absent for a single question. */
  turns?: MapTurn[]
}

/** api 1.204: one turn of a conversation question, its observed path's node IDs in time order. */
export interface MapTurn {
  turn: number
  path_ids: string[]
  /** api 1.207: the turn's own expected sources' node IDs, reached or not; absent on an older map. */
  expected_ids?: string[]
}

/** api 1.77: the Domains API couldn't be read, so every asset sits in the ungrouped tray (none guessed from tags). */
export type RunMapReason = "domains_unreadable"

/** api 1.77: GET /runs/{run_id}/map, a run's map (uc 1.38 map_snapshots). Labelled observed, never reasoning. */
export interface RunMap {
  run_id: string
  scope: "run" | "estate"
  status: "running" | "ready"
  graph: OntologyGraph
  questions: MapQuestion[]
  reason: RunMapReason | null
}

export interface MatrixCell {
  persona: string
  domain: string | null
  status: MatrixCellStatus
  value: number | null
  evaluable: number
  total: number
}

export interface MatrixRow {
  persona: string
  not_evaluable: boolean
  cells: MatrixCell[]
  /** api 1.209: the persona's access code (RunPersona.access_reason). */
  access_reason?: string | null
  /** api 1.209: the persona's not evaluable outcomes, counted by reason. */
  not_evaluable_reasons?: Record<string, number>
}

export interface PersonaMatrix {
  run_id: string
  status: EvalRunStatus
  ready: boolean
  domains: string[]
  rows: MatrixRow[]
  cross_domain: MatrixCell[]
  /** api 1.209: every question each persona counts on, one per row. */
  overall?: MatrixCell[]
}

/** Reported, never scored. */
export interface MemoryResult {
  persona: string
  scenario_id: string
  isolation_ok: boolean | null
  cross_role_citations: number | null
  isolation_question_ids: string[]
  recall_rate: number | null
  recall_helped: number | null
  recall_hurt: number | null
  recall_reason: RecallReason | null
  carry_over_changed: number | null
  carry_over_cited_earlier: number | null
  cleared: boolean | null
}

export interface MemoryReport {
  run_id: string
  status: EvalRunStatus
  ready: boolean
  scored: false
  results: MemoryResult[]
}

// ===== Frontend-only: the agent runtime's stream (not an API mirror) =====

/** Frontend-only (chat-lead-i): one SSE event of an agent round, as the generic reader parses it. The event's
 *  name and data are the runtime's (backend/services/agent_runtime/sse.py); an agent's own events pass through. */
export interface AgentEvent {
  event: string
  data: Record<string, unknown>
}

/** Frontend-only (chat-lead-i): what a round's stream calls back. onEvent gets every event as it arrives, done
 *  included; onDrop fires on a dropped connection, never on a clean end or an abort. */
export interface AgentStreamHandlers {
  onEvent: (e: AgentEvent) => void
  /** No argument: the connection broke. With one (CW8a): the request was refused or failed before its
   *  stream began, with its HTTP status and the route's detail in words (the ApiError every other call throws). */
  onDrop: (refused?: StreamRefused) => void
}

/** Frontend-only: a stream's request refused or failed before it began; lib/api.ts's ApiError fits it. */
export interface StreamRefused {
  status: number
  message: string
}

/** api 1.159: the one fixed layer order of every map, top to bottom. `v2/pathmap/map-layers.ts` groups it into bands. */
export type MapLayer = "domain" | "sub_domain" | "page" | "genie_agent" | "dashboard" | "metric_view" | "table" | "view" | "skill" | "mcp_server"
// ── App version + daily release check (spec 5.6) ──
export interface UpdateCheckState {
  mode: "on" | "off" | "ask"
  source: "install" | "app" | "none" | "error"
  locked: boolean
  persisted: boolean
}

export interface AppVersionInfo {
  version: string
  commit: string | null
  deployed_at: string | null
  install_method: string | null
  releases_repo: string
  release_url: string | null
  update_check: UpdateCheckState
}
