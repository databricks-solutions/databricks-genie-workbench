import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"

const here = dirname(fileURLToPath(import.meta.url))
const tsSource = readFileSync(join(here, "index.ts"), "utf8")

// Every schema of api/openapi.yaml 1.x with its properties; "?" marks a
// property the schema doesn't list as required (the additions of 1.2 and
// 1.9).
// The backend meets these types at the contract, not here: app-backend's and
// qa's parity tests compare backend/models.py with the same schemas, and
// genie-one-eval-m2.types.test.ts reads the contract itself.
const CONTRACT: Record<string, string[]> = {
  ErrorResponse: ["detail"],
  GrantStatus: ["id", "identity", "object", "privilege", "status", "required", "grant_sql", "needed_for", "source?", "domains_readable?", "recorded_run_id?", "recorded_at?", "observed_at?", "principal?", "stage?", "stage_label?", "reason?"],  // reason: api 1.134 (lane B27); stage, stage_label: api 1.181 (FX-17); observed_at: api 1.197 (lane L3)
  GenieOneEvalConfig: ["enabled", "advisor_enabled?", "configured", "catalog", "schema", "job_id", "can_start", "group_configured", "grants", "not_used?", "caller_is_admin?", "checked_at?", "owner_sources?", "run_grants_as_me?", "act_as?"],  // api 1.225: request-local Advisor availability is optional
  AskingGroupChoice: ["name", "group_id", "source"],  // 1.162 (ADR-118, ID-4 item 2; lane H1c)
  NotUsedCheck: ["id", "needed_for", "why"],
  QuestionSetInfo: ["ref", "name", "scope", "kind", "question_count", "version", "error", "source?"],
  StartRunRequest: ["question_set_ref", "repeats?", "clear_history?", "asking_group?"],  // asking_group api 1.158
  StartRunResponse: ["run_id", "job_run_id"],
  MissingGrantsError: ["detail", "missing_grants", "code?", "act_as?", "unreadable?", "run_grants?", "scope_id?"],  // act_as api 1.158; unreadable api 1.196 (NIGHT-1); run_grants, scope_id api 1.199 (lane L2b)
  RunSummary: ["run_id", "status", "phase", "question_set_ref", "question_set_name", "question_set_version", "triggered_by", "eval_identity", "repeats", "started_at", "finished_at", "questions_total", "questions_passed", "questions_evaluable", "set_kind?", "answer_accuracy?", "mlflow?", "scope_id?", "scope_version?", "benchmark_version?", "headline?", "baseline?", "vs_baseline?", "eval_principal?", "eval_principal_name?", "user_timezone?", "personas?", "fixes_waiting?", "retest_of?", "retest_before_run_id?", "retest_before_started_at?", "benchmark_id?", "dataset_ref?", "follow_ups_held?", "questions_left_out?", "error?"],  // error: api 1.185 (lane TIDY)
  Citation: ["kind", "ref", "label", "url"],
  CheckOutcome: ["check_id", "outcome", "reason", "object?"],
  RepeatResult: ["repeat", "status", "error_code", "deep_link", "citations"],
  QuestionResult: ["question_id", "question", "kind", "outcome", "inconsistent", "repeats_errored", "checks", "repeats", "access_blocked?", "redaction?", "saved_grade?", "disagrees?", "answer_outcome?", "personas?", "conversation?"],  // api 1.70; personas api 1.87; saved_grade, disagrees api 1.111; access_blocked api 1.196
  RunDetail: ["run", "error", "job_run_url", "asks_failed", "questions", "target?", "asking_runs?", "deep_links_expired?", "deep_links?", "baseline_run?", "scope_id?", "scope_version?", "benchmark_version?", "mlflow_issues?", "publication?"],
  PhaseStatus: ["name", "status", "started_at", "finished_at"],
  RunProgress: ["status", "phase", "phases", "questions_total", "asks_total", "asks_done", "asks_failed", "graded", "job_run_url", "history?", "error?", "recent?"],
  HistoryClearing: ["status", "reason", "deleted"],
  RecentAsk: ["question_id", "question", "repeat", "status", "latency_ms", "asked_at", "graded"],
  // api 1.198: the access block's kind and share fields; one run line; the scope's combined run_grants.
  AccessBlock: ["asset", "missing", "grant_sql", "kind?", "agent_id?", "agent_name?", "permission?"],
  RunGrant: ["id", "kind", "asset", "grantee", "sql?", "agent_id?", "permission?", "agent_name?", "grantee_name?"],
  ScopeAccess: ["scope_id", "scope_version", "identity", "asking_group?", "checked_at", "assets", "run_grants?"],
}

/** Field names of `export interface <name> { ... }`, "?" suffixed when optional. */
function tsFields(name: string): string[] | null {
  const match = tsSource.match(new RegExp(`export interface ${name} \\{\\n([\\s\\S]*?)\\n\\}`))
  if (!match) return null
  return [...match[1].matchAll(/^ {2}(\w+)(\?)?:/gm)].map((m) => m[1] + (m[2] ?? ""))
}

describe("wi_m1_15 types match the contract (AC-WI-M1-15.6)", () => {
  for (const [name, fields] of Object.entries(CONTRACT)) {
    it(`wi_m1_15 ${name} in types/index.ts has exactly the openapi.yaml@1 fields`, () => {
      expect(tsFields(name)).toEqual(fields)
    })
  }
})
