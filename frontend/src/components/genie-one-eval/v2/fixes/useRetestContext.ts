import { ApiError, getGenieOneEvalRun, planGenieOneEvalRetest } from "@/lib/api"
import { errorMessage } from "@/lib/genie-one-eval"
import { fixQuestionIds } from "@/lib/genie-one-eval-fixes"
import type { Recommendation, RetestPlanView, RunSummary } from "@/types"
import { built, useLoad, type Load } from "../results/useLoad"

const count = (n: unknown) => typeof n === "number" && Number.isSafeInteger(n) && n >= 0
const validId = (id: unknown) => typeof id === "string" && id.trim() !== ""

function sameIds(actual: string[], expected: Set<string>) {
  return Array.isArray(actual) && actual.length === expected.size && new Set(actual).size === expected.size
    && actual.every((id) => validId(id) && expected.has(id))
}

/** Validate the plan's correspondence and required fields, never derive verdicts or thresholds here. */
function matches(plan: RetestPlanView, fixes: Recommendation[]) {
  const ids = new Set(fixes.map((f) => f.recommendation_id))
  const questions = fixes.map(fixQuestionIds)
  return plan != null && fixes.length > 0 && ids.size === fixes.length && sameIds(plan.recommendation_ids, ids)
    && questions.every((group) => group.length > 0) && sameIds(plan.question_ids, new Set(questions.flat()))
    && validId(plan.before_run_id) && fixes.every((f) => f.applied?.before_run_id === plan.before_run_id)
    && (plan.must_never_break_run_id === null || (validId(plan.must_never_break_run_id) && plan.must_never_break_run_id !== plan.before_run_id))
    && count(plan.control?.count) && count(plan.held_out?.count)
    && count(plan.decisive?.fix) && count(plan.decisive?.control)
    && plan.decisive.fix <= plan.question_ids.length && plan.decisive.control <= plan.control.count
    && Array.isArray(plan.reachable) && plan.reachable.every((v) => ["verified", "no_effect", "regressed"].includes(v))
    && plan.can_verdict === plan.reachable.includes("verified")
    && (plan.can_verdict ? plan.verdict_reason === null
      : ["fix_all_inferred", "fix_below_min_read", "control_below_min_read", "no_before_run"].includes(plan.verdict_reason ?? ""))
}

function planError(load: Load<RetestPlanView>, fixes: Recommendation[]) {
  if (load.status === "loading") return null
  if (load.status === "error" && load.error instanceof ApiError && [404, 409, 422].includes(load.error.status)) {
    return errorMessage(load.error, "Couldn't plan the retest.")
  }
  if (load.status !== "ready") return "Couldn't load the retest plan."
  if (!matches(load.data, fixes)) return "The retest plan is incomplete or doesn't match the selected fixes."
  if (load.data.verdict_reason === "no_before_run") return "The planner couldn't find the run before the change."
  return null
}

/** The capped list can supply details for an exact ID, never decide which runs are included. */
function usePlanRun(id: string | null, listed: RunSummary | undefined, kind: "target" | "must_never_break", onForbidden: () => void) {
  const usable = (run: RunSummary | undefined) => run != null && run.run_id === id
    && (run.status === "succeeded" || run.status === "partial") && (run.set_kind == null || run.set_kind === kind)
    && (kind === "must_never_break" ? count(run.questions_total) : Number.isSafeInteger(run.repeats) && run.repeats > 0 && !!run.eval_identity)
  const cached = usable(listed) ? listed : null
  const [read, retry] = useLoad(id != null && !cached ? `retest-run:${id}` : null,
    () => built(getGenieOneEvalRun(id ?? "").then((d) => d.run)), onForbidden)
  const run = cached ?? (read.status === "ready" && usable(read.data) ? read.data : null)
  const missing = id != null && !run
  return { run, checking: missing && read.status === "loading", failed: missing && read.status !== "loading", retry }
}

export function useRetestContext(fixes: Recommendation[], runs: readonly RunSummary[], guard: RunSummary | null, onForbidden: () => void) {
  const selection = fixes.map((f) => [f.recommendation_id, f.run_id, f.applied?.before_run_id, f.applied?.applied_at, fixQuestionIds(f)])
  const [load, retryPlan] = useLoad(`retest-plan:${JSON.stringify(selection)}`,
    () => built(planGenieOneEvalRetest({ recommendation_ids: fixes.map((f) => f.recommendation_id) })), onForbidden)
  const problem = planError(load, fixes)
  const served = load.status === "ready" && problem == null ? load.data : null
  const beforeId = served?.before_run_id ?? null
  const guardId = served?.must_never_break_run_id ?? null
  const before = usePlanRun(beforeId, runs.find((r) => r.run_id === beforeId), "target", onForbidden)
  const guardRun = usePlanRun(guardId, guard?.run_id === guardId ? guard : runs.find((r) => r.run_id === guardId), "must_never_break", onForbidden)
  const checking = load.status === "loading" || before.checking || guardRun.checking
  const ready = served != null && before.run != null && (guardId == null || guardRun.run != null)
  const error = before.failed ? "Couldn't confirm the run before the change."
    : guardRun.failed ? "Couldn't confirm the must-never-break questions." : problem
  const retry = () => {
    if (!served) retryPlan()
    if (before.failed) before.retry()
    if (guardRun.failed) guardRun.retry()
  }
  return { served, before: before.run, shownGuard: guardRun.run, ready, checking, error, retry }
}
