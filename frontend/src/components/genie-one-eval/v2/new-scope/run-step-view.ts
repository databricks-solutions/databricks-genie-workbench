/** Step 5's words: pure, from the latest benchmark version, its scope and its plan's estimate. */
import type { BenchmarkVersionInfo, CostEstimate, Scope } from "@/types"
import { GROUP_ONLY_TEXT } from "./access-view"

/** The group picker directly below supplies the name. */
export const ANSWERS_AS_TEXT = "Who Genie One answers for"

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`
const isCount = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0

/** "Finance revenue · 41 assets · 60 questions (10 held out) · 2 repeats": each part that's known. */
export function runSummaryText(latest: BenchmarkVersionInfo, scope: Scope | null, estimate: CostEstimate | null): string {
  const name = typeof scope?.definition?.name === "string" && scope.definition.name.trim() !== "" ? scope.definition.name : null
  const assets = Array.isArray(scope?.resolution?.assets) ? scope.resolution.assets.length : null
  const total = latest.item_count
  const held = latest.summary?.holdout_count
  const subset = isCount(held) && held > 0 && held <= total ? ` (${held} held out)` : ""
  return [
    ...(name == null ? [] : [name]),
    ...(assets == null ? [] : [plural(assets, "asset")]),
    isCount(total) ? `${plural(total, "question")}${subset}` : "Question count unavailable",
    ...(estimate && isCount(estimate.repeats) && estimate.repeats > 0 ? [plural(estimate.repeats, "repeat")] : []),
  ].join(" · ")
}

/** Run doesn't load the persona registry. Neither the version's definition nor the plan is that registry. */
export function answersAsText(scope: Scope | null): string {
  const name = scope?.definition?.name
  const where = typeof name === "string" && name.trim() ? ` for ${name}` : ""
  return `Every saved persona${where} runs alongside this group. You must belong to each group. ${GROUP_ONLY_TEXT}`
}
