/**
 * draft input bounds (question_set draft.bounds, api 1.124), mirrored from backend/models.py, the one place
 * the Screens read them. backend/tests/test_lane_b19_bounds_mirror.py fails when a value here differs from
 * the backend's. The drafts core still checks every edit; these keep a field from taking what it would refuse, and the
 * core's 422 names the field, so its words can show beside it.
 */
import { ApiError } from "@/lib/api"

export const QUESTION_MAX_CHARS = 2000
export const EXPECTED_ANSWER_MAX_CHARS = 16000
export const FACT_MAX_CHARS = 1000
export const FACTS_MAX = 50
export const DRAFT_QUESTIONS_MAX = 1000
export const BENCHMARK_NAME_MAX_CHARS = 120
// add_conversation's bounds (api 1.126), its turns and its goal.
export const CONVERSATION_TURNS_MAX = 20
export const GOAL_MAX_CHARS = 2000

/** Facts typed one per line, held to FACTS_MAX lines of at most FACT_MAX_CHARS each. */
export function capFacts(text: string): string {
  return text.split("\n").slice(0, FACTS_MAX).map((line) => line.slice(0, FACT_MAX_CHARS)).join("\n")
}

/** Where a bound refusal points in the ground-truth editor: the question's field, or one persona's. */
export interface BoundRefusal {
  field: "question" | "expected_answer" | "expected_facts"
  persona: string | null
  words: string
}

const REFUSAL = /^edits\[\d+\]\.(?:personas\.([^.]+)\.)?(question|expected_answer|expected_facts)(?:\[\d+\])?: (.+)$/s

/** The drafts core's 422 for a bound, "edits[i].<field>: <words>", as the field it names and its own words; null for
 *  any other refusal. */
export function boundRefusal(err: unknown): BoundRefusal | null {
  if (!(err instanceof ApiError) || err.status !== 422) return null
  const m = REFUSAL.exec(err.message.trim())
  if (!m) return null
  return { persona: m[1] ?? null, field: m[2] as BoundRefusal["field"], words: m[3] }
}
