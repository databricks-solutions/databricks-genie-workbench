/**
 * the first steps to a first run, one list, read by Home's first visit and Setup's first-run
 * banner, so the two never name different steps. When Home leads with a scope (review 2's S4, the spec's "Pick domains,
 * Get questions, Run"), this list changes once, here.
 */
export const FIRST_RUN_STEPS = ["Check setup", "Add a question set", "Run"] as const

/** Setup's banner: the same steps, in a sentence. */
export function firstRunText(): string {
  const [first, second, third] = FIRST_RUN_STEPS.map((s) => s.toLowerCase())
  return `Your first run: ${first} (this page), ${second}, then ${third.toLowerCase()}.`
}
