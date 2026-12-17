import type { Draft, DraftQuestion } from "@/types"

type Comparison = { field: "Question" | "Expected answer"; before: string; after: string }
export type Receipt = { draftId: string; owner: string; revision: number; ids: string[]; number: number; comparison?: Comparison; missing: number }

export const object = (value: unknown) => value && typeof value === "object" && !Array.isArray(value)
  ? value as Record<string, unknown> : null

export function sameRow(a: DraftQuestion, b: DraftQuestion) {
  // Two full GETs. A change to another row's grade, persona, source or
  // conversation also makes this revision unsafe to attribute to one edit.
  return JSON.stringify(a) === JSON.stringify(b)
}

export function consecutive(before: Draft, after: Draft) {
  return before.draft_id === after.draft_id && before.owner === after.owner
    && before.revision + 1 === after.revision && before.benchmark_id === after.benchmark_id
    && before.base_version === after.base_version
}

export function receiptFor(after: Draft, rows: DraftQuestion[], comparison?: Comparison): Receipt {
  return {
    draftId: after.draft_id, owner: after.owner, revision: after.revision, ids: rows.map((q) => q.id),
    number: after.questions.indexOf(rows[0]) + 1, comparison,
    missing: rows.filter((q) => !q.expected_answer?.trim() && !q.expected_facts.length).length,
  }
}

/** A confirmed bulk Add uses the same test as a streamed add, with the
 * returned draft as its read. Never assign an ID by position or count. */
export function addedRows(before: Draft | null, after: Draft, asked: unknown, issued?: readonly string[]): Receipt | null {
  if (!Array.isArray(asked) || !asked.length) return null
  if (before && !consecutive(before, after)) return null
  if (!before && (after.revision !== 2 || after.benchmark_id || after.base_version)) return null
  const existing = new Map(before?.questions.map((q) => [q.id, q]))
  const rows = after.questions.filter((q) => !existing.has(q.id))
  if (new Set(after.questions.map((q) => q.id)).size !== after.questions.length || rows.length !== asked.length
    || rows.length + existing.size !== after.questions.length || !after.questions.every((q) => {
      const prior = existing.get(q.id)
      return !prior || sameRow(prior, q)
    })) return null
  const matched = new Set<string>()
  for (const [index, value] of asked.entries()) {
    const entry = object(value)
    if (typeof entry?.question !== "string") return null
    const text = entry.question.trim()
    const matches = rows.filter((q) => (!issued || q.id === issued[index])
      && q.question === text && q.expected_answer === (entry.expected_answer ?? null))
    if (!text || matches.length !== 1 || matched.has(matches[0].id)) return null
    matched.add(matches[0].id)
  }
  return receiptFor(after, rows)
}
