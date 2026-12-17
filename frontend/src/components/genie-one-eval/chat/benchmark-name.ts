/**
 * chat-3w: a suggested name for a new benchmark, from the draft's own questions: the asset most of them expect
 * ("sales.orders questions"), else the first question's opening words. Only a suggestion, prefilled once; a blank name
 * is sent as none, and the core gives its own dated default. Never a default of Chat's own.
 */
import type { Draft, DraftSource } from "@/types"
import { sourceName } from "./chat-copy"

const MAX_CHARS = 60

/** A name reads whole when its brackets close; one cut at a bracket ("[dev team") isn't suggested. */
function whole(name: string): boolean {
  let open = 0
  for (const ch of name) {
    if (ch === "[" || ch === "(") open += 1
    else if (ch === "]" || ch === ")") open -= 1
    if (open < 0) return false
  }
  return open === 0
}

/** The kinds whose display name says what the questions are about: a Genie Agent, a table or metric view, a dashboard.
 * A snippet's or a page's name is a label ("Knowledge snippet"), never a benchmark's name. */
const ASSET_KINDS: ReadonlySet<DraftSource["kind"]> = new Set(["agent", "table_or_metric_view", "dashboard"])

/** The asset most questions expect, by its display name, whole; else the first question, whole, when it fits (L3-37:
 * never cut mid-phrase); else none, and the core's dated default names it. */
export function suggestBenchmarkName(draft: Pick<Draft, "questions"> | null): string {
  if (!draft || draft.questions.length === 0) return ""
  const seen = new Map<string, number>()
  for (const q of draft.questions) {
    for (const s of q.expected_sources ?? []) {
      // A source with no display name falls back to its ref (an ID), which is never a name.
      if (!ASSET_KINDS.has(s.kind) || !s.name?.trim()) continue
      const name = sourceName(s)
      if (whole(name)) seen.set(name, (seen.get(name) ?? 0) + 1)
    }
  }
  const [top] = [...seen.entries()].sort((a, b) => b[1] - a[1])
  const text = top ? `${top[0]} questions` : draft.questions[0].question.trim().replace(/[?.!]+$/, "")
  return text.length <= MAX_CHARS ? text : ""
}
