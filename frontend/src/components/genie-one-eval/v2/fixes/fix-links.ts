/**
 * A fix card's links. A question links to its own panel in the run it came from (the run's Questions tab, with
 * q=<id>); a long ID reads as a short name.
 */
import { buildAppRouteUrl } from "@/lib/navigation"
import type { SourceQuestion } from "@/types"

/** The link to one question's panel in its run, or null when no URL can be built here. */
export function questionHref(runId: string, questionId: string): string | null {
  if (typeof window === "undefined") return null
  try {
    return buildAppRouteUrl({ view: "genie-one-eval", runId, evalTab: "questions", question: questionId }, window.location.href)
  } catch {
    return null
  }
}

/** A long ID reads as its first eight characters; the full ID stays in the link's title. */
export const shortId = (id: string): string => (id.length > 8 ? id.slice(0, 8) : id)

/**
 * A Unity Catalog name (catalog.schema.table, or a column's four parts) reads as its last part, the one a person
 * says; anything else reads as it is. The full name stays on hover.
 */
export function shortAssetName(name: string): string {
  if (/^[^.\s]+\.[^.\s]+\.[^.\s]+(\.[^.\s]+)?$/.test(name)) return name.slice(name.lastIndexOf(".") + 1)
  return name
}

/** A fix's source questions, each with its own text and run; none when the API sent no texts (the IDs then). */
export function sourceQuestionsOf(rec: { source_questions?: SourceQuestion[] }): SourceQuestion[] {
  return Array.isArray(rec.source_questions) ? rec.source_questions : []
}
