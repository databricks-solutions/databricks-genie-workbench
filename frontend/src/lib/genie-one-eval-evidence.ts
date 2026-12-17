/**
 * A fix's evidence items, as its card shows them. A comment lever's comment_diff item is the proposed change's
 * before and after (current comment, then proposed), never a Why line. Any other structured detail is one short
 * labelled line, never raw JSON. Plain text details stay as written.
 */

/** The comment lever's evidence kind (engine recommend/levers/comment.py diff_item). */
export const COMMENT_DIFF_KIND = "comment_diff"

/** The engine's fill-in placeholder for the text a source owner writes (levers/comment.py EXTENSION). */
export const COMMENT_FILL = "<extension to be written by the source owner>"

export interface CommentChange {
  /** The comment Unity Catalog holds now; null when the table has none. */
  current: string | null
  /** The comment that would be set, its fill-in placeholder included. */
  proposed: string
}

export interface FixEvidence {
  /** The Why lines: plain text details, and each structured one as a labelled line. */
  why: string[]
  /** The first comment_diff item's before and after, or null. */
  comment: CommentChange | null
}

export interface TextSegment {
  text: string
  /** True for the fill-in placeholder, which the card highlights as the field to fill in. */
  fill: boolean
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : null
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}

function labelOf(kind: unknown): string {
  const words = typeof kind === "string" ? kind.replace(/_/g, " ").trim() : ""
  return words ? words.charAt(0).toUpperCase() + words.slice(1) : "Evidence"
}

function valueText(value: unknown): string {
  if (value === null || value === undefined) return "none"
  if (typeof value === "string") return value.trim() === "" ? "empty" : value
  if (typeof value === "number" || typeof value === "boolean") return String(value)
  if (Array.isArray(value)) return `${value.length} ${value.length === 1 ? "item" : "items"}`
  return "details"
}

/** A structured detail as one labelled line: "Label: key value; key value". */
function labelledLine(label: string, data: Record<string, unknown>): string {
  const pairs = Object.entries(data).map(([key, value]) => `${key.replace(/_/g, " ")} ${valueText(value)}`)
  return pairs.length > 0 ? `${label}: ${pairs.join("; ")}` : label
}

const OUT_OF_SCOPE_SOURCE_LINE = /^The answer used (.+), outside this scope\.$/
const OUT_OF_SCOPE_AGENT_LINE = /^Genie One handed the question to (.+), outside this scope\.$/

/** A dotted three- or four-part name as its last part (fix-links' shortAssetName), each part of a list. */
function shortRefs(refs: string): string {
  return refs.split(", ").map((part) => (/^[^.\s]+\.[^.\s]+\.[^.\s]+(\.[^.\s]+)?$/.test(part) ? part.slice(part.lastIndexOf(".") + 1) : part)).join(", ")
}

function mergedLine(line: string, count: number): string {
  const source = OUT_OF_SCOPE_SOURCE_LINE.exec(line)
  if (source) return `${count} answers used ${shortRefs(source[1])}, outside this scope.`
  const agent = OUT_OF_SCOPE_AGENT_LINE.exec(line)
  if (agent) return `${count} questions were handed to ${shortRefs(agent[1])}, outside this scope.`
  return `${line} (${count} times)`
}

/** Identical evidence lines become one, with their count, in the order first met. */
export function mergeEvidenceLines(lines: readonly string[]): string[] {
  const counts = new Map<string, number>()
  for (const line of lines) counts.set(line, (counts.get(line) ?? 0) + 1)
  const out: string[] = []
  for (const line of new Set(lines)) {
    const count = counts.get(line) ?? 1
    out.push(count === 1 ? line : mergedLine(line, count))
  }
  return out
}

/** The before and after of a comment_diff detail (its JSON text), or null when it isn't one. */
export function commentChangeOf(detail: string): CommentChange | null {
  const data = asRecord(parseJson(detail))
  if (!data || typeof data.proposed !== "string") return null
  return {
    current: typeof data.current === "string" && data.current.trim() !== "" ? data.current : null,
    proposed: data.proposed,
  }
}

/** A fix's evidence items (the card's ``rec.evidence.items``), read for the card's Why list and proposed change. */
export function fixEvidenceOf(items: unknown): FixEvidence {
  const why: string[] = []
  let comment: CommentChange | null = null
  if (!Array.isArray(items)) return { why, comment }
  for (const raw of items) {
    const item = asRecord(raw)
    if (!item) continue
    const label = labelOf(item.kind)
    const detail = item.detail
    if (item.kind === COMMENT_DIFF_KIND && typeof detail === "string") {
      const change = commentChangeOf(detail)
      if (change) {
        comment ??= change
        continue
      }
    }
    if (typeof detail === "string") {
      const text = detail.trim()
      if (text === "") continue
      const structured = text.startsWith("{") || text.startsWith("[") ? parseJson(text) : undefined
      if (structured === undefined) {
        why.push(detail)
      } else {
        why.push(labelledLine(label, asRecord(structured) ?? { value: structured }))
      }
      continue
    }
    const record = asRecord(detail)
    if (record) why.push(labelledLine(label, record))
    else if (Array.isArray(detail)) why.push(`${label}: ${valueText(detail)}`)
  }
  return { why: mergeEvidenceLines(why), comment }
}

/** The proposed comment split at its fill-in placeholder, so the card can highlight the field a person fills in. */
export function fillSegments(text: string): TextSegment[] {
  const pieces = text.split(COMMENT_FILL)
  const segments: TextSegment[] = []
  pieces.forEach((piece, i) => {
    if (piece !== "") segments.push({ text: piece, fill: false })
    if (i < pieces.length - 1) segments.push({ text: COMMENT_FILL, fill: true })
  })
  return segments
}
