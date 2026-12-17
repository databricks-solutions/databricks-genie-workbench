/**
 * W4-3, W4-5 (a4): the sources a Right answer's keep left out, each in words. Each is found in the
 * answer's own Source block (lane B27's splitSources, imported) by its anchor or its ref, so it is named as the answer
 * names it: a snippet by its first line, a source Genie One named but didn't include by its name. An anchor
 * ("#source-…") is never shown; a web page's address is, as it is the page's name.
 */
import { plainText, splitSources, type AnswerSource } from "@/components/genie-one-eval/v2/markdown-sources"
import { droppedKindWord, kindNotKeptText, snippetNotKeptText, unavailableNotKeptText } from "./chat-copy"

export interface NotKept { kind: string; ref: string }
export interface CitedLabel { kind: string; ref: string; label: string }

function readableName(value: string | undefined, source: NotKept): string {
  const name = value?.trim()
  if (!name || /^#?source-/i.test(name)) return ""
  if (name === source.ref && !(source.kind === "web" && /^https?:\/\//i.test(name))) return ""
  return name
}

function entryOf(c: NotKept, sources: readonly AnswerSource[]): AnswerSource | null {
  const anchor = c.ref.replace(/^#/, "")
  return sources.find((s) => s.id === anchor || s.id === `source-${anchor}` || (s.ref != null && s.ref === c.ref)) ?? null
}

/** A snippet's opening words, as plain text and one short line, ending with an ellipsis: its full text stays behind
 * the footer's "Show the snippet". Null for a snippet with no text. */
const SNIPPET_LEAD_WORDS = 8
const SNIPPET_LEAD_CHARS = 60
export function snippetLead(text: string | null): string | null {
  const line = text?.split("\n").map((l) => plainText(l).trim()).find((l) => l !== "") ?? null
  if (!line) return null
  let lead = line.split(/\s+/).slice(0, SNIPPET_LEAD_WORDS).join(" ")
  if (lead.length > SNIPPET_LEAD_CHARS) lead = lead.slice(0, SNIPPET_LEAD_CHARS).replace(/\s+\S*$/, "")
  return `${lead.replace(/[.,;:!?]+$/, "")}…`
}

/** One line per source left out; empty with none. */
export function notKeptLines(dropped: readonly NotKept[], answer: string | null | undefined, cited: readonly CitedLabel[] = []): string[] {
  const sources = answer ? splitSources(answer).sources : []
  return dropped.map((c) => {
    const entry = entryOf(c, sources)
    const label = plainText(cited.find((x) => x.kind === c.kind && x.ref === c.ref)?.label?.trim() ?? "")
    if (c.kind === "snippet" || entry?.citationKind === "snippet") return snippetNotKeptText(snippetLead(entry?.text ?? null))
    const name = readableName(entry?.name, c) || readableName(label, c) || readableName(c.ref, c)
    // Genie One's block names it, with no type, ID or text: it wasn't included in this answer.
    if (entry && entry.kind == null && entry.ref == null && !entry.text) return unavailableNotKeptText(name)
    return kindNotKeptText(name || droppedKindWord(c.kind), c.kind)
  })
}
