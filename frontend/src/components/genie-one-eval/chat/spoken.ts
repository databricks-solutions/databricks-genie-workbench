/**
 * chat-3s: Markdown as a screen reader should hear it: the words, without the marks (emphasis, code ticks, headings,
 * list bullets, a link's target, a table's pipes). For the live regions only; the page still renders the Markdown.
 */
import { splitSources } from "@/components/genie-one-eval/v2/markdown-sources"

export function spokenText(markdown: string): string {
  return markdown
    .replace(/```[\s\S]*?```/g, " ")
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/\[([^\]]+)\]\([^)]*\)/g, "$1")
    .replace(/<[^>]+>/g, " ")
    .replace(/^\s{0,3}(#{1,6}|[-*+]|\d+\.)\s+/gm, "")
    .replace(/[*_`~|]+/g, "")
    .replace(/\s+/g, " ")
    .trim()
}

/** The most of a headline a live region reads. */
const HEADLINE_MAX = 280

/** chat-3aj an answer's headline as a screen reader should hear it: its first sentence, from the
 * body only (never its sources footer, read by the one parse, markdown-sources' splitSources). */
export function spokenHeadline(markdown: string): string {
  const body = splitSources(markdown).body
  const first = body.split(/\n\s*\n/).map((p) => spokenText(p)).find((p) => p !== "") ?? ""
  const sentence = /^.+?[.!?](?=\s|$)/.exec(first)?.[0] ?? first
  return sentence.length > HEADLINE_MAX ? `${sentence.slice(0, HEADLINE_MAX).trimEnd()}…` : sentence
}
