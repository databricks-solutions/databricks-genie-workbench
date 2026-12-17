/**
 * A kept answer as the person read it, for the panel: the answer's body (Markdown) without its sources block,
 * its HTML anchors or the links to its Sources list, which the panel doesn't show (its Expected sources do). The parse is
 * the answer footer's own (lane B27's splitSources), imported, never copied.
 */
import { splitSources } from "@/components/genie-one-eval/v2/markdown-sources"

const SOURCE_LINK = /\s*\[Source \d+\]\(#[^)\s]*\)/g

export function keptAnswerBody(text: string): string {
  return splitSources(text).body.replace(SOURCE_LINK, "").trim()
}
