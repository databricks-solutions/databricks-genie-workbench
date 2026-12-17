/**
 * chat-3y: the shared Markdown, loaded lazily (markdown-loader). Until it arrives, the text shows as it is, wrapped, so
 * a streamed reply's words are on screen from the first token; the rendered Markdown replaces them in place.
 * chat-3ai: an answer's citations and the workspace's host pass through, so its source footer links
 * Pages and snippets under EL-1's rule.
 */
import { lazy, Suspense } from "react"
import { cn } from "@/lib/utils"
import type { HeadingLevel, SourceCitation } from "@/components/genie-one-eval/v2/Markdown"
import { loadMarkdown } from "./markdown-loader"

const Markdown = lazy(() => loadMarkdown().then((m) => ({ default: m.Markdown })))

export function LazyMarkdown({ text, className, testId, citations, workspaceHost, readableNumbers, headingLevel }: {
  /** The level of the heading this Markdown sits under (the shared Markdown's rule). */
  headingLevel?: HeadingLevel
  text: string
  className?: string
  testId?: string
  citations?: readonly SourceCitation[]
  workspaceHost?: string | null
  /** A table's plain numbers read as figures (the live answer's table). */
  readableNumbers?: boolean
}) {
  return (
    <Suspense fallback={<div className={cn("prose prose-chat max-w-none wrap-anywhere whitespace-pre-wrap", className)} data-testid={testId}>{text}</div>}>
      <Markdown text={text} className={className} testId={testId} citations={citations} workspaceHost={workspaceHost}
        readableNumbers={readableNumbers} headingLevel={headingLevel} />
    </Suspense>
  )
}
