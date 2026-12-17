/**
 * One answer's sources, the one rendering every face mounts (the Question panel, the question workspace, and Chat):
 * missing (an unmet expectation, including tool calls), cited, and extra, then what the sources rule and the answer rule
 * returned, in Screens' words and order. The lists, the outcome and the answer status are the API's
 * (QuestionDetail.sources, or one repeat's sources.per_repeat entry), never worked out here. Type, radius and font come
 * only from the shared tokens and components.
 */
import { cn } from "@/lib/utils"
import type { PathEvent, QuestionSources, RepeatSources, SourceItem } from "@/types"
import { TYPE } from "../shell/visual-tokens"
import { ANSWER_STATUS_WORDS, SOURCE_FACT_WORDS, sourceCheckUnavailable, sourceFactOf, sourceWords, sourcesOutcomeWords } from "./source-words"

function readEvidence(item: SourceItem, path: readonly PathEvent[]): string {
  const fact = sourceFactOf(item.ref, true, path)
  return fact === "not_used" ? "No read observed" : SOURCE_FACT_WORDS[fact]
}

export type SourceState = "missing" | "cited" | "extra"

export interface AnswerSourcesProps {
  /** A question's sources check, or one repeat's lists; answer_status is shown only when given. */
  sources: Pick<RepeatSources, "outcome" | "missing" | "cited" | "extra"> &
    Partial<Pick<QuestionSources, "answer_status" | "expected" | "per_repeat">>
  /** The root's test ID; each part's is `${testId}-missing`, `-cited`, `-extra`, `-none`, `-outcome`, `-answer-checked`,
   *  `-answer-not-checked`, `-answer-uncalibrated`. */
  testId?: string
  /** The heading; "Sources" unless given. */
  title?: string
  /** The shared small type for the whole section (Chat's size); Screens' size by default. */
  compact?: boolean
  /** The path of the repeat these lists are of; a missing source then says whether Genie One read it (the one fact
   *  Compare shows). Absent, a missing source is named without its fact. */
  path?: readonly PathEvent[]
  /** False shows only the summary (the outcome sentence and the answer's status), for a
   *  screen where the answer inventory lists each source; true (the default) also lists missing, cited and extra. */
  lists?: boolean
}

const ANSWER_TEST_ID: Readonly<Record<QuestionSources["answer_status"], string>> = {
  checked: "answer-checked", not_checked: "answer-not-checked", uncalibrated: "answer-uncalibrated",
}

export function AnswerSources({ sources, testId = "g1e-answer-sources", title = "Sources", compact = false, path, lists = true }: AnswerSourcesProps) {
  const outcome = sourcesOutcomeWords(sources.outcome, sources.missing.length)
  const status = sources.answer_status
  return (
    <section data-testid={testId} data-section="sources" data-outcome={sources.outcome} aria-label={title}
      className={cn(compact && TYPE.small)}>
      {lists && <h3 className="mb-1 font-medium text-primary">{title}</h3>}
      {sources.outcome === "not_evaluable" && <p className="text-secondary" data-testid={`${testId}-none`}>{sourceCheckUnavailable(sources)}</p>}
      {lists && <SourceLists sources={sources} testId={testId} path={path} />}
      {outcome && <p className="mt-2 text-primary" data-testid={`${testId}-outcome`} data-outcome={sources.outcome}>{outcome}</p>}
      {!lists && sources.expected?.some((s) => s.kind === "agent") && sources.cited.some((s) => s.kind === "table_or_metric_view") && (
        <p className="text-secondary">A cited table can satisfy the source check without a handoff to the agent.</p>
      )}
      {status != null && (
        <p className="mt-1 text-secondary" data-testid={`${testId}-${ANSWER_TEST_ID[status]}`} data-answer-status={status}>
          {ANSWER_STATUS_WORDS[status]}
        </p>
      )}
    </section>
  )
}

export function SourceLists({ sources, testId, path }: Pick<AnswerSourcesProps, "sources" | "path"> & { testId: string }) {
  if (sources.outcome === "not_evaluable") {
    return sources.cited.length ? <SourceList testId={`${testId}-cited`} state="cited" label="Cited" items={sources.cited} empty="" /> : null
  }
  return (
    <>
      <SourceList testId={`${testId}-missing`} state="missing" label="Missing expected sources" items={sources.missing} empty="None"
        fact={path ? (item) => readEvidence(item, path) : undefined} />
      <SourceList testId={`${testId}-cited`} state="cited" label="Cited" items={sources.cited} empty="No source cited" />
      <SourceList testId={`${testId}-extra`} state="extra" label="Extra (cited, not expected)" items={sources.extra} empty="No extra source" />
    </>
  )
}

function SourceList({ testId, state, label, items, empty, fact }: {
  testId: string
  state: SourceState
  label: string
  items: readonly SourceItem[]
  empty: string
  /** The item's fact word, when the list shows one. */
  fact?: (item: SourceItem) => string
}) {
  return (
    <div className="mt-1" data-testid={testId}>
      <span className="text-muted">{label}: </span>
      {items.length === 0 ? <span className="text-secondary">{empty}</span> : items.map((item) => (
        <span key={`${item.kind}:${item.ref}`} className="mr-3 text-primary" data-source-state={state} data-ref={item.ref}>
          {sourceWords(item)}
          {fact && <span className="text-secondary"> · {fact(item)}</span>}
        </span>
      ))}
    </div>
  )
}
