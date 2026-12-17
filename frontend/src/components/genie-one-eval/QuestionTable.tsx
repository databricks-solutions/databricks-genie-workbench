import { Fragment, useState } from "react"
import type { ReactNode } from "react"
import { ChevronDown, ChevronRight, ExternalLink } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import {
  CHECK_LABEL, DEEP_LINK_EXPIRED_TEXT, DEEP_LINK_UNKNOWN_TEXT, OUTCOME_LABEL, OUTCOME_VARIANT, QUESTION_CHECKS, citationText, missingGrantOf, namesASource, reasonText,
} from "@/lib/genie-one-eval"
import type { ReasonEvidence } from "@/lib/genie-one-eval"
import { withAssumeId } from "@/lib/genie-one-eval-asking"
import { safeHref } from "@/lib/safe-href"
import { CitationLabel } from "./CitationLabel"
import type { Citation, CheckOutcomeValue, DeepLinksState, GrantStatus, QuestionResult } from "@/types"

/** The questions behind a scorecard tile or a layer row. */
export interface QuestionFilter {
  /** What the filter is, for example "Answer accuracy" or "Context · Pages". */
  label: string
  questionIds: string[]
  /** UX v2: the same filter as a URL token (`is:wrong`, `cause:<category>`, ...), resolved by the Questions table. */
  token?: string
  /** Task 4: optional single-question deep-link jump from ReviewQueue (in-memory only, never serialized to URL). */
  openQuestion?: boolean
  /** Task 4: optional failing turn (1-based) to focus for multi-turn conversations. */
  turn?: number | null
  /** Task 4: optional attempt number (1-based) to preselect. */
  repeat?: number | null
  /** Section 8: optional section focus when opening from ReviewQueue (in-memory only, never serialized to URL). */
  focusSection?: "answer" | "sources" | "ground_truth" | null
}

/** What a missing-grant reason needs: the grant rows and the way to their checklist row. */
export interface GrantLinks {
  /** `GET /config` grant rows; a `no_access:<grant id>` reason names one. */
  grants?: readonly GrantStatus[]
  /** Goes to that grant's row in the setup checklist. */
  onOpenGrant?: (grantId: string) => void
}

interface QuestionTableProps extends GrantLinks {
  questions: QuestionResult[]
  filter?: QuestionFilter | null
  /** Clear filters also drops the tile or layer filter, which the parent holds. */
  onClearFilter?: () => void
  /** The question's text opens the drawer; `trigger` gets focus back when it closes. */
  onOpen?: (questionId: string, trigger: HTMLButtonElement) => void
  /** `RunDetail.deep_links` (openapi 1.10); absent means unknown. */
  deepLinks?: DeepLinksState
}

/** A question matches when its text or ID contains the term, ignoring case. */
function matchesSearch(question: QuestionResult, term: string): boolean {
  const needle = term.trim().toLowerCase()
  if (needle === "") return true
  return question.question.toLowerCase().includes(needle) || question.question_id.toLowerCase().includes(needle)
}

export function OutcomeBadge({ outcome }: { outcome: CheckOutcomeValue }) {
  return <Badge variant={OUTCOME_VARIANT[outcome]} data-testid="g1e-outcome">{OUTCOME_LABEL[outcome]}</Badge>
}

/**
 * A check's reason in plain words. A `no_access:<grant id>` that names a grant
 * row reads "Not evaluable: no access to <object>" and links to that row (ux-spec
 * copy rules); an ID with no grant row shows as stored.
 */
export function ReasonText({ code, evidence = null, grants = [], onOpenGrant }: GrantLinks & {
  code: string | null
  evidence?: ReasonEvidence | null
}) {
  const grant = missingGrantOf(code, grants)
  if (grant == null) return <>{reasonText(code, evidence)}</>
  const words = <>Not evaluable: no access to <code className="font-mono">{grant.object}</code></>
  if (onOpenGrant == null) return words
  return (
    <button
      type="button"
      className="text-left text-accent underline-offset-4 hover:underline"
      onClick={() => onOpenGrant(grant.id)}
      data-testid="g1e-reason-grant"
      data-grant-id={grant.id}
    >
      {words}
    </button>
  )
}

function NewTabLink({ href, children, testId }: { href: string; children: ReactNode; testId?: string }) {
  return (
    <a
      href={safeHref(href) ?? undefined}  // A stored link opens only an http(s) page
      target="_blank"
      rel="noopener noreferrer"
      className="inline-flex items-center gap-1 text-accent underline-offset-4 hover:underline"
      data-testid={testId}
    >
      {children}
      <ExternalLink className="h-3 w-3" aria-hidden />
    </a>
  )
}

/** Distinct citations across repeats, by URL. */
function uniqueCitations(question: QuestionResult): Citation[] {
  const seen = new Map<string, Citation>()
  for (const repeat of question.repeats) {
    for (const c of repeat.citations) if (namesASource(c) && !seen.has(c.url)) seen.set(c.url, c)
  }
  return [...seen.values()]
}

/**
 * A Genie One deep link by `deep_links` (openapi 1.10): live, the
 * link; expired, the expired text in its place (`<testId>-expired`); unknown,
 * the link and then the may-have-expired text (`<testId>-unknown`).
 */
export function GenieOneLink({ href, state, testId, children = "Open in Genie One", groupId = null }: {
  href: string
  state: DeepLinksState
  testId: string
  children?: ReactNode
  /** the group the run asked as; the link carries it as `aid`, so it opens as that group. */
  groupId?: string | null
}) {
  if (state === "expired") {
    return <span className="text-secondary" data-testid={`${testId}-expired`}>{DEEP_LINK_EXPIRED_TEXT}</span>
  }
  return (
    <span className="inline-flex flex-wrap items-baseline gap-x-2">
      <NewTabLink href={withAssumeId(href, groupId)} testId={testId}>{children}</NewTabLink>
      {state === "unknown" && <span className="text-xs text-muted" data-testid={`${testId}-unknown`}>{DEEP_LINK_UNKNOWN_TEXT}</span>}
    </span>
  )
}

/**
 * NIGHT-1 item 7 each repeat's "Open in Genie One", the one rule the questions list row,
 * the question panel and the full view read. One repeat with a conversation reads Open in Genie One; several read
 * Open in Genie One: Repeat 1, Repeat 2. Expired says so in their place (`<testId>-expired`), never hidden; a question
 * with no conversation shows nothing.
 */
export function RepeatGenieOneLinks({ repeats, state, testId, groupId = null }: {
  repeats: readonly { repeat: number; deep_link: string | null }[]
  state: DeepLinksState
  testId: string
  /** The group the run asked as, carried as `aid` (GenieOneLink's rule). */
  groupId?: string | null
}) {
  const linked = repeats.filter((r): r is { repeat: number; deep_link: string } => !!r.deep_link)
  if (state === "expired") {
    return repeats.length > 0 ? <span className="text-secondary" data-testid={`${testId}-expired`}>{DEEP_LINK_EXPIRED_TEXT}</span> : null
  }
  if (linked.length === 0) return null
  if (linked.length === 1) return <GenieOneLink href={linked[0].deep_link} state={state} testId={testId} groupId={groupId} />
  return (
    <span className="inline-flex flex-wrap items-baseline gap-x-2">
      <span>Open in Genie One:</span>
      {linked.map((r) => (
        <NewTabLink key={r.repeat} href={withAssumeId(r.deep_link, groupId)} testId={testId}>{`Repeat ${r.repeat}`}</NewTabLink>
      ))}
      {state === "unknown" && <span className="text-xs text-muted" data-testid={`${testId}-unknown`}>{DEEP_LINK_UNKNOWN_TEXT}</span>}
    </span>
  )
}

function firstDeepLink(question: QuestionResult): string | null {
  return question.repeats.find((r) => r.deep_link)?.deep_link ?? null
}

/**
 * Per-question table: outcome, the check columns the run has (Rows, Facts,
 * Sources, Consistency), citations and the Genie One deep link; a row expands
 * inline to show each repeat. Filters: Misses only, search, and the
 * tile or layer filter from Overview.
 */
export function QuestionTable({ questions, filter = null, onClearFilter, onOpen, grants, onOpenGrant, deepLinks = "unknown" }: QuestionTableProps) {
  const [missesOnly, setMissesOnly] = useState(false)
  const [search, setSearch] = useState("")

  if (questions.length === 0) {
    return <p className="text-sm text-secondary" data-testid="g1e-questions-empty">No questions in this run.</p>
  }

  // A check gets a column when any question carries it: runs keep Rows and Sources.
  const checks = QUESTION_CHECKS.filter((id) => questions.some((q) => q.checks.some((c) => c.check_id === id)))
  const ids = filter ? new Set(filter.questionIds) : null
  const shown = questions.filter((q) =>
    (ids == null || ids.has(q.question_id)) && (!missesOnly || q.outcome === "fail") && matchesSearch(q, search))
  const filtered = ids != null || missesOnly || search.trim() !== ""
  const clearFilters = () => {
    setMissesOnly(false)
    setSearch("")
    onClearFilter?.()
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-3" data-testid="g1e-questions-filters">
        <span className="text-sm text-secondary">Filter:</span>
        <div className="inline-flex rounded-md border border-default" role="group" aria-label="Which questions">
          <button
            type="button"
            aria-pressed={!missesOnly}
            onClick={() => setMissesOnly(false)}
            className={`px-3 py-1 text-sm ${missesOnly ? "text-muted" : "bg-surface font-medium text-primary"}`}
            data-testid="g1e-questions-filter-all"
          >
            All
          </button>
          <button
            type="button"
            aria-pressed={missesOnly}
            onClick={() => setMissesOnly(true)}
            className={`border-l border-default px-3 py-1 text-sm ${missesOnly ? "bg-surface font-medium text-primary" : "text-muted"}`}
            data-testid="g1e-questions-filter-misses"
          >
            Misses only
          </button>
        </div>
        <label className="flex items-center gap-2 text-sm text-secondary">
          Search
          <input
            type="search"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className="rounded-md border border-default bg-transparent px-2 py-1 text-sm text-primary"
            data-testid="g1e-questions-search"
          />
        </label>
        {filter && (
          <span className="inline-flex items-center gap-2 rounded-full bg-surface px-3 py-1 text-sm text-primary" data-testid="g1e-questions-filter-chip">
            {filter.label}: {filter.questionIds.length} {filter.questionIds.length === 1 ? "question" : "questions"}
          </span>
        )}
        {filtered && (
          <Button variant="ghost" size="sm" onClick={clearFilters} data-testid="g1e-questions-clear">Clear filters</Button>
        )}
      </div>
      {shown.length === 0 ? (
        <div className="flex items-center gap-3 py-4" data-testid="g1e-questions-no-match">
          <p className="text-sm text-secondary">No questions match this filter.</p>
          <Button variant="secondary" size="sm" onClick={clearFilters} data-testid="g1e-questions-no-match-clear">Clear filters</Button>
        </div>
      ) : (
        <ResultsTable questions={shown} checks={checks} onOpen={onOpen} grants={grants} onOpenGrant={onOpenGrant} deepLinks={deepLinks} />
      )}
    </div>
  )
}

/** The table itself; a row expands inline to show each repeat, and its question opens the drawer. */
function ResultsTable({ questions, checks, onOpen, grants, onOpenGrant, deepLinks }: GrantLinks & {
  questions: QuestionResult[]
  checks: readonly string[]
  onOpen?: QuestionTableProps["onOpen"]
  deepLinks: DeepLinksState
}) {
  const [open, setOpen] = useState<Set<string>>(new Set())
  const toggle = (id: string) => setOpen((prev) => {
    const next = new Set(prev)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    return next
  })

  return (
    <Table data-testid="g1e-questions">
      <TableHeader>
        <TableRow>
          <TableHead className="w-8"><span className="sr-only">Expand</span></TableHead>
          <TableHead>Question</TableHead>
          <TableHead>Outcome</TableHead>
          {checks.map((id) => <TableHead key={id}>{CHECK_LABEL[id]}</TableHead>)}
          <TableHead>Citations</TableHead>
          <TableHead>Genie One</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {questions.map((q) => {
          const expanded = open.has(q.question_id)
          const citations = uniqueCitations(q)
          const deepLink = firstDeepLink(q)
          return (
            <Fragment key={q.question_id}>
              <TableRow data-testid="g1e-questions-row" data-question-id={q.question_id} data-errored={q.repeats_errored > 0 || undefined}>
                <TableCell className="align-top">
                  <button
                    type="button"
                    onClick={() => toggle(q.question_id)}
                    aria-expanded={expanded}
                    aria-label={`${expanded ? "Hide" : "Show"} repeats for ${q.question_id}`}
                    data-testid="g1e-questions-expand"
                    className="text-muted hover:text-primary"
                  >
                    {expanded ? <ChevronDown className="h-4 w-4" aria-hidden /> : <ChevronRight className="h-4 w-4" aria-hidden />}
                  </button>
                </TableCell>
                <TableCell className="max-w-md align-top">
                  {onOpen ? (
                    <button
                      type="button"
                      onClick={(e) => onOpen(q.question_id, e.currentTarget)}
                      className="line-clamp-3 text-left text-sm text-primary underline-offset-4 hover:text-accent hover:underline"
                      title={q.question}
                      data-testid="g1e-questions-open"
                    >
                      {q.question}
                    </button>
                  ) : (
                    <p className="line-clamp-3 text-sm text-primary" title={q.question}>{q.question}</p>
                  )}
                  <div className="mt-1 flex flex-wrap items-center gap-1.5 text-xs text-muted">
                    <span className="font-mono">{q.question_id}</span>
                    {q.kind === "must_never_break" && <Badge variant="secondary">must never break</Badge>}
                    {q.repeats_errored > 0 && (
                      <Badge variant="warning" data-testid="g1e-questions-errored">
                        {q.repeats_errored} {q.repeats_errored === 1 ? "repeat" : "repeats"} errored
                      </Badge>
                    )}
                    {q.inconsistent && <Badge variant="secondary">repeats disagree</Badge>}
                  </div>
                </TableCell>
                <TableCell className="align-top"><OutcomeBadge outcome={q.outcome} /></TableCell>
                {checks.map((id) => {
                  const check = q.checks.find((c) => c.check_id === id)
                  const reason = reasonText(check?.reason ?? null, check ?? null)
                  return (
                    <TableCell key={id} className="max-w-[12rem] align-top">
                      {check ? <OutcomeBadge outcome={check.outcome} /> : <span className="text-muted">-</span>}
                      {reason && (
                        <p className="mt-1 text-xs text-muted" data-testid={`g1e-questions-reason-${id}`}>
                          <ReasonText code={check?.reason ?? null} evidence={check ?? null} grants={grants} onOpenGrant={onOpenGrant} />
                        </p>
                      )}
                    </TableCell>
                  )
                })}
                <TableCell className="align-top text-sm">
                  {citations.length === 0 ? (
                    <span className="text-muted">None</span>
                  ) : (
                    <ul className="space-y-0.5" data-testid="g1e-questions-citations">
                      {citations.map((c) => (
                        <li key={c.url} data-kind={c.kind}><CitationLabel citation={c}>{citationText(c)}</CitationLabel></li>
                      ))}
                    </ul>
                  )}
                </TableCell>
                <TableCell className="align-top text-sm">
                  {deepLink
                    ? <GenieOneLink href={deepLink} state={deepLinks} testId="g1e-questions-deep-link" />
                    : <span className="text-muted">-</span>}
                </TableCell>
              </TableRow>
              {expanded && (
                <TableRow data-testid="g1e-questions-repeats">
                  <TableCell />
                  <TableCell colSpan={4 + checks.length}>
                    <ul className="space-y-1 text-sm">
                      {q.repeats.map((r) => (
                        <li key={r.repeat} className="flex flex-wrap items-center gap-2">
                          <span className="font-medium text-primary">Repeat {r.repeat}</span>
                          {r.status === "error" || r.status === "failed"
                            ? <Badge variant="warning">Repeat errored{r.error_code ? `: ${r.error_code}` : ""}</Badge>
                            : <span className="text-muted">{r.status}</span>}
                          <span className="text-muted">
                            {r.citations.length} {r.citations.length === 1 ? "citation" : "citations"}
                          </span>
                          {r.deep_link && <GenieOneLink href={r.deep_link} state={deepLinks} testId="g1e-questions-repeat-link" />}
                        </li>
                      ))}
                    </ul>
                  </TableCell>
                </TableRow>
              )}
            </Fragment>
          )
        })}
      </TableBody>
    </Table>
  )
}
