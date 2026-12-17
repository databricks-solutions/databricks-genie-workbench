import { useEffect, useRef, useState } from "react"
import type { KeyboardEvent } from "react"
import { X } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Skeleton } from "@/components/ui/skeleton"
import { SqlCodeBlock } from "@/components/SqlCodeBlock"
import { getGenieOneEvalRunQuestion } from "@/lib/api"
import {
  checkLabel,
  citationText,
  deepLinksState,
  diagnosisLabel,
  errorMessage,
  isErroredRepeat,
  isForbidden,
  isUpstream,
  layerLabel,
  missingFactValues,
  namesASource,
  reasonText,
  checkReasonText,
} from "@/lib/genie-one-eval"
import type { CheckOutcomeValue, Diagnosis, ObservationView, QuestionDetail } from "@/types"
import { PathTimeline } from "./PathTimeline"
import { GenieOneLink, OutcomeBadge, ReasonText } from "./QuestionTable"
import type { GrantLinks } from "./QuestionTable"
import { UpstreamError } from "./UpstreamError"
import { CitationLabel } from "./CitationLabel"  // A citation's one link rule

interface QuestionDrawerProps extends GrantLinks {
  runId: string
  questionId: string
  onClose: () => void
  /** The question route answered 403: the page shows the no-access state. */
  onForbidden: () => void
  /** The row's button that opened the drawer; it gets focus back on close. */
  returnFocusTo?: HTMLElement | null
}

type Load =
  | { state: "loading" }
  | { state: "failed"; error: unknown }
  | { state: "not-built" }
  | { state: "loaded"; detail: QuestionDetail }

const FOCUSABLE = "a[href], button:not([disabled]), input:not([disabled]), [tabindex]:not([tabindex='-1'])"

/** Why a question has no diagnosis (a miss no rule places has none either). */
function NoDiagnosis({ detail, links }: { detail: QuestionDetail; links: GrantLinks }) {
  if (detail.outcome === "pass") return <>This question passed, so it has no diagnosis.</>
  if (detail.outcome === "not_evaluable") {
    if (reasonText(detail.not_evaluable_reason) == null) return <>This question isn't evaluable, so it has no diagnosis.</>
    return <ReasonText code={detail.not_evaluable_reason} {...links} />
  }
  return <>No rule places this miss, so it has no diagnosis.</>
}

/**
 * A check row shows the outcome and reason as stored, never a derived one
 * (slice-004 r1): Correctness reads its verdict (JUDGE-1) when the grader
 * gave one, and "not evaluable" with its reason when it was skipped or
 * failed. The one change is toward less: an errored repeat's checks are not
 * evaluable (ux-spec shared states), whatever was written.
 */
interface CheckRow {
  checkId: string
  outcome: CheckOutcomeValue
  reason: string | null
  missingValues: string[]
}

function repeatChecks(detail: QuestionDetail, observation: ObservationView): CheckRow[] {
  const scores = observation.scores.filter((s) => s.repeat === observation.repeat)
  if (isErroredRepeat(observation)) {
    if (scores.length === 0) {
      return [...new Set(detail.checks.map((c) => c.check_id))]
        .map((checkId) => ({ checkId, outcome: "not_evaluable", reason: "repeat_error", missingValues: [] }))
    }
    return scores.map((s) => s.outcome === "not_evaluable"
      ? { checkId: s.check_id, outcome: s.outcome, reason: s.reason, missingValues: [] }
      : { checkId: s.check_id, outcome: "not_evaluable", reason: "repeat_error", missingValues: [] })
  }
  return scores.map((s) => ({
    checkId: s.check_id,
    outcome: s.outcome,
    reason: s.reason,
    missingValues: s.check_id === "facts_match" && s.reason === "expected_value_missing" ? missingFactValues(s.evidence) : [],
  }))
}

function CheckList({ rows, testId, links }: { rows: CheckRow[]; testId: string; links: GrantLinks }) {
  if (rows.length === 0) return <p className="text-sm text-muted">No checks recorded.</p>
  return (
    <ul className="space-y-1.5 text-sm">
      {rows.map((row) => {
        const reason = checkReasonText(row.checkId, row.reason)
        return (
          <li key={row.checkId} data-testid={testId} data-check-id={row.checkId}>
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-medium text-primary">{checkLabel(row.checkId)}</span>
              <OutcomeBadge outcome={row.outcome} />
            </div>
            {reason && (
              <p className="mt-0.5 text-xs text-muted" data-testid={`${testId}-reason`}>
                <ReasonText code={row.reason} {...links} />
              </p>
            )}
            {row.missingValues.length > 0 && (
              <p className="mt-0.5 text-xs text-secondary" data-testid="g1e-drawer-missing-values">
                Missing values: {row.missingValues.join(", ")}
              </p>
            )}
          </li>
        )
      })}
    </ul>
  )
}

function DiagnosisLine({ diagnosis }: { diagnosis: Diagnosis }) {
  const where = diagnosis.layer ? layerLabel({ layer: diagnosis.layer, sublayer: diagnosis.sublayer }) : null
  return (
    <section data-testid="g1e-drawer-diagnosis">
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <span className="font-medium text-primary">Diagnosis:</span>
        {where && <span className="text-primary" data-testid="g1e-drawer-layer">{where}</span>}
        {where && <span className="text-muted" aria-hidden>·</span>}
        <span className="text-primary" data-testid="g1e-drawer-category">{diagnosis.category_label}</span>
        <Badge variant="default" data-testid="g1e-drawer-label">{diagnosisLabel(diagnosis)}</Badge>
        {diagnosis.provisional && <span className="text-xs text-muted" data-testid="g1e-drawer-provisional">provisional</span>}
      </div>
      <p className="mt-1 text-sm text-secondary" data-testid="g1e-drawer-reason">{diagnosis.reason}</p>
    </section>
  )
}

/** The final answer, 3 lines until **Show more** (ux-spec copy rules, long answers). */
function Answer({ text }: { text: string }) {
  const [more, setMore] = useState(false)
  return (
    <div>
      <p className={`whitespace-pre-wrap text-sm text-primary ${more ? "" : "line-clamp-3"}`} data-testid="g1e-drawer-answer">{text}</p>
      <button type="button" onClick={() => setMore(!more)} className="mt-1 text-xs text-accent hover:underline" data-testid="g1e-drawer-answer-more">
        {more ? "Show less" : "Show more"}
      </button>
    </div>
  )
}

function RepeatBody({ detail, observation, links }: { detail: QuestionDetail; observation: ObservationView; links: GrantLinks }) {
  // Parity P1 2: Citations lists the citations that name a source; a query result or a snippet is Genie One's own step.
  const sources = observation.citations.filter(namesASource)
  return (
    <div className="space-y-4" data-testid="g1e-drawer-repeat-body">
      <PathTimeline observation={observation} />
      <section>
        <h4 className="mb-1 text-xs font-medium uppercase text-muted">Checks on repeat {observation.repeat}</h4>
        <CheckList rows={repeatChecks(detail, observation)} testId="g1e-drawer-repeat-check" links={links} />
      </section>
      {observation.final_answer && (
        <section>
          <h4 className="mb-1 text-xs font-medium uppercase text-muted">Answer</h4>
          <Answer text={observation.final_answer} />
        </section>
      )}
      {observation.query_items.map((item) => (
        <SqlCodeBlock key={item.item_id} code={item.sql} maxLines={12} label={item.source === "handoff" ? "SQL (hand-off)" : "SQL"} />
      ))}
      {sources.length > 0 && (
        <section>
          <h4 className="mb-1 text-xs font-medium uppercase text-muted">Citations</h4>
          <ul className="space-y-0.5 text-sm" data-testid="g1e-drawer-citations">
            {sources.map((c) => (
              <li key={c.url} data-kind={c.kind}>
                <CitationLabel citation={c}>{citationText(c)}</CitationLabel>
              </li>
            ))}
          </ul>
        </section>
      )}
      {observation.deep_link && (
        <p className="text-sm">
          <GenieOneLink href={observation.deep_link} state={deepLinksState(detail.deep_links)} testId="g1e-drawer-deep-link">
            Open in Genie One (new tab)
          </GenieOneLink>
        </p>
      )}
    </div>
  )
}

function Loaded({ detail, links }: { detail: QuestionDetail; links: GrantLinks }) {
  const [repeat, setRepeat] = useState(detail.repeats[0]?.repeat ?? null)
  const observation = detail.repeats.find((r) => r.repeat === repeat) ?? null
  const combined: CheckRow[] = detail.checks.map((c) => ({
    checkId: c.check_id, outcome: c.outcome, reason: c.reason, missingValues: [],
  }))

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <OutcomeBadge outcome={detail.outcome} />
        <span className="font-mono text-xs text-muted">{detail.question_id}</span>
        {detail.inconsistent && <Badge variant="secondary">repeats disagree</Badge>}
      </div>
      {detail.diagnosis
        ? <DiagnosisLine diagnosis={detail.diagnosis} />
        : <p className="text-sm text-secondary" data-testid="g1e-drawer-no-diagnosis"><NoDiagnosis detail={detail} links={links} /></p>}
      <section>
        <h3 className="mb-1 text-sm font-medium text-primary">Checks</h3>
        <CheckList rows={combined} testId="g1e-drawer-check" links={links} />
      </section>
      <section aria-labelledby="g1e-drawer-path-title">
        <div className="mb-2 flex flex-wrap items-center gap-2">
          <h3 id="g1e-drawer-path-title" className="text-sm font-medium text-primary" data-testid="g1e-drawer-path-title">Path, as observed</h3>
          <div className="inline-flex rounded-md border border-default" role="group" aria-label="Repeat">
            {detail.repeats.map((r, i) => (
              <button
                key={r.repeat}
                type="button"
                aria-pressed={r.repeat === repeat}
                onClick={() => setRepeat(r.repeat)}
                className={`px-2.5 py-1 text-xs ${i > 0 ? "border-l border-default" : ""} ${r.repeat === repeat ? "bg-surface font-medium text-primary" : "text-muted"}`}
                data-testid={`g1e-drawer-repeat-${r.repeat}`}
              >
                Repeat {r.repeat}
              </button>
            ))}
          </div>
        </div>
        {observation
          ? <RepeatBody key={observation.repeat} detail={detail} observation={observation} links={links} />
          : <p className="text-sm text-secondary">No repeats were recorded.</p>}
      </section>
    </div>
  )
}

/**
 * One question of a run (ux-spec Question drawer): the diagnosis,
 * its reason, and each repeat's path as observed. A modal side panel: it
 * traps focus, closes on Escape, and gives focus back to the row's button.
 */
export function QuestionDrawer({ runId, questionId, onClose, onForbidden, returnFocusTo = null, grants, onOpenGrant }: QuestionDrawerProps) {
  const links: GrantLinks = { grants, onOpenGrant }
  const [load, setLoad] = useState<Load>({ state: "loading" })
  const panel = useRef<HTMLDivElement>(null)
  const closeButton = useRef<HTMLButtonElement>(null)

  // Try again bumps this; state is set only in the promise callbacks
  // (react-hooks/set-state-in-effect), and a stale answer is dropped.
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    let live = true
    getGenieOneEvalRunQuestion(runId, questionId).then(
      (result) => { if (live) setLoad(result.built ? { state: "loaded", detail: result.data } : { state: "not-built" }) },
      (error: unknown) => {
        if (!live) return
        if (isForbidden(error)) onForbidden()
        setLoad({ state: "failed", error })
      },
    )
    return () => { live = false }
  }, [runId, questionId, attempt, onForbidden])

  const retry = () => {
    setLoad({ state: "loading" })
    setAttempt((n) => n + 1)
  }

  useEffect(() => {
    closeButton.current?.focus()
    return () => { returnFocusTo?.focus() }
  }, [returnFocusTo])

  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key === "Escape") {
      event.stopPropagation()
      onClose()
      return
    }
    if (event.key !== "Tab" || panel.current == null) return
    const focusable = [...panel.current.querySelectorAll<HTMLElement>(FOCUSABLE)]
    if (focusable.length === 0) return
    const first = focusable[0]
    const last = focusable[focusable.length - 1]
    const active = document.activeElement
    if (event.shiftKey && (active === first || !panel.current.contains(active))) {
      event.preventDefault()
      last.focus()
    } else if (!event.shiftKey && (active === last || !panel.current.contains(active))) {
      event.preventDefault()
      first.focus()
    }
  }

  const title = load.state === "loaded" ? load.detail.question : "Question"

  return (
    <div className="fixed inset-0 z-50" data-testid="g1e-drawer-overlay">
      <div className="fixed inset-0 bg-black/40" onClick={onClose} aria-hidden data-testid="g1e-drawer-backdrop" />
      <div
        ref={panel}
        role="dialog"
        aria-modal="true"
        aria-labelledby="g1e-drawer-title"
        onKeyDown={onKeyDown}
        className="fixed inset-y-0 right-0 flex w-full max-w-xl flex-col bg-surface shadow-xl"
        data-testid="g1e-drawer"
        data-state={load.state}
      >
        <div className="flex items-start gap-3 border-b border-default p-4">
          <h2 id="g1e-drawer-title" className="min-w-0 flex-1 text-base font-semibold text-primary" data-testid="g1e-drawer-title">{title}</h2>
          <button
            ref={closeButton}
            type="button"
            onClick={onClose}
            aria-label="Close"
            className="rounded p-1 text-muted hover:text-primary"
            data-testid="g1e-drawer-close"
          >
            <X className="h-4 w-4" aria-hidden />
          </button>
        </div>
        <div className="flex-1 overflow-y-auto p-4">
          {load.state === "loading" && (
            <div className="space-y-3" data-testid="g1e-drawer-loading" aria-busy="true">
              <Skeleton className="h-5 w-2/3" />
              <Skeleton className="h-4 w-full" />
              {[0, 1, 2, 3, 4].map((i) => <Skeleton key={i} className="h-4 w-5/6" data-testid="g1e-drawer-loading-event" />)}
            </div>
          )}
          {load.state === "not-built" && (
            <p className="text-sm text-secondary" data-testid="g1e-drawer-not-built">Question details aren't in this version yet.</p>
          )}
          {load.state === "failed" && (isUpstream(load.error) ? (
            <UpstreamError detail={errorMessage(load.error, "")} onRetry={retry} testId="g1e-drawer-upstream" />
          ) : (
            <Card className="p-4" data-testid="g1e-drawer-error" role="alert">
              <p className="text-sm font-medium text-primary">Couldn't load this question.</p>
              <p className="mt-1 text-xs text-muted">{errorMessage(load.error, "")}</p>
              <Button variant="secondary" size="sm" className="mt-3" onClick={retry} data-testid="g1e-drawer-retry">
                Try again
              </Button>
            </Card>
          ))}
          {load.state === "loaded" && <Loaded detail={load.detail} links={links} />}
        </div>
      </div>
    </div>
  )
}
