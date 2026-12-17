import { useLayoutEffect, useRef, useState } from "react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Textarea } from "@/components/ui/textarea"
import { formatAbsolute } from "@/lib/genie-one-eval"
import { PendingHelp } from "../PendingHelp"
import {
  DECISION_SAVED_TEXT,
  HIDE_SQL_TEXT,
  NO_KEY_TEXT,
  REASON_LABEL_TEXT,
  REASON_MAX_LENGTH,
  REJECTED_NOTE_TEXT,
  RIGHT_ANSWER_TEXT,
  SHOW_KEY_TEXT,
  SHOW_SQL_TEXT,
  WHY_GOOD_TEXT,
  WHY_NEEDS_TEXT,
  answerKeyRowsText,
  approvalReasonWords,
  cellText,
  crossAssetText,
  decisionText,
  expectedValueText,
  firstRowsText,
  inventoryLineText,
  meansText,
  objectsText,
  passedCheckWords,
  patternTitleText,
  questionsText,
  rejectionWarning,
  relatedPatternText,
  whyKeyText,
} from "@/lib/genie-one-eval-review"
import { assetChipText } from "@/lib/genie-one-eval-display"
import { assetKindText } from "../scope/scope-copy"
import { keyWordOf } from "../v2/benchmark/answer-key"
import type { InventoryLine, PatternCard, PatternDecision, PatternDecisionValue } from "@/types"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { TermText } from "../v2/shell/Term"
import { LevelExplainerLink } from "../v2/levels/LevelExplainer"
import { LevelMarker } from "../v2/levels/LevelMarker"
import { DECISION_OUTCOME_TEXT, usePatternDecision } from "./usePatternDecision"

/** One line of what a right answer uses (api 1.56), in words; its SQL only behind Show SQL. */
function InventoryRow({ line }: { line: InventoryLine }) {
  const [showSql, setShowSql] = useState(false)
  const { label, text, sql } = inventoryLineText(line)
  return (
    <li className="flex min-w-0 gap-2" data-testid="g1e-review-card-line" data-kind={line.kind}>
      <span className="w-20 shrink-0 text-muted">{label}</span>
      <span className="min-w-0 wrap-anywhere text-primary">
        {text}
        {sql != null && (
          <>
            {" · "}
            <button
              type="button"
              className="font-medium text-accent underline-offset-2 hover:underline"
              aria-expanded={showSql}
              onClick={() => setShowSql((open) => !open)}
              data-testid="g1e-review-card-sql-toggle"
            >
              {showSql ? HIDE_SQL_TEXT : SHOW_SQL_TEXT}
            </button>
            {showSql && <pre className={cn("mt-1 overflow-x-auto whitespace-pre-wrap", TYPE.code)} data-testid="g1e-review-card-sql">{sql}</pre>}
          </>
        )}
      </span>
    </li>
  )
}

export interface ReviewCardProps {
  scopeId: string
  benchmarkVersion: number
  /** Already checked with `isPatternCard`. */
  card: PatternCard
  withheld?: boolean
  /** A 403 on the decision: the parent shows the shared no-access state. */
  onForbidden: () => void
  /** Reads the patterns again (after a reply that didn't confirm the decision). */
  onReload: () => void
  /** Pre-walk 4.1: told each stored decision, so the review moves the card and its counts without a reload. */
  onDecided?: (decision: PatternDecision) => void
  /** Questions filed under another spelling of the same pattern in this version. */
  related?: number
  locked?: boolean
  onWrite?: (id: string, state: "saving" | "unconfirmed" | null) => void
}

/** Only the projected example, never a reconstructed answer or the whole group's expectations. */
function ExpectedPreview({ card }: { card: PatternCard }) {
  const preview = card.key_preview
  const value = preview?.rows_sample[0]?.[0]
  const behaviour = card.expected_inventory?.find((line) => line.kind === "behaviour" && line.behaviour)
  const expected = preview?.row_count === 1 && preview.columns.length === 1 && value !== undefined
    ? <>Expected at generation: <strong className="font-semibold text-primary tabular-nums">{expectedValueText(value, preview.columns[0].type_text)}</strong></>
    : preview ? answerKeyRowsText(preview.row_count)
      : behaviour ? `Expected behavior: ${inventoryLineText(behaviour).text}` : NO_KEY_TEXT
  return <p className="mt-1 wrap-anywhere text-secondary" data-testid="g1e-review-card-expected">{expected}</p>
}

/**
 * One pattern's review card (ux-spec Review cards, the approved mock-up's Step 4
 * card): the representative question, what it means, and approve or reject. Its
 * ground truth's first rows, what a right answer uses and the Inferred why sit
 * behind one button, folded by default. The decision shown is only
 * ever a stored record: the card's own from `GET /patterns`, or a `PUT` reply
 * that confirms exactly what was sent. A reply that doesn't closes the buttons
 * until the patterns are read again, so no write is re-sent blind.
 */
export function ReviewCard({ scopeId, benchmarkVersion, card, withheld, onForbidden, onReload, onDecided, locked, related = 0, onWrite }: ReviewCardProps) {
  const { stored, busy, outcome, closed, decide: write } = usePatternDecision(
    scopeId, card.pattern_id, card.decision, onForbidden, (saved) => onDecided?.(saved), benchmarkVersion,
  )
  const [rejecting, setRejecting] = useState(false)
  const [reason, setReason] = useState("")
  const [detailOpen, setDetailOpen] = useState(false)
  const reject = useRef<HTMLButtonElement>(null)
  const reasonInput = useRef<HTMLTextAreaElement>(null)
  const restoreRejectFocus = useRef(false)
  const cancelReject = () => {
    restoreRejectFocus.current = true
    setRejecting(false)
    setReason("")
  }
  useLayoutEffect(() => {
    if (rejecting) reasonInput.current?.focus()
    else if (restoreRejectFocus.current) reject.current?.focus()
    restoreRejectFocus.current = false
  }, [rejecting])
  useLayoutEffect(() => {
    if (busy) onWrite?.(card.pattern_id, "saving")
    else if (outcome) onWrite?.(card.pattern_id, outcome === "unconfirmed" ? "unconfirmed" : null)
  }, [busy, outcome, card.pattern_id, onWrite])

  const decide = (decision: PatternDecisionValue) => {
    void write(decision, reason).then((saved) => {
      if (!saved) return
      setRejecting(false)
      setReason("")
    })
  }

  const key = withheld ? null : card.key_preview
  const shownRows = key ? key.rows_sample.length : 0
  const why = whyKeyText(card.key_strength)
  const inventory = card.expected_inventory ?? []
  const hasKeyRows = key != null && key.columns.length > 0
  const detailId = `g1e-review-card-detail-${card.pattern_id}`
  // api 1.63: the section is the backend's; a card is decided here only in Needs your approval.
  const decidable = (card.section ?? "ready") === "needs_approval"
  const cross = crossAssetText(card.domains ?? [])
  const reasons = approvalReasonWords(card)
  const passed = passedCheckWords(card)
  const hasDetail = hasKeyRows || inventory.length > 0 || why != null || passed.length > 0 || card.expected_path.length > 0
  const count = questionsText(card.item_count)
  const disabled = closed || locked || stored?.decision === "reject"
  const approvalBlocked = withheld || card.approval_blocked
  const waiting = decidable ? card.waiting_count : undefined

  return (
    <article tabIndex={-1} aria-labelledby={`${detailId}-question`}
      className={cn("min-w-0 scroll-mt-20 border border-default bg-surface p-3 focus-visible:outline-2 focus-visible:outline-accent sm:p-4", RADIUS.card)}
      data-testid="g1e-review-card" data-pattern-id={card.pattern_id}>
      <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <h4 id={`${detailId}-question`} className={cn("min-w-0 wrap-anywhere", TYPE.h2)} data-testid="g1e-review-card-question">“{card.question}”</h4>
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-review-card-example">
          {card.item_count === 1 ? "1 question in this version" : `Example from ${count} in this version`}
        </p>
      </div>
      {withheld
        ? <p className="mt-1 text-secondary" data-testid="g1e-review-card-expected">Ground truth: Hidden. Ask a benchmark owner to check it.</p>
        : !card.approval_blocked && <ExpectedPreview card={card} />}
      {!withheld && card.restatement && <p className={cn("mt-1 min-w-0 wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-review-card-means">{meansText(card.restatement)}</p>}
      {decidable && reasons.length > 0 && (
        <div className={cn("mt-2 wrap-anywhere border-l-2 border-warning pl-2 text-secondary", TYPE.small)} data-testid="g1e-review-card-why-needs">
          <span className="font-medium text-primary">{WHY_NEEDS_TEXT}: </span>{reasons[0]}
        </div>
      )}
      {decidable && approvalBlocked && (
        <p className={cn("mt-2 text-secondary", TYPE.small)} data-testid="g1e-review-card-blocked">
          {withheld ? "Only a benchmark owner can approve these questions."
            : "No reviewable example for the waiting questions. They won’t be asked."}
        </p>
      )}

      <div className={cn("mt-2 flex flex-wrap items-center gap-x-3 gap-y-1", TYPE.small)}>
        <span data-testid="g1e-review-card-strength"><LevelMarker word={keyWordOf(card.key_strength)} /></span>
        {cross != null && <Badge variant="warning" data-testid="g1e-review-card-domains">{cross}</Badge>}
        {hasDetail && (
        <button
          type="button"
          className="min-h-8 font-medium text-accent underline-offset-2 hover:underline"
          aria-expanded={detailOpen}
          aria-controls={detailId}
          onClick={() => setDetailOpen((open) => !open)}
          data-testid="g1e-review-card-toggle"
        >
          {withheld ? detailOpen ? "Hide details" : "Show details" : detailOpen ? "Hide ground truth" : SHOW_KEY_TEXT}
        </button>
        )}
        <LevelExplainerLink />
      </div>

      {hasDetail && detailOpen && (
        <div id={detailId} className="mt-2 min-w-0 space-y-2 border-t border-default py-3" data-testid="g1e-review-card-detail">
          <p className={cn("wrap-anywhere font-medium text-secondary", TYPE.small)} data-testid="g1e-review-card-title">
            {patternTitleText(card.pattern_id, card.expected_path, key?.columns)} · {count}
          </p>
          {hasKeyRows && (
            <div className="mt-2 min-w-0 overflow-x-auto" data-testid="g1e-review-card-key">
              <table className={cn("w-full tabular-nums", TYPE.small)}>
                <caption className="pb-1 text-left text-secondary">At generation · values can change when the benchmark runs</caption>
                <thead>
                  <tr className="border-y border-default bg-elevated">
                    {key.columns.map((column, i) => (
                      <th key={i} scope="col" className="min-w-24 wrap-anywhere px-2 py-1 text-left font-medium text-secondary">{column.name}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {key.rows_sample.map((row, r) => (
                    <tr key={r} className="border-b border-default" data-testid="g1e-review-card-key-row">
                      {row.map((value, c) => (
                        <td key={c} className="min-w-0 wrap-anywhere px-2 py-1 text-primary">{cellText(value)}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
              {key.row_count > shownRows && (
                <p className={cn("mt-1 text-muted", TYPE.small)} data-testid="g1e-review-card-key-more">{firstRowsText(shownRows, key.row_count)}</p>
              )}
            </div>
          )}

          {card.expected_path.length > 0 && (
            <>
              <p className={cn("text-secondary", TYPE.small)}>Expected route at generation</p>
              <ul className={cn("flex flex-wrap gap-1.5", TYPE.small)} aria-label="Expected route at generation" data-testid="g1e-review-card-assets">
                {card.expected_path.map((ref) => (
                  <li key={`${ref.kind}:${ref.ref}`} className={cn("min-w-0 wrap-anywhere bg-elevated px-2 py-0.5 text-secondary", RADIUS.control)} data-testid="g1e-review-card-asset" data-ref={ref.ref}>
                    {assetChipText(ref.ref, ref.kind, assetKindText(ref.kind), { withKind: true })}
                  </li>
                ))}
              </ul>
              <p className={cn("text-muted", TYPE.small)} data-testid="g1e-review-card-objects">{objectsText(card.expected_path)}</p>
            </>
          )}
          {inventory.length > 0 && (
            <div className={cn("mt-2", TYPE.small)} data-testid="g1e-review-card-right-answer">
              <p className="text-muted" data-testid="g1e-review-card-right-answer-heading"><TermText>{RIGHT_ANSWER_TEXT}</TermText></p>
              <ul className="mt-1 space-y-1">
                {inventory.map((line, i) => <InventoryRow key={i} line={line} />)}
              </ul>
            </div>
          )}

          {reasons.slice(decidable ? 1 : 0).map((words) => <p key={words} className="wrap-anywhere text-secondary">{words}</p>)}
          {passed.length > 0 && (
            <div className={TYPE.small} data-testid="g1e-review-card-why-good">
              <p className="font-medium text-primary">{WHY_GOOD_TEXT} · {passed.length} of {card.checks?.length}</p>
              <ul className="mt-1 space-y-0.5">
                {passed.map((words) => <li key={words} className="wrap-anywhere text-secondary"><span className="text-success-foreground">✓</span> {words}</li>)}
              </ul>
            </div>
          )}
          {why != null && <p className={cn("wrap-anywhere text-muted", TYPE.small)} data-testid="g1e-review-card-why">{why}</p>}
        </div>
      )}

      {decidable && related > 0 && (
        <p className={cn("mt-2 font-medium text-primary", TYPE.small)} data-testid="g1e-review-card-related">
          {relatedPatternText(related)}
        </p>
      )}
      <div className={cn("mt-2 flex flex-wrap items-center gap-2", TYPE.small)} data-testid="g1e-review-card-decision-block">
        <p className="mr-auto min-w-0 wrap-anywhere text-secondary" data-testid="g1e-review-card-decision">
          {/* Lane M24h (L3-24): an undecided card that waits says runs leave it out, never auto-qualified. */}
          {waiting != null && !stored
            ? `${card.item_count - waiting} ready · ${waiting} waiting. New, changed or unconfirmed questions need approval.`
            : decisionText(stored, decidable)}
          {stored && <span className="font-normal text-muted"> · {formatAbsolute(stored.decided_at)}</span>}
        </p>
        {stored?.decision === "reject" && (
          <p className="text-muted" data-testid="g1e-review-card-rejected-note">{REJECTED_NOTE_TEXT}</p>
        )}
        {stored?.reason && (
          <p className="min-w-0 wrap-anywhere text-secondary" data-testid="g1e-review-card-reason">{stored.reason}</p>
        )}
        {decidable && (
          <>
            <Button variant="secondary" size="sm" className="h-auto min-h-8 whitespace-normal" onClick={() => decide("approve")}
              aria-busy={busy === "approve"} disabled={disabled || approvalBlocked || rejecting || stored != null} data-testid="g1e-review-card-approve">
              {busy === "approve" ? "Approving…" : waiting != null ? "Approve visible questions"
                : related ? "Approve pattern" : `Approve pattern · ${count} here`}
            </Button>
            <Button ref={reject} variant="ghost" size="sm" onClick={() => setRejecting(true)}
              aria-expanded={rejecting} disabled={disabled || rejecting} data-testid="g1e-review-card-reject">Reject…</Button>
          </>
        )}
      </div>

      {rejecting && (
        <div className="mt-3 space-y-2" data-testid="g1e-review-card-reject-form"
          onKeyDown={(event) => { if (event.key === "Escape" && !busy) { event.preventDefault(); cancelReject() } }}>
          <p className="text-danger-foreground" id={`${detailId}-warning`}>
            {rejectionWarning(card.item_count, related)}
          </p>
          <label className={cn("font-medium text-primary", TYPE.small)} htmlFor={`g1e-review-reason-${card.pattern_id}`}>{REASON_LABEL_TEXT}</label>
          <Textarea
            ref={reasonInput}
            aria-describedby={`${detailId}-warning`}
            id={`g1e-review-reason-${card.pattern_id}`}
            value={reason}
            maxLength={REASON_MAX_LENGTH}
            onChange={(e) => setReason(e.target.value.slice(0, REASON_MAX_LENGTH))}
            disabled={disabled}
            className="min-h-[60px] wrap-anywhere"
            data-testid="g1e-review-card-reason-input"
          />
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className={cn("text-muted", TYPE.small)} data-testid="g1e-review-card-reason-count">{reason.length} / {REASON_MAX_LENGTH}</span>
            <div className="flex gap-2">
              <Button variant="secondary" size="sm" onClick={cancelReject} disabled={busy !== null} data-testid="g1e-review-card-reject-cancel">
                Cancel
              </Button>
              <Button variant="secondary" size="sm" onClick={() => decide("reject")} disabled={disabled} aria-busy={busy === "reject"}
                aria-describedby={`${detailId}-warning`} data-testid="g1e-review-card-reject-confirm">
                {busy === "reject" ? "Rejecting…" : "Reject pattern"}
              </Button>
            </div>
          </div>
        </div>
      )}

      {busy && <PendingHelp>Keep this page open. Your decision hasn’t been confirmed yet.</PendingHelp>}
      {outcome === "saved" && (
        <p className={cn("mt-2 text-success-foreground", TYPE.small)} role="status" data-testid="g1e-review-card-saved">{DECISION_SAVED_TEXT}</p>
      )}
      {outcome !== null && outcome !== "saved" && (
        <div className="mt-2 flex flex-wrap items-center gap-2" role="alert" data-testid="g1e-review-card-failed" data-outcome={outcome}>
          <p className={cn("text-danger-foreground", TYPE.small)}>{DECISION_OUTCOME_TEXT[outcome]}</p>
          {outcome === "unconfirmed" && (
            <Button variant="secondary" size="sm" onClick={onReload} data-testid="g1e-review-card-reload">Reload</Button>
          )}
        </div>
      )}
    </article>
  )
}
