/**
 * What the Benchmark adds to the Question panel (ux-spec Screen 7's side panel): the
 * ground truth level and its basis, the question's Pattern with its count, and Approve
 * pattern and Reject pattern. Deciding is the current version's only; an older version shows the
 * pattern's decision read-only. Approval can cover only some members; rejection applies to the pattern.
 */
import { useState } from "react"
import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Textarea } from "@/components/ui/textarea"
import {
  DECISION_SAVED_TEXT,
  REASON_LABEL_TEXT,
  REASON_MAX_LENGTH,
  decisionText,
  patternTitleText,
  questionsText,
  rejectionWarning,
  relatedPatternText,
} from "@/lib/genie-one-eval-review"
import { cn } from "@/lib/utils"
import type { BenchmarkItem, PatternCard, PatternDecisionValue } from "@/types"
import { DECISION_OUTCOME_TEXT, type PatternDecisionState } from "../../review/usePatternDecision"
import { LevelMarker } from "../levels/LevelMarker"
import { TYPE } from "../shell/visual-tokens"
import { KEY_DISPLAY, keyWordOf } from "./answer-key"
import { isRetired, isSetAside, setAsideText } from "./benchmark-view"
import type { FixLink, OpenBenchmarkFix } from "./benchmark-view"
import { RetiredLine } from "./RetiredLine"

export const OLDER_VERSION_DECIDE_TEXT = "Approve or reject a pattern on the current version."
/** Pre-walk 4.3: a pattern that qualified on its own is Ready, as on the review: nothing to approve, and no Reject. */
export const READY_NOTHING_TO_DECIDE_TEXT = "Ready to run doesn't guarantee every question will be asked or scored."

/** The item's pattern as the patterns read has it: still reading, its card, or none (unread, or no question in it is asked). */
export type PatternLookup = { status: "loading" } | { status: "ready"; card: PatternCard } | { status: "none" }

export interface BenchmarkPanelAddsProps {
  item: BenchmarkItem
  pattern: PatternLookup
  /** The same confirmed members as Needs review, before filtering or searching. */
  waitingMembers: readonly BenchmarkItem[]
  decision: PatternDecisionState
  related: number
  canDecide: boolean
  /** Reads the patterns again (after a reply that didn't confirm the decision). */
  onReload: () => void
  /** A key-wrong item's Benchmark fix, when one was found. */
  fix?: FixLink | null
  onOpenFix?: OpenBenchmarkFix
}

const Row = ({ label, children, ...rest }: { label: string; children: ReactNode; "data-testid"?: string }) => (
  <div className="grid grid-cols-[7rem_minmax(0,1fr)] gap-x-3 gap-y-1" {...rest}>
    <span className={cn("text-muted", TYPE.small)}>{label}</span>
    <div className="min-w-0 wrap-anywhere text-primary">{children}</div>
  </div>
)

function KeyLevel({ item, fix, onOpenFix }: { item: BenchmarkItem; fix: FixLink | null; onOpenFix?: OpenBenchmarkFix }) {
  if (isRetired(item)) return <RetiredLine item={item} fix={fix} onOpenFix={onOpenFix} data-testid="g1e-panel-bench-level" data-level="retired" />
  if (isSetAside(item)) return <span data-testid="g1e-panel-bench-level" data-level="set_aside">{setAsideText(item)}</span>
  const word = keyWordOf(item.key_strength)
  return (
    <span className="inline-flex flex-wrap items-center gap-2" data-testid="g1e-panel-bench-level" data-level={word}>
      <LevelMarker word={word} />
      {word != null && <span className="text-secondary" data-testid="g1e-panel-bench-vouches">{KEY_DISPLAY[word].vouches}</span>}
    </span>
  )
}

export function BenchmarkPanelAdds({
  item, pattern, waitingMembers, decision, related, canDecide, onReload, fix = null, onOpenFix,
}: BenchmarkPanelAddsProps) {
  const card = pattern.status === "ready" ? pattern.card : null
  return (
    <div className="space-y-2" data-testid="g1e-panel-bench">
      <Row label="Ground truth"><KeyLevel item={item} fix={fix} onOpenFix={onOpenFix} /></Row>
      <Row label="Pattern" data-testid="g1e-panel-bench-pattern">
        <span data-testid="g1e-panel-bench-pattern-text">
          {patternTitleText(item.pattern_id, item.golden_route?.asset_refs ?? [], card?.key_preview?.columns ?? [])}
          {pattern.status === "loading" ? " · …" : card ? ` · ${questionsText(card.item_count)}` : ""}
        </span>
      </Row>
      {card && (
        <PatternDecide
          key={card.pattern_id}
          card={card}
          item={item}
          waitingMembers={waitingMembers}
          summary={decision}
          related={related}
          canDecide={canDecide}
          onReload={onReload}
        />
      )}
    </div>
  )
}

function PatternDecide({ card, item, waitingMembers, summary, related, canDecide, onReload }: {
  card: PatternCard
  item: BenchmarkItem
  waitingMembers: readonly BenchmarkItem[]
  summary: PatternDecisionState
  related: number
  canDecide: boolean
  onReload: () => void
}) {
  const { stored, busy, outcome, closed, decide: write } = summary
  // Pre-walk 4.3: as the review card, Approve and Reject only on a pattern that waits for approval (api 1.63's
  // needs_approval), or one already decided; rejecting a Ready pattern here would retire its questions unasked.
  const waiting = card.section === "needs_approval"
  const decidable = waiting || stored != null
  const memberReview = card.waiting_count !== undefined && waiting
  const waitingHere = waitingMembers.some(i => i.item_id === item.item_id)
  const status = !memberReview || waitingHere || stored ? decisionText(stored, waiting)
    : item.awaiting_approval !== false ? "Approval status unavailable"
    : item.review === "reviewed" ? "Already approved" : decisionText(null)
  const visible = waitingMembers.filter(i => !i.holdout)
  const [rejecting, setRejecting] = useState(false)
  const [reason, setReason] = useState("")
  const decide = (decision: PatternDecisionValue) => {
    void write(decision, reason).then((saved) => {
      if (!saved) return
      setRejecting(false)
      setReason("")
    })
  }
  return (
    <>
      <Row label="Review">
        <span data-testid="g1e-panel-bench-decision">{status}</span>
        {stored?.reason && <span className="block text-secondary" data-testid="g1e-panel-bench-reason">{stored.reason}</span>}
      </Row>
      {canDecide && decidable && stored?.decision !== "reject" && (
        <div id="g1e-panel-bench-related" className={cn("wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-panel-bench-related">
          {card.approval_blocked
            ? "The remaining questions can’t be reviewed here. Leave them out of this run."
            : memberReview ? <>
              {card.waiting_count} waiting. Approval covers reviewable questions in this pattern.
              {visible.length > 0 && <>
                {" "}Waiting for approval:
                <ul className="list-disc pl-5">{visible.map(i => <li key={i.item_id}>{i.question}</li>)}</ul>
              </>}
              {visible.length < waitingMembers.length && " Held-out questions stay pending."}
            </> : card.waiting_count === undefined
              ? "Decisions apply to the whole pattern and can carry over to later versions."
              : "Changed questions need a new review."}{" "}
          {related > 0 && relatedPatternText(related)}
        </div>
      )}
      {canDecide && stored?.decision === "reject" ? (
        <p className={cn("text-secondary", TYPE.small)}>New runs skip this pattern. You can’t undo this here.</p>
      ) : canDecide && !decidable ? (
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-panel-bench-ready">{READY_NOTHING_TO_DECIDE_TEXT}</p>
      ) : canDecide ? (
        <div className="flex flex-wrap gap-2">
          {/* Pre-walk 4.2: a rejected pattern can't be approved again (the decision API has no undo). */}
          <Button variant="secondary" size="sm" onClick={() => decide("approve")} disabled={closed || stored != null || card.approval_blocked}
            aria-describedby="g1e-panel-bench-related" data-testid="g1e-panel-bench-approve">
            {busy === "approve" ? "Approving..." : memberReview ? "✓ Approve reviewable questions" : "✓ Approve pattern"}
          </Button>
          <Button variant="secondary" size="sm" onClick={() => setRejecting(true)} disabled={closed || rejecting}
            data-testid="g1e-panel-bench-reject">
            ✕ Reject pattern
          </Button>
        </div>
      ) : (
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-panel-bench-read-only">{OLDER_VERSION_DECIDE_TEXT}</p>
      )}
      {canDecide && rejecting && stored?.decision !== "reject" && (
        <div className="space-y-2" data-testid="g1e-panel-bench-reject-form">
          <p id="g1e-panel-bench-warning" className="text-danger-foreground">{rejectionWarning(card.item_count, related)}</p>
          <label className={cn("font-medium text-primary", TYPE.small)} htmlFor="g1e-panel-bench-reason">{REASON_LABEL_TEXT}</label>
          <Textarea
            id="g1e-panel-bench-reason"
            value={reason}
            maxLength={REASON_MAX_LENGTH}
            onChange={(e) => setReason(e.target.value.slice(0, REASON_MAX_LENGTH))}
            disabled={closed}
            className="min-h-[60px] wrap-anywhere"
            data-testid="g1e-panel-bench-reason-input"
          />
          <div className="flex flex-wrap gap-2">
            <Button variant="secondary" size="sm" onClick={() => setRejecting(false)} disabled={busy !== null} data-testid="g1e-panel-bench-reject-cancel">
              Cancel
            </Button>
            <Button variant="secondary" size="sm" onClick={() => decide("reject")} disabled={closed} aria-describedby="g1e-panel-bench-warning" data-testid="g1e-panel-bench-reject-confirm">
              {busy === "reject" ? "Rejecting..." : "Reject"}
            </Button>
          </div>
        </div>
      )}
      {outcome === "saved" && (
        <p className={cn("text-success-foreground", TYPE.small)} role="status" data-testid="g1e-panel-bench-saved">{DECISION_SAVED_TEXT}</p>
      )}
      {outcome !== null && outcome !== "saved" && (
        <div className="flex flex-wrap items-center gap-2" role="alert" data-testid="g1e-panel-bench-failed" data-outcome={outcome}>
          <p className={cn("text-danger-foreground", TYPE.small)}>{DECISION_OUTCOME_TEXT[outcome]}</p>
          {outcome === "unconfirmed" && (
            <Button variant="secondary" size="sm" onClick={onReload} data-testid="g1e-panel-bench-reload">Reload</Button>
          )}
        </div>
      )}
    </>
  )
}
