import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "../v2/shell/visual"
import { Skeleton } from "@/components/ui/skeleton"
import { listGenieOneEvalScopePatterns } from "@/lib/api"
import { formatAbsolute } from "@/lib/genie-one-eval"
import { assetChipText, assetDisplayName } from "@/lib/genie-one-eval-display"
import {
  ANY_ASSET_TEXT,
  APPROVAL_HEADING_TEXT,
  FILTER_ALL_TEXT,
  FILTER_CROSS_TEXT,
  FILTER_SINGLE_TEXT,
  NOTHING_TO_REVIEW_TEXT,
  NO_BENCHMARK_TO_REVIEW_TEXT,
  PATTERNS_LOAD_ERROR_TEXT,
  READY_HEADING_TEXT,
  READY_NOTE_TEXT,
  REJECTED_HEADING_TEXT,
  REVIEW_INTRO_TEXT,
  REVIEW_NOT_BUILT_TEXT,
  SET_ASIDE_HEADING_TEXT,
  SET_ASIDE_NOTE_TEXT,
  SKIP_REVIEW_TEXT,
  UNREADABLE_PATTERN_TEXT,
  adoptPatternList,
  assetRefsOf,
  continueText,
  groupBySection,
  moreReviewPatternsText,
  patternReadKey,
  patternTitleText,
  questionsText,
  reviewCountsMatch,
  reviewFilterMatches,
  reviewHeadingText,
  skipReviewNoteText,
  setAsideReasonWords,
  type ReviewFilter,
  type ReviewSections,
} from "@/lib/genie-one-eval-review"
import type { PatternCard, PatternDecision, SetAsideQuestion } from "@/types"
import { UpstreamError } from "../UpstreamError"
import { assetKindText, failureKindOf } from "../scope/scope-copy"
import type { FailureKind } from "../scope/scope-copy"
import { ReviewCard } from "./ReviewCard"
import { isReviewCard, memberSections, waitingQuestionsIn } from "./member-review"
import { cn } from "@/lib/utils"
import { FIELD_FOCUS } from "../chat/field-focus"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { TermText } from "../v2/shell/Term"

export interface ReviewByPatternProps {
  scopeId: string
  /** The benchmark version to review; absent reads the latest. */
  benchmarkVersion?: number
  /** Independent counts for that version, when known. Set-aside examples aren't kept questions. */
  expectedCount?: number | null
  expectedSetAside?: number | null
  /** Only when skipping has its own destination. */
  onSkip?: () => void
  onInspect?: () => void
  onSaving?: (blocked: boolean) => void
  /** Leave questions waiting and open Run. Does not start a job. */
  onContinue: () => void
  /** The step before (the generate step's Back); no Back without it. */
  onBack?: () => void
  /** A 403: the parent shows the shared no-access state. */
  onForbidden: () => void
  /** New scope's step 4 while generating: Skip and Continue wait for the run to end. */
  holdContinue?: boolean
  /** Told each time the list loads: its section counts, for the Generate band (the wizard holds them). */
  onSections?: (sections: ReviewSections | null) => void
  /** Pre-walk 4.6: the words for no version to review, when the caller knows why (every question set aside). */
  notFoundText?: string
}

export const CONTINUE_HELD_TEXT = "Continue when generation finishes"
/**
 * Pre-walk 4.8: nothing is Ready, so a run would be refused (nothing_ready): no Continue with 0. Continue stays in
 * its place, off, as it waits while generating (CONTINUE_HELD_TEXT), with why under it.
 */
export const NOTHING_READY_LABEL = "Nothing ready to run"
export const NOTHING_READY_TEXT = "No question is ready to run yet. Approve a pattern to run it, or adjust the plan and generate again."
/** Pre-walk 4.7: the review names the version it shows. */
const reviewVersionText = (version: number) => `Version ${version}`
/** Ready patterns shown before the fold (the mock shows two, then "Show N more"). */
const READY_SHOWN = 2
const PENDING_BATCH = 5

type LoadState =
  | { kind: "ready"; version: number; cards: unknown[]; setAside: SetAsideQuestion[]; withheld: boolean }
  | { kind: "not_built" }
  | { kind: "error"; failure: FailureKind }

const ALL_FILTER: ReviewFilter = { shape: "all", asset: null }
const NO_DECISIONS: Readonly<Record<string, PatternDecision>> = {}
const questionsIn = (cards: readonly PatternCard[]) => cards.reduce((total, card) => total + card.item_count, 0)

// UI-3 (the mock review.html): each section a surface card, its title and note on one row; the shared tokens only.
const SECTION_CLASS = "min-w-0 border-t border-default pt-3"
const SECTION_TITLE = TYPE.h3
const patternsText = (n: number) => `${n} ${n === 1 ? "pattern" : "patterns"}`

/** A set-aside question passes the filter when it reads the asset, and its shape (the backend's cross_asset, api 1.66) matches. */
function setAsideMatches(item: SetAsideQuestion, filter: ReviewFilter): boolean {
  if (filter.shape === "single" && item.cross_asset) return false
  if (filter.shape === "cross" && !item.cross_asset) return false
  return filter.asset == null || item.assets.some((asset) => asset.ref === filter.asset)
}

function FilterChip({ active, testId, onClick, children }: { active: boolean; testId: string; onClick: () => void; children: string }) {
  return (
    <button
      type="button"
      aria-pressed={active}
      onClick={onClick}
      data-testid={testId}
      // UI-3 (the mock's chip): a pill, the chosen one in the accent's soft fill and weight.
      className={cn("border bg-surface px-3 py-1", TYPE.small, RADIUS.round, active ? "border-accent bg-accent/10 font-semibold text-primary" : "border-default text-secondary hover:bg-elevated")}
    >
      {children}
    </button>
  )
}

/**
 * Review by pattern (api 1.63, the approved review mock): the patterns of the benchmark version in three
 * sections, Ready to run, Needs your approval and Set aside (with the patterns the caller rejected). Each section is
 * the backend's (`section`, `set_aside`); the screen only places a rejected card under Rejected by you. Filters by
 * single or cross-asset and by asset. Continue goes to the confirmation step, without approving the remaining groups.
 * A reply for another scope or version, or with a pattern twice, is refused
 * whole; a card that isn't readable reads "Couldn't read this pattern" and can't be decided.
 */
export function ReviewByPattern({ scopeId, benchmarkVersion, expectedCount, expectedSetAside, onSkip, onContinue, onBack, onForbidden, holdContinue = false, onSections, onSaving, onInspect, notFoundText }: ReviewByPatternProps) {
  const [attempt, setAttempt] = useState(0)
  const [moreOpen, setMoreOpen] = useState(false)
  const [pendingLimit, setPendingLimit] = useState(PENDING_BATCH)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [filter, selectFilter] = useState<ReviewFilter>(ALL_FILTER)
  const setFilter = (next: ReviewFilter) => {
    setPendingLimit(PENDING_BATCH)
    selectFilter(next)
  }
  const [write, setWrite] = useState<{ id: string; state: "saving" | "unconfirmed" } | null>(null)
  const [reconciling, setReconciling] = useState(false)
  const [notice, setNotice] = useState("")
  const heading = useRef<HTMLHeadingElement>(null)
  const pending = useRef<HTMLUListElement>(null)
  const focusIndex = useRef<number | null>(null)
  const requestKey = `${scopeId}:${benchmarkVersion ?? ""}:${attempt}`
  // Loading is derived: a result for an older key is a load in progress.
  const [result, setResult] = useState<{ key: string; state: LoadState } | null>(null)

  useEffect(() => {
    let live = true
    const key = `${scopeId}:${benchmarkVersion ?? ""}:${attempt}`
    listGenieOneEvalScopePatterns(scopeId, benchmarkVersion).then(
      (reply) => {
        if (!live) return
        if (!reply.built) setResult({ key, state: { kind: "not_built" } })
        else if (!adoptPatternList(reply.data, scopeId, benchmarkVersion)) setResult({ key, state: { kind: "error", failure: "failed" } })
        else setResult({ key, state: {
          kind: "ready", version: reply.data.benchmark_version, cards: reply.data.patterns,
          setAside: reply.data.set_aside ?? [], withheld: reply.data.viewer_is_owner === false,
        } })
      },
      (err: unknown) => {
        if (!live) return
        const failure = failureKindOf(err)
        if (failure === "forbidden") onForbidden()
        setResult({ key, state: { kind: "error", failure } })
      },
    )
    return () => { live = false }
  }, [scopeId, benchmarkVersion, attempt, onForbidden])

  const reload = () => {
    if (write) setReconciling(true)
    setWrite(null)
    setNotice("")
    setAttempt((n) => n + 1)
  }
  const loaded = result != null && result.key === requestKey ? result.state : null
  // A legacy whole-pattern decision can move the card immediately. Member approvals need a fresh count.
  const [decided, setDecided] = useState<{ key: string; byPattern: Readonly<Record<string, PatternDecision>> }>({ key: "", byPattern: {} })
  const decisions = decided.key === requestKey ? decided.byPattern : NO_DECISIONS
  const onWrite = useCallback((id: string, state: "saving" | "unconfirmed" | null) => {
    setWrite(state ? { id, state } : null)
    if (state) setNotice("")
  }, [])
  const valid = useMemo(() => (loaded?.kind === "ready"
    ? loaded.cards.filter((c): c is PatternCard => isReviewCard(c, scopeId))
      .map((card) => (decisions[card.pattern_id] != null
        ? { ...card, decision: decisions[card.pattern_id], section: "ready" as const, waiting_count: 0, approval_blocked: false } : card))
    : []), [loaded, decisions, scopeId])
  const sections = useMemo(() => {
    if (loaded?.kind !== "ready" || loaded.cards.length !== valid.length) return null
    const counts = memberSections(valid, loaded.setAside)
    return reviewCountsMatch(counts, expectedCount, expectedSetAside) ? { ...counts, benchmarkVersion: loaded.version } : null
  }, [valid, loaded, expectedCount, expectedSetAside])
  const byKey = useMemo(() => {
    const sizes = new Map<string, number>()
    for (const card of valid) {
      const key = patternReadKey(card.pattern_id)
      sizes.set(key, (sizes.get(key) ?? 0) + card.item_count)
    }
    return sizes
  }, [valid])
  const related = (card: PatternCard) => (byKey.get(patternReadKey(card.pattern_id)) ?? card.item_count) - card.item_count
  const ready = sections?.ready
  // Lane M24h (3 L3-24): what waits for approval is left out of every run, so the heading and Skip say how much.
  const waiting = groupBySection(valid).needsApproval
  const waitingQuestions = waitingQuestionsIn(waiting)
  const complete = sections != null
  const canContinue = ready != null && ready > 0
  // Starting a reload does not confirm a lost write. Wait for the same complete version.
  const blocked = write != null || (reconciling && !complete)
  useLayoutEffect(() => { onSaving?.(blocked) }, [blocked, onSaving])
  useLayoutEffect(() => {
    onSections?.(write?.state === "unconfirmed" ? null : sections)
  }, [sections, onSections, write?.state])
  const onDecided = (decision: PatternDecision, card: PatternCard) => {
    const cards = Array.from(pending.current?.querySelectorAll("article") ?? [])
    const index = cards.findIndex((node) => node.dataset.patternId === card.pattern_id)
    // Don't steal focus if the reviewer moved elsewhere while saving.
    if (document.activeElement === document.body || cards[index]?.contains(document.activeElement)) focusIndex.current = index
    // A receipt does not prove coverage of hidden siblings, or say which alias applies.
    const renew = decision.decision === "approve" && card.waiting_count !== undefined
    if (related(card) || renew) {
      setReconciling(true)
      setAttempt((n) => n + 1)
    } else setDecided((prev) => ({
      key: requestKey, byPattern: { ...(prev.key === requestKey ? prev.byPattern : {}), [decision.pattern_id]: decision },
    }))
    setWrite(null)
    const action = decision.decision === "approve" ? "Approved" : "Rejected"
    setNotice(renew ? "Approval saved for reviewable questions. Check the updated counts."
      : related(card) ? `${action} pattern. Matching groups refreshed.`
      : `${action} pattern · ${questionsText(card.item_count)} in this version.`)
  }
  useLayoutEffect(() => {
    if (focusIndex.current == null || loaded == null) return
    const cards = pending.current?.querySelectorAll("article")
    const next = cards?.[focusIndex.current] ?? cards?.[0] ?? heading.current
    focusIndex.current = null
    next?.focus()
  }, [decisions, loaded, pendingLimit])

  const footer = (
    <div className="flex flex-wrap items-center justify-between gap-2" data-testid="g1e-review-footer">
      {onBack ? <Button variant="secondary" disabled={blocked} onClick={onBack} data-testid="g1e-review-back">Back</Button> : <span />}
      <div className="flex flex-wrap items-center gap-2">
        {holdContinue ? (
          <Button disabled data-testid="g1e-review-continue-held">{CONTINUE_HELD_TEXT}</Button>
        ) : (
          <>
            {complete && <span className={cn("text-secondary", TYPE.small)} data-testid="g1e-review-skip-note">
              {write?.state === "unconfirmed" ? "Reload to confirm your decision." : blocked ? "Saving decision…"
                : waitingQuestions > 0 || canContinue ? skipReviewNoteText(waitingQuestions) : null}
            </span>}
            {onSkip && onSkip !== onContinue && <Button variant="secondary" disabled={blocked || !complete} onClick={onSkip} data-testid="g1e-review-skip">{SKIP_REVIEW_TEXT}</Button>}
            {canContinue && (
              <Button disabled={blocked} onClick={onContinue} data-testid="g1e-review-continue">{continueText(ready)}</Button>
            )}
            {loaded?.kind === "ready" && !canContinue && onInspect && (
              <Button disabled={blocked} onClick={onInspect} data-testid="g1e-review-inspect">Open the benchmark</Button>
            )}
            {complete && !canContinue && onSkip && (
              <Button disabled aria-describedby="g1e-review-nothing-ready" data-testid="g1e-review-continue-none">{NOTHING_READY_LABEL}</Button>
            )}
          </>
        )}
      </div>
    </div>
  )

  let body
  if (loaded == null) {
    body = (
      <div className="space-y-2" data-testid="g1e-review" data-state="loading" aria-busy="true">
        <Skeleton className="h-24 w-full" data-testid="g1e-review-loading" />
        <Skeleton className="h-24 w-full" />
      </div>
    )
  } else if (loaded.kind === "not_built") {
    body = <p className="text-secondary" data-testid="g1e-review-not-built">{REVIEW_NOT_BUILT_TEXT}</p>
  } else if (loaded.kind === "error") {
    if (loaded.failure === "forbidden") body = <div data-testid="g1e-review" data-state="forbidden" />
    else if (loaded.failure === "not_found") {
      body = <p className="text-secondary" data-testid="g1e-review-not-found">{notFoundText ?? NO_BENCHMARK_TO_REVIEW_TEXT}</p>
    } else if (loaded.failure === "upstream") {
      body = <UpstreamError detail={PATTERNS_LOAD_ERROR_TEXT} onRetry={reload} testId="g1e-review-upstream" />
    } else {
      body = (
        <Card className="p-5" data-testid="g1e-review-error">
          <p className="font-medium text-primary">{PATTERNS_LOAD_ERROR_TEXT}</p>
          <Button variant="secondary" size="sm" className="mt-3" onClick={reload} data-testid="g1e-review-retry">Try again</Button>
        </Card>
      )
    }
  } else if (complete && loaded.cards.length === 0 && loaded.setAside.length === 0) {
    body = <Card className="p-5" data-testid="g1e-review-empty"><p className="text-secondary">{NOTHING_TO_REVIEW_TEXT}</p></Card>
  } else {
    const unreadable = loaded.cards.length - valid.length
    const assets = assetRefsOf(valid)
    const shown = valid.filter((card) => reviewFilterMatches(card, filter))
    const groups = groupBySection(shown)
    const setAside = loaded.setAside.filter((item) => setAsideMatches(item, filter))
    const counts = {
      all: questionsIn(valid),
      single: questionsIn(valid.filter((c) => !c.cross_asset)),
      cross: questionsIn(valid.filter((c) => c.cross_asset)),
    }
    const cardItem = (card: PatternCard) => (
      // A remount per load: a card's shown decision starts from the stored record each read.
      <li key={`${attempt}:${card.pattern_id}`} data-testid="g1e-review-item">
        <ReviewCard scopeId={scopeId} benchmarkVersion={loaded.version} card={card} withheld={loaded.withheld} related={related(card)} locked={!complete || (blocked && write?.id !== card.pattern_id)} onWrite={onWrite}
          onForbidden={onForbidden} onReload={reload} onDecided={(decision) => onDecided(decision, card)} />
      </li>
    )
    const readyCards = groups.ready
    const readyFirst = readyCards.slice(0, READY_SHOWN)
    const readyRest = readyCards.slice(READY_SHOWN)
    body = (
      <section className="space-y-3" data-testid="g1e-review" data-state="ready" aria-labelledby="g1e-review-heading">
        {/* Lane Q27f: h2, the step's first heading under the page's h1 (the wizard is its one mount). */}
        <div className="flex flex-wrap items-center justify-between gap-x-3">
          <h2 id="g1e-review-heading" ref={heading} tabIndex={-1} className={cn("flex min-w-0 scroll-mt-20 flex-wrap items-baseline gap-x-2 font-medium", complete ? "text-secondary" : "text-danger-foreground", TYPE.small)} data-testid="g1e-review-heading">
            <span>{complete ? reviewHeadingText(waiting.length) : "Check this version before deciding"}</span>
            <span className="order-first border-r border-default pr-2 font-semibold text-primary" data-testid="g1e-review-version">{reviewVersionText(loaded.version)}</span>
          </h2>
          <Button variant="ghost" size="sm" aria-expanded={filtersOpen} aria-controls="g1e-review-filters" disabled={blocked}
            data-testid="g1e-review-filter-toggle" onClick={() => setFiltersOpen((open) => !open)}>
            {filtersOpen ? "Hide filters" : filter.shape !== "all" || filter.asset ? "Filters active" : "Filter questions"}
          </Button>
        </div>

        {!complete && (
          <div role="alert" className="flex flex-wrap items-center gap-2">
            <p className="text-secondary" data-testid="g1e-review-card-unreadable">
              {unreadable === 0 ? "The question counts don’t match this version" :
                unreadable === 1 ? UNREADABLE_PATTERN_TEXT : `Couldn't read ${unreadable} patterns`}. Ready count unavailable.
            </p>
            <Button variant="secondary" size="sm" disabled={write != null} onClick={reload} data-testid="g1e-review-reload">Reload</Button>
          </div>
        )}
        <fieldset disabled={blocked} hidden={!filtersOpen} id="g1e-review-filters"
          className="flex min-w-0 flex-wrap items-center gap-2" aria-label="Filter the questions" data-testid="g1e-review-filters">
          <FilterChip active={filter.shape === "all" && filter.asset == null} testId="g1e-review-filter-all"
            onClick={() => setFilter(ALL_FILTER)}>{`${complete ? FILTER_ALL_TEXT : "Readable only ·"} ${counts.all}`}</FilterChip>
          <FilterChip active={filter.shape === "single"} testId="g1e-review-filter-single"
            onClick={() => setFilter({ shape: "single", asset: filter.asset })}>{`${FILTER_SINGLE_TEXT} ${counts.single}`}</FilterChip>
          <FilterChip active={filter.shape === "cross"} testId="g1e-review-filter-cross"
            onClick={() => setFilter({ shape: "cross", asset: filter.asset })}>{`${FILTER_CROSS_TEXT} ${counts.cross}`}</FilterChip>
        {/* NIGHT-1 item 4 (lane-ui3b-notes): the per-asset chips are one dropdown, "Any asset" first, styled as Chat's
            SaveInto select. */}
        {assets.length > 0 && (
          <select aria-label="Filter by asset" data-testid="g1e-review-asset-filter" value={filter.asset ?? ""}
            onChange={(e) => setFilter({ shape: filter.shape, asset: e.target.value === "" ? null : e.target.value })}
            className={cn("block min-w-0 max-w-full border border-default bg-surface px-2 py-1.5 text-primary sm:ml-auto", FIELD_FOCUS, RADIUS.control, TYPE.small)}>
            <option value="">{ANY_ASSET_TEXT}</option>
            {assets.map((asset) => (
              <option key={asset.ref} value={asset.ref}>{assetChipText(asset.ref, asset.kind, assetKindText(asset.kind))}</option>
            ))}
          </select>
        )}
        </fieldset>
        {waiting.length > groups.needsApproval.length && (
          <p className={cn("text-secondary", TYPE.small)} role="status" data-testid="g1e-review-hidden">
            {questionsText(waitingQuestions - waitingQuestionsIn(groups.needsApproval))} waiting for approval hidden by filters.{" "}
            <button type="button" disabled={blocked} className="font-medium text-accent" onClick={() => setFilter(ALL_FILTER)}>Clear filters</button>
          </p>
        )}
        <p role="status" aria-atomic="true" className={cn("text-success-foreground empty:m-0", TYPE.small)} data-testid="g1e-review-saved">{notice}</p>
        {valid.length + loaded.setAside.length > 0 && shown.length === 0 && setAside.length === 0 && (
          <p role="status" className="text-secondary">No questions match.{" "}
            <button type="button" disabled={blocked} className="font-medium text-accent" onClick={() => setFilter(ALL_FILTER)}>Show all questions</button>
          </p>
        )}

        {groups.needsApproval.length > 0 && (
          <section className={SECTION_CLASS} data-testid="g1e-review-approval" aria-labelledby="g1e-review-approval-heading">
            <div className="flex flex-wrap items-baseline gap-x-4 gap-y-1">
              <h3 id="g1e-review-approval-heading" className={SECTION_TITLE} data-testid="g1e-review-approval-heading">
                {`${APPROVAL_HEADING_TEXT} · ${questionsText(waitingQuestionsIn(groups.needsApproval))}`}
              </h3>
              <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-review-intro"><TermText>
                {waiting.some((c) => c.waiting_count !== undefined)
                  ? "Check the proposed ground truth. Approval carries forward only for unchanged questions. Hidden questions stay out until reviewed."
                  : REVIEW_INTRO_TEXT}
              </TermText></p>
            </div>
            <ul ref={pending} className="mt-3 space-y-3">{groups.needsApproval.slice(0, pendingLimit).map(cardItem)}</ul>
            {groups.needsApproval.length > pendingLimit && (
              <Button variant="link" size="sm" className="mt-2 px-0" disabled={blocked} data-testid="g1e-review-pending-more"
                onClick={() => { focusIndex.current = pendingLimit; setPendingLimit(pendingLimit + PENDING_BATCH) }}>
                Show next {patternsText(Math.min(PENDING_BATCH, groups.needsApproval.length - pendingLimit))}
              </Button>
            )}
          </section>
        )}

        {readyCards.length > 0 && (
          <details className={SECTION_CLASS} data-testid="g1e-review-ready">
            <summary className="cursor-pointer text-primary">
              <span className="mr-3 inline-flex items-baseline gap-2">
                <span aria-hidden className="font-bold text-success-foreground">✓</span>
                <span id="g1e-review-ready-heading" className={SECTION_TITLE} data-testid="g1e-review-ready-heading">
                  {`${READY_HEADING_TEXT} · ${questionsText(questionsIn(readyCards))}`}
                </span>
              </span>
              <span className={cn("block text-secondary sm:inline", TYPE.small)} data-testid="g1e-review-ready-note">{READY_NOTE_TEXT}</span>
            </summary>
            <ul className="mt-2 space-y-2">{readyFirst.map(cardItem)}</ul>
            {readyRest.length > 0 && (
              <div className="mt-2 space-y-2">
                <button
                  type="button"
                  className={cn("font-medium text-accent underline-offset-2 hover:underline", TYPE.small)}
                  aria-expanded={moreOpen}
                  aria-controls="g1e-review-more"
                  onClick={() => setMoreOpen((open) => !open)}
                  data-testid="g1e-review-more-toggle"
                >
                  {moreReviewPatternsText(readyRest.length, questionsIn(readyRest))}
                </button>
                {moreOpen && <ul id="g1e-review-more" className="space-y-2">{readyRest.map(cardItem)}</ul>}
              </div>
            )}
          </details>
        )}

        {(setAside.length > 0 || groups.rejected.length > 0) && (
          <details className={SECTION_CLASS} data-testid="g1e-review-set-aside">
            <summary className="cursor-pointer text-primary">
              <span id="g1e-review-set-aside-heading" className={SECTION_TITLE} data-testid="g1e-review-set-aside-heading">
                {`${SET_ASIDE_HEADING_TEXT} · ${questionsText(setAside.length)} listed`}
                {groups.rejected.length > 0 && ` · ${questionsIn(groups.rejected)} rejected`}
              </span>
            </summary>
            <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-review-set-aside-note">{SET_ASIDE_NOTE_TEXT}</p>
            <ul className="mt-2 space-y-2">
              {setAside.map((item) => (
                <li key={item.item_id} className={cn("min-w-0 border border-default px-3 py-2", RADIUS.card)} data-testid="g1e-review-set-aside-item">
                  <p className="min-w-0 wrap-anywhere text-primary">“{item.question}”</p>
                  <p className={cn("min-w-0 wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-review-set-aside-reason">{setAsideReasonWords(item.reason, item.undecidable)}</p>
                  <p className={cn("min-w-0 wrap-anywhere text-muted", TYPE.small)} data-testid="g1e-review-set-aside-uses">
                    Uses {item.assets.length === 0 ? "no asset" : item.assets.map((asset) => assetDisplayName(asset.ref, asset.kind)).join(", ")}
                  </p>
                </li>
              ))}
            </ul>
            {groups.rejected.length > 0 && (
              <div className="mt-3" data-testid="g1e-review-rejected">
                <h5 className={cn("font-medium text-primary", TYPE.small)} data-testid="g1e-review-rejected-heading">
                  {`${REJECTED_HEADING_TEXT} · ${patternsText(groups.rejected.length)}`}
                </h5>
                <ul className="mt-1 space-y-2">
                  {groups.rejected.map((card) => (
                    <li key={card.pattern_id} className={cn("min-w-0 border border-default px-3 py-2", RADIUS.card)} data-testid="g1e-review-rejected-item">
                      <p className="min-w-0 wrap-anywhere text-primary">{patternTitleText(card.pattern_id, card.expected_path, card.key_preview?.columns)} · {questionsText(card.item_count)}</p>
                      <p className={cn("min-w-0 wrap-anywhere text-muted", TYPE.small)}>
                        {`Excluded from new runs · rejected ${formatAbsolute(card.decision?.decided_at ?? "")}`}
                      </p>
                      {card.decision?.reason && <p className={cn("min-w-0 wrap-anywhere text-secondary", TYPE.small)}>{card.decision.reason}</p>}
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </details>
        )}

      </section>
    )
  }

  return (
    <div className="min-w-0 space-y-3" data-testid="g1e-review-screen">
      {body}
      {reconciling && !complete && (loaded?.kind === "not_built" || (loaded?.kind === "error" && loaded.failure === "not_found")) && (
        <Button variant="secondary" size="sm" onClick={reload} data-testid="g1e-review-reload">Reload review</Button>
      )}
      {footer}
      {!holdContinue && complete && !canContinue && (
        <p id="g1e-review-nothing-ready" className={cn("text-right text-secondary", TYPE.small)} role="status" data-testid="g1e-review-nothing-ready">{NOTHING_READY_TEXT}</p>
      )}
    </div>
  )
}
