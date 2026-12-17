/** A proposed change is evidence to review. Only an explicit Mark applied records a change. */
import { useId, useLayoutEffect, useMemo, useRef, useState } from "react"
import { CheckCheck, Copy, Download, ExternalLink } from "lucide-react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { safeHref } from "@/lib/safe-href"  // A stored link opens only an http(s) page
import { downloadGenieOneEvalRecommendationArtifact } from "@/lib/api"
import { FIX_WITHHELD_TEXT, HIDDEN_CARD_TEXT, HIDDEN_CATEGORY, NO_AGENT_NAMES, downloadText, isForbidden, isWithheldFix, plainErrorWords, openAssetText, recommendationTitle, saveTextFile, targetName, type AgentNames } from "@/lib/genie-one-eval"
import { questionsText, theQuestionsText } from "@/lib/genie-one-eval-v2"
import {
  assetBlocks,
  causeText,
  dayText,
  fillSlots,
  directCheckText,
  fixQuestionIds,
  fixStateOf,
  fixVerdict,
  guardCaution,
  needsPersonText,
  openSlots,
  ownerUnknown,
  personText,
  revertText,
  slotParts,
  slotValue,
  slotsOf,
} from "@/lib/genie-one-eval-fixes"
import type { FixVerdict, VerdictTone } from "@/lib/genie-one-eval-fixes"
import { fillSegments, fixEvidenceOf, type CommentChange } from "@/lib/genie-one-eval-evidence"
import type { Recommendation } from "@/types"
import { questionHref, shortAssetName, shortId, sourceQuestionsOf } from "./fix-links"
import { fixOwner, type FixDestination } from "./FixDestination"
import { RetestScope, Review } from "./Review"
import { Card, StatusPill } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import type { Tone } from "../shell/visual"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"

const PILL_TONE: Readonly<Record<VerdictTone, Tone>> = { ok: "right", info: "info", warn: "warning", bad: "wrong", neutral: "neutral" }

export function VerdictPill({ verdict, testId }: { verdict: FixVerdict; testId?: string }) {
  return (
    <>
      <StatusPill
        tone={PILL_TONE[verdict.tone]}
        icon={verdict.icon}
        word={<span>{verdict.text}</span>}
        className="items-start whitespace-normal"
        data-testid={testId}
        data-tone={verdict.tone}
      />
      {verdict.lines?.map((line) => (
        // The held-out, Inferred and repeatability parts, each on its own short line.
        <span key={line} className={cn("mt-1 block text-muted", TYPE.small)} data-testid="g1e-verdict-line">{line}</span>
      ))}
    </>
  )
}

/** Lane Q26g (3 L3-41): Mark applied with the template's blanks still open asks what was done. */
export const MARK_WITH_BLANKS_TEXT = "This fix still has blanks. Mark it applied only if you made the change in the workspace yourself."

/** The owner not found, named on the card with what to do about it. */
export const NO_OWNER_CARD_TEXT = "No owner found. Ask a workspace admin to assign one."


function CopyButton({ text, label, disabled, testId }: { text: string; label: string; disabled?: boolean; testId: string }) {
  const [copied, markCopied] = useCopiedFlag()
  const [failed, setFailed] = useState(false)
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text)
      setFailed(false)
      markCopied()
    } catch {
      setFailed(true)
    }
  }
  return (
    <>
      <Button type="button" variant="secondary" size="sm" onClick={copy} disabled={disabled} aria-label={label} data-testid={testId}>
        {copied && !failed ? <CheckCheck className="mr-1 h-3.5 w-3.5" aria-hidden /> : <Copy className="mr-1 h-3.5 w-3.5" aria-hidden />}
        {copied && !failed ? "Copied" : "Copy"}
      </Button>
      {failed && <span role="alert">Couldn't copy. Select the text to copy it manually.</span>}
    </>
  )
}

function DownloadButton({ rec, onForbidden, label }: { rec: Recommendation; onForbidden: () => void; label?: string }) {
  const pending = useRef(false)
  useLayoutEffect(() => () => { pending.current = false }, [])
  const [status, setStatus] = useState<"idle" | "preparing" | "started">("idle")
  const busy = status === "preparing"
  const [error, setError] = useState<string | null>(null)
  const download = async () => {
    if (pending.current) return
    pending.current = true
    setStatus("preparing")
    setError(null)
    try {
      const result = await downloadGenieOneEvalRecommendationArtifact(rec.recommendation_id)
      if (!pending.current) return
      if (!result.built) {
        setStatus("idle")
        return setError("Downloads aren't in this version yet.")
      }
      saveTextFile(result.data.body, result.data.media_type || rec.artifact.media_type, result.data.filename ?? rec.artifact.filename)
      setStatus("started")
    } catch (err) {
      if (!pending.current) return
      setStatus("idle")
      if (isForbidden(err)) onForbidden()
      else setError(`Couldn't download the file. ${plainErrorWords(err, "")}`.trim())
    } finally {
      pending.current = false
    }
  }
  return (
    <>
      <Button variant="secondary" size="sm" onClick={() => void download()} disabled={busy} aria-busy={busy} data-testid="g1e-fix-download">
        <Download className="mr-1 h-3.5 w-3.5" aria-hidden />
        {label ?? downloadText(rec.artifact)}
      </Button>
      <span role="status" className={cn("text-secondary", TYPE.small)} data-testid="g1e-fix-download-status">
        {busy ? "Preparing download…" : status === "started" ? "Download started" : ""}
      </span>
      {error && <p className={cn("basis-full text-danger-foreground", TYPE.small)} role="alert" data-testid="g1e-fix-download-error">{error}</p>}
    </>
  )
}

/** The text with each slot shown as what to fill in, or the value filled in. */
function SlottedText({ text, mediaType, typed, known }: {
  text: string
  mediaType: string
  typed: Readonly<Record<string, string>>
  known: Readonly<Record<string, string>>
}) {
  return (
    <>
      {slotParts(text, mediaType).map((part, i) => {
        if ("text" in part) return <span key={i}>{part.text}</span>
        const value = slotValue(part.slot, typed, known)
        return value
          ? <span key={i} className={cn("bg-accent/20 px-0.5", RADIUS.control)}>{value}</span>
          : <mark key={i} className={cn("bg-warning/30 px-0.5 text-inherit", RADIUS.control)} data-testid="g1e-fix-slot">[{part.slot.label}: needs a person]</mark>
      })}
    </>
  )
}

function textList(items: unknown, key: "text" | "detail"): string[] {
  return Array.isArray(items)
    ? items.map((i) => (i as Record<string, unknown> | null)?.[key]).filter((t): t is string => typeof t === "string" && t.trim() !== "")
    : []
}

/** A comment lever's before and after, in the proposed change; the fill-in placeholder is highlighted. */
function CommentChangeView({ change }: { change: CommentChange }) {
  return (
    <div className="space-y-2" data-testid="g1e-fix-comment-change">
      <div>
        <p className={cn("text-muted", TYPE.small)}>Current comment</p>
        <p className={cn("whitespace-pre-wrap text-secondary", TYPE.small)} data-testid="g1e-fix-comment-current">
          {change.current ?? "No comment yet."}
        </p>
      </div>
      <div>
        <p className={cn("text-muted", TYPE.small)}>Proposed comment</p>
        <p className={cn("whitespace-pre-wrap text-primary", TYPE.small)} data-testid="g1e-fix-comment-proposed">
          {fillSegments(change.proposed).map((segment, i) => segment.fill
            ? <mark key={i} className={cn("bg-warning/10 px-1 text-warning-foreground", RADIUS.control)} data-testid="g1e-fix-comment-fill" title="The field to fill in">{segment.text}</mark>
            : <span key={i}>{segment.text}</span>)}
        </p>
      </div>
    </div>
  )
}

function QuestionLinks({ rec }: { rec: Recommendation }) {
  const ids = fixQuestionIds(rec)
  if (!ids.length) return null
  const sources = new Map(sourceQuestionsOf(rec).filter((s) => s.run_id === rec.run_id).map((s) => [s.question_id, s]))
  return (
    <ul className={cn("space-y-1", TYPE.small)} data-testid="g1e-fix-question-links">
      {ids.map((id) => {
        const source = sources.get(id)
        const href = questionHref(rec.run_id, id)
        const label = source?.text || `Question ${shortId(id)}`
        const when = source?.run_started_at && dayText(source.run_started_at)
        return (
          <li key={id} className="flex min-w-0 flex-wrap items-baseline gap-x-2">
            <a href={href ?? undefined} className="min-h-6 min-w-0 leading-6 text-accent underline-offset-4 hover:underline"
              title={source?.text || id} data-testid="g1e-fix-question-link">{label}</a>
            {when && <span className="text-muted" data-testid="g1e-fix-question-run-date">{when}</span>}
          </li>
        )
      })}
    </ul>
  )
}

/** A merged proposal shares its template, not the evidence, confidence or prerequisites of its first member. */
function PartEvidence({ rec, number, showLinks, related }: { rec: Recommendation; number?: number; showLinks: boolean; related?: boolean }) {
  const evidence = fixEvidenceOf(rec.evidence?.items)
  const prereqs = textList(rec.prerequisites?.items, "text")
  return (
    <div className="space-y-1" data-testid="g1e-fix-part">
      {number && <p className="font-medium">Part {number} · {rec.confidence}{related && " · Related to this question"}</p>}
      {showLinks && <QuestionLinks rec={rec} />}
      <div className={cn("text-secondary", TYPE.small)} data-testid="g1e-fix-why">
        <p>Suggested cause: {causeText(rec)}</p>
        {evidence.why.length > 0 && <ul className="list-disc pl-5" data-testid="g1e-fix-evidence">
          {evidence.why.map((line, i) => <li key={i}>{line}</li>)}
        </ul>}
      </div>
      {evidence.comment && <CommentChangeView change={evidence.comment} />}
      {prereqs.length > 0 && <ul className={cn("list-disc pl-5 text-secondary", TYPE.small)} data-testid="g1e-fix-prerequisites">
        {prereqs.map((text, i) => <li key={i}>{text}</li>)}
      </ul>}
    </div>
  )
}

export interface FixCardProps extends FixDestination {
  rec: Recommendation
  members?: readonly Recommendation[]
  liveOwner?: string
  retestReady?: boolean
  index: number
  me: string | null
  /** The retest's progress while one runs for this fix. */
  retest: { done: number; total: number | null } | null
  /** Slot values known before anyone types (the evaluation identity). */
  known: Readonly<Record<string, string>>
  marking: boolean
  markError: string | null
  onMarkApplied: () => void
  onRetest: () => void
  onOpenQuestions: (ids: string[]) => void
  onOpenRetest: (runId: string, ids?: string[]) => void
  onForbidden: () => void
  agentNames?: AgentNames
  /** The scope's Fixes: the run the fix came from, "From the run of 6 Nov, 14:02"; a run's own list has none. */
  fromRun?: string
  /** Task 6A.5: quiet contextual review assistant trigger for this fix proposal (optional). */
  onAskAboutFix?: (recommendationId: string, triggerEl: HTMLElement, retestRunId: string | null) => void
}

export function FixCard({ rec, members = [rec], index, me, retest, known, marking, markError, onMarkApplied, onRetest,
  onOpenQuestions, onOpenRetest, onForbidden, agentNames = NO_AGENT_NAMES, fromRun, headingRef, returnLinks,
  targetKey, relatedIds, liveOwner, retestReady = true, onAskAboutFix }: FixCardProps) {
  const titleId = useId()
  const markHelp = useId()
  const [asking, setAsking] = useState(false)
  const [typed, setTyped] = useState<Record<string, string>>({})
  const state = fixStateOf(rec)
  const verdict = fixVerdict(rec, { me, retest })
  const ids = fixQuestionIds(rec)
  const seeds = rec.lever === "auto_optimize_seeds"
  const media = rec.artifact.media_type
  const withheld = isWithheldFix(rec)
  const open = useMemo(() => withheld || seeds ? [] : openSlots(rec.proposed_content, media, typed, known),
    [withheld, seeds, rec.proposed_content, media, typed, known])
  const v = rec.verification?.result === state ? rec.verification : null
  const reviewable = !withheld && members.length === 1 && rec.lever !== "benchmark_fix" &&
    (v ? v.before_run_id === rec.run_id && v.retest_run_id !== rec.run_id
      : !rec.verification && (state === "proposed" || state === "applied"))
  const applied = rec.applied ?? null
  const canMark = !withheld && (state === "proposed" || state === "no_effect")
  const canRetest = retestReady && !withheld && (state === "applied" || state === "not_enough_evidence" || state === "no_effect")
    && applied?.before_run_id != null
  const noOwner = !liveOwner && ownerUnknown(rec)
  const titleFull = withheld ? "Suggestion withheld" : recommendationTitle(rec, agentNames)
  const target = targetName(rec.target_ref, agentNames)
  const titleShort = target !== shortAssetName(target) ? titleFull.replace(target, shortAssetName(target)) : titleFull
  const mixed = members.some((part) => part.confidence !== rec.confidence)
  const single = ids.length === 1 && members.length === 1
  const first = useMemo(() => !withheld && members.length === 1 ? fixEvidenceOf(rec.evidence?.items).why[0] : null,
    [withheld, members.length, rec.evidence])
  const proposed = state === "proposed"
  const broken = v?.must_never_break_breaks ?? []
  const caution = v && state !== "not_enough_evidence" ? guardCaution(v) : null
  const direct = !withheld && v ? directCheckText(v) : null
  const calculation = !withheld && rec.expected_effect?.check === "agent_calculation"
  const impact: FixVerdict = verdict.tone === "ok" && (direct || calculation || broken.length || caution)
    ? { ...verdict, tone: "info", icon: "ⓘ" } : verdict

  return (
    <Card className={cn("min-w-0 space-y-2 p-4 [overflow-wrap:anywhere]", targetKey && "ring-2 ring-accent")}
      role="article" aria-labelledby={titleId} data-testid="g1e-fix-card" data-recommendation-id={rec.recommendation_id} data-state={state ?? "unknown"}>
      <div className="flex flex-wrap items-baseline justify-between gap-x-3">
        <h3 id={titleId} ref={headingRef} tabIndex={-1} className="min-w-0 scroll-mt-24 font-semibold text-primary" data-testid="g1e-fix-title" title={titleFull}>
          {targetKey && <span className="block text-accent">Related suggestion</span>}{index}. {titleShort}
        </h3>
        {returnLinks}
      </div>
      {titleFull !== titleShort && <p className={TYPE.small}>Target: {target}</p>}
      {fromRun && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-fix-from-run">{fromRun}</p>}
      <section aria-label="State" className="space-y-2" data-testid="g1e-fix-state-section">
        {(state === "regressed" || broken.length > 0) && (
          <div className={cn("border border-danger bg-danger/10 p-3 text-danger-foreground", RADIUS.control)} role="note" data-testid="g1e-fix-regressed">
            {broken.length > 0 && "A must-never-break question failed. "}
            {state === "regressed" && (withheld ? "Worse" : revertText(rec.lever))}
            {!withheld && v && broken.length > 0 && (
              <>{" "}<button type="button" className="font-medium underline underline-offset-4" onClick={() => onOpenRetest(v.retest_run_id, broken)} data-testid="g1e-fix-regressed-list">
                See {theQuestionsText(broken.length)} that broke
              </button></>
            )}
          </div>
        )}
        {caution && <p className="text-warning-foreground" role="note">Caution: {caution}.</p>}
        {direct && <p className="font-medium">{direct}</p>}
        {!direct && calculation && v && <p>Couldn’t verify the calculation and final answer.</p>}
        <div className="flex flex-wrap items-center gap-2">
          {v && <span className={TYPE.small}>Answer impact</span>}
          <VerdictPill verdict={mixed && proposed ? { ...verdict, text: "Proposed · Confidence varies" } : impact} testId="g1e-fix-status" />
        </div>
        {state === "verified" && applied && (
          <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-fix-verified-line">
            Applied {dayText(applied.applied_at) ?? ""} by {personText(applied.applied_by, me)}
            {v && <> · {direct || calculation ? "answers compared in" : "verified by"} the retest of {dayText(v.verified_at) ?? "its retest"}</>}
          </p>
        )}
        {state === "no_effect" && <p className="text-secondary" data-testid="g1e-fix-no-effect-why">Why might this be? Compare the answers and their sources before trying another change.</p>}
        {!proposed && !withheld && !direct && <p className={cn("text-secondary", TYPE.small)}><RetestScope calculation={calculation} /></p>}
      </section>
      {withheld ? <p className="text-secondary" role="status" data-testid="g1e-fix-withheld">{FIX_WITHHELD_TEXT}</p> : (
        <>
          <div className={cn("space-y-1 text-secondary", TYPE.small)} data-testid="g1e-fix-meta">
            {noOwner
              ? <p className="text-warning-foreground" role="note" data-testid="g1e-fixes-no-owner">{NO_OWNER_CARD_TEXT}</p>
              : <p data-testid="g1e-fix-owner">Owner: {fixOwner(rec, liveOwner)}</p>}
            <p>{mixed ? "Confidence varies by part. Review each part below." : rec.confidence === "Likely"
              ? "Likely — supported by the run's rule; not verified as the cause."
              : "Possible — a lead to investigate."}</p>
            {seeds && (
              <p className="border-l-2 border-warning pl-3 text-primary" role="note" data-testid="g1e-fix-ground-truth-note">
                Check the ground truth before using these questions in Auto-Optimize. Leave out questions whose answers you can’t confirm.
              </p>
            )}
            {rec.category === HIDDEN_CATEGORY && <p data-testid="g1e-fix-hidden-note">{HIDDEN_CARD_TEXT}</p>}
            {open.length > 0 && <p className="text-warning-foreground" data-testid="g1e-fix-blanks">This template still has blanks. Fill them in before copying.</p>}
          </div>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
            {canRetest && <Button type="button" size="sm" onClick={onRetest} data-testid="g1e-fix-retest">Retest now</Button>}
            {single ? <QuestionLinks rec={rec} /> : ids.length > 0 ? (
              <button type="button" className="min-h-8 text-accent underline underline-offset-4" onClick={() => onOpenQuestions(ids)} data-testid="g1e-fix-questions">
                View {questionsText(ids.length)}
              </button>
            ) : <span className="text-muted">Affected questions unavailable</span>}
            {v && <button type="button" className="min-h-8 text-accent underline underline-offset-4" onClick={() => onOpenRetest(v.retest_run_id)}>View retest answers</button>}
            {onAskAboutFix && reviewable && (
              <button
                type="button"
                className="min-h-8 text-accent underline underline-offset-4"
                onClick={(e) => onAskAboutFix(rec.recommendation_id, e.currentTarget, v?.retest_run_id ?? null)}
                data-testid="g1e-fix-ask"
              >
                Ask about this fix
              </button>
            )}
          </div>
          <Review key={targetKey} targeted={!!targetKey} primary={proposed} label={proposed ? "Review proposed change" : "Review evidence and change"}
            preview={first && first.length <= 180 && <p className={cn("text-secondary", TYPE.small)}>From the run: {first}</p>}>
            <h4 className="font-semibold">What happened</h4>
            {members.map((part, i) => (
              <PartEvidence key={part.recommendation_id} rec={part} number={members.length > 1 ? i + 1 : undefined}
                related={relatedIds?.has(part.recommendation_id)} showLinks={!single} />
            ))}
            <h4 className="font-semibold">What might help</h4>
            <Proposal rec={rec} index={index} known={known} typed={typed} onEdit={(key, value) => setTyped((t) => ({ ...t, [key]: value }))}
              onForbidden={onForbidden} />
            <p className={cn("text-secondary", TYPE.small)}>
              <strong>Who can help:</strong> {noOwner ? "Ask a workspace admin to identify the owner." : `Review this with ${fixOwner(rec, liveOwner)}.`}
              {" "}Download the original proposal to share it. Nothing is sent automatically.
            </p>
            {proposed && <p className={cn("text-secondary", TYPE.small)}><strong>How to check again:</strong> Record the change, then retest.{" "}
              {calculation ? "Check that both the calculation and the final answer match the ground truth. Answer impact is measured separately." : <RetestScope />}</p>}
          </Review>
          {canMark && (
            <div className="flex flex-wrap items-center gap-2 border-t border-default pt-2 print:hidden">
              <span id={markHelp} className={cn("text-secondary", TYPE.small)}>This records a change you already made. It doesn't make the change.</span>
              {!asking ? (
                <Button type="button" variant="secondary" size="sm" aria-describedby={markHelp} onClick={() => open.length ? setAsking(true) : onMarkApplied()} disabled={marking}
                  aria-label={proposed ? "Mark applied" : "Mark applied again"} aria-busy={marking}
                  data-testid="g1e-fix-mark-applied">
                  {marking ? "Marking…" : proposed ? "Mark applied" : "Mark applied again"}
                </Button>
              ) : (
                <span className="flex flex-wrap items-center gap-2" role="group" aria-label="Mark applied" data-testid="g1e-fix-mark-confirm">
                  <span className={cn("text-secondary", TYPE.small)} data-testid="g1e-fix-mark-confirm-text">{MARK_WITH_BLANKS_TEXT}</span>
                  <Button type="button" variant="secondary" size="sm" onClick={() => { setAsking(false); onMarkApplied() }} data-testid="g1e-fix-mark-confirm-yes">Yes, I made the change</Button>
                  <Button type="button" variant="ghost" size="sm" onClick={() => setAsking(false)} data-testid="g1e-fix-mark-confirm-no">Not yet</Button>
                </span>
              )}
              <span role="status" className="sr-only">{marking && "Marking this change as applied…"}</span>
            </div>
          )}
          {markError && <p className={cn("text-danger-foreground", TYPE.small)} role="alert" data-testid="g1e-fix-mark-error">{markError}</p>}
        </>
      )}
    </Card>
  )
}

function Proposal({ rec, index, known, typed, onEdit, onForbidden }: Pick<FixCardProps, "rec" | "index" | "known" | "onForbidden"> & {
  typed: Record<string, string>
  onEdit: (key: string, value: string) => void
}) {
  if (rec.lever === "auto_optimize_seeds") {
    return (
      <>
        <p className="text-primary" data-testid="g1e-fix-seeds">
          The agent author can review these questions as benchmarks for Auto-Optimize. Downloading the seeds doesn't start a run.
        </p>
        <DownloadButton rec={rec} onForbidden={onForbidden} label="Download seeds" />
      </>
    )
  }
  const media = rec.artifact.media_type
  const slots = slotsOf(rec.proposed_content, media)
  const open = openSlots(rec.proposed_content, media, typed, known)
  const blocks = assetBlocks(rec.proposed_content, media)
  const href = rec.open_asset_url && safeHref(rec.open_asset_url)
  return (
    <div className="space-y-2">
      {slots.length > 0 && (
        <div className={cn("space-y-2 border p-3", RADIUS.control, open.length > 0
          ? "border-warning bg-warning/10 text-warning-foreground" : "border-default bg-elevated text-secondary")}
          role="note" data-testid="g1e-fix-needs-person" data-open={open.length}>
          <p>{open.length > 0 ? needsPersonText(open) : "Filled in. Check the values, then copy."}</p>
          {slots.map((slot) => (
            <label key={slot.key} className={cn("flex flex-wrap items-center gap-2 text-primary", TYPE.small)}>
              <span>Fill in the {slot.label}</span>
              <input
                className={cn("min-w-0 max-w-full flex-auto border border-default bg-surface px-2 py-1", RADIUS.control)}
                value={typed[slot.key] ?? known[slot.token] ?? ""}
                onChange={(e) => onEdit(slot.key, e.target.value)}
                data-testid="g1e-fix-slot-input"
              />
            </label>
          ))}
          <p>Downloads use the original template, without your edits.</p>
        </div>
      )}
      {blocks.map((block, i) => (
        <div key={i} className="space-y-1" data-testid="g1e-fix-block">
          <pre className={cn("max-h-48 overflow-auto whitespace-pre-wrap bg-slate-800 p-3 text-slate-100", RADIUS.control, TYPE.small)} data-code data-testid="g1e-fix-content">
            <SlottedText text={block} mediaType={media} typed={typed} known={known} />
          </pre>
          {blocks.length > 1 && (
            <CopyButton text={fillSlots(block, media, typed, known)} label={`Copy statement ${i + 1} of ${blocks.length}`}
              disabled={openSlots(block, media, typed, known).length > 0} testId="g1e-fix-copy-block" />
          )}
        </div>
      ))}
      <div className="flex flex-wrap items-center gap-2">
        {blocks.length === 1 && fixStateOf(rec) !== "retesting" && (
          <CopyButton text={fillSlots(rec.proposed_content, media, typed, known)} label={`Copy fix ${index}`}
            disabled={open.length > 0} testId="g1e-fix-copy" />
        )}
        <DownloadButton rec={rec} onForbidden={onForbidden} />
        {href && (
          <a href={href} target="_blank" rel="noopener noreferrer" className="inline-flex items-center gap-1 text-accent underline-offset-4 hover:underline" data-testid="g1e-fix-open-asset">
            {openAssetText(rec.target_ref)} <ExternalLink className="h-3 w-3" aria-hidden />
          </a>
        )}
      </div>
    </div>
  )
}
