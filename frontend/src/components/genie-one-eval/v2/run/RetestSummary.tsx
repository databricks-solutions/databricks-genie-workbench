/** A retest reports each fix's historical comparison separately from all the questions asked again. */
import { Button } from "@/components/ui/button"
import { built, useLoad } from "../results/useLoad"
import { getGenieOneEvalRun, listGenieOneEvalRunRecommendations } from "@/lib/api"
import { FIX_WITHHELD_TEXT, givenAgentNames, isWithheldFix, recommendationTitle } from "@/lib/genie-one-eval"
import {
  DIRECT_UNAVAILABLE, FIXES_PENDING_TEXT, comparableAnswers, controlText, directCheckText, fixQuestionIds,
  fixVerdict, guardCaution, historicalRecommendations, retestVerification, type FixVerdict,
} from "@/lib/genie-one-eval-fixes"
import { questionsText, runLabel } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { EvalTab } from "@/lib/navigation"
import type { Recommendation, RunDetail, Verification } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import { VerdictPill } from "../fixes/FixCard"
import { Block, LoadState } from "../results/blocks"
import { TYPE } from "../shell/visual-tokens"

export const NO_BEFORE_RUN_TEXT = "The run before the fix isn't recorded for this retest."
const UNAVAILABLE = "Couldn't compare the answers for this fix."

/** Null means no answer grade. A missing field on an older result says nothing about the answer. */
function retestQuestionsText({ questions }: RunDetail): string {
  if (!questions.length) return "Question results unavailable."
  function results(field: "answer_outcome" | "outcome") {
    const answer = field === "answer_outcome"
    let pass = 0, fail = 0, unchecked = 0, missing = 0, blocked = 0
    for (const q of questions) {
      const outcome = q[field]
      if (outcome === "pass") pass++
      else if (answer && outcome === "fail" && q.access_blocked) blocked++
      else if (outcome === "fail") fail++
      else if (outcome === (answer ? null : "not_evaluable")) unchecked++
      else missing++
    }
    if (missing === questions.length) return answer ? "Answer results unavailable." : "Check results unavailable."
    const counts = [answer ? `Answers: ${pass} right, ${fail} wrong` : `All checks: ${pass} passed, ${fail} failed`]
    if (blocked) counts.push(`${blocked} blocked`)
    if (unchecked) counts.push(`${unchecked} not checked`)
    if (missing) counts.push(`${missing} unavailable`)
    return `${counts.join(", ")}.`
  }
  return `${questionsText(questions.length)} in this retest. ${results("answer_outcome")} ${results("outcome")}`
}

interface RetestSummaryProps {
  detail: RunDetail
  onForbidden: () => void
  onOpenRun?: (runId: string, open?: { tab?: "recommendations"; recommendationIds?: readonly string[] }) => void
  onOpenQuestions?: (filter: QuestionFilter) => void
  onOpenTab: (tab: EvalTab) => void
}

/** Keep the recorded verdict, but don't present an answer gain as success for the change itself. */
function answerImpact(rec: Recommendation): FixVerdict {
  const verdict = fixVerdict(rec, { me: null, historical: true })
  const text = `Answer impact: ${verdict.text}`
  return verdict.tone === "ok" ? { ...verdict, text, tone: "info", icon: "ⓘ" } : { ...verdict, text }
}

function guardText(v: Verification): string {
  const broken = v.must_never_break_breaks.length
  if (broken) return `Must-never-break questions that went from right to wrong: ${broken}.`
  if (v.must_never_break === "no_set") return "No must-never-break set."
  if (v.must_never_break === "checked") return "No must-never-break questions went from right to wrong."
  return "Must-never-break results unavailable."
}

function RetestEvidence({ rec, v, detail, onOpenQuestions }: {
  rec: Recommendation
  v: Verification
} & Pick<RetestSummaryProps, "detail" | "onOpenQuestions">) {
  const affected = fixQuestionIds(rec).length
  const paired = comparableAnswers(v)
  // Older records can show actual changes even if the comparable denominator wasn't recorded.
  const showChanges = paired == null ? v.changed > 0 : paired > 0
  const d = v.detail
  const broken = v.must_never_break_breaks
  // Verification carries IDs only for broken guards, not for improved or regressed target answers.
  const canShowBreaks = broken.length > 0 && broken.every(id =>
    detail.questions.some(q => q.question_id === id && q.kind === "must_never_break"))
  const caution = guardCaution(v)
  const direct = directCheckText(v)
  return (
    <>
      {caution && v.result !== "not_enough_evidence" && <p className="font-medium text-warning-foreground">Caution: {caution}.</p>}
      {broken.length > 0 && v.result !== "regressed" && <p className="font-medium text-warning-foreground">{guardText(v)}</p>}
      {canShowBreaks && onOpenQuestions && (
        <Button variant="link" size="sm" className="h-auto px-0" data-testid="g1e-retest-broken"
          onClick={() => onOpenQuestions({ label: "Must-never-break questions that broke", questionIds: broken })}>
          View broken must-never-break questions
        </Button>
      )}
      {direct && <p className="font-medium">{direct}</p>}
      {rec.run_id !== v.before_run_id && <p>{DIRECT_UNAVAILABLE} This comparison uses a different starting run.</p>}
      {paired == null && <p>Comparison details unavailable: we don't know how many answers were checked in both runs.</p>}
      {paired === 0 && <p>Couldn't compare any of the affected answers across both runs.</p>}
      <details className={cn("text-secondary", TYPE.small)}>
        <summary className="cursor-pointer text-accent">How we checked</summary>
        <p>
          {affected ? `${affected} affected ${affected === 1 ? "question" : "questions"}` : "Affected count unavailable"}
          {paired != null && ` · ${paired} comparable ${paired === 1 ? "answer" : "answers"} in both runs`}.
          {showChanges && ` ${v.improved} improved, ${v.regressed} regressed. Only changes between right and wrong count.`}
        </p>
        <p>Comparison group: {d ? `${controlText(d)}.` : "results unavailable."}</p>
        {d ? (
          <>
            <p>Inferred questions ({d.inferred.count}) and held-out answers checked in this run ({d.held_out.read}) don't decide the verdict.</p>
            {d.held_out.read > 0 && <p>On questions kept aside, {d.held_out.now_pass} of {d.held_out.read} passed this time. This isn’t a comparison with the earlier run.</p>}
          </>
        ) : <p>Inferred and held-out counts unavailable.</p>}
        <p>{caution ? `Caution: ${caution}.` : guardText(v)}</p>
      </details>
    </>
  )
}

export function RetestSummary({ detail, onForbidden, onOpenRun, onOpenTab, onOpenQuestions }: RetestSummaryProps) {
  const { run } = detail
  const before = run.retest_before_run_id || null
  const ids = [...new Set(run.retest_of ?? [])]
  // Walk 3 L3-55: the date comes with the retest (api 1.148 retest_before_started_at); only a backend before that
  // field reads the before run's detail for it, and meanwhile the run is named by its short ID, never a bare phrase.
  const sentStart = run.retest_before_started_at ?? null
  const [beforeRun] = useLoad(before == null || sentStart != null ? null : `retest-before:${before}`, () => built(getGenieOneEvalRun(before!)), onForbidden)
  const [recs, retryRecs] = useLoad(!before || !ids.length ? null : `retest-fixes:${before}:${run.run_id}`,
    () => listGenieOneEvalRunRecommendations(before!, run.run_id), onForbidden)
  const source = recs.status === "ready" && recs.data.run_id === before ? recs.data : null
  const names = source ? givenAgentNames(source) ?? undefined : undefined
  const fixes = new Map<string, Recommendation | null>()
  if (source?.ready) {
    for (const rec of historicalRecommendations(source, run.run_id)) {
      if (rec.run_id !== before && !retestVerification(rec, run)) continue
      const id = rec.recommendation_id
      fixes.set(id, fixes.has(id) ? null : rec)
    }
  }
  // Lead with known protected breaks, retaining the recorded order otherwise. Never rank on hidden or later evidence.
  const rows = ids.map((id) => {
    const rec = fixes.get(id)
    const withheld = rec != null && isWithheldFix(rec)
    const v = rec && !withheld ? retestVerification(rec, run) : null
    const broken = v != null && (v.must_never_break_breaks.length > 0 || v.detail?.worse_reason === "must_never_break")
    return { id, rec, withheld, v, broken }
  }).sort((a, b) => Number(b.broken) - Number(a.broken))
  const startedAt = sentStart ?? (beforeRun.status === "ready" && beforeRun.data.run.run_id === before ? beforeRun.data.run.started_at : null)
  const beforeLabel = startedAt != null ? runLabel(startedAt).replace(/^Run of/, "run of") : `run ${(before ?? "").slice(0, 8)}`
  return (
    <Block title="Did the answers improve?" testId="g1e-retest-summary">
      <div className="space-y-3">
        {run.status === "partial" && <p className="font-medium text-warning-foreground">This retest is incomplete.</p>}
        <p className="text-secondary" data-testid="g1e-retest-compared">
          {before == null ? NO_BEFORE_RUN_TEXT : (
            <>
              Compared with the run before the fix:{" "}
              {onOpenRun ? (
                <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(before)} data-testid="g1e-retest-before">
                  {beforeLabel}
                </button>
              ) : beforeLabel}
            </>
          )}
        </p>
        <p className="text-secondary">
          <strong>Did the change work?</strong> Better answers alone don't prove it.
          {" "}This checks the main group's answer accuracy, not sources, access or consistency.
          {ids.length > 1 && " Fixes may overlap. Don't add their counts."}
        </p>
        {before == null || !ids.length ? <p>{UNAVAILABLE}</p> : recs.status !== "ready" ? (
          <LoadState load={recs} notBuilt="Fixes aren't in this version yet." failed="Couldn't load the retest results." onRetry={retryRecs} testId="g1e-retest-fixes" />
        ) : source && !source.ready ? <p>{FIXES_PENDING_TEXT}</p> : (
          <ul className="space-y-3" data-testid="g1e-retest-fixes">
            {rows.map(({ id, rec, withheld, v }) => {
              if (!rec) return <li key={id}>{UNAVAILABLE}</li>
              if (withheld) return <li key={id}>{FIX_WITHHELD_TEXT}</li>
              return (
                <li key={id} className="space-y-1 [overflow-wrap:anywhere]" data-testid="g1e-retest-fix">
                  <h3 className="font-medium text-primary">{recommendationTitle(rec, names)}</h3>
                  <div data-testid="g1e-retest-fix-verdict">
                    {v ? <VerdictPill verdict={answerImpact(rec)} /> : UNAVAILABLE}
                  </div>
                  {v && <RetestEvidence rec={rec} v={v} detail={detail} onOpenQuestions={onOpenQuestions} />}
                  {onOpenRun && (
                    <Button variant="link" size="sm" className="h-auto px-0" data-testid="g1e-retest-fix-open"
                      onClick={() => onOpenRun(rec.run_id, { tab: "recommendations", recommendationIds: [id] })}>
                      Review suggested fix
                    </Button>
                  )}
                </li>
              )
            })}
          </ul>
        )}
        <div className="space-y-1">
          <h3 className="font-medium text-primary">All questions in this retest</h3>
          <p className="text-secondary" data-testid="g1e-retest-questions">{retestQuestionsText(detail)}</p>
          <p className={cn("text-muted", TYPE.small)}>
            Other questions can include earlier failures for comparison, held-out questions and must-never-break questions.
            {" "}Held-out results show this run only, not improvement.
          </p>
          <Button variant="secondary" size="sm" onClick={() => onOpenTab("questions")} data-testid="g1e-retest-open-questions">View all answers</Button>
        </div>
      </div>
    </Block>
  )
}
