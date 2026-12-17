import { useState } from "react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { assetDisplayName } from "@/lib/genie-one-eval-display"
import type { Resolution, ScopeCheck } from "@/types"
import {
  ACTION_GROUP_LIMIT,
  ACTION_GROUP_ORDER,
  BACK_TO_CHOOSE_LABEL,
  CERTIFIED_COLUMN_TEXT,
  CHECK_OUTDATED_TEXT,
  checkIsFromEarlierPlan,
  CERTIFIED_TEXT,
  NOTHING_TO_FIX_TEXT,
  NO_FORECAST_TEXT,
  QUESTIONS_COLUMN_TEXT,
  RECHECKING_TEXT,
  RECHECK_LABEL,
  actionGroupParts,
  assetListText,
  curationActionText,
  figureHeldOutParts,
  figureQuestionsParts,
  figureQuestionsText,
  figureStrongParts,
  GRANTS_ON_ACCESS_TEXT,
  OPEN_ACCESS_LABEL,
  SCOPE_CHECK_ON_PLAN_TEXT,
  groupHowText,
  groupRowHeadText,
  groupRowNoun,
  groupWhyText,
  moreGroupsText,
  ownerWhoText,
  scopeNextStepText,
  scopeRefusalText,
  scopeVerdictText,
  shortfallText,
  tableTotalText,
  textOf,
  verdictSentenceText,
  type FigureParts,
} from "./scope-copy"
import { ResolvedAssets } from "./ResolvedAssets"
import { cn } from "@/lib/utils"
import { Card, DataTable } from "../v2/shell/visual"
import { TermMark, TermScope } from "../v2/shell/Term"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

const VERDICT_VARIANT = { adequate: "success", thin: "warning", not_plannable: "danger" } as const

const asList = (value: unknown): unknown[] => (Array.isArray(value) ? value : [])
const fieldsOf = (value: unknown): Record<string, unknown> => (value != null && typeof value === "object" ? value as Record<string, unknown> : {})
const numberOf = (value: unknown): number | null => (typeof value === "number" && Number.isFinite(value) ? value : null)

/** One curation action as the panel reads it (scope 1.24, 1.32: the after-share, null where the action raises none). */
interface Row {
  action: string
  owner_role: string
  asset_ref: string | null
  grant: string | null
  questions: number | null
  raises_to: string | null
  strong_share_after: number | null
}

/** The actions of one code, across every reason, each asset once. */
interface Group {
  action: string
  owner_role: string
  raises_to: string | null
  rows: Row[]
  /** The questions the group's assets hold (null when none is counted). */
  questions: number | null
  /** scope 1.32: the Certified-or-Defined share once the group's assets are raised; the same on every row of the code. */
  strong_share_after: number | null
}

/** Every reason's actions grouped by action code, in the order ACTION_GROUP_ORDER gives, codes the order lacks last. */
function groupsOf(reasons: unknown[]): Group[] {
  const byCode = new Map<string, Group>()
  for (const reason of reasons) {
    for (const raw of asList(fieldsOf(reason).actions)) {
      const a = fieldsOf(raw)
      const row: Row = {
        action: textOf(a.action),
        owner_role: textOf(a.owner_role),
        asset_ref: textOf(a.asset_ref) || null,
        grant: textOf(a.grant) || null,
        questions: numberOf(a.questions),
        raises_to: textOf(a.raises_to) || null,
        strong_share_after: numberOf(a.strong_share_after),
      }
      const existing = byCode.get(row.action)
      const group: Group = existing ?? {
        action: row.action, owner_role: row.owner_role, raises_to: row.raises_to, rows: [], questions: null,
        strong_share_after: row.strong_share_after,
      }
      byCode.set(row.action, group)
      if (group.rows.some((r) => r.asset_ref === row.asset_ref)) continue
      group.rows.push(row)
      if (row.questions != null) group.questions = (group.questions ?? 0) + row.questions
      if (group.strong_share_after == null) group.strong_share_after = row.strong_share_after
    }
  }
  const rank = (code: string) => {
    const i = (ACTION_GROUP_ORDER as readonly string[]).indexOf(code)
    return i < 0 ? ACTION_GROUP_ORDER.length : i
  }
  return [...byCode.values()].sort((a, b) => rank(a.action) - rank(b.action))
}

/** D4 decision 1 and W5: a group's effect is the share it adds (after less the forecast's share), null when not computed. */
const effectOf = (group: Group, strong: number | null): number | null =>
  (group.strong_share_after != null && strong != null ? group.strong_share_after - strong : null)

/** Descending, with the unknown last. */
const byDescending = (x: number | null, y: number | null) => (x == null && y == null ? 0 : x == null ? 1 : y == null ? -1 : y - x)

/** At most two actions, ranked by what they change: the share they add first, then the questions they raise. */
function rankGroups(groups: Group[], strong: number | null): Group[] {
  return [...groups].sort((a, b) => byDescending(effectOf(a, strong), effectOf(b, strong)) || byDescending(a.questions, b.questions))
}

/** A table's schema, from its ref (catalog.schema.table), shown in muted words after its name as the mock does. */
const schemaOf = (ref: string): string | null => {
  const parts = ref.split(".")
  return parts.length >= 3 ? parts[parts.length - 2] : null
}

/** The sentence with an ⓘ right after its first `word`: the mock's one ⓘ on the term. */
function withTermAfter(sentence: string, word: string, term: string) {
  const at = sentence.indexOf(word)
  if (at < 0) return sentence
  const end = at + word.length
  return <>{sentence.slice(0, end)}<TermMark term={term} />{sentence.slice(end)}</>
}

/** One figure, as the mock draws it: the label (an ⓘ after it when the term has one), then the value in bold. */
function Figure({ parts, term, testId }: { parts: FigureParts; term?: string; testId?: string }) {
  return (
    <li data-testid={testId}>
      {parts.label}{term != null && <TermMark term={term} />} <strong className="font-semibold tabular-nums text-primary">{parts.value}</strong>{parts.tail}
    </li>
  )
}

/**
 * The scope check (a D4 decisions; the approved mock): its own card, the verdict
 * in plain words, the figures against the proposed minimums, at most two actions as numbered cards ranked by effect with
 * each table list folded under its action, and every asset folded. Re-check is a full resolve (the page runs it). The app
 * runs none of the actions. An asset is named by its name from `resolution` by the display rule, never its ref.
 */
export interface ScopeCheckPanelProps {
  check: ScopeCheck
  resolution: Resolution | null
  /** D4 decision 6: Re-check runs the full resolve. Absent where the screen has no resolve to run. */
  onRecheck?: () => void
  /** While the full resolve runs: the progress line shows and Re-check is closed. */
  rechecking?: boolean
  /** Re-check conflicts with saving or starting the plan. */
  recheckDisabled?: boolean
  /** Back to the Choose step, for the gap and for Can't plan. */
  onBackToChoose?: () => void
  /** Walk W23: the planner of the plan shown below the check (`Plan.planner_version`); absent where no plan is shown. */
  planPlannerVersion?: number | null
  /** Opens the Access step at its grant block, where Grant read access's statements are. */
  onOpenAccess?: () => void
}

export function ScopeCheckPanel({ check, resolution, onRecheck, rechecking = false, recheckDisabled = false, onBackToChoose, planPlannerVersion, onOpenAccess }: ScopeCheckPanelProps) {
  const kinds = new Map<string, string>()
  const certByRef = new Map<string, string>()
  for (const entry of [...asList(resolution?.excluded), ...asList(resolution?.assets)]) {
    const e = fieldsOf(entry)
    if (typeof e.ref === "string" && typeof e.kind === "string") kinds.set(e.ref, e.kind)
  }
  for (const entry of asList(resolution?.assets)) {
    const e = fieldsOf(entry)
    if (typeof e.ref === "string") certByRef.set(e.ref, textOf(fieldsOf(e.certification).status))
  }
  const verdict = textOf(check.verdict)
  const variant = Object.hasOwn(VERDICT_VARIANT, verdict) ? VERDICT_VARIANT[verdict as keyof typeof VERDICT_VARIANT] : "secondary"
  const forecast = fieldsOf(check.forecast)
  const thresholds = fieldsOf(check.thresholds)
  const recommendedQuestions = numberOf(thresholds.questions) ?? 25
  const recommendedHeldOut = numberOf(thresholds.held_out) ?? 5
  const recommendedStrong = numberOf(thresholds.strong_share) ?? 0.6
  const reasons = asList(check.reasons)
  const strong = numberOf(forecast.strong)
  const questions = numberOf(forecast.questions)
  const heldOut = numberOf(forecast.held_out)
  const inferredQuestions = numberOf(forecast.inferred_questions)
  const isRefused = verdict === "not_plannable"
  const refusal = check.refusal == null ? "" : textOf(check.refusal)
  const error = resolution?.error ?? null
  const groups = groupsOf(reasons)
  const ranked = rankGroups(groups, strong)
  const shown = ranked.slice(0, ACTION_GROUP_LIMIT)
  const folded = ranked.slice(ACTION_GROUP_LIMIT)
  // D4 decision 2: the gap from the thresholds, never a dry run of what adding assets would reach.
  const shortfall = questions == null && heldOut == null
    ? null
    : shortfallText(Math.max(0, recommendedQuestions - (questions ?? recommendedQuestions)), Math.max(0, recommendedHeldOut - (heldOut ?? recommendedHeldOut)))
  // The Plan step's one Generate control is the grid's button (one primary action on the page); the check doesn't repeat it.
  const recheckButton = onRecheck ? (
    <Button variant="secondary" size="sm" disabled={rechecking || recheckDisabled} onClick={onRecheck} data-testid="g1e-scope-check-recheck">{RECHECK_LABEL}</Button>
  ) : null
  const backButton = isRefused && onBackToChoose ? (
    <Button variant="outline" size="sm" onClick={onBackToChoose} data-testid="g1e-scope-check-back-to-choose">{BACK_TO_CHOOSE_LABEL}</Button>
  ) : null

  return (
    <TermScope>
      {/* Walk W22: while Re-check runs, this check stays on screen, marked as being re-checked, until the new one is read. */}
      <Card className="min-w-0 space-y-2" data-testid="g1e-scope-check" aria-busy={rechecking ? "true" : "false"}>
        <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h2 className={TYPE.h3}>Scope check</h2>
          <Badge variant={variant} data-testid="g1e-scope-check-verdict">{scopeVerdictText(verdict)}</Badge>
          {!isRefused && <span className={cn("text-secondary", TYPE.small)}>Before any plan edits</span>}
        </div>

        {checkIsFromEarlierPlan(check, planPlannerVersion) && (
          <p className={cn("border border-warning bg-warning/5 px-3 py-2 text-primary wrap-anywhere", RADIUS.control)} role="note" data-testid="g1e-scope-check-outdated">
            {CHECK_OUTDATED_TEXT}
          </p>
        )}

        {isRefused ? (
          <>
            <div className={cn("flex min-w-0 gap-3 border border-danger bg-danger/10 p-3 text-primary", RADIUS.control)} data-testid="g1e-scope-check-notice">
              <span aria-hidden className="text-danger">✕</span>
              <div className="min-w-0 space-y-1">
                <p className="wrap-anywhere font-semibold" data-testid="g1e-scope-check-refusal">{scopeRefusalText(refusal, error)}</p>
                <p className={cn("wrap-anywhere", TYPE.small)} data-testid="g1e-scope-check-next-step">{scopeNextStepText(refusal, error?.cap ?? null)}</p>
              </div>
            </div>
            <p className={cn("text-secondary", TYPE.small)}>{NO_FORECAST_TEXT}</p>
          </>
        ) : (
          <p className="text-primary wrap-anywhere" data-testid="g1e-scope-check-sentence">
            {withTermAfter(verdictSentenceText(verdict, inferredQuestions, questions), "Inferred", "inferred")}
          </p>
        )}

        {!isRefused && (
          <ul className={cn("flex flex-wrap gap-x-6 gap-y-1 text-secondary", TYPE.small)} aria-label="Figures against the proposed minimums" data-testid="g1e-scope-check-figures">
            <Figure parts={figureQuestionsParts(questions, recommendedQuestions)} />
            <Figure parts={figureHeldOutParts(heldOut, recommendedHeldOut)} />
            <Figure parts={figureStrongParts(strong, recommendedStrong)} term="certified_or_defined" />
            {/* NIGHT-1 item 4: no "Not asked yet … can't ask these kinds yet" line; F-082 and SK2 built those kinds. */}
          </ul>
        )}

        {verdict === "adequate" && reasons.length === 0 && (
          <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-nothing">{NOTHING_TO_FIX_TEXT}</p>
        )}

        {shown.length > 0 && (
          <div className="min-w-0 space-y-2">
            <h4 className={TYPE.label}>What would help most</h4>
            <ol className="space-y-2" data-testid="g1e-scope-check-groups">
              {shown.map((group, i) => (
                <ActionGroupView
                  key={group.action}
                  number={i + 1}
                  group={group}
                  kinds={kinds}
                  certByRef={certByRef}
                  strong={strong}
                  shortfall={shortfall}
                  onBackToChoose={onBackToChoose}
                  onOpenAccess={onOpenAccess}
                />
              ))}
            </ol>
            {folded.length > 0 && (
              <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-more">
                {`${moreGroupsText(folded.length)}: ${folded.map((g) => curationActionText(g.action)).join(", ")}`}
              </p>
            )}
          </div>
        )}

        <div className="flex flex-wrap items-center gap-2">
          {backButton}{recheckButton}
        </div>
        {rechecking && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-progress">{RECHECKING_TEXT}</p>}

        <ResolvedAssets resolution={resolution} />
      </Card>
      <span role="status" className="sr-only">{rechecking ? RECHECKING_TEXT : ""}</span>
    </TermScope>
  )
}

/**
 * Walk W20: the scope check in one line, for the Choose step; the Plan step draws it in full. Its verdict and question
 * count against the minimum, and where the rest is. A refusal keeps its words and next step, since Choose is where it's fixed.
 */
export function ScopeCheckLine({ check, resolution, onRecheck, rechecking = false }: Pick<ScopeCheckPanelProps, "check" | "resolution" | "onRecheck" | "rechecking">) {
  const verdict = textOf(check.verdict)
  const variant = Object.hasOwn(VERDICT_VARIANT, verdict) ? VERDICT_VARIANT[verdict as keyof typeof VERDICT_VARIANT] : "secondary"
  const forecast = fieldsOf(check.forecast)
  const recommended = numberOf(fieldsOf(check.thresholds).questions) ?? 25
  const isRefused = verdict === "not_plannable"
  const refusal = check.refusal == null ? "" : textOf(check.refusal)
  const error = resolution?.error ?? null
  return (
    <TermScope>
      <div className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1" data-testid="g1e-scope-check-line">
        <span className={TYPE.label}>Scope check</span>
        <Badge variant={variant} data-testid="g1e-scope-check-verdict">{scopeVerdictText(verdict)}</Badge>
        {isRefused ? (
          <span className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-scope-check-line-text">
            {scopeRefusalText(refusal, error)} {scopeNextStepText(refusal, error?.cap ?? null)}
          </span>
        ) : (
          <span className="min-w-0 wrap-anywhere text-secondary" data-testid="g1e-scope-check-line-text">
            {`${figureQuestionsText(numberOf(forecast.questions), recommended)}. ${SCOPE_CHECK_ON_PLAN_TEXT}`}
          </span>
        )}
        {onRecheck && (
          <Button variant="secondary" size="sm" disabled={rechecking} onClick={onRecheck} data-testid="g1e-scope-check-recheck">{RECHECK_LABEL}</Button>
        )}
      </div>
      {rechecking && <p role="status" className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-progress">{RECHECKING_TEXT}</p>}
    </TermScope>
  )
}

function ActionGroupView({ number, group, kinds, certByRef, strong, shortfall, onBackToChoose, onOpenAccess }: {
  number: number
  group: Group
  onOpenAccess?: () => void
  kinds: Map<string, string>
  certByRef: Map<string, string>
  strong: number | null
  shortfall: string | null
  onBackToChoose?: () => void
}) {
  const [open, setOpen] = useState(false)
  const isWiden = group.action === "widen_scope"
  const assetRows = group.rows.filter((r) => r.asset_ref != null)
  const showCertified = assetRows.some((r) => certByRef.get(r.asset_ref ?? "") === "certified")
  const showQuestions = assetRows.some((r) => r.questions != null)
  const { title, detail } = actionGroupParts(group.action, group.rows.length, group.questions, group.raises_to,
    { before: strong, after: group.strong_share_after }, shortfall)
  const why = groupWhyText(group.action)
  return (
    <li className="min-w-0">
      <Card className="flex min-w-0 gap-3 px-3.5 py-2.5" data-testid="g1e-scope-check-group" data-action={group.action}>
        <span
          aria-hidden
          data-testid="g1e-scope-check-group-number"
          className={cn("grid h-6 w-6 flex-none place-items-center bg-accent/10 font-semibold text-accent", TYPE.small, RADIUS.round)}
        >
          {number}
        </span>
        <div className="min-w-0 flex-1 space-y-1">
          <p className="text-primary wrap-anywhere" data-testid="g1e-scope-check-group-line">
            <strong className="font-semibold" data-testid="g1e-scope-check-group-title">{title}</strong>
            {detail !== "" && <> {withTermAfter(detail, "Defined", "defined")}</>}
          </p>
          {(why != null || !isWiden) && (
            <p className={cn("text-secondary wrap-anywhere", TYPE.small)}>
              {why != null && <span data-testid="g1e-scope-check-why">{`${why} `}</span>}
              {!isWiden && <span data-testid="g1e-scope-check-how">{`${groupHowText(group.action)} `}</span>}
              {/* Lane Q24: an access group names who grants per kind of asset, below. */}
              {!isWiden && group.action !== "request_access" && <span data-testid="g1e-scope-check-who">{`Who: ${ownerWhoText(group.action, group.owner_role)}.`}</span>}
            </p>
          )}
          {isWiden && onBackToChoose && (
            <Button variant="link" size="sm" className="h-auto px-0" onClick={onBackToChoose} data-testid="g1e-scope-check-back">{BACK_TO_CHOOSE_LABEL}</Button>
          )}
          {/* Lane GR3 (the human's 2026-12-12 walk): the statements are the Access step's one block, never a second copy here. */}
          {assetRows.length > 0 && group.action === "request_access" && (
            <div className="flex flex-wrap items-center gap-2">
              <span className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-on-access">{GRANTS_ON_ACCESS_TEXT}</span>
              {onOpenAccess && (
                <Button variant="secondary" size="sm" onClick={onOpenAccess} data-testid="g1e-scope-check-open-access">{OPEN_ACCESS_LABEL}</Button>
              )}
            </div>
          )}
          {assetRows.length > 0 && group.action !== "request_access" && (
            <details className="min-w-0" onToggle={(e) => setOpen(e.currentTarget.open)}>
              <summary className={cn("cursor-pointer text-secondary", TYPE.small)}>{assetListText(group.action, assetRows.length, open)}</summary>
              <DataTable className="mt-2">
                <TableHeader>
                  <TableRow>
                    <TableHead className="min-w-0 whitespace-nowrap" data-testid="g1e-scope-check-table-head">{groupRowHeadText(group.action)}</TableHead>
                    {/* Lane Q24: a column shows only when some row carries it. */}
                    {showCertified && <TableHead className="min-w-0 whitespace-nowrap" data-testid="g1e-scope-check-table-head">{CERTIFIED_COLUMN_TEXT}</TableHead>}
                    {showQuestions && <TableHead className="min-w-0 whitespace-nowrap text-right" data-testid="g1e-scope-check-table-head">{QUESTIONS_COLUMN_TEXT}</TableHead>}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {assetRows.map((row, i) => {
                    const ref = row.asset_ref ?? ""
                    const schema = schemaOf(ref)
                    return (
                      <TableRow key={i} data-testid="g1e-scope-check-action">
                        <TableCell className="min-w-0 wrap-anywhere text-primary">
                          {assetDisplayName(ref, kinds.get(ref))}
                          {schema != null && <span className="text-muted"> · {schema}</span>}
                        </TableCell>
                        {showCertified && (
                          <TableCell className="min-w-0 wrap-anywhere">
                            {certByRef.get(ref) === "certified" ? CERTIFIED_TEXT : "—"}
                          </TableCell>
                        )}
                        {showQuestions && <TableCell className="min-w-0 text-right tabular-nums">{row.questions ?? "—"}</TableCell>}
                      </TableRow>
                    )
                  })}
                </TableBody>
              </DataTable>
              <p className={cn("mt-1.5 text-muted", TYPE.small)} data-testid="g1e-scope-check-table-total">
                {tableTotalText(group.questions, assetRows.length, groupRowNoun(group.action))}
              </p>
            </details>
          )}
        </div>
      </Card>
    </li>
  )
}
