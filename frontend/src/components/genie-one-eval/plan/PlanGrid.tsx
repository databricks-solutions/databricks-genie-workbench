import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react"
import { JobRunLink } from "../v2/benchmark/GenerateBand"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "../v2/shell/visual"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import {
  BriefProposalFailed,
  getGenieOneEvalScopeEstimate,
  getGenieOneEvalScopePlan,
  listGenieOneEvalQuestionSets,
  listGenieOneEvalScopeBenchmarks,
  proposeGenieOneEvalScopePlanFromBrief,
  saveGenieOneEvalScopePlan,
  startGenieOneEvalGenerate,
} from "@/lib/api"
import { AskingGroupPicker } from "@/components/genie-one-eval/AskingGroupPicker"
import { knownValue } from "@/lib/g1e-known"
import { confirmationLost, isForbidden, isNotFound, isUpstream } from "@/lib/genie-one-eval"
import { assetDisplayName } from "@/lib/genie-one-eval-display"
import {
  BRIEF_PLAN_TEXT,
  BRIEF_TOO_LONG_TEXT,
  DEFAULT_PLAN_TEXT,
  EMPTY_BRIEF_PLAN_TEXT,
  GENERATE_NOT_BUILT_TEXT,
  GENERATE_NO_RUN_ID_TEXT,
  GENERATION_STARTED_TEXT,
  NO_CELLS_TEXT,
  RESOLVE_FIRST_TEXT,
  SCOPES_NOT_BUILT_TEXT,
  SCOPE_NOT_FOUND_TEXT,
  WEAK_KEYS_BANNER_TEXT,
  modelCallTotal,
  overCapText,
  CARRIED_TEXT,
  DISCARD_TEXT,
  NOT_IN_LATEST_TEXT,
  planRecheckText,
  REAPPLY_TEXT,
  UNSAVED_CHANGES_HEADING,
  adoptBriefPlan,
  adoptEstimate,
  adoptLoadedPlan,
  adoptSavedPlan,
  canGenerate,
  importedSetsOf,
  importedSetsToSend,
  isBriefTooLong,
  isGenerateStarted,
  routeErrorOf,
  same,
  scopeErrorText,
  showWeakKeysBanner,
  NO_READABLE_ASSETS_GENERATE_TEXT,
  noReadableAssetsText,
  unreadableAssetsOf,
} from "@/lib/genie-one-eval-scope"
import type { ImportedSets, Plan, PlanCell, Readiness, Resolution, SavePlanRequest, ScopeCostCap } from "@/types"
import { PendingHelp } from "../PendingHelp"
import { ScopeCheckPanel } from "../scope/ScopeCheckPanel"
import { OPEN_ACCESS_LABEL } from "../scope/scope-copy"
import { UpstreamError } from "../UpstreamError"
import { TermText } from "../v2/shell/Term"
import { ImportedSetPicker } from "./ImportedSetPicker"
import { PlanBrief } from "./PlanBrief"
import { PlanCoverage } from "./PlanCoverage"
import { PlanDisclosure } from "./PlanDisclosure"
import { EstimateDetails, PlanEstimate } from "./PlanEstimate"
import { ForecastBreakdown, PlanForecast } from "./PlanForecast"
import { PlanStale, UnsavedEditsList, type PlanRefusal } from "./PlanStale"
import { usePlanRun } from "./usePlanRun"
import {
  BRIEF_ERROR_TEXT,
  BRIEF_PROPOSING_TEXT,
  briefProposalFailureOf,
  ESTIMATE_ERROR_TEXT,
  GENERATE_ERROR_TEXT,
  NOT_PLANNED_HEADING,
  NOT_PLANNED_UNKNOWN_TEXT,
  NO_IMPORTED_SETS,
  PLAN_LOAD_ERROR_TEXT,
  PLAN_SAVE_ERROR_TEXT,
  UNSAVED_CHANGES_TEXT,
  GENERATING_NOW_TEXT,
  SEE_PROGRESS_TEXT,
  actionFailureOf,
  appliedText,
  rowOf,
  changedKeysOf,
  countsChangedText,
  coverageLineText,
  limitText,
  notPlannedCellText,
  notPlannedOf,
  notPlannedReasonText,
  parseCount,
  planSummaryText,
  planTotalOf,
  planVersionText,
  selectionOf,
  setAsideForecastOf,
  setAsideForecastText,
  reapplyEdits,
  textFailure,
  unreadAssetText,
  unsavedEditsOf,
  valuesUnreadText,
  withSplitTotal,
} from "./plan-view"
import type { ActionFailure, EstimateState, NotPlannedState, UnsavedEdit } from "./plan-view"
import { cn } from "@/lib/utils"
import { built, useLoad } from "../v2/results/useLoad"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

export { OTHER_ASSETS_TEXT, NOT_ITEMISED_TEXT } from "./PlanCoverage"
export const RUBRIC_PLACEHOLDER = "Add a rule, e.g. \"must state the fiscal period\""
export const BRIEF_PLACEHOLDER = "For example, more quarterly comparisons and fewer lookups"
/** The description proposed no change to the counts: said in place, nothing applied. */
export const PROPOSAL_SAME_TEXT = "The description proposes no change to the counts."
const NO_FORBIDDEN = () => {}
const RUBRIC_NOTE_TEXT = "checked on every answer by an AI judge"

/** "Expect about k set aside after generation", from the scope's last generation; nothing while it loads. */
function SetAsideForecastLine({ scopeId, planned, onForbidden }: { scopeId: string; planned: number; onForbidden: () => void }) {
  const [load] = useLoad(`plan-forecast:${scopeId}`, () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  if (load.status !== "ready") return null
  return (
    <p className="text-secondary" data-testid="g1e-plan-set-aside">
      <TermText>{setAsideForecastText(setAsideForecastOf(load.data, planned, scopeId))}</TermText>
    </p>
  )
}

export interface PlanGridProps {
  scopeId: string
  /** The wizard owns the validated scope and Back navigation. Neither is inferred from the plan. */
  scopeName?: string
  back?: ReactNode
  /** The shown scope's version: every plan and estimate reply must carry exactly it, including a save. */
  scopeVersion: number
  /** The plan_version that scope version was saved with (`Scope.plan`), or null: then `GET /plan` must be the unsaved default plan. */
  savedPlanVersion: number | null
  /** The scope's last saved plan_version on any version (`GET /scopes`), or null with none: a save must answer exactly this + 1. */
  lastPlanVersion: number | null
  /** The shown scope's readiness (the opened scope's, or the resolve reply's), or null. Feeds the weak-keys banner. */
  readiness: Readiness | null
  /** The shown scope's resolution, or null. A cell whose `asset_ref` isn't one of its assets is read-only. */
  resolution: Resolution | null
  /** The scope definition's `cost_cap`, for the over-cap line. */
  costCap: ScopeCostCap | null
  onForbidden: () => void
  /** **Resolve**: back to the scope step (409 `scope_not_resolved`). */
  onBackToScope: () => void
  /**
   * "Load the latest" from the stale state: the parent drops every held version, rereads the
   * scopes list, the scope and the plan, validates them as a first load, and mounts a fresh grid. The
   * user's unsaved changes go with it, to be shown and re-applied only by choice.
   */
  onLoadLatest: (unsaved: UnsavedEdit[]) => void
  /** A default plan isn't an edit. Include local text not yet applied or added. */
  onUnsavedChange?: (unsaved: boolean) => void
  /** A re-read can carry counts, but cannot safely merge a rule, description or import. */
  onConfirmReload?: (reload: () => void) => void
  /** Generation started: the wizard opens step 4 on Generating. */
  onGenerateStarted?: (attemptId: string) => void
  /** See progress follows the observed attempt, even if a newer one appears before Review opens. */
  onOpenGenerate?: (attemptId: string) => void
  /** Opens the Access step at its grant block, the one place the scope's grants are. */
  onOpenAccess?: () => void
  /** Unsaved changes kept from before a reload: listed with Re-apply and Discard, never sent on their own. */
  carriedEdits?: readonly UnsavedEdit[]
  /** D4 decision 6: Re-check runs the full resolve; the screen gets the unsaved edits to carry through it. */
  onRecheck?: (unsaved: UnsavedEdit[]) => void
  /** While the full resolve runs: the scope check shows its progress and Re-check is closed. */
  rechecking?: boolean
  /**
   * Walk W22: bumped by the screen once a Re-check's scope re-read is adopted. The grid reads its plan again in place,
   * the shown plan staying until the reply; unsaved edits are offered back (Re-apply or Discard), never dropped.
   */
  reread?: number
}

type LoadState =
  | { kind: "loading" }
  | { kind: "ready"; reread: number }
  /** The plan read was refused (P1-6): the stale state, with no grid. */
  | { kind: "stale" }
  | { kind: "forbidden" }
  | { kind: "not_built" }
  | { kind: "not_resolved" }
  /** api 1.17: a resolved asset's measures and dimensions couldn't be read; `text` names it. */
  | { kind: "semantics_missing"; text: string }
  | { kind: "not_found" }
  | { kind: "upstream" }
  | { kind: "error" }

type GenerateResult =
  | { kind: "started"; jobRunUrl: string | null }
  | { kind: "message"; text: string; testId: string }
  | { kind: "failure"; failure: ActionFailure }

type Busy = "save" | "brief" | "generate" | null

/** A proposal replaces counts, not the saved version's start history. Undo restores both together. */
interface AppliedChange {
  text: string
  changed: ReadonlySet<string>
  before: {
    cells: PlanCell[]
    edited: boolean
    appliedBrief: string | null
    generated: GenerateResult | null
    refusedOverCap: boolean
  }
}

function ActionMessage({ failure, fallback, testId, onBackToScope, onRetry }: {
  failure: ActionFailure | null
  fallback: string
  testId: string
  onBackToScope: () => void
  /** **Try again** on a 502, where sending again can help (the brief's failed gateway call, api 1.17). */
  onRetry?: () => void
}) {
  if (failure == null || failure.kind === "forbidden") return null
  if (failure.kind === "upstream") return <UpstreamError detail={fallback} onRetry={onRetry} testId={`${testId}-upstream`} />
  return (
    <div className="flex min-w-0 flex-wrap items-center gap-3" role="alert">
      <p id={testId} className="min-w-0 text-danger-foreground wrap-anywhere" data-testid={testId}>{failure.text}</p>
      {failure.resolve && (
        <Button variant="secondary" size="sm" onClick={onBackToScope} data-testid={`${testId}-resolve`}>Resolve</Button>
      )}
    </div>
  )
}

function NotPlannedNotice({ state }: { state: NotPlannedState }) {
  if (state.kind === "unknown") {
    return <p className="text-secondary" role="note" data-testid="g1e-plan-not-planned-unknown">{NOT_PLANNED_UNKNOWN_TEXT}</p>
  }
  if (state.kind !== "known" || !state.cells.length) return null
  const first = state.cells[0]
  return (
    <p className="text-secondary wrap-anywhere" role="note" data-testid="g1e-plan-skipped">
      {state.cells.length} {state.cells.length === 1 ? "combination" : "combinations"} left out.
      {" "}{assetDisplayName(first.asset_ref, "table")}: {notPlannedReasonText(first.code)} See Adjust coverage.
    </p>
  )
}

function NotPlannedList({ state }: { state: NotPlannedState }) {
  if (state.kind !== "known" || !state.cells.length) return null
  return (
    <section className="min-w-0 space-y-2" aria-labelledby="g1e-plan-not-planned-heading" data-testid="g1e-plan-not-planned">
      <h3 id="g1e-plan-not-planned-heading" className="font-medium text-primary" data-testid="g1e-plan-not-planned-heading">{NOT_PLANNED_HEADING}</h3>
      <ul className="min-w-0 space-y-2">
        {state.cells.map((cell, i) => (
          <li key={i} className="min-w-0 space-y-0.5 wrap-anywhere" data-testid="g1e-plan-not-planned-item">
            <p className="text-primary">{notPlannedCellText(cell)}</p>
            <p className={cn("text-muted", TYPE.small)}>{notPlannedReasonText(cell.code)}</p>
          </li>
        ))}
      </ul>
    </section>
  )
}

/** api 1.72: the assets the values read didn't read, by name, and why none has filtered questions. */
function ValuesUnreadLine({ text }: { text: string | null }) {
  if (text == null) return null
  return <p className="text-secondary wrap-anywhere" role="note" data-testid="g1e-plan-values-unread">{text}</p>
}

function planLabel(plan: Plan, edited: boolean): string {
  if (edited) return UNSAVED_CHANGES_TEXT
  if (plan.plan_version != null) return planVersionText(plan.plan_version)
  if (plan.source === "brief") return BRIEF_PLAN_TEXT
  if (plan.source === "default") return DEFAULT_PLAN_TEXT
  return UNSAVED_CHANGES_TEXT
}

const NARROW = "(max-width: 70rem)"

function highlights(failure: ActionFailure | null, cell: PlanCell) {
  return failure?.kind === "text" && ((failure.cellId != null && cell.cell_id === failure.cellId)
    || (failure.asset != null && cell.asset_ref === failure.asset))
}

/** The preview and all disclosures share one selection and the existing save → estimate → generate path. */
export function PlanGrid({
  scopeId, scopeName, back, scopeVersion, savedPlanVersion, lastPlanVersion: loadedLastPlanVersion, readiness, resolution, costCap, onForbidden, onBackToScope,
  onLoadLatest, onUnsavedChange, onConfirmReload, carriedEdits = [], onGenerateStarted, onOpenGenerate, onRecheck, rechecking = false, reread = 0, onOpenAccess,
}: PlanGridProps) {
  const [load, setLoad] = useState<LoadState>({ kind: "loading" })
  // The old grid stays visible while Re-check validates both the scope and the plan.
  const refreshing = rechecking || (load.kind === "ready" && load.reread !== reread)
  const [attempt, setAttempt] = useState(0)
  /** The shown plan as last loaded, planned or saved; its cells' counts are edited in `cells`. */
  const [plan, setPlan] = useState<Plan | null>(null)
  const [cells, setCells] = useState<PlanCell[]>([])
  /** Counts changed since the last load, brief or save. */
  const [edited, setEdited] = useState(false)
  /** A save advances the plan version only; the shown scope version stays pinned. */
  const scopeVersionNow = plan?.scope_version ?? scopeVersion
  const [lastPlanVersion, setLastPlanVersion] = useState<number | null>(loadedLastPlanVersion)
  /**
   * The stale state: a reply was refused, so Save, the brief and Generate stay closed. Nothing in
   * this grid clears it; only "Load the latest" does, by mounting a fresh grid on a validated reload.
   */
  const [refusal, setRefusal] = useState<PlanRefusal | null>(null)
  const stale = refusal !== null
  const [saveUnconfirmed, setSaveUnconfirmed] = useState(false)
  /** Changes kept from before the last reload, until the user re-applies or discards them. */
  const [carried, setCarried] = useState<readonly UnsavedEdit[]>(carriedEdits)
  const [notApplied, setNotApplied] = useState<readonly UnsavedEdit[]>([])
  const [estimate, setEstimate] = useState<EstimateState>({ kind: "idle" })
  const [busy, setBusy] = useState<Busy>(null)
  const [refusedOverCap, setRefusedOverCap] = useState(false)
  const [saveFailure, setSaveFailure] = useState<ActionFailure | null>(null)
  const [brief, setBrief] = useState("")
  const [briefFailure, setBriefFailure] = useState<ActionFailure | null>(null)
  /** The last Apply's outcome when it changed nothing. */
  const [briefNote, setBriefNote] = useState<string | null>(null)
  /** The last applied description, until another count edit: Undo puts back the plan it replaced. */
  const [applied, setApplied] = useState<AppliedChange | null>(null)
  /** The last applied description: the brief the next save records (it outlives Undo's snapshot, never Undo). */
  const [appliedBrief, setAppliedBrief] = useState<string | null>(null)
  const [generated, setGenerated] = useState<GenerateResult | null>(null)
  /** Generate saved the plan first: it starts once that saved plan's estimate says it may. */
  const [awaitingStart, setAwaitingStart] = useState(false)
  const [startInterrupted, setStartInterrupted] = useState(false)
  /** The last applied description's reply: the cells it leaves out, listed until the plan is shown or undone. */
  const [proposal, setProposal] = useState<{ notPlanned: Plan["not_planned"] } | null>(null)
  /** The plan's rubric items, edited with its counts and saved with them. */
  const [rubric, setRubric] = useState<string[]>([])
  const [ruleDraft, setRuleDraft] = useState("")
  /** The plan's imported sets (api 1.43), edited like the rubric and saved with the plan. */
  const [imported, setImported] = useState<ImportedSets>(NO_IMPORTED_SETS)
  const changedBrief = plan != null && brief !== (appliedBrief ?? plan.brief ?? "")
  const pendingBrief = changedBrief && brief.trim() !== "" && !briefNote
  const pendingRule = ruleDraft.trim() !== "" && !rubric.includes(ruleDraft.trim())
  const hasEdits = edited || carried.length > 0 || changedBrief || pendingRule
  useEffect(() => { onUnsavedChange?.(hasEdits) }, [onUnsavedChange, hasEdits])
  // Optional: a failed read shows as unread in the picker and blocks nothing else.
  const [questionSets] = useLoad("plan-question-sets", () => built(listGenieOneEvalQuestionSets()), NO_FORBIDDEN)
  const [showAllRows, setShowAllRows] = useState(false)
  const [selectedRow, setSelectedRow] = useState<string | null>(null)
  const coverageRef = useRef<HTMLDetailsElement>(null)
  const summaryRef = useRef<HTMLHeadingElement>(null)
  const [narrow, setNarrow] = useState(() => globalThis.matchMedia?.(NARROW).matches ?? false)
  useEffect(() => {
    const query = window.matchMedia?.(NARROW)
    if (!query) return
    const resize = () => setNarrow(query.matches)
    query.addEventListener("change", resize)
    return () => query.removeEventListener("change", resize)
  }, [])

  /** Bumped on every change to the shown plan, so a reply sent before it is known to be late. */
  const epoch = useRef(0)
  /** Only the newest estimate request may set the estimate. */
  const estimateRequest = useRef(0)
  /** Set from the press of a write until its reply, so each sends once. */
  const busyRef = useRef<Busy>(null)
  /** Set by Generate on an unsaved plan: the save's success starts the run. */
  const startAfterSave = useRef(false)
  /** Set when a chained Generate's save is adopted: the saved plan's estimate reply decides whether the run starts. */
  const startWhenEstimated = useRef<{ askingGroup: string | null } | null>(null)
  // A late save or estimate must never launch a job after navigating away.
  const active = useRef(true)
  useLayoutEffect(() => {
    active.current = true
    return () => {
      active.current = false
      estimateRequest.current += 1
      startWhenEstimated.current = null
      epoch.current += 1
    }
  }, [])

  const selection = useMemo(() => {
    const current = resolution?.scope_id === scopeId && resolution.scope_version === scopeVersion
    return selectionOf(cells, plan?.cells ?? [], current ? resolution : null)
  }, [cells, plan, resolution, scopeId, scopeVersion])

  const release = useCallback((operation: Busy) => {
    if (busyRef.current !== operation) return
    busyRef.current = null
    setBusy(null)
  }, [])

  // The latest onGenerateStarted, read when a start succeeds: the parent passes a fresh function each render.
  const onGenerateStartedRef = useRef(onGenerateStarted)
  useEffect(() => { onGenerateStartedRef.current = onGenerateStarted }, [onGenerateStarted])

  const cancelStart = useCallback(() => {
    startAfterSave.current = false
    startWhenEstimated.current = null
    setAwaitingStart(false)
  }, [])
  // A new draft also cancels a pending launch, without invalidating an estimate for unchanged saved counts.
  const interruptStart = () => {
    if (!startAfterSave.current && !startWhenEstimated.current) return
    cancelStart()
    setStartInterrupted(true)
  }
  const { status: run, beginStart, readLatestRun } = usePlanRun(scopeId, cancelStart)
  const runInFlight = run.kind === "active"
  const confirming = run.kind === "checking" || run.kind === "unconfirmed"

  /** The group the person checked when a generate is refused for its asking group (as the run start's picker). */
  const [askingGroup, setAskingGroup] = useState<string | null>(null)
  const [chooseGroup, setChooseGroup] = useState(false)
  const groupPending = chooseGroup && !askingGroup
  const changeGroup = (name: string | null) => {
    // A launch requested for a different group is no longer approved. The plan and its estimate are still valid.
    interruptStart()
    setAskingGroup(name)
  }
  /** Pass the checked group with the explicit start. Changing it must not trigger a plan read or reset edits. */
  const startPlan = useCallback((planScopeVersion: number, planVersion: number, group: string | null) => {
    busyRef.current = "generate"
    setBusy("generate")
    setGenerated(null)
    const sentEpoch = epoch.current
    const start = beginStart(planScopeVersion, planVersion)
    const started = group ? startGenieOneEvalGenerate(scopeId, planVersion, group) : startGenieOneEvalGenerate(scopeId, planVersion)
    started.then(
      (result) => {
        if (!active.current) return
        if (!result.built) setGenerated({ kind: "message", text: GENERATE_NOT_BUILT_TEXT, testId: "g1e-plan-generate-not-built" })
        else if (!isGenerateStarted(result.data) || !result.data.generate_run_id.trim()) {
          setGenerated({ kind: "message", text: GENERATE_NO_RUN_ID_TEXT, testId: "g1e-plan-generate-no-run-id" })
          readLatestRun({ ...start, accepted: true })
        } else {
          setGenerated({ kind: "started", jobRunUrl: result.data.job_run_url ?? null })
          // In the wizard, Review owns the next status read and checks the accepted attempt.
          // Only a standalone plan that stays mounted needs its own readback.
          if (onGenerateStartedRef.current) onGenerateStartedRef.current(result.data.generate_run_id)
          else readLatestRun()
        }
      },
      (err: unknown) => {
        if (!active.current) return
        const failure = actionFailureOf(err, GENERATE_ERROR_TEXT, "startGenerate")
        if (failure.kind === "forbidden") onForbidden()
        else if (confirmationLost(err)) readLatestRun({ ...start, accepted: false })
        else if (failure.kind === "text" && failure.code === "generate_running") readLatestRun()
        else if (failure.kind === "text" && (failure.code === "no_asking_group" || failure.code === "act_as_missing")) {
          setAskingGroup(null)
          setChooseGroup(true)
        }
        // Over the cap, Generate stays off for this plan until it changes.
        if (failure.kind === "text" && failure.code === "over_cost_cap" && epoch.current === sentEpoch) setRefusedOverCap(true)
        setGenerated({ kind: "failure", failure })
      },
    ).finally(() => release("generate"))
  }, [scopeId, onForbidden, release, beginStart, readLatestRun])

  const fetchEstimate = useCallback((saved: Plan) => {
    const { scope_version: planScopeVersion, plan_version: planVersion } = saved
    if (planVersion == null) return
    const request = ++estimateRequest.current
    setEstimate({ kind: "loading" })
    getGenieOneEvalScopeEstimate(scopeId, planVersion).then(
      (result) => {
        if (estimateRequest.current !== request) return
        if (!result.built) { cancelStart(); setEstimate({ kind: "not_built" }) }
        // Check the exact saved snapshot, including its targets, before displaying any estimate or starting.
        else if (!adoptEstimate(result.data, saved)) {
          setRefusal(startWhenEstimated.current ? "estimate-before-start" : "estimate")
          cancelStart()
          setEstimate({ kind: "idle" })
        } else {
          setEstimate({ kind: "ready", estimate: result.data })
          const requested = startWhenEstimated.current
          if (requested) {
            // The estimate allows the run unless it's over the cap (then the banner says why) or the plan has no questions.
            cancelStart()
            if (canGenerate({ plan: saved, estimate: result.data, dirty: false, busy: false, refusedOverCap: false, started: false, rejected: false })) {
              startPlan(planScopeVersion, planVersion, requested.askingGroup)
            }
          }
        }
      },
      (err: unknown) => {
        if (estimateRequest.current !== request) return
        cancelStart()
        if (isForbidden(err)) onForbidden()
        const refused = routeErrorOf(err, "getScopeEstimate")
        setEstimate(refused != null ? { kind: "refused", text: scopeErrorText(refused, ESTIMATE_ERROR_TEXT) }
          : isNotFound(err) ? { kind: "not_found" } : isUpstream(err) ? { kind: "upstream" } : { kind: "error" })
      },
    )
  }, [scopeId, onForbidden, startPlan, cancelStart])

  /** Show `next` as the plan, unedited; a saved plan asks for its estimate, an unsaved one asks for none. */
  const showPlan = useCallback((next: Plan) => {
    epoch.current += 1
    setPlan(next)
    setCells(next.cells)
    setRubric(Array.isArray(next.rubric_items) ? next.rubric_items.filter((r) => typeof r === "string") : [])
    setImported(importedSetsOf(next.imported_sets))
    setApplied(null)
    setAppliedBrief(null)
    setProposal(null)
    setBriefNote(null)
    setEdited(false)
    setRefusedOverCap(false)
    setSaveFailure(null)
    setGenerated(null)
    if (next.plan_version != null) {
      fetchEstimate(next)
    } else {
      estimateRequest.current += 1
      setEstimate({ kind: "idle" })
    }
  }, [fetchEstimate])

  // Walk W22: a re-read and a refused reply both keep the latest changes, including any not yet re-applied.
  const pendingEdits = useMemo(() => {
    if (!edited) return carried
    const byId = new Map(carried.map((edit) => [edit.cellId, edit]))
    for (const edit of unsavedEditsOf(plan, cells)) byId.set(edit.cellId, edit)
    return [...byId.values()]
  }, [plan, cells, edited, carried])
  const pendingEditsRef = useRef(pendingEdits)
  useEffect(() => { pendingEditsRef.current = pendingEdits }, [pendingEdits])

  // Try again bumps `attempt`, Re-check bumps `reread`; state is set only in the promise callbacks.
  useEffect(() => {
    let live = true
    getGenieOneEvalScopePlan(scopeId).then(
      (result) => {
        if (!live) return
        if (!result.built) { setLoad({ kind: "not_built" }); return }
        // Not exactly this scope version's plan (or its default): nothing of it shows, and the screen is stale (R-07).
        if (!adoptLoadedPlan(result.data, scopeId, scopeVersion, savedPlanVersion)) { setLoad({ kind: "stale" }); return }
        if (planTotalOf(result.data.cells) == null) { setLoad({ kind: "error" }); return }
        // A re-read in place: the edits on the plan shown are kept, to re-apply or discard, as Load the latest keeps them.
        setCarried(pendingEditsRef.current)
        setLoad({ kind: "ready", reread })
        setLastPlanVersion(loadedLastPlanVersion)
        setBrief(typeof result.data.brief === "string" ? result.data.brief : "")
        setBriefFailure(null)
        showPlan(result.data)
      },
      (err: unknown) => {
        if (!live) return
        if (isForbidden(err)) { onForbidden(); setLoad({ kind: "forbidden" }); return }
        // Only the codes api 1.17 documents for this route's 409 (the allow-list); any other is the generic error.
        const read = routeErrorOf(err, "getScopePlan")
        if (read?.code === "scope_not_resolved") setLoad({ kind: "not_resolved" })
        else if (read?.code === "semantics_missing") {
          // api 1.55's copy names the asset by its last part, never its path.
          setLoad({ kind: "semantics_missing", text: read.asset ? unreadAssetText(read.asset) : scopeErrorText(read, PLAN_LOAD_ERROR_TEXT) })
        } else if (isNotFound(err)) setLoad({ kind: "not_found" })
        else if (isUpstream(err)) setLoad({ kind: "upstream" })
        else setLoad({ kind: "error" })
      },
    )
    return () => { live = false }
  }, [scopeId, scopeVersion, savedPlanVersion, loadedLastPlanVersion, attempt, reread, onForbidden, showPlan])

  const retryLoad = () => {
    setLoad({ kind: "loading" })
    setAttempt((n) => n + 1)
  }

  /** A refused reply: drop any estimate and go stale. Nothing is re-sent; only "Load the latest" leaves. */
  const refuse = () => {
    cancelStart()
    estimateRequest.current += 1
    setEstimate({ kind: "idle" })
    setRefusal("plan")
  }

  const reloadPlan = (reload: (edits: UnsavedEdit[]) => void) => {
    const proceed = () => reload([...pendingEditsRef.current])
    if (onConfirmReload && plan && (pendingRule || changedBrief || appliedBrief != null
      || !same(rubric, plan.rubric_items) || !same(imported, importedSetsOf(plan.imported_sets)))) {
      onConfirmReload(proceed)
    } else proceed()
  }
  const loadLatest = () => reloadPlan(onLoadLatest)

  /**
   * The plan changed (a count, a rubric rule, an imported set, an applied description, Undo, re-applied edits): an
   * estimate still in flight is for the plan before it, so it's dropped, and a chained start waiting on that estimate
   * is cancelled with it. End Undo on any other edit; start messages and refusals belong to the old plan.
   */
  const planChanged = () => {
    epoch.current += 1
    if (estimate.kind === "loading") {
      estimateRequest.current += 1
      setEstimate({ kind: "idle" })
    }
    interruptStart()
    setApplied(null)
    setRefusedOverCap(false)
    setGenerated(null)
  }

  /** The user's choice: put the kept changes on the latest plan as unsaved edits. Nothing is sent. */
  const reapply = () => {
    const { cells: next, skipped } = reapplyEdits(cells, carried, selection.resolvedRefs)
    planChanged()
    setAppliedBrief(null)
    setCells(next)
    setEdited(edited || unsavedEditsOf(plan, next).length > 0)
    setNotApplied(skipped)
    setCarried([])
  }

  /** A slot's or an Also kind's total typed: split across its cells (splitCount), through the one plan-changed step. */
  const editCells = (indexes: number[], text: string) => {
    const total = parseCount(text)
    if (total == null || stale || refreshing) return
    const next = withSplitTotal(cells, indexes, total)
    if (planTotalOf(next) == null) return
    planChanged()
    setCells(next)
    setEdited(true)
  }

  /** A rubric or imported-set change is an unsaved change like a count: the estimate in flight is for the plan before it. */
  const editPlanExtras = (apply: () => void) => {
    planChanged()
    apply()
    setEdited(true)
  }
  const editRubric = (next: string[]) => editPlanExtras(() => setRubric(next))
  const editImported = (next: ImportedSets) => editPlanExtras(() => setImported(next))
  const addRule = () => {
    const rule = ruleDraft.trim()
    if (rule === "" || rubric.includes(rule)) return
    editRubric([...rubric, rule])
    setRuleDraft("")
  }

  const save = () => {
    if (plan == null || cells.length === 0 || busyRef.current || stale) return
    busyRef.current = "save"
    setBusy("save")
    setSaveFailure(null)
    const sentEpoch = epoch.current
    const body: SavePlanRequest = {
      source: !edited ? plan.source : applied != null ? "brief" : "edited",
      brief: appliedBrief ?? plan.brief,
      cells,
      rubric_items: rubric,
      imported_sets: importedSetsToSend(imported),
    }
    // The one allowed advance: the next plan version, on this same scope version.
    const expected = { scopeId, scopeVersion: scopeVersionNow, planVersion: (lastPlanVersion ?? 0) + 1, request: body }
    saveGenieOneEvalScopePlan(scopeId, body).then(
      (result) => {
        if (!active.current) return
        if (!result.built) setSaveFailure(textFailure(SCOPES_NOT_BUILT_TEXT))
        // Anything but exactly the plan sent, stored as exactly the next versions, is refused whole (R-09).
        else if (!adoptSavedPlan(result.data, expected)) {
          setSaveFailure(textFailure(PLAN_SAVE_ERROR_TEXT))
          refuse()
        } else {
          const saved = result.data
          setLastPlanVersion(saved.plan_version)
          const sameEpoch = epoch.current === sentEpoch
          if (sameEpoch) showPlan(saved)
          // Edits made while the save was in flight stay unsaved: the saved plan is the base, the grid keeps them.
          else setPlan(saved)
          // The chained start waits for the saved plan's estimate (fetchEstimate, which showPlan asked for).
          if (startAfterSave.current && sameEpoch) {
            startWhenEstimated.current = { askingGroup }
            setAwaitingStart(true)
          }
        }
      },
      async (err: unknown) => {
        if (!active.current) return
        const failure = actionFailureOf(err, PLAN_SAVE_ERROR_TEXT, "saveScopePlan")
        if (failure.kind === "forbidden") return onForbidden()
        if (confirmationLost(err)) {
          // A read cannot authorize a job. Keep edits for a deliberate retry only if
          // the validated original version is still current. Otherwise load afresh.
          cancelStart()
          setSaveUnconfirmed(true)
          try {
            const latest = await getGenieOneEvalScopePlan(scopeId)
            if (!active.current) return
            if (!latest.built || !adoptLoadedPlan(latest.data, scopeId, scopeVersionNow, plan.plan_version)
              || planTotalOf(latest.data.cells) == null) return refuse()
          } catch (error) {
            if (!active.current) return
            if (isForbidden(error)) onForbidden()
            return refuse()
          }
          setSaveUnconfirmed(false)
        }
        setSaveFailure(failure)
        const invalid = cells.find((cell) => highlights(failure, cell))
        if (invalid) {
          setShowAllRows(true)
          setSelectedRow(rowOf(invalid))
          if (coverageRef.current) coverageRef.current.open = true
        }
      },
    ).finally(() => {
      startAfterSave.current = false
      release("save")
    })
  }

  /** Apply's reply: the change lands as unsaved counts, highlighted, with Undo; a change to nothing is said in place. */
  const applyChange = (next: Plan, text: string) => {
    const proposed = next.cells
    const changed = changedKeysOf(cells, proposed)
    setBriefFailure(null)
    setProposal({ notPlanned: next.not_planned })
    if (changed.size === 0) {
      setApplied(null)
      setBriefNote(PROPOSAL_SAME_TEXT)
      return
    }
    planChanged()
    setBriefNote(null)
    setApplied({ text, changed, before: { cells, edited, appliedBrief, generated, refusedOverCap } })
    setAppliedBrief(text)
    setCells(proposed)
    setEdited(true)
  }

  /** Undo: the plan as it was before the applied description (its counts and whether they were unsaved). */
  const undo = () => {
    if (applied == null) return
    const before = applied.before
    planChanged()
    setAppliedBrief(before.appliedBrief)
    setCells(before.cells)
    setProposal(null)
    if (busyRef.current === "save") {
      // The save already sent the proposed counts. These edits aren't part of that write.
      setEdited(true)
      return
    }
    setEdited(before.edited)
    setGenerated(before.generated)
    setRefusedOverCap(before.refusedOverCap)
    // An edit during the original GET discarded its result. Undo may need a fresh read, never a write.
    if (!before.edited && plan?.plan_version != null && (estimate.kind === "idle" || estimate.kind === "loading")) {
      fetchEstimate(plan)
    }
  }

  const planFromBrief = () => {
    if (busyRef.current || refreshing || awaitingStart || brief.trim() === "" || stale) return
    busyRef.current = "brief"
    setBusy("brief")
    setBriefFailure(null)
    setBriefNote(null)
    const sentEpoch = epoch.current
    const sentBrief = brief
    proposeGenieOneEvalScopePlanFromBrief(scopeId, sentBrief).then(
      (result) => {
        // The plan was edited or replaced since: this reply is late (R-08).
        if (epoch.current !== sentEpoch) return
        if (!result.built) setBriefFailure(textFailure(SCOPES_NOT_BUILT_TEXT))
        // Not exactly an unsaved plan of this brief on the scope version shown: refused (R-08).
        else if (!adoptBriefPlan(result.data, scopeId, scopeVersionNow, sentBrief) || planTotalOf(result.data.cells) == null) {
          setBriefFailure(textFailure(BRIEF_ERROR_TEXT))
          refuse()
        } else if (result.data.cells.length === 0) setBriefFailure(textFailure(EMPTY_BRIEF_PLAN_TEXT))
        else applyChange(result.data, sentBrief)
      },
      (err: unknown) => {
        if (epoch.current !== sentEpoch) return
        // api 1.212: the background proposal ended without a plan; its code says why.
        if (err instanceof BriefProposalFailed) {
          setBriefFailure(briefProposalFailureOf(err.code, err.failure))
          return
        }
        // Length copy only on verified evidence; any other 422 is the generic failure.
        if (isBriefTooLong(err)) {
          setBriefFailure(textFailure(BRIEF_TOO_LONG_TEXT))
          return
        }
        const failure = actionFailureOf(err, BRIEF_ERROR_TEXT, "planFromBrief")
        if (failure.kind === "forbidden") onForbidden()
        setBriefFailure(failure)
      },
    ).finally(() => release("brief"))
  }

  // follow-up (api 1.153): a plan a resolve changed under is checked again by saving it, which validates it
  // against the stored resolution, so Generate saves it first, as it does an edited plan.
  const needsRecheck = plan?.needs_recheck === true
  const unsaved = plan == null || edited || plan.plan_version == null || needsRecheck
  // Never show the saved estimate beside different counts or overrides. Undo can restore it with the same saved plan.
  const currentEstimate: EstimateState = unsaved || stale || refreshing || refusedOverCap ? { kind: "idle" } : estimate
  const readyEstimate = currentEstimate.kind === "ready" ? currentEstimate.estimate : null
  const gateOpen = canGenerate({
    plan,
    estimate: readyEstimate,
    dirty: unsaved,
    busy: busy != null || estimate.kind === "loading",
    rejected: stale,
    refusedOverCap,
    // A 202, with or without a run id, may have started a job: never a second one for this version.
    started: generated?.kind === "started" || (generated?.kind === "message" && generated.testId === "g1e-plan-generate-no-run-id"),
  })
  /** An unsaved plan can start once it's saved: the save's estimate then decides (over the cap, nothing starts). */
  const canStartAfterSave = cells.length > 0 && !stale && !refusedOverCap && busy == null && !awaitingStart
    && generated?.kind !== "started"

  /**
   * **Generate questions**: a saved, unchanged plan starts; otherwise the plan is saved first and
   * the run starts from the saved version once its estimate allows it.
   */
  const generate = () => {
    if (busyRef.current || refreshing || awaitingStart || plan == null || runInFlight || confirming || groupPending) return
    setStartInterrupted(false)
    if (unsaved) {
      if (!canStartAfterSave) return
      startAfterSave.current = true
      save()
      return
    }
    if (!gateOpen || plan.plan_version == null) return
    startPlan(plan.scope_version, plan.plan_version, askingGroup)
  }

  const retryEstimate = () => {
    if (plan != null && !edited && !stale) fetchEstimate(plan)
  }

  const withBack = (content: ReactNode) => <>{content}{back}</>

  if (load.kind === "loading") {
    return withBack(
      <Card className="space-y-3 p-4" data-testid="g1e-plan-loading">
        <Skeleton className="h-6 w-40" />
        <Skeleton className="h-8 w-full" />
        <Skeleton className="h-8 w-full" />
        <Skeleton className="h-8 w-full" />
      </Card>
    )
  }
  if (load.kind === "forbidden") return null
  if (load.kind === "not_built") {
    return withBack(<Card className="p-4"><p className="text-secondary" data-testid="g1e-plan-not-built">{SCOPES_NOT_BUILT_TEXT}</p></Card>)
  }
  if (load.kind === "not_found") {
    return withBack(<Card className="p-4"><p className="text-secondary" data-testid="g1e-plan-not-found">{SCOPE_NOT_FOUND_TEXT}</p></Card>)
  }
  if (load.kind === "not_resolved") {
    return withBack(
      <Card className="flex flex-wrap items-center gap-3 p-4" data-testid="g1e-plan-not-resolved">
        <p className="text-secondary">{RESOLVE_FIRST_TEXT}</p>
        <Button variant="secondary" size="sm" onClick={onBackToScope} data-testid="g1e-plan-resolve">Resolve</Button>
      </Card>
    )
  }
  if (load.kind === "stale") {
    // A refused plan read: no grid, and "Load the latest" is the only action. Kept changes go along.
    return withBack(<Card className="p-4"><PlanStale edits={pendingEdits} onLoadLatest={loadLatest} /></Card>)
  }
  if (load.kind === "semantics_missing") {
    return withBack(
      <div className={cn("flex min-w-0 flex-wrap items-center gap-3 border border-warning bg-warning/5 p-3", RADIUS.control)} role="alert" data-testid="g1e-plan-semantics-missing">
        <span aria-hidden>⚠</span>
        <p className="min-w-0 flex-1 text-primary wrap-anywhere" data-testid="g1e-plan-semantics-missing-text">{load.text}</p>
        <Button variant="link" size="sm" className="h-auto px-0" onClick={onBackToScope} data-testid="g1e-plan-semantics-missing-resolve">Resolve the scope again</Button>
      </div>
    )
  }
  if (load.kind === "upstream") {
    return withBack(<UpstreamError detail={PLAN_LOAD_ERROR_TEXT} onRetry={retryLoad} testId="g1e-plan-upstream" />)
  }
  if (load.kind === "error" || plan == null) {
    return withBack(
      <Card className="flex flex-wrap items-center gap-3 p-4" role="alert" data-testid="g1e-plan-error">
        <p className="text-danger-foreground">{PLAN_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" onClick={retryLoad} data-testid="g1e-plan-retry">Try again</Button>
      </Card>
    )
  }

  const generateResult = () => {
    if (generated == null) return null
    if (generated.kind === "started") {
      return (
        <div className="min-w-0 text-primary wrap-anywhere" role="status" data-testid="g1e-plan-generate-started">
          <p>{GENERATION_STARTED_TEXT}</p>
          <p className="text-secondary"><JobRunLink url={generated.jobRunUrl} testId="g1e-plan-generate-job-run" /></p>
        </div>
      )
    }
    if (generated.kind === "message") {
      return <p className="min-w-0 text-secondary wrap-anywhere" role="status" data-testid={generated.testId}>{generated.text}</p>
    }
    if (confirming || runInFlight || run.kind === "ended") return null
    return <ActionMessage failure={generated.failure} fallback={GENERATE_ERROR_TEXT} testId="g1e-plan-generate-error" onBackToScope={onBackToScope} />
  }

  const phase = busy === "save" ? (saveUnconfirmed ? "Checking save…" : "Saving…")
    : awaitingStart ? "Updating estimate…" : busy === "generate" ? "Starting…" : null
  const coverageLine = coverageLineText(selection.coverage)
  const coverageNote = [
    ...(selection.changed > 0 ? [countsChangedText(selection.changed)] : []),
    ...selection.also.filter((kind) => kind.total > 0).map((kind) => `${kind.total} ${kind.label}`),
  ].join(" · ")
  const notPlanned = notPlannedOf(proposal == null ? plan : { ...plan, plan_version: null, not_planned: proposal.notPlanned })
  const generateBlocked = refreshing || cells.length === 0 || runInFlight || confirming || groupPending || (unsaved ? !canStartAfterSave : !gateOpen)
  // Edits can interrupt the save/estimate chain, but the final POST is already on its way.
  const editsLocked = stale || refreshing || busy === "generate"
  const hasHandoff = cells.some((cell) => cell.route_type === "agent_handoff" && cell.target_count > 0)

  // item 5: the app can read none of the scope's assets, so nothing can be planned; that leads, in plain words.
  const unreadable = unreadableAssetsOf(readiness)
  return (
    <>
      {unreadable != null && (
        <div className={cn("flex min-w-0 flex-wrap items-center gap-3 border border-warning bg-warning/5 p-3 text-primary", RADIUS.control)}
          role="note" data-testid="g1e-plan-unreadable">
          <p className="min-w-0 flex-1 wrap-anywhere">{noReadableAssetsText(unreadable)}</p>
          {onOpenAccess && (
            <Button variant="secondary" size="sm" onClick={onOpenAccess} data-testid="g1e-plan-open-access">{OPEN_ACCESS_LABEL}</Button>
          )}
        </div>
      )}
      {/* AC-WI-M3G-25.5 and the approved Plan mock (D4, 2026-12-02 lead decision): the Scope check sits at page level above the grid's card, in its own card. */}
      {readiness?.scope_check != null && (
        <ScopeCheckPanel
          check={readiness.scope_check}
          resolution={resolution}
          onRecheck={onRecheck ? () => reloadPlan(onRecheck) : undefined}
          rechecking={refreshing}
          recheckDisabled={busy != null || awaitingStart || stale || confirming}
          onBackToChoose={onBackToScope}
          planPlannerVersion={plan.planner_version}
          onOpenAccess={onOpenAccess}
        />
      )}
    <Card className="min-w-0 space-y-3 p-3 sm:p-4 [&_:focus]:scroll-mt-32" data-testid="g1e-plan">
      <div className="min-w-0 space-y-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className={TYPE.h2} tabIndex={-1} ref={summaryRef}>What will this benchmark test?</h2>
          <Badge variant={unsaved ? "warning" : "secondary"} data-testid="g1e-plan-label">{planLabel(plan, edited)}</Badge>
        </div>
        {cells.length > 0 && (
          <div className="flex min-w-0 flex-wrap gap-x-2 gap-y-1 wrap-anywhere" aria-live="polite" aria-atomic="true">
            <p className="font-medium text-primary tabular-nums" data-testid="g1e-plan-summary">
              {planSummaryText(plan.source, edited, selection.questions, selection.extras, scopeName)}
            </p>
            {coverageLine && <p className="text-secondary" data-testid="g1e-plan-coverage">{coverageLine}</p>}
          </div>
        )}
        <PlanForecast selection={selection} allShown={narrow || showAllRows} />
      </div>
      {unreadable == null && showWeakKeysBanner(readiness) && (
        <p className={cn("border border-warning bg-warning/5 p-3 text-primary", RADIUS.control)} role="note" data-testid="g1e-plan-banner">
          {WEAK_KEYS_BANNER_TEXT}
        </p>
      )}
      <NotPlannedNotice state={notPlanned} />
      <ValuesUnreadLine text={valuesUnreadText(plan.values_unread, (ref) => selection.kindOf.get(ref))} />
      {needsRecheck && (
        <p className={cn("border border-warning bg-warning/5 p-3 text-primary", RADIUS.control)} role="note" data-testid="g1e-plan-recheck">
          {planRecheckText(plan)}
        </p>
      )}

      {stale && <PlanStale edits={pendingEdits} onLoadLatest={loadLatest} unconfirmed={saveUnconfirmed} reason={refusal} />}

      {carried.length > 0 && !stale && (
        <div className={cn("min-w-0 space-y-2 border border-warning bg-warning/5 p-3", RADIUS.control)} role="note" data-testid="g1e-plan-carried">
          <p className="font-medium text-primary">{UNSAVED_CHANGES_HEADING}</p>
          <p className={cn("text-muted", TYPE.small)}>{CARRIED_TEXT}</p>
          <UnsavedEditsList edits={carried} testId="g1e-plan-carried-list" />
          <div className="flex flex-wrap gap-2">
            <Button variant="secondary" size="sm" onClick={reapply} disabled={busy != null || refreshing} data-testid="g1e-plan-reapply">{REAPPLY_TEXT}</Button>
            <Button variant="ghost" size="sm" onClick={() => setCarried([])} disabled={editsLocked} data-testid="g1e-plan-discard">{DISCARD_TEXT}</Button>
          </div>
        </div>
      )}
      {notApplied.length > 0 && (
        <div className="min-w-0 space-y-1" data-testid="g1e-plan-not-applied">
          <p className={cn("text-muted", TYPE.small)}>Not re-applied, {NOT_IN_LATEST_TEXT}:</p>
          <UnsavedEditsList edits={notApplied} testId="g1e-plan-not-applied-list" />
        </div>
      )}

      <div className="flex min-w-0 flex-wrap items-center justify-between gap-x-4 gap-y-2 border-y border-default bg-surface py-3"
        data-testid="g1e-plan-actions">
        <div className="min-w-0 flex-[1_1_24rem] space-y-1 wrap-anywhere">
          <div id="g1e-plan-estimate-status" className="space-y-1">
            {cells.length === 0 && <p className="text-secondary" data-testid="g1e-plan-empty">{NO_CELLS_TEXT}</p>}
            {refreshing && <p role="status" className="text-secondary">Re-checking the scope and plan…</p>}
            {unsaved && cells.length > 0 && !refreshing && !stale && (
              <p className="text-primary tabular-nums">
                {selection.questions} planned{selection.extras > 0 && ` + ${selection.extras} under Also`} · time and cost estimated after saving
              </p>
            )}
            <PlanEstimate state={currentEstimate} onRetry={retryEstimate} />
            {readyEstimate?.over_cap ? (
              <div className={cn("border border-danger bg-danger/5 p-2 text-primary", RADIUS.control)} role="alert" data-testid="g1e-plan-over-cap">
                <p>{overCapText(readyEstimate.asks, knownValue(modelCallTotal(readyEstimate)), costCap)}</p>
                <p className={cn("text-secondary", TYPE.small)}>Lower some counts, or raise the cap in Settings.</p>
              </div>
            ) : !refusedOverCap && cells.length > 0 && (
              <p className={cn("tabular-nums text-secondary", TYPE.small)} data-testid="g1e-plan-limits">{limitText(costCap, readyEstimate)}</p>
            )}
            {rubric.length > 0 && <p className={cn("text-secondary", TYPE.small)}>Each rule adds one AI call per answer to the run estimate.</p>}
            {askingGroup && <p className="text-primary" data-testid="g1e-plan-asking-group">Asking group: {askingGroup}</p>}
            {unreadable != null && cells.length === 0 && (
              <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-plan-generate-why">{NO_READABLE_ASSETS_GENERATE_TEXT}</p>
            )}
          </div>
          <div id="g1e-plan-action-help" className={cn("text-secondary", TYPE.small)}>
            {groupPending && <p>Check an asking group below before generating.</p>}
            {unsaved && !generateBlocked && (
              <span data-testid="g1e-plan-generate-label">{`Saves as plan v${(lastPlanVersion ?? 0) + 1}, checks the estimate and starts if within limits.`}</span>
            )}{" "}
            {!runInFlight && !confirming && cells.length > 0 && (
              <span>{hasHandoff
                ? "This creates the benchmark without running it. Generation may ask a Genie Agent as the asking group to check a hand-off."
                : "This creates the benchmark. It won’t ask Genie yet."}</span>
            )}
            {!runInFlight && !confirming && (pendingBrief || pendingRule) && (
              <p className="mt-1 font-medium text-primary" data-testid="g1e-plan-unapplied">
                {pendingBrief && "Choose Apply to include the change you described. "}
                {pendingRule && "Choose Add to include the rule you typed."}
              </p>
            )}
          </div>
        </div>
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {back}
          {(runInFlight || run.kind === "ended") && onOpenGenerate && (
            <Button variant="link" size="sm" className="px-1" onClick={() => onOpenGenerate(run.attemptId)} data-testid="g1e-plan-see-progress">{SEE_PROGRESS_TEXT}</Button>
          )}
          <span className="sr-only" role="status">{phase}</span>
          <Button
            onClick={generate}
            disabled={generateBlocked}
            aria-label={phase ? "Generate questions" : undefined}
            aria-busy={phase != null}
            aria-describedby={`g1e-plan-estimate-status g1e-plan-action-help g1e-plan-feedback${stale ? " g1e-plan-stale-text" : ""}`}
            title={cells.length === 0 ? (unreadable != null ? NO_READABLE_ASSETS_GENERATE_TEXT : NO_CELLS_TEXT) : undefined}
            data-testid="g1e-plan-generate"
          >
            {phase ?? (runInFlight ? GENERATING_NOW_TEXT : "Generate questions")}
          </Button>
        </div>
        <div id="g1e-plan-feedback" className="min-w-0 basis-full space-y-1 empty:hidden">
          {startInterrupted && !runInFlight && !stale && (
            <p role="status" data-testid="g1e-plan-start-interrupted">Generation won’t start automatically. Finish your changes, then choose Generate questions.</p>
          )}
          {phase && !startInterrupted && <PendingHelp>Keep this page open until the status is confirmed. No need to submit again.</PendingHelp>}
          <ActionMessage failure={saveFailure} fallback={PLAN_SAVE_ERROR_TEXT} testId="g1e-plan-save-error" onBackToScope={onBackToScope} />
          {generateResult()}
          {confirming && (
            <div role="status" className="flex flex-wrap items-center gap-2 text-primary" data-testid="g1e-plan-recover">
              {run.kind === "checking" ? "Checking status…" : (
                <>
                  <span>Generation may have started. Check its status before trying again.</span>
                  <Button variant="secondary" size="sm" onClick={() => readLatestRun(run.start)} data-testid="g1e-plan-check-status">Check status</Button>
                </>
              )}
            </div>
          )}
          {run.kind === "ended" && <p role="status">The latest generation for plan v{run.start.planVersion} has ended. Check its progress before starting another.</p>}
        </div>
      </div>
      {chooseGroup && (
        <fieldset className="min-w-0" disabled={busy === "generate"}>
          <AskingGroupPicker requireEligible defaultName={askingGroup ?? ""} onChecked={(check) => changeGroup(check.name)}
            onEdit={() => changeGroup(null)} onChecking={() => changeGroup(null)} />
        </fieldset>
      )}

      <PlanBrief
        brief={brief}
        onBriefChange={(text) => { interruptStart(); setBrief(text); setBriefNote(null) }}
        onApply={planFromBrief}
        busy={busy === "brief"}
        inputDisabled={busy === "generate"}
        disabled={busy != null || stale || refreshing || awaitingStart}
        placeholder={BRIEF_PLACEHOLDER}
        message={(
          <>
            {busy === "brief" && <p className="text-secondary" role="status" data-testid="g1e-plan-brief-proposing">{BRIEF_PROPOSING_TEXT}</p>}
            {briefNote != null && <p className="text-secondary" role="status" data-testid="g1e-plan-brief-note">{briefNote}</p>}
            <ActionMessage failure={briefFailure} fallback={BRIEF_ERROR_TEXT} testId="g1e-plan-brief-error" onBackToScope={onBackToScope} onRetry={planFromBrief} />
          </>
        )}
      />
      {applied != null && (
        <div className="flex flex-wrap items-center gap-2" role="status" data-testid="g1e-plan-undo">
          <span className="min-w-0 text-primary wrap-anywhere">{appliedText(applied.text, applied.changed.size)} · </span>
          <Button variant="link" size="sm" className="px-0" onClick={undo} disabled={editsLocked} data-testid="g1e-plan-undo-button">Undo</Button>
        </div>
      )}

      <div className="min-w-0">
        {(cells.length > 0 || (notPlanned.kind === "known" && notPlanned.cells.length > 0)) && (
          <PlanDisclosure id="g1e-plan-coverage-details" detailsRef={coverageRef} label="Adjust coverage" note={coverageNote || "Questions by asset and shape"}>
            {cells.length > 0 && (
              <PlanCoverage
                selection={selection}
                changed={applied?.changed}
                highlighted={(cell) => highlights(saveFailure, cell)}
                disabled={editsLocked}
                onEdit={editCells}
                onReturn={() => summaryRef.current?.focus()}
                showAll={showAllRows}
                onShowAll={() => setShowAllRows(true)}
                single={narrow}
                selectedRow={selectedRow}
                onSelectRow={setSelectedRow}
              />
            )}
            <NotPlannedList state={notPlanned} />
          </PlanDisclosure>
        )}
        <ImportedSetPicker
          sets={questionSets.status === "ready" && Array.isArray(questionSets.data) ? questionSets.data : null}
          loading={questionSets.status === "loading"}
          value={imported}
          onChange={editImported}
          onDraftChange={interruptStart}
          disabled={editsLocked || busy === "brief"}
        />
        <PlanDisclosure id="g1e-plan-rules-details" label="Answer rules" note={rubric.length ? `${rubric.length} ${rubric.length === 1 ? "rule" : "rules"}` : "Optional"}>
          <section className="min-w-0 space-y-2" aria-labelledby="g1e-plan-rubric-heading" data-testid="g1e-plan-rubric">
            <div className="flex flex-wrap items-baseline gap-2">
              <h3 id="g1e-plan-rubric-heading" className="font-medium text-primary"><TermText>Rubric (optional)</TermText></h3>
              <span className={cn("text-secondary", TYPE.small)}>{RUBRIC_NOTE_TEXT}</span>
            </div>
            {rubric.length > 0 && (
              <ul className="flex flex-wrap gap-2">
                {rubric.map((rule, i) => (
                  <li key={`${i}:${rule}`} className={cn("inline-flex min-w-0 items-center gap-1 border border-default bg-surface px-2 py-0.5 text-primary wrap-anywhere", RADIUS.round, TYPE.small)} data-testid="g1e-plan-rubric-item">
                    {rule}
                    <button type="button" className="size-7 shrink-0 text-muted hover:text-primary focus-visible:outline-accent"
                      aria-label={`Remove the rule: ${rule}`} onClick={() => editRubric(rubric.filter((_, j) => j !== i))}
                      disabled={editsLocked}>×</button>
                  </li>
                ))}
              </ul>
            )}
            <div className="flex flex-wrap items-center gap-2">
              <Input
                value={ruleDraft}
                onChange={(e) => { interruptStart(); setRuleDraft(e.target.value) }}
                onKeyDown={(e) => { if (e.key === "Enter") addRule() }}
                placeholder={RUBRIC_PLACEHOLDER}
                aria-label="A rubric rule"
                className="h-9 min-w-0 flex-[1_1_16rem]"
                disabled={editsLocked}
                data-testid="g1e-plan-rubric-input"
              />
              <Button variant="secondary" size="sm" onClick={addRule} disabled={editsLocked || ruleDraft.trim() === ""} data-testid="g1e-plan-rubric-add">Add</Button>
            </div>
          </section>
        </PlanDisclosure>
        <EstimateDetails state={currentEstimate}>
          <ForecastBreakdown selection={selection} />
          <SetAsideForecastLine scopeId={scopeId} planned={selection.questions + selection.extras} onForbidden={onForbidden} />
        </EstimateDetails>
      </div>
    </Card>
    </>
  )
}
