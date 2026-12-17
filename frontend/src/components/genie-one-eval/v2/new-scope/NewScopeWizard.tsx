/**
 * New scope in v2 (UX-v2-11; ux-spec Screen 2): five steps, each a scope step
 * in the URL. Choose (by catalog, or by domain once one is listed: AC-WI-M3G-22.7), Access,
 * Plan (with the estimate and the cost cap before Generate),
 * Review (generation progress, then the optional review by pattern),
 * and Run. Choose, Plan andare the scope screens F-092 and F-093
 * built, inside the wizard.
 */
import { useCallback, useEffect, useImperativeHandle, useRef, useState } from "react"
import type { ReactNode, Ref } from "react"
import { Button } from "@/components/ui/button"
import type { ReviewSections } from "@/lib/genie-one-eval-review"
import type { ScopeStep } from "@/lib/navigation"
import { cn } from "@/lib/utils"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ScopePicker } from "../../scope/ScopePicker"
import type { TreeLens } from "../../scope/AssetPicker"
import { built, useLoad } from "../results/useLoad"
import { Card, PageHead } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { LENS_CATALOG_LABEL, LENS_DOMAIN_LABEL, LENS_DOMAIN_LATER_TEXT, OPEN_SETUP_LABEL } from "../../scope/scope-copy"
import { NO_DOMAINS_SETUP_TEXT } from "@/lib/genie-one-eval-scope"
import { GenerateStep } from "./GenerateStep"
import { RunStep } from "./RunStep"
import { StepPills } from "./StepPills"
import { PENDING_DECISION_TEXT, useLeaveWarning } from "./useLeaveWarning"
import { WIZARD_STEPS, indexOfStep } from "./wizard-steps"
import type { WizardStep } from "./wizard-steps"

/** Walk 3: View by's Domain, while the asset list hasn't said whether any domain is listed. */
export const LENS_DOMAINS_CHECKING_TEXT = "Checking whether this workspace lists any domains…"

/** A3 (pre-walk review 2): asked before Continue, Cancel or a step pill drops the Choose step's unsaved picks. */
export const UNSAVED_PICKS_TEXT = "Your picks aren't saved. Save them first, or leave without saving and lose them."
const UNSAVED_PLAN_TEXT = "Changes to this plan aren’t saved. If you leave, you’ll lose them."
const RELOAD_PLAN_TEXT = "Only changed question counts can be carried over. Reloading discards unsaved changes to the description, rules and imported sets."

export type WizardGuard = (leave: () => void) => void

export interface PlanWiring {
  onGenerateStarted: (attemptId?: string) => void
  onOpenGenerate: (attemptId: string) => void
  onOpenAccess: () => void
  onPlannedChange: (planned: boolean | null, hasBenchmark?: boolean) => void
  onUnsavedChange: (unsaved: boolean) => void
  onConfirmReload: (reload: () => void) => void
}

export interface NewScopeWizardProps {
  /** Let the page's breadcrumb, Chat and help use the same guard as the step buttons. */
  leaveGuard?: Ref<WizardGuard>
  /** Setup and access, for the Run step's Run benchmark. */
  access: GenieOneEvalAccess
  step: WizardStep
  /** Null until the scope is saved: only Choose before then. */
  scopeId: string | null
  /** Opening Review from a saved benchmark is different from following the latest job. */
  savedVersion?: number
  onForbidden: () => void
  onOpenStep: (scopeId: string, step: ScopeStep, version?: number) => void
  /** **Open it** on a scope that already exists. */
  onOpenScope: (scopeId: string) => void
  /** A new scope saved and resolved: its URL. */
  onCreated: (scopeId: string) => void
  /** Leaves the wizard for Benchmarks: Cancel, and each step's way back from a dead end. */
  onCancel: () => void
  onOpenSetup: () => void
  /** Open Questions for this version, or the latest saved benchmark when not in review. */
  onOpenQuestions?: (version?: number) => void
  /** A run the Run step started, or one of the scope's already going. */
  onOpenRun: (runId: string) => void
  /** The Plan step's grid, loaded with its scope by the page; onGenerateStarted opens step 4 on Generating; onOpenGenerate opens it on a run in flight. */
  renderPlan: (scopeId: string, wiring: PlanWiring) => ReactNode
  /**
   * whether the saved scope has a plan (its row's `plan`). False keeps Generate and Run from
   * opening from the pills until the plan's Generate starts; null or absent uses the active step's read.
   */
  planned?: boolean | null
}

/** a step after Plan, while the scope has no plan. */
export const NEEDS_PLAN_TEXT = "Opens once the plan is saved"

export function NewScopeWizard({ access, step, scopeId, savedVersion, onForbidden, onOpenStep, onOpenScope, onCreated, onCancel, onOpenSetup, onOpenRun, renderPlan, planned, onOpenQuestions, leaveGuard }: NewScopeWizardProps) {
  const at = scopeId == null ? 0 : indexOfStep(step)
  // Only the step that validated the scope can update its pills. Generate starting
  // counts immediately; a fresh validation supersedes it, including after Back.
  const [stepPlan, setStepPlan] = useState<{ step: WizardStep; planned: boolean | null; hasBenchmark?: boolean; generated?: boolean } | null>(null)
  const onPlannedChange = useCallback((value: boolean | null, hasBenchmark?: boolean) =>
    setStepPlan({ step, planned: value, hasBenchmark }), [step])
  const active = stepPlan?.step === step ? stepPlan : null
  const hasPlan = active?.generated || (planned ?? active?.planned) !== false
  /** Null until the Choose step's list answers; the lens note shows only when it answers that no domain is listed. */
  const [domains, setDomains] = useState<{ listed: boolean; unreadable: boolean } | null>(null)
  const onDomainsListed = useCallback((listed: boolean, unreadable: boolean) => setDomains({ listed, unreadable }), [])
  /**
   * View by. The human's OC-1: Choose opens on Domain once a domain is listed, else on
   * Catalog with the note saying why; a lens the person picks stays theirs.
   */
  const [chosenLens, setLens] = useState<TreeLens | null>(null)
  const lens: TreeLens = chosenLens ?? (domains?.listed === true ? "domain" : "catalog")
  const domainLens = lens === "domain" && domains?.listed === true
  const [started, setStarted] = useState<string>()
  const [creating, setCreating] = useState(false)
  const [saving, setSaving] = useState(false)
  // A direct visit to Run can lack a review. Once this wizard has tried to review a version,
  // Back to Plan must not turn an unconfirmed, incomplete or empty review into a launch.
  const [review, setReview] = useState<{ scopeId: string; sections: ReviewSections | null } | null>(null)
  const reviewed = review?.scopeId === scopeId ? review.sections : null
  const reviewPending = review?.scopeId === scopeId && !reviewed?.ready
  const onReviewSections = useCallback((sections: ReviewSections | null) =>
    setReview(scopeId ? { scopeId, sections } : null), [scopeId])
  const current = WIZARD_STEPS[at]
  // Load the access and persona editors only on entry. Keep the wizard mounted and
  // recoverable without a second Suspense reveal delay before the first access read.
  const [accessScreen, retryScreen] = useLoad(current.step === "access" ? "access-screen" : null,
    () => built(import("./AccessStep")), onForbidden)
  const reviewing = current.step === "review"
  const steps = reviewing && creating
    ? WIZARD_STEPS.map((s) => s.step === "review" ? { ...s, name: "Creating questions…" } : s)
    : WIZARD_STEPS
  // The Plan read already includes the last written version. A saved scope alone isn't a benchmark.
  const showQuestions = reviewing ? !creating && reviewed?.benchmarkVersion != null && reviewed.ready > 0
    : current.step !== "run" && (active?.hasBenchmark ?? (planned ?? active?.planned) === true)
  const lockedPill = (i: number) => {
    if (!hasPlan && i > indexOfStep("plan") && i > at) return NEEDS_PLAN_TEXT
    if (reviewing && saving) return "Confirm the review decision first"
    if (i === indexOfStep("run") && (reviewPending || (reviewing && !reviewed?.ready))) return "Review needs a ready question first"
    return null
  }
  // The steps own their drafts. Only protect changes made by the person, not a generated default.
  const [dirtyStep, setDirtyStep] = useState<WizardStep | null>(null)
  const [leaving, setLeaving] = useState<{ proceed: () => void; reload: boolean; asker: HTMLElement | null } | null>(null)
  const onUnsavedChange = useCallback((on: boolean) => {
    setDirtyStep(on ? current.step : null)
    if (!on) setLeaving(null)
  }, [current.step])
  const onReviewLock = useCallback((blocked: boolean) => {
    setSaving(blocked)
    if (!blocked) setLeaving(null)
  }, [])
  const pendingDecision = reviewing && saving
  const holdsUnsaved = current.step === dirtyStep || pendingDecision
  const unsavedText = pendingDecision ? PENDING_DECISION_TEXT
    : current.step === "plan" ? UNSAVED_PLAN_TEXT : UNSAVED_PICKS_TEXT
  // The prompt takes focus on Stay, and Stay (or Escape) gives it back to what asked.
  const stayButton = useRef<HTMLButtonElement>(null)
  const guard = useCallback((proceed: () => void, reload = false) => {
    if (!holdsUnsaved) return proceed()
    setLeaving({ proceed, reload, asker: document.activeElement instanceof HTMLElement ? document.activeElement : null })
  }, [holdsUnsaved])
  useImperativeHandle(leaveGuard, () => guard, [guard])
  useEffect(() => { if (leaving != null) stayButton.current?.focus() }, [leaving])
  const stay = () => {
    setLeaving(null)
    if (leaving?.asker?.isConnected) leaving.asker.focus()
  }
  useLeaveWarning(holdsUnsaved ? `${unsavedText} ${pendingDecision ? "Leave anyway?" : "Leave without saving?"}` : null)
  /** Only a direct jump to a section moves focus past the step heading. */
  const [accessTarget, setAccessTarget] = useState<"grants" | "personas" | null>(null)
  const go = (to: WizardStep) => {
    setAccessTarget(null)
    if (scopeId && to === "review" && !started && reviewed?.benchmarkVersion != null) {
      return guard(() => onOpenStep(scopeId, to, reviewed.benchmarkVersion))
    }
    if (scopeId != null) guard(() => onOpenStep(scopeId, to))
  }
  const openQuestions = (version?: number) => {
    if (onOpenQuestions) onOpenQuestions(version)
    else if (scopeId) onOpenStep(scopeId, "benchmark")
  }
  const startReview = (attemptId?: string) => {
    setStepPlan({ step, planned: true, generated: true })
    setStarted(attemptId)
    setReview(null)
    setCreating(true)
    if (scopeId != null) onOpenStep(scopeId, "review")
  }
  const libraryActions = scopeId && onOpenQuestions && (
    <div className="flex flex-wrap gap-1" data-testid="g1e-scope-library-links">
      <Button variant="ghost" size="sm" disabled={reviewing && saving} onClick={() => guard(() => onOpenStep(scopeId, "settings"))} data-testid="g1e-scope-open-settings">Settings</Button>
      {showQuestions && (
        <Button variant="ghost" size="sm" disabled={reviewing && saving}
          onClick={() => guard(() => openQuestions(reviewing ? reviewed?.benchmarkVersion : undefined))}
          data-testid="g1e-scope-open-benchmark">
          {reviewing && reviewed ? `View questions · v${reviewed.benchmarkVersion}` : active?.hasBenchmark ? "Open saved benchmark" : "Check for saved questions"}
        </Button>
      )}
    </div>
  )
  const back = at === 0
    ? <Button variant="secondary" onClick={() => guard(onCancel)} data-testid="g1e-wizard-cancel">Cancel</Button>
    : <Button variant="secondary" onClick={() => go(WIZARD_STEPS[at - 1].step)} data-testid="g1e-wizard-back">Back</Button>
  return (
    <div className="space-y-4" data-testid="g1e-wizard" data-step={current.step}>
      <PageHead
        title={<><span className={cn("font-medium text-secondary", TYPE.body)}>{`Step ${at + 1} of ${WIZARD_STEPS.length} · `}</span>{reviewing && creating ? "Creating questions…" : current.title}</>}
        titleTestId="g1e-wizard-title"
        actions={at === 0 || libraryActions ? <>{libraryActions}{at === 0 && back}</> : null}
      />
      <StepPills steps={steps} at={at} onOpen={scopeId == null ? undefined : (step) => go(step as WizardStep)} locked={lockedPill} />
      {leaving != null && holdsUnsaved && (
        <Card className="flex flex-wrap items-center gap-3 border-warning p-4" role="alertdialog" aria-labelledby="g1e-wizard-unsaved-text"
          onKeyDown={(event) => { if (event.key === "Escape") { event.preventDefault(); stay() } }} data-testid="g1e-wizard-unsaved">
          <p id="g1e-wizard-unsaved-text" className="min-w-0 flex-auto text-primary">{leaving.reload ? RELOAD_PLAN_TEXT : unsavedText}</p>
          <Button ref={stayButton} variant="secondary" size="sm" onClick={stay} data-testid="g1e-wizard-unsaved-stay">{pendingDecision ? "Stay in review" : current.step === "plan" ? "Keep editing" : "Stay and save"}</Button>
          <Button variant="ghost" size="sm" onClick={() => { setLeaving(null); leaving.proceed() }} data-testid="g1e-wizard-unsaved-leave">
            {pendingDecision ? "Leave anyway" : leaving.reload ? "Discard and reload" : "Leave without saving"}
          </Button>
        </Card>
      )}
      {current.step === "scope" && (
        <>
          <Lens
            // Walk 3: Domain is off until the domains are known, and says why while they're checked.
            note={domains == null ? LENS_DOMAINS_CHECKING_TEXT : domains.listed ? null : domains.unreadable ? LENS_DOMAIN_LATER_TEXT : NO_DOMAINS_SETUP_TEXT}
            lens={domainLens ? "domain" : "catalog"}
            domainsListed={domains?.listed === true}
            onLens={setLens}
            onOpenSetup={domains != null && !domains.listed && domains.unreadable ? () => guard(onOpenSetup) : undefined}
          />
          <ScopePicker
            lens={domainLens ? "domain" : "catalog"}
            key={scopeId ?? "(new)"}
            scopeId={scopeId}
            onForbidden={onForbidden}
            onOpenScope={onOpenScope}
            onOpenPlan={(id) => guard(() => onOpenStep(id, "access"))}
            onCreated={onCreated}
            onBackToBenchmarks={onCancel}
            planLabel="Continue"
            onDomainsListed={onDomainsListed}
            onPickerIntent={chosenLens == null ? setLens : undefined}
            onPlannedChange={onPlannedChange}
            onUnsavedChange={onUnsavedChange}
          />
        </>
      )}
      {current.step === "access" && scopeId != null && (accessScreen.status === "ready" ? (
        <accessScreen.data.AccessStep key={scopeId} scopeId={scopeId} onPlannedChange={onPlannedChange}
          focusAppGrants={accessTarget === "grants"} focusPersonas={accessTarget === "personas"}
          admin={access.config?.caller_is_admin} runAsMe={access.config?.run_grants_as_me === true} onForbidden={onForbidden}
          onBack={() => go("scope")} onContinue={() => go("plan")} onOpenChoose={() => go("scope")} onBackToBenchmarks={onCancel} />
      ) : accessScreen.status === "loading" ? (
        <p role="status" className="min-h-40 text-secondary">Opening access check…</p>
      ) : (
        <Card className="flex flex-wrap items-center gap-3 p-4">
          <p role="alert" data-testid="g1e-access-open-error">Couldn’t open Check access. If this continues, reload the page.</p>
          {back}
          <Button variant="secondary" onClick={retryScreen}>Try again</Button>
        </Card>
      ))}
      {current.step === "plan" && scopeId != null && (
        <>
          {renderPlan(scopeId, {
            onPlannedChange,
            onUnsavedChange,
            onConfirmReload: (reload) => guard(reload, true),
            onGenerateStarted: startReview,
            onOpenGenerate: (id) => guard(() => startReview(id)),
            // The plan's way to the grants opens Access at the app's grant block, the one place they show.
            onOpenAccess: () => guard(() => { setAccessTarget("grants"); onOpenStep(scopeId, "access") }),
          })}
          {/* The step's one Back, at the bottom (AC-WI-UX2-11.27). Generate is the plan's own action; there is no review shortcut (P10). */}
          <div className="flex justify-start">
            <Button variant="secondary" onClick={() => go("access")} data-testid="g1e-wizard-back">Back</Button>
          </div>
        </>
      )}
      {current.step === "review" && scopeId != null && (
        <GenerateStep
          key={`${scopeId}:${started ?? ""}:${savedVersion ?? ""}`}
          scopeId={scopeId}
          attemptId={savedVersion != null ? undefined : started}
          savedVersion={savedVersion}
          onExit={onCancel}
          onCreating={setCreating}
          onSaving={onReviewLock}
          onBack={() => go("plan")}
          onContinue={() => go("run")}
          onForbidden={onForbidden}
          onOpenBenchmark={openQuestions}
          reviewSections={reviewed}
          onReviewSections={onReviewSections}
        />
      )}
      {current.step === "run" && scopeId != null && (
        <>
          {reviewPending ? <Card role="alert">Go back to Review to confirm which questions are ready.</Card> : <RunStep
            access={access}
            scopeId={scopeId}
            reviewed={reviewed}
            onForbidden={onForbidden}
            onOpenBenchmark={openQuestions}
            onOpenRun={onOpenRun}
            onOpenSetup={onOpenSetup}
            onSaveWithoutRunning={onCancel}
            onOpenPlan={() => go("plan")}
            onOpenPersonas={() => guard(() => { setAccessTarget("personas"); onOpenStep(scopeId, "access") })}
            onBackToBenchmarks={onCancel}
          />}
          {/* One place for Back on every step after the first: the bottom (AC-WI-UX2-11.27, the mocks' one place). */}
          <div className="flex justify-start">
            <Button variant="secondary" onClick={() => go("review")} data-testid="g1e-wizard-back">Back</Button>
          </div>
        </>
      )}
    </div>
  )
}

/**
 * View by: Domain or Catalog. Domain is off while no domain is listed, and the note says why; once
 * one is, it opens the domain › sub-domain › asset tree.
 */
function Lens({ note, lens, domainsListed, onLens, onOpenSetup }: {
  note: string | null
  lens: TreeLens
  domainsListed: boolean
  onLens: (lens: TreeLens) => void
  /** Walk W19: where the unreadable note points, the grant's row in Setup and access. */
  onOpenSetup?: () => void
}) {
  const on = cn("bg-accent/10 px-3 py-2 font-semibold text-accent", TYPE.small)
  const off = cn("px-3 py-2 text-secondary hover:text-primary", TYPE.small)
  return (
    <div className="flex flex-wrap items-center gap-3" data-testid="g1e-wizard-lens">
      <span id="g1e-lens-label" className={TYPE.label}>View by</span>
      <div role="radiogroup" aria-labelledby="g1e-lens-label" className={cn("inline-flex min-w-0 border border-default bg-surface", RADIUS.control)}
        onKeyDown={(event) => {
          if (!domainsListed || !["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Home", "End"].includes(event.key)) return
          event.preventDefault()
          const selector = event.key === "Home" ? "button:first-child" : event.key === "End" ? "button:last-child" : '[aria-checked="false"]'
          const next = event.currentTarget.querySelector<HTMLButtonElement>(selector)
          next?.focus()
          next?.click()
        }}>
        <button type="button" role="radio" aria-checked={lens === "domain"} aria-disabled={!domainsListed || undefined} disabled={!domainsListed}
          tabIndex={lens === "domain" ? 0 : -1}
          className={cn(RADIUS.control, "focus-visible:outline-2 focus-visible:outline-accent", lens === "domain" ? on : domainsListed ? off : cn("px-3 py-2 text-muted", TYPE.small))}
          onClick={() => onLens("domain")} data-testid="g1e-lens-domain">{LENS_DOMAIN_LABEL}</button>
        <button type="button" role="radio" aria-checked={lens === "catalog"} tabIndex={lens === "catalog" ? 0 : -1}
          className={cn(RADIUS.control, "focus-visible:outline-2 focus-visible:outline-accent", lens === "catalog" ? on : off)}
          onClick={() => onLens("catalog")} data-testid="g1e-lens-catalog">{LENS_CATALOG_LABEL}</button>
      </div>
      {note && <span className={cn("text-muted", TYPE.small)} data-testid="g1e-lens-note">{note}</span>}
      {note && onOpenSetup && (
        <Button variant="link" size="sm" className="h-auto px-0" onClick={onOpenSetup} data-testid="g1e-lens-open-setup">{OPEN_SETUP_LABEL}</Button>
      )}
    </div>
  )
}
