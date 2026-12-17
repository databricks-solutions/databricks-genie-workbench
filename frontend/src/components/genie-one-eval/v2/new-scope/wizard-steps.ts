/**
 * New scope's five steps (UX-v2-11; ux-spec Screen 2): each is a scope step in
 * the URL, so Back and a reload never lose work. Only Choose exists before the
 * scope is saved.
 */
import type { ScopeStep } from "@/lib/navigation"

export type WizardStep = Extract<ScopeStep, "scope" | "access" | "plan" | "review" | "run">

export const WIZARD_STEPS: readonly { step: WizardStep; name: string; title: string }[] = [
  { step: "scope", name: "Choose data", title: "Which data should Genie use?" },
  { step: "access", name: "Check access", title: "Check access" },
  { step: "plan", name: "Plan questions", title: "Plan questions" },
  { step: "review", name: "Review", title: "Review questions" },
  { step: "run", name: "Run", title: "Run this benchmark?" },
]

export const isWizardStep = (step: ScopeStep | undefined): step is WizardStep =>
  WIZARD_STEPS.some((s) => s.step === step)

export const indexOfStep = (step: WizardStep) => WIZARD_STEPS.findIndex((s) => s.step === step)

/**
 * UI-2b (Continue resumes at the step the person left off): the wizard step a saved scope not
 * generated yet resumes at, derived only from what the scope already holds (its GET /scopes row), never a stored
 * "last step". The facts are the ones the wizard already reads to open its steps (a plan opens Generate and Run):
 * - not resolved, or its scope check says Can't plan: Choose, where it's saved, resolved and fixed;
 * - resolved, no plan saved: Access, the first step after Choose. The Access step saves nothing, and that's by design,
 *   not a gap: Access is a live check of grants that can change since the person last saw it, so it has no "done"
 *   to record (no field is added for it), and resuming there checks again before the plan;
 * - a plan saved: Plan, where Generate starts (with its estimate);
 * - a generate going: Generate, where its progress shows.
 * A scope with a benchmark isn't a draft (its benchmark's page is where it goes). Every way into a draft reads this one
 * function: Benchmarks' Continue and an old scope link to a draft (BenchmarkPage, through A25's replace opener).
 */
export function resumeStepOf(row: {
  resolved: boolean
  plan_version: number | null
  scope_check?: { verdict: string } | null
  active?: { kind: string } | null
}): WizardStep {
  if (row.active?.kind === "generate") return "review"
  if (!row.resolved || row.scope_check?.verdict === "not_plannable") return "scope"
  if (row.plan_version == null) return "access"
  return "plan"
}
