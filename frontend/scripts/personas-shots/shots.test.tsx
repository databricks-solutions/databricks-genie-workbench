/**
 * The persona setup's render harness (see vitest.config.ts beside it). Each case renders one state of the
 * persona setup, on Setup → Personas or inside the scope wizard's Access step, with synthetic data, and writes its markup,
 * in both themes, to .out/<case>-<theme>.html for screenshots. Not a behaviour test: PersonaSetup.test.tsx holds those.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import path from "node:path"
import { act, type ReactElement } from "react"
import { createRoot } from "react-dom/client"
import { it, vi } from "vitest"
import type { PersonaSetupStatus } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "@/components/genie-one-eval/fixtures-m3"
import { PERSONA_SUGGESTIONS, SETUP_MISSING, persona, registry, suggestionsEmpty } from "@/components/genie-one-eval/personas/fixtures-personas"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PersonasSection } from "@/components/genie-one-eval/personas/PersonasSection"
import { AccessStep } from "@/components/genie-one-eval/v2/new-scope/AccessStep"

const OUT = path.resolve(__dirname, ".out")
const CSS = path.relative(OUT, path.resolve(__dirname, "../mockups/.dist-css/mockups.css"))

function page(title: string, markup: string, theme: "light" | "dark"): string {
  return `<!doctype html><html lang="en" class="${theme === "dark" ? "dark" : ""}"><head><meta charset="utf-8" />
<title>${title}</title><link rel="stylesheet" href="${CSS}" /></head>
<body class="bg-pattern"><div style="max-width: 60rem; margin: 0 auto; padding: 1.5rem;">${markup}</div></body></html>`
}

type Step = (host: HTMLElement) => void
const settle = async () => { for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }

async function shoot(name: string, element: ReactElement, steps: readonly Step[] = []) {
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  await act(async () => root.render(element))
  await settle()
  for (const step of steps) {
    await act(async () => step(host))
    await settle()
  }
  // A radio's live state is a property; the dump writes attributes, so the checked one is written as such.
  for (const input of host.querySelectorAll("input")) input.toggleAttribute("checked", input.checked)
  mkdirSync(OUT, { recursive: true })
  for (const theme of ["light", "dark"] as const) writeFileSync(path.join(OUT, `${name}-${theme}.html`), page(name, host.innerHTML, theme))
  await act(async () => root.unmount())
  host.remove()
}

const chooseSetup: Step = (host) => host.querySelector<HTMLElement>('[data-testid="g1e-personas-choice-setup"]')?.click()
const setupPage = () => <PersonasSection admin onForbidden={() => {}} />
// The step has no Setup and access trip, so no onOpenSetup.
const accessStep = () => (
  <AccessStep scopeId={SCOPE_ID} onForbidden={() => {}} onBack={() => {}} onContinue={() => {}}
    onOpenChoose={() => {}} onBackToBenchmarks={() => {}} />
)
const at = "2026-12-05T09:00:00Z"
const withSteps = (steps: PersonaSetupStatus["steps"], status: PersonaSetupStatus["status"] = "unknown"): PersonaSetupStatus =>
  ({ status, probed_at: at, steps })

it("writes the persona setup's states", async () => {
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
    scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: at, assets: [] } })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })

  // 1. No persona: the evaluation identity only, the default, a state of its own.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  await shoot("01-eval-only-default", setupPage())
  // 2. Set up personas chosen: the suggestions and Add a persona.
  await shoot("02-set-up-chosen", setupPage(), [chooseSetup])
  // 3. No suggestions: why, and how to add one by hand.
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: suggestionsEmpty("domains_unreadable") })
  await shoot("03-no-suggestions", setupPage(), [chooseSetup])
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  // The group found with its members unread, the grant checked, state not yet determined.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({
    persona_id: "commercial-analyst", name: "Commercial analyst", role_group: "commercial-analyst",
    setup: withSteps([
      { step: "group", status: "ok", sql: null, reason: "members_unread" },
      { step: "assume", status: "unknown", sql: null, reason: "not_checked_yet" },
      { step: "data_grant", status: "ok", sql: null },
    ]) })) })
  await shoot("04-walk-members-unread", setupPage())
  // 5. Every step to do: no group yet, the grant's SQL, Assume to grant.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  await shoot("05-all-steps-to-do", setupPage())
  // 6. Couldn't check, each with why: the group lookup refused, the grant lookup timed out.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({
    setup: withSteps([
      { step: "group", status: "unknown", sql: null, reason: "lookup_refused" },
      { step: "assume", status: "unknown", sql: null, reason: "not_checked_yet" },
      { step: "data_grant", status: "unknown", sql: null, reason: "lookup_timeout" },
    ]) })) })
  await shoot("06-couldnt-check-with-why", setupPage())
  // 7. Set up: every step in place.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({
    setup: withSteps([
      { step: "group", status: "ok", sql: null },
      { step: "assume", status: "ok", sql: null, checked_at: at },
      { step: "data_grant", status: "ok", sql: null },
    ], "ok") })) })
  await shoot("07-set-up", setupPage())
  // 8. Personas saved, the evaluation identity only chosen: they stay saved, unused.
  await shoot("08-eval-only-with-saved", setupPage(), [
    (host) => host.querySelector<HTMLElement>('[data-testid="g1e-personas-choice-eval-only"]')?.click()])
  // 9 and 10. Inside the scope wizard's Access step: the default, then Set up personas.
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  await shoot("09-access-step-default", accessStep())
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry({ ...persona(), setup: SETUP_MISSING }) })
  await shoot("10-access-step-personas", accessStep())
  // The step named by the access answer (an install with no evaluation secret scope asks as the app's service principal),
  // and the persona setup locked to the wizard's scope, with no trip to Setup and access: first the default, then
  // Set up personas with the suggestions and a saved persona's steps.
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
    scope_id: SCOPE_ID, scope_version: 2, identity: "not_yet_observed", checked_at: at, assets: [],
    evaluation_identity: { kind: "app_sp", display_name: "genie-workbench-example" } } })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  await shoot("11-access-step-locked-default", accessStep())
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry({ ...persona(), setup: SETUP_MISSING }) })
  await shoot("12-access-step-locked-personas", accessStep())
})
