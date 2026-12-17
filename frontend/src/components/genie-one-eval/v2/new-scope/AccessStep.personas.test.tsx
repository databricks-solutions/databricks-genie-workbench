// @vitest-environment jsdom
/**
 * Persona setup stays in the wizard. Opening suggestions doesn't select an identity:
 * runs already use every saved persona's group. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import { SCOPE_EXAMPLE, SCOPE_ID } from "../../fixtures-m3"
import { PERSONA_SUGGESTIONS, SETUP_SHARED, persona, registry } from "../../personas/fixtures-personas"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
    scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets: [] } })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = { onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenSetup: vi.fn(), onOpenChoose: vi.fn(), onBackToBenchmarks: vi.fn() }
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
async function show(admin = false) {
  await act(async () => root.render(<AccessStep scopeId={SCOPE_ID} admin={admin} {...handlers} />))
  for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}

it("sets personas up inside the step, with the same setup Setup uses, and never sends the person away for them", async () => {
  await show(true)
  const block = q("g1e-access-personas")!
  expect(block.querySelector('[data-testid="g1e-persona-setup"]')).not.toBeNull()
  expect(q("g1e-access-jump-personas")?.getAttribute("aria-controls")).toBe(block.id)
  await act(async () => q("g1e-access-jump-personas")!.click())
  expect(document.activeElement).toBe(block)
  expect(q("g1e-personas-choice-setup")?.textContent).toBe("Set up personas")
  expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1)
  expect(api.listGenieOneEvalScopePersonas).toHaveBeenCalledTimes(1)
  expect(api.listGenieOneEvalScopePersonas).toHaveBeenCalledWith(SCOPE_ID)
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
  expect(q("g1e-personas-choice-setup")?.getAttribute("aria-expanded")).toBe("false")
  expect(q("g1e-personas-add")).toBeNull()
  await act(async () => (block.querySelector('[data-testid="g1e-personas-choice-setup"]') as HTMLElement).click())
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  expect(q("g1e-personas-choice-setup")?.getAttribute("aria-expanded")).toBe("true")
  expect(api.listGenieOneEvalPersonaSuggestions).toHaveBeenCalledExactlyOnceWith(SCOPE_ID)
  expect(q("g1e-personas-add")).not.toBeNull()
  expect(block.querySelector('[data-testid="g1e-personas-suggestions"]')).not.toBeNull()  // here, not on Setup
  expect(handlers.onOpenSetup).not.toHaveBeenCalled()
})

it("states the effect of no personas once, with rights and a way to learn more but no fake identity switch", async () => {
  await show()
  const block = q("g1e-access-personas")!
  expect(q("g1e-access-read")!.compareDocumentPosition(block) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  expect(q("g1e-personas-eval-only-state")?.textContent).toBe("No personas saved. Runs use the asking group only.")
  expect(block.textContent).not.toContain("You can add")
  expect(q("g1e-access-identity")?.textContent).toContain("Saved personas run alongside your chosen group")
  expect(block.textContent).toContain("Only a workspace admin can edit personas.")
  expect(block.querySelector('input[type="radio"]')).toBeNull()
  expect(q("g1e-personas-why")).toBeNull()
  expect(q("g1e-personas-as-me")).toBeNull()
  expect(q("g1e-personas-suggestions")).toBeNull()
  expect(q("g1e-personas-choice-setup")?.textContent).toBe("About personas")
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
})

it("explains saved groups once, with membership, history and shared-role risk visible even when suggestions are closed", async () => {
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: SETUP_SHARED })) })
  await show()
  expect(q("g1e-access-personas-guide")).toBeNull()
  const block = q("g1e-access-personas")!
  expect(block.querySelectorAll('[data-testid="g1e-personas-why"]')).toHaveLength(1)
  const said = (text: string) => block.textContent!.split(text).length - 1
  expect(said("Each saved persona adds its account group to every run")).toBe(1)
  expect(said("You must be a member of each group.")).toBe(1)
  expect(said("The app needs Act as on each one.")).toBe(1)
  expect(q("g1e-personas-shared-finance")?.textContent).toContain("whole group's Genie One history")
  expect(q("g1e-personas-saved-finance")?.textContent).toContain(persona().role_group)
  expect(block.querySelector('input[type="radio"]')).toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
  await act(async () => q("g1e-personas-choice-setup")!.click())
  expect(q("g1e-personas-suggestions")).not.toBeNull()
  await act(async () => q("g1e-personas-choice-setup")!.click())
  expect(q("g1e-personas-suggestions")).toBeNull()
  expect(q("g1e-personas-shared-finance")).not.toBeNull()
  expect(block.textContent).not.toMatch(/comes later|asking group only|when a run picks|no personas/i)
  expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
})

it("shows a failed registry read and its retry before any optional action, without assuming the scope has no personas", async () => {
  api.listGenieOneEvalScopePersonas.mockRejectedValueOnce(new Error("upstream details"))
  await show(true)
  expect(q("g1e-personas-saved-error")?.textContent).toContain("Couldn't load the saved personas.")
  expect(q("g1e-personas-saved-error")?.getAttribute("role")).toBe("alert")
  expect(q("g1e-access-personas")?.textContent).not.toMatch(/No personas|asking group only|upstream details/)
  expect(q("g1e-personas-choice-setup")).toBeNull()
  expect(q("g1e-personas-add")).toBeNull()
  await act(async () => q("g1e-personas-saved-retry")!.click())
  expect(q("g1e-personas-eval-only-state")).not.toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
})
