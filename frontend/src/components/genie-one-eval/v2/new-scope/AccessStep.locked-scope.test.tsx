// @vitest-environment jsdom
/**
 * Lane M24, anote W2-2: "The scope in this screen should be locked to the scope that we
 * were working on, when going through the wizard. Ideally, the wizard for scoping should not even send users to
 * settings, but manage required permissioning for the scope within the wizard."
 *
 * The New scope wizard's Access step does the persona setup it needs itself, for the wizard's scope only: the one
 * persona setup (lane M22's PersonaSetup) in its fixed-scope mode, with the scope named and no picker, and no trip to
 * Setup and access. Suggesting and adding personas, their role groups, and each persona's check steps with the grant
 * commands to copy are all here. Setup and access keeps its Personas section, with its picker, for any scope later.
 * Behaviour only; synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "../../fixtures-m3"
import { GRANT_SQL, PERSONA_SUGGESTIONS, persona, registry } from "../../personas/fixtures-personas"

const OTHER_SCOPE = "fedcba9876543210fedcba9876543210"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"
import { PersonasSection } from "../../personas/PersonasSection"
import { lockedScopeText } from "../../personas/personas-copy"

let host: HTMLDivElement
let root: Root
const writeText = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
    scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-12-06T09:00:00Z", assets: [] } })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [
    SCOPE_SUMMARY_EXAMPLE, { ...SCOPE_SUMMARY_EXAMPLE, scope_id: OTHER_SCOPE }] })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  api.upsertGenieOneEvalScopePersona.mockResolvedValue({ built: true, data: persona() })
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
const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const click = async (id: string) => { await act(async () => q(id)!.click()); await settle() }
async function step(admin: boolean | "unknown" = true) {
  await act(async () => root.render(<AccessStep scopeId={SCOPE_ID} admin={admin === "unknown" ? undefined : admin} {...handlers} />))
  await settle()
}

describe("A7 someone who isn't an admin reads the wizard's personas, with no Add or Save (pre-walk review 2)", () => {
  it.each([[false], ["unknown" as const]])("A7 with admin %s: the saved personas show, Add and Save don't, and it says who can edit them", async (admin) => {
    await step(admin)
    expect(q("g1e-personas-saved-finance")?.textContent).toContain(persona().role_group)
    expect(q("g1e-personas-non-admin")?.textContent).toContain("Only a workspace admin can edit personas.")
    expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
    await click("g1e-personas-choice-setup")
    expect(q("g1e-personas-suggestion-role-group")).not.toBeNull()
    expect(q("g1e-personas-saved-finance")).not.toBeNull()
    expect(q("g1e-personas-add")).toBeNull()
    expect(q("g1e-personas-save-exec")).toBeNull()
    expect(q("g1e-personas-edit-finance")).toBeNull()
    expect(q("g1e-personas-non-admin")).not.toBeNull()
  })
})

describe("W2-2: the wizard's Access step sets up personas for its own scope, locked", () => {
  it("names the wizard's scope as fixed, with no scope picker", async () => {
    await step()
    const setup = q("g1e-access-personas")!.querySelector<HTMLElement>('[data-testid="g1e-persona-setup"]')!
    expect(setup.dataset.scopeLocked).toBe("true")
    expect(q("g1e-persona-setup-scope")?.textContent).toBe(lockedScopeText("Finance revenue"))
    expect(host.querySelector("select")).toBeNull()
    expect(q("g1e-personas-scope")).toBeNull()
    expect(api.listGenieOneEvalScopes).not.toHaveBeenCalled()
  })

  it("never sends the person to Setup and access", async () => {
    await step()
    expect(q("g1e-access-setup")).toBeNull()
    expect(host.textContent).not.toContain("Open Setup and access")
    for (const b of [...host.querySelectorAll<HTMLButtonElement>("button")]) await act(async () => b.click())
    await settle()
    expect(handlers.onOpenSetup).not.toHaveBeenCalled()
  })

  it("suggests personas with their role groups and saves one to the wizard's scope only", async () => {
    await step()
    expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
    expect(q("g1e-personas-choice-setup")?.textContent).toBe("Show suggestions")
    await click("g1e-personas-choice-setup")
    expect(q("g1e-personas-suggestion-role-group")?.textContent).toContain("genie-eval-finance-revenue-finance")
    await click("g1e-personas-save-exec")
    expect(api.upsertGenieOneEvalScopePersona).toHaveBeenCalledWith(SCOPE_ID, "exec", expect.objectContaining({
      role_group: "genie-eval-finance-revenue-exec" }))
    expect(api.listGenieOneEvalPersonaSuggestions).toHaveBeenCalledWith(SCOPE_ID)
    for (const call of [...api.listGenieOneEvalScopePersonas.mock.calls, ...api.upsertGenieOneEvalScopePersona.mock.calls]) {
      expect(call[0]).toBe(SCOPE_ID)
    }
  })

  it("adds a persona by hand to the wizard's scope", async () => {
    await step()
    await click("g1e-personas-add")
    const set = (id: string, value: string) => {
      const input = q(id) as HTMLInputElement
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value)
      input.dispatchEvent(new Event("input", { bubbles: true }))
    }
    await act(async () => { set("g1e-personas-form-name", "Controller"); set("g1e-personas-form-role-group", "genie-eval-finance-controller") })
    expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
    await click("g1e-personas-choice-setup")
    await click("g1e-personas-choice-setup")
    expect((q("g1e-personas-form-name") as HTMLInputElement).value).toBe("Controller")
    await click("g1e-personas-form-save")
    expect(api.upsertGenieOneEvalScopePersona).toHaveBeenCalledWith(SCOPE_ID, "controller", expect.objectContaining({
      name: "Controller", role_group: "genie-eval-finance-controller" }))
  })

  it("shows each persona's check steps in order, with the grant to copy, inside the step", async () => {
    await step()
    const saved = q("g1e-personas-saved-finance")!
    expect([...saved.querySelectorAll<HTMLElement>('[data-testid="g1e-personas-step"]')].map((s) => s.dataset.step))
      .toEqual(["group", "data_grant", "assume"])
    expect(q("g1e-personas-sql-finance-data_grant")?.textContent).toContain(GRANT_SQL.split("\n")[0])
    expect(q("g1e-personas-never-run-finance")?.textContent).toContain("every group member")
    expect(q("g1e-personas-never-run-finance")!.classList).toContain("text-warning-foreground")
    expect(q("g1e-personas-never-run-finance")!.compareDocumentPosition(q("g1e-personas-sql-finance-data_grant")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    await click("g1e-personas-check-again-finance")
    expect(api.listGenieOneEvalScopePersonas).toHaveBeenLastCalledWith(SCOPE_ID)
    expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
  })
})

describe("W2-2: Setup and access keeps its Personas section for any scope", () => {
  it("still picks a scope there, and its persona setup isn't locked", async () => {
    await act(async () => root.render(<PersonasSection admin onForbidden={vi.fn()} />))
    await settle()
    expect(q("g1e-personas-scope")).not.toBeNull()
    expect(q("g1e-persona-setup")?.dataset.scopeLocked).toBe("false")
    expect(q("g1e-persona-setup-scope")).toBeNull()
  })
})
