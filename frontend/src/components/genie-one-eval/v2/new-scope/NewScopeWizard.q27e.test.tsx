// @vitest-environment jsdom
/**
 * Lane Q27e (the Choose step's unsaved picks are never dropped without asking. Continue, Cancel
 * and the step pills ask first while the picker holds picks it hasn't saved, and the page warns before it unloads.
 * Behaviour only; the picker and the steps after it are stand-ins (their own tests hold them). Synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { CONFIG_EXAMPLE } from "../../fixtures"
import { SCOPE_ID } from "../../fixtures-m3"

const picker = vi.hoisted(() => ({ props: null as null | Record<string, (...args: unknown[]) => void> }))
vi.mock("../../scope/ScopePicker", () => ({
  ScopePicker: (props: Record<string, (...args: unknown[]) => void>) => {
    picker.props = props
    return <div data-testid="picker-stub" />
  },
}))

import { NewScopeWizard } from "./NewScopeWizard"

const access: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  picker.props = null
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = () => ({ onOpenStep: vi.fn(), onCancel: vi.fn(), onOpenScope: vi.fn(), onCreated: vi.fn() })
async function show(h = handlers(), scopeId: string | null = SCOPE_ID) {
  await act(async () => root.render(
    <NewScopeWizard access={access} step="scope" scopeId={scopeId} onForbidden={vi.fn()} onOpenSetup={vi.fn()} onOpenRun={vi.fn()}
      renderPlan={() => null} {...h} />,
  ))
  return h
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const unsaved = async (on: boolean) => act(async () => picker.props!.onUnsavedChange(on))
const pill = (label: string) => [...host.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.textContent?.includes(label))!

describe("A3 unsaved picks warn before Continue, Cancel or a step pill drops them (pre-walk review 2)", () => {
  it("A3 with nothing unsaved, Continue, Cancel and the pills go at once", async () => {
    const h = await show()
    await act(async () => picker.props!.onOpenPlan(SCOPE_ID))
    await act(async () => q("g1e-wizard-cancel")!.click())
    expect(h.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "access")
    expect(h.onCancel).toHaveBeenCalledOnce()
    expect(q("g1e-wizard-unsaved")).toBeNull()
  })

  it("A3 Continue with unsaved picks asks first; Stay keeps them and goes nowhere", async () => {
    const h = await show()
    await unsaved(true)
    await act(async () => picker.props!.onOpenPlan(SCOPE_ID))
    expect(h.onOpenStep).not.toHaveBeenCalled()
    expect(q("g1e-wizard-unsaved")?.textContent).toContain("Your picks aren't saved.")
    await act(async () => q("g1e-wizard-unsaved-stay")!.click())
    expect(q("g1e-wizard-unsaved")).toBeNull()
    expect(h.onOpenStep).not.toHaveBeenCalled()
  })

  it("A3 Leave without saving goes where it was asked to", async () => {
    const h = await show()
    await unsaved(true)
    await act(async () => picker.props!.onOpenPlan(SCOPE_ID))
    await act(async () => q("g1e-wizard-unsaved-leave")!.click())
    expect(h.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "access")
  })

  it("A3 Cancel and a step pill ask first too", async () => {
    const h = await show()
    await unsaved(true)
    await act(async () => q("g1e-wizard-cancel")!.click())
    expect(h.onCancel).not.toHaveBeenCalled()
    await act(async () => q("g1e-wizard-unsaved-leave")!.click())
    expect(h.onCancel).toHaveBeenCalledOnce()
    await act(async () => pill("Plan").click())
    expect(h.onOpenStep).not.toHaveBeenCalled()
    await act(async () => q("g1e-wizard-unsaved-leave")!.click())
    expect(h.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })

  it("Q27f the prompt takes focus on Stay; Escape stays, and focus goes back to what asked", async () => {
    await show()
    await unsaved(true)
    const cancel = q("g1e-wizard-cancel")!
    cancel.focus()
    await act(async () => cancel.click())
    expect(document.activeElement).toBe(q("g1e-wizard-unsaved-stay"))
    await act(async () => { q("g1e-wizard-unsaved")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(q("g1e-wizard-unsaved")).toBeNull()
    expect(document.activeElement).toBe(cancel)
  })

  it("L3-48 while the domains aren't known yet, Domain is off and says why (walk 3)", async () => {
    await show()
    const domain = host.querySelector<HTMLButtonElement>("[data-testid='g1e-lens-domain']")!
    expect(domain.textContent).toBe("Domain")
    expect(q("g1e-lens-catalog")?.textContent).toBe("Catalog")
    expect(domain.getAttribute("aria-disabled")).toBe("true")
    expect(domain.disabled).toBe(true)
    expect(host.textContent).toContain("Checking whether this workspace lists any domains…")
  })

  it("L3-48 when the domains can't be read, Domain says the app can't read them, as it does with none listed", async () => {
    await show()
    await act(async () => picker.props!.onDomainsListed(false, true))
    expect(host.textContent).not.toContain("Checking whether this workspace lists any domains…")
    expect(host.textContent).toMatch(/The app can't read Domains yet/)
  })

  it("A3 the page warns before unloading while picks are unsaved, and not after they're saved", async () => {
    await show(handlers(), null)
    const event = () => { const e = new Event("beforeunload", { cancelable: true }); window.dispatchEvent(e); return e.defaultPrevented }
    expect(event()).toBe(false)
    await unsaved(true)
    expect(event()).toBe(true)
    await unsaved(false)
    expect(event()).toBe(false)
  })
})
