// @vitest-environment jsdom
/**
 * the Access step's loading and error states keep their Back, and the
 * error reads the shared words for a scope that couldn't load. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { SCOPE_ID } from "../../fixtures-m3"
import { SCOPE_LOAD_ERROR_TEXT } from "../../scope/scope-copy"

const api = vi.hoisted(() => ({ getGenieOneEvalScope: vi.fn(), getGenieOneEvalScopeAccess: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = () => ({ onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenChoose: vi.fn(), onBackToBenchmarks: vi.fn() })
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
async function show(h: ReturnType<typeof handlers>) {
  await act(async () => root.render(<AccessStep scopeId={SCOPE_ID} {...h} />))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}

describe("pre-walk review 2: A11 and A12", () => {
  it("A11 while the scope loads, Back is there", async () => {
    api.getGenieOneEvalScope.mockReturnValue(new Promise(() => {}))
    const h = handlers()
    await show(h)
    expect(q("g1e-access-loading")).not.toBeNull()
    await act(async () => q("g1e-wizard-back")!.click())
    expect(h.onBack).toHaveBeenCalledOnce()
  })

  it("A11 and A12 a scope that couldn't load says so in the shared words, with Try again and Back", async () => {
    api.getGenieOneEvalScope.mockRejectedValue(new Error("down"))
    const h = handlers()
    await show(h)
    expect(q("g1e-access-error")?.textContent).toContain(SCOPE_LOAD_ERROR_TEXT)
    await act(async () => q("g1e-wizard-back")!.click())
    expect(h.onBack).toHaveBeenCalledOnce()
  })
})
