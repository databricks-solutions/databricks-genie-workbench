// @vitest-environment jsdom
// Lane B28h (the persona edit controls wait for GET /config to say the caller is an
// admin, and the empty state opens New scope. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { SCOPE_EXAMPLE, SCOPE_SUMMARY_EXAMPLE } from "../fixtures-m3"
import { PERSONA_SUGGESTIONS, persona, registry } from "./fixtures-personas"
import { NEW_SCOPE_FOR_PERSONAS_LABEL } from "./personas-copy"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PersonasSection } from "./PersonasSection"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)

describe("S15: edit controls wait for /config", () => {
  it("with the admin answer not in yet, no save, add or edit shows", async () => {
    await act(async () => root.render(<PersonasSection admin={undefined} onForbidden={() => {}} />))
    await settle()
    expect(q("g1e-personas-saved-finance")).not.toBeNull()
    expect(q("g1e-personas-non-admin")?.textContent).toContain("Only a workspace admin can edit personas.")
    expect(q("g1e-personas-add")).toBeNull()
    expect(q("g1e-personas-edit-finance")).toBeNull()
    expect(q("g1e-personas-save-exec")).toBeNull()
  })

  it("an admin sees them", async () => {
    await act(async () => root.render(<PersonasSection admin onForbidden={() => {}} />))
    await settle()
    expect(q("g1e-personas-edit-finance")).not.toBeNull()
    expect(q("g1e-personas-non-admin")).toBeNull()
  })
})

describe("S16: the empty state opens New scope", () => {
  it("with no scope, a New scope button calls onNewScope", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    const onNewScope = vi.fn()
    await act(async () => root.render(<PersonasSection admin onForbidden={() => {}} onNewScope={onNewScope} />))
    await settle()
    const button = q("g1e-personas-new-scope") as HTMLButtonElement | null
    expect(button?.textContent).toBe(NEW_SCOPE_FOR_PERSONAS_LABEL)
    await act(async () => button!.click())
    expect(onNewScope).toHaveBeenCalledTimes(1)
  })

  it("without a way to open it, no button", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    await act(async () => root.render(<PersonasSection admin onForbidden={() => {}} />))
    await settle()
    expect(q("g1e-personas-no-scopes")).not.toBeNull()
    expect(q("g1e-personas-new-scope")).toBeNull()
  })
})
