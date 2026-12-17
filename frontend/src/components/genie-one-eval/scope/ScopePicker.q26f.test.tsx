// @vitest-environment jsdom
/**
 * a pick that can't be sent (a stored asset of a kind this version can't send)
 * blocks Save with its reason, never silently. Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { SCOPE_ASSET_OPTIONS, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "../fixtures-m3"
import { get, render, setUp, tearDown } from "./test-dom"
import { UNSENDABLE_PICK_TEXT } from "./scope-copy"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopeAssets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  createGenieOneEvalScope: vi.fn(),
  saveGenieOneEvalScope: vi.fn(),
  resolveGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ScopePicker } from "./ScopePicker"

beforeEach(() => {
  vi.clearAllMocks()
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false, detail: "not built" })
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("pre-walk review 2 A19", () => {
  it("a stored pick of a kind this version can't send blocks Save with its reason", async () => {
    const definition = { ...SCOPE_EXAMPLE.definition, assets: [...SCOPE_EXAMPLE.definition.assets, { kind: "notebook", ref: "main.demo.nb" }] }
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...SCOPE_EXAMPLE, definition } })
    await render(<ScopePicker scopeId={SCOPE_ID} onForbidden={vi.fn()} onOpenScope={vi.fn()} onOpenPlan={vi.fn()} onCreated={vi.fn()} onBackToBenchmarks={vi.fn()} />)
    const save = get("g1e-scope-save") as HTMLButtonElement
    expect(save.disabled).toBe(true)
    expect(save.dataset.reason).toBeTruthy()
    expect(save.dataset.reason).toBe(UNSENDABLE_PICK_TEXT)
    const reason = get("g1e-scope-save-reason")
    expect(reason.textContent).toBe(UNSENDABLE_PICK_TEXT)
    expect(reason.closest("details")).toBeNull()
    expect(save.getAttribute("aria-describedby")?.split(" ")).toContain(reason.id)
  })
})
