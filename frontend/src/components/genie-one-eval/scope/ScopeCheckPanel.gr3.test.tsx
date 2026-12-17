// @vitest-environment jsdom
// the Scope
// check's Grant read access action points at the Access step's one block instead of rendering a second copy of the
// statements. Synthetic IDs only.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ScopeCheck } from "@/types"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn(), getSettings: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RESOLUTION_EXAMPLE } from "../fixtures-m3"
import { ScopeCheckPanel } from "./ScopeCheckPanel"
import { GRANTS_ON_ACCESS_TEXT, OPEN_ACCESS_LABEL } from "./scope-copy"
import { q, qa, render, setUp, tearDown } from "./test-dom"
import { act } from "react"

const APP = "11111111-2222-4333-8444-555555555555"
const GRANT = `GRANT USE CATALOG ON CATALOG \`main\` TO \`${APP}\`;\nGRANT USE SCHEMA ON SCHEMA \`main\`.\`demo\` TO \`${APP}\`;`
const access = (ref: string) =>
  ({ action: "request_access", owner_role: "source_owner", asset_ref: ref, grant: `${GRANT}\nGRANT SELECT ON TABLE \`${ref}\` TO \`${APP}\`;`, questions: null, raises_to: null })
const CHECK: ScopeCheck = {
  verdict: "thin", refusal: null, forecast: { questions: 0, held_out: 0, certified: null, defined: null, inferred: null, strong: null },
  thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
  reasons: [{ code: "assets_unread", number: 20, actions: Array.from({ length: 20 }, (_, i) => access(`main.demo.t${i}`)) }],
}

beforeEach(() => {
  setUp()
  vi.clearAllMocks()
  api.getSettings.mockResolvedValue({ databricks_host: "" })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [] })
})
afterEach(async () => { await tearDown() })

const group = () => qa("g1e-scope-check-group").find((g) => g.dataset.action === "request_access")!

describe("GR3 the Scope check's grant action points at the Access step", () => {
  it("GR3 says the statements are on the Access step and renders no SQL of its own", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={CHECK} onOpenAccess={vi.fn()} />)
    const g = group()
    expect(q("g1e-scope-check-group-title", g)?.textContent).toBe("Grant read access on 20 assets")
    expect(q("g1e-scope-check-on-access", g)?.textContent).toBe(GRANTS_ON_ACCESS_TEXT)
    expect(g.querySelector("pre, [data-code]")).toBeNull()
    expect(g.textContent).not.toContain("GRANT ")
    expect(qa("g1e-scope-check-kind-grant")).toHaveLength(0)
  })

  it("GR3 its button opens the Access step at that block", async () => {
    const onOpenAccess = vi.fn()
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={CHECK} onOpenAccess={onOpenAccess} />)
    const button = q("g1e-scope-check-open-access", group())!
    expect(button.textContent).toBe(OPEN_ACCESS_LABEL)
    await act(async () => button.click())
    expect(onOpenAccess).toHaveBeenCalledTimes(1)
  })

  it("GR3 with no way to the Access step, the words still say where the statements are, with no button", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={CHECK} />)
    expect(q("g1e-scope-check-on-access", group())?.textContent).toBe(GRANTS_ON_ACCESS_TEXT)
    expect(q("g1e-scope-check-open-access")).toBeNull()
  })
})
