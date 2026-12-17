// @vitest-environment jsdom
/** The Choose step's asset table names a Genie Agent as the Access step does, from the picker's list; no name, the kind. */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Resolution } from "@/types"
import { resetAssetNamesForTests } from "./useAssetNames"
import { ResolvedAssets } from "./ResolvedAssets"
import { q, render, setUp, tearDown, text } from "./test-dom"

vi.mock("@/lib/api", () => ({
  listGenieOneEvalScopeAssets: vi.fn(async () => ({
    built: true,
    data: [{ ref: "01f19f413ccc", name: "Southwest Airlines Flight Operations (twin)", kind: "genie_agent" }],
  })),
}))

const agent = (ref: string) => ({
  ref, kind: "genie_agent", included_because: [{ via: "table", ref: "main.demo.orders" }],
  certification: { status: "none" }, has_comment: null, use_30d: 0, status: "ok", read_as: "app_sp",
})

const resolutionOf = (...refs: string[]) => ({
  scope_id: "s", scope_version: 1, assets: refs.map(agent), excluded: [],
}) as unknown as Resolution

describe("W6 the Choose step's table names a Genie Agent", () => {
  beforeEach(() => { setUp(); resetAssetNamesForTests() })
  afterEach(() => tearDown())

  it("shows the agent's name, read as the Access step reads it, not 'a Genie Agent'", async () => {
    await render(<ResolvedAssets resolution={resolutionOf("01f19f413ccc")} />)
    await vi.waitFor(() => expect(text("g1e-scope-resolved-asset-ref")).toContain("Southwest Airlines Flight Operations (twin)"))
    expect(text("g1e-scope-resolved-asset-ref")).not.toContain("a Genie Agent")
    expect(q("g1e-scope-resolved-asset-ref")).not.toBeNull()
  })

  it("an agent the picker doesn't list keeps the kind's words, never its raw ID as the name", async () => {
    await render(<ResolvedAssets resolution={resolutionOf("0000unlisted")} />)
    expect(text("g1e-scope-resolved-asset-ref")).toContain("a Genie Agent")
  })
})
