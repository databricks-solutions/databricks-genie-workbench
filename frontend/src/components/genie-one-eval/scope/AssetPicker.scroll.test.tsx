// @vitest-environment jsdom
/**
 * The human's(New scope step 1): a long asset list scrolls inside its own panel, never the page, in each of the
 * three bodies (the List, the Catalog tree and the By domain tree); the search box and the toggles stay above it.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { click, get, render, setUp, tearDown } from "./test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AssetPicker } from "./AssetPicker"

beforeEach(() => {
  vi.clearAllMocks()
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [{ kind: "table", ref: "main.demo.orders", name: "orders" }] })
  setUp()
})
afterEach(async () => {
  await tearDown()
})

const scrolls = (testId: string) => {
  const panel = get(testId)
  expect(panel.className).toContain("overflow-y-auto")
  expect(panel.style.maxHeight).not.toBe("")
  return panel
}

describe("the asset panel scrolls on its own", () => {
  it("the Catalog tree and the List each scroll in a panel under their search box", async () => {
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    const tree = scrolls("g1e-scope-tree-panel")
    expect(tree.contains(get("g1e-scope-tree-browse"))).toBe(true)
    expect(tree.contains(get("g1e-scope-tree-search"))).toBe(false)
    await click("g1e-scope-assets-view-list")
    const list = scrolls("g1e-scope-assets-panel")
    expect(list.contains(get("g1e-scope-assets-search"))).toBe(false)
  })

  it("the By domain tree scrolls in a panel under its search box", async () => {
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    const panel = scrolls("g1e-scope-domain-panel")
    expect(panel.contains(get("g1e-scope-domain-browse"))).toBe(true)
    expect(panel.contains(get("g1e-scope-domain-search"))).toBe(false)
  })
})
