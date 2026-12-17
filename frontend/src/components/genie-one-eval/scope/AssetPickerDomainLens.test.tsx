// @vitest-environment jsdom
/**
 * F-129's Domain lens (22.10, 22.4; api 1.69). The tree is domain › sub-domain › asset over
 * `under=domain:<tag_key>`; a Genie Agent reads "route only" with
 * no add or include checkbox (the frame `.harness/human/ux/frames/02-new-scope/default-light.png`: the prototype's
 * `itemRow` for a route draws "↪ name · Genie Agent · route only" and no input); a Page reads "seen in runs"; a
 * data asset inside a picked domain or sub-domain takes exclusions as AC-WI-UX2-11.3. Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { pickKey } from "@/lib/genie-one-eval-scope"
import type { ScopeAssetOption } from "@/types"
import { ROUTE_ONLY_TEXT, SEEN_IN_RUNS_TEXT } from "./scope-copy"
import { clickEl, get, q, qa, render, setUp, tearDown } from "./test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AssetPicker } from "./AssetPicker"

const FINANCE: ScopeAssetOption = { kind: "domain", ref: "finance", name: "Finance", parent_ref: null, source: "domains_api" }
const REVENUE: ScopeAssetOption = { kind: "domain", ref: "finance/revenue", name: "Revenue", parent_ref: "finance", source: "tags" }
const SALES: ScopeAssetOption = { kind: "domain", ref: "sales", name: "Sales", parent_ref: null, source: "domains_api" }
const AGENT_ID = "0123456789abcdef0123456789abcdef"
const UNDER_REVENUE: ScopeAssetOption[] = [
  { kind: "genie_agent", ref: AGENT_ID, name: "Revenue agent", route_only: true },
  { kind: "metric_view", ref: "fin_cat.ledger.mv_revenue", name: "mv_revenue" },
  { kind: "table", ref: "fin_cat.ledger.invoices", name: "invoices" },
  { kind: "page", ref: "00000000-0000-4000-8000-000000000101", name: "Revenue page", seen_in_runs: true },
]

function wireDomains() {
  api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
    if (query.kind === "domain") return Promise.resolve({ built: true, data: [FINANCE, REVENUE, SALES] })
    if (query.under === "domain:finance") return Promise.resolve({ built: true, data: [REVENUE] })
    if (query.under === "domain:finance/revenue") return Promise.resolve({ built: true, data: UNDER_REVENUE })
    if (query.kind === "catalog") return Promise.resolve({ built: true, data: [] })
    return Promise.resolve({ built: true, data: [FINANCE, SALES] })  // the mount read
  })
}

const nodeAt = (ref: string): HTMLElement => {
  const el = qa("g1e-scope-domain-node").find((n) => n.dataset.ref === ref)
  expect(el, ref).toBeDefined()
  return el!
}
const rowOf = (el: HTMLElement): HTMLElement => el.querySelector<HTMLElement>(":scope > div")!

async function openRevenue(ui = <AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />) {
  await render(ui)
  await clickEl(get("g1e-scope-tree-node-expand", rowOf(nodeAt("finance"))))
  await clickEl(get("g1e-scope-tree-node-expand", rowOf(nodeAt("finance/revenue"))))
}

beforeEach(() => {
  vi.clearAllMocks()
  wireDomains()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("wi_m3g_22 the Domain lens", () => {
  it("wi_m3g_22_7 the tree is domain › sub-domain › asset, from the top-level domains and under=domain:<tag_key>", async () => {
    await openRevenue()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ kind: "domain", limit: 100 })
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ under: "domain:finance", limit: 100 })
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ under: "domain:finance/revenue", limit: 100 })
    // A sub-domain isn't a root: it sits under its parent, once.
    const roots = qa("g1e-scope-domain-node").filter((n) => n.dataset.depth === "0").map((n) => n.dataset.ref)
    expect(roots).toEqual(["finance", "sales"])
    expect(qa("g1e-scope-domain-node").filter((n) => n.dataset.ref === "finance/revenue")).toHaveLength(1)
    expect(nodeAt("finance/revenue").dataset.depth).toBe("1")
    expect(nodeAt("fin_cat.ledger.invoices").dataset.depth).toBe("2")
  })

  // AC-WI-M3G-22.5 wins; a domain is never guessed from tags, so no row says "from tags".
  it("wi_m3g_22_7 no domain row carries a source label: every domain is the Domains API's", async () => {
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    expect(q("g1e-scope-domain-source", rowOf(nodeAt("finance")))).toBeNull()
    expect(q("g1e-scope-domain-source", rowOf(nodeAt("sales")))).toBeNull()
    expect(document.body.textContent).not.toContain("from tags")
  })

  // AC-WI-M3G-22.10, prototype parity with 02-new-scope/default-light.png: fails while the agent row differs from the frame.
  it("wi_m3g_22_10 a Genie Agent row reads route only and has no add or include checkbox, as the frame", async () => {
    await openRevenue()
    const agent = nodeAt(AGENT_ID)
    const row = rowOf(agent)
    expect(row.querySelector("input")).toBeNull()  // no add, no include
    expect(row.querySelector("button")).toBeNull()
    expect(q("g1e-scope-domain-route", row)?.textContent).toBe(ROUTE_ONLY_TEXT)
    expect(row.textContent).toContain("↪")
    expect(row.textContent).toContain("Revenue agent")
    expect(row.textContent).toContain("Genie Agent")
    expect(agent.dataset.pickable).toBe("false")
    // The frame's other rows keep their box: a sub-domain and a data asset.
    expect(rowOf(nodeAt("finance/revenue")).querySelector("input[type=checkbox]")).not.toBeNull()
    expect(rowOf(nodeAt("fin_cat.ledger.invoices")).querySelector("input[type=checkbox]")).not.toBeNull()
  })

  it("wi_m3g_22_4 a Page in a domain reads seen in runs and can't be picked", async () => {
    await openRevenue()
    const row = rowOf(nodeAt("00000000-0000-4000-8000-000000000101"))
    expect(q("g1e-scope-domain-seen", row)?.textContent).toBe(SEEN_IN_RUNS_TEXT)
    expect(row.querySelector("input")).toBeNull()
  })

  it("wi_m3g_22_7 a picked domain's data asset unchecks to be left out, held by that domain (AC-WI-UX2-11.3)", async () => {
    const onExclude = vi.fn()
    const onInclude = vi.fn()
    const onPick = vi.fn()
    await openRevenue(<AssetPicker picked={new Set([pickKey(FINANCE)])} onPick={onPick} onForbidden={vi.fn()}
      onExclude={onExclude} onInclude={onInclude} lens="domain" />)
    // The sub-domain is in with its picked parent: checked and off.
    const revenueBox = get("g1e-scope-tree-node-checkbox", rowOf(nodeAt("finance/revenue"))) as HTMLInputElement
    expect(revenueBox.checked).toBe(true)
    expect(revenueBox.disabled).toBe(true)
    const invoices = get("g1e-scope-tree-node-checkbox", rowOf(nodeAt("fin_cat.ledger.invoices"))) as HTMLInputElement
    expect(invoices.getAttribute("aria-label")).toBe("Include Table invoices")
    expect(invoices.checked).toBe(true)
    await clickEl(invoices)
    expect(onExclude).toHaveBeenCalledWith(expect.objectContaining({ ref: "fin_cat.ledger.invoices" }), ["domain:finance"])
    expect(onPick).not.toHaveBeenCalled()
  })

  it("wi_m3g_22_7 a picked sub-domain holds its own assets, and a left-out one checks back in", async () => {
    const onInclude = vi.fn()
    const excluded = new Set(["table:fin_cat.ledger.invoices"])
    await openRevenue(<AssetPicker picked={new Set([pickKey(REVENUE)])} onPick={vi.fn()} onForbidden={vi.fn()}
      excluded={excluded} onExclude={vi.fn()} onInclude={onInclude} lens="domain" />)
    const invoices = get("g1e-scope-tree-node-checkbox", rowOf(nodeAt("fin_cat.ledger.invoices"))) as HTMLInputElement
    expect(invoices.checked).toBe(false)
    await clickEl(invoices)
    expect(onInclude).toHaveBeenCalledWith(expect.objectContaining({ ref: "fin_cat.ledger.invoices" }))
  })

  it("wi_m3g_22_7 an unpicked domain's box picks it; a branch that can't load says so with Try again", async () => {
    const onPick = vi.fn()
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "domain") return Promise.resolve({ built: true, data: [FINANCE] })
      if (query.under === "domain:finance") return Promise.reject(new Error("down"))
      return Promise.resolve({ built: true, data: [FINANCE] })
    })
    await render(<AssetPicker picked={new Set()} onPick={onPick} onForbidden={vi.fn()} lens="domain" />)
    await clickEl(get("g1e-scope-tree-node-checkbox", rowOf(nodeAt("finance"))))
    expect(onPick).toHaveBeenCalledWith(FINANCE)
    await clickEl(get("g1e-scope-tree-node-expand", rowOf(nodeAt("finance"))))
    expect(q("g1e-scope-tree-children-error", nodeAt("finance"))).not.toBeNull()
  })

  it("wi_m3g_22_7 the Catalog lens still draws the catalog tree", async () => {
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="catalog" />)
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-scope-domain-tree")).toBeNull()
  })
})
