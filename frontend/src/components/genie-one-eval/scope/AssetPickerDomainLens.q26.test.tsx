// @vitest-environment jsdom
/**
 * The By domain lens names each domain by its tag key's last segment (the Domains API's `name` is a resource
 * path, `domains/<id>`, never shown), nests sub-domains under their domain, sorts by name, shows each domain's subtitle
 * and its description collapsed, and searches the domains and sub-domains with each hit's path. Synthetic names only.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ScopeAssetOption } from "@/types"
import { ASSET_PAGE_LIMIT, DOMAIN_DESCRIPTION_LABEL, fullPageText } from "./scope-copy"
import { clickEl, get, q, qa, render, setUp, tearDown, type } from "./test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AssetPicker } from "./AssetPicker"

const COMMERCIAL: ScopeAssetOption = {
  kind: "domain", ref: "Example Airline Commercial", name: "Example Airline Commercial", parent_ref: null, source: "domains_api",
  subtitle: "Revenue, loyalty & reservations", description: "A long account of the commercial side.",
}
const LOYALTY: ScopeAssetOption = {
  kind: "domain", ref: "Example Airline Commercial/Loyalty", name: "Loyalty", parent_ref: "Example Airline Commercial",
  source: "domains_api", subtitle: "Members and miles",
}
const CARGO: ScopeAssetOption = { kind: "domain", ref: "Example Airline Cargo", name: "domains/0000-synthetic", parent_ref: null, source: "domains_api" }
const ORDERS: ScopeAssetOption = { kind: "table", ref: "syn_cat.loyalty.members", name: "members" }

function wire(search: (q: string) => ScopeAssetOption[] = () => []) {
  api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string; q?: string } = {}) => {
    if (query.kind === "domain" && query.q) return Promise.resolve({ built: true, data: search(query.q) })
    // The server's order isn't the name order: the tree sorts by the name a person reads.
    if (query.kind === "domain") return Promise.resolve({ built: true, data: [COMMERCIAL, LOYALTY, CARGO] })
    if (query.under === "domain:Example Airline Commercial") return Promise.resolve({ built: true, data: [ORDERS, LOYALTY] })
    return Promise.resolve({ built: true, data: [] })
  })
}

const nodeAt = (ref: string, from: ParentNode = document): HTMLElement => {
  const el = qa("g1e-scope-domain-node", from).find((n) => n.dataset.ref === ref)
  expect(el, ref).toBeDefined()
  return el!
}
const rowOf = (el: HTMLElement): HTMLElement => el.querySelector<HTMLElement>(":scope > div")!
const nameOf = (el: HTMLElement) => q("g1e-scope-tree-node-name", rowOf(el))?.textContent
const debounce = async () => {
  await act(async () => { await new Promise((resolve) => setTimeout(resolve, 300)) })
  await act(async () => { await Promise.resolve() })
}

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("lane Q26 the By domain lens", () => {
  it("lane Q26 a domain reads its tag key's last segment, sorted by name, never its resource path", async () => {
    wire()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    const roots = qa("g1e-scope-domain-node").filter((n) => n.dataset.depth === "0")
    expect(roots.map((n) => n.dataset.ref)).toEqual(["Example Airline Cargo", "Example Airline Commercial"])
    expect(nameOf(nodeAt("Example Airline Cargo"))).toBe("Example Airline Cargo")
    expect(get("g1e-scope-domain-tree").textContent).not.toContain("domains/")
  })

  it("lane Q26 a domain shows its subtitle and its description collapsed; it expands to sub-domains first, then assets", async () => {
    wire()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    const commercial = nodeAt("Example Airline Commercial")
    expect(q("g1e-scope-domain-subtitle", commercial)?.textContent).toBe("Revenue, loyalty & reservations")
    const about = get("g1e-scope-domain-description", commercial) as HTMLDetailsElement
    expect(about.open).toBe(false)
    expect(about.querySelector("summary")?.textContent).toBe(DOMAIN_DESCRIPTION_LABEL)
    await clickEl(get("g1e-scope-tree-node-expand", rowOf(commercial)))
    const children = qa("g1e-scope-domain-node", commercial).filter((n) => n.dataset.depth === "1").map((n) => n.dataset.ref)
    expect(children).toEqual(["Example Airline Commercial/Loyalty", "syn_cat.loyalty.members"])
    expect(nameOf(nodeAt("Example Airline Commercial/Loyalty"))).toBe("Loyalty")
    // Inside the tree its parent already says where it sits: no path line.
    expect(q("g1e-scope-domain-path", nodeAt("Example Airline Commercial/Loyalty"))).toBeNull()
  })

  it("lane Q26 search finds a sub-domain by its name and shows its path; the browse tree is hidden meanwhile", async () => {
    wire((needle) => (needle === "Loyalty" ? [LOYALTY] : []))
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    await type("g1e-scope-domain-search", "Loyalty")
    await debounce()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ kind: "domain", q: "Loyalty", limit: ASSET_PAGE_LIMIT })
    expect(get("g1e-scope-domain-browse").hidden).toBe(true)
    const hit = nodeAt("Example Airline Commercial/Loyalty", get("g1e-scope-domain-search-results"))
    expect(nameOf(hit)).toBe("Loyalty")
    expect(q("g1e-scope-domain-path", hit)?.textContent).toBe("Example Airline Commercial › Loyalty")
    await type("g1e-scope-domain-search", "nothing like it")
    await debounce()
    expect(q("g1e-scope-domain-search-empty")).not.toBeNull()
  })

  it("lane Q26 a search list cut at the page limit says so", async () => {
    const many = Array.from({ length: ASSET_PAGE_LIMIT }, (_, i): ScopeAssetOption => (
      { kind: "domain", ref: `Example Airline Commercial/Desk ${String(i).padStart(3, "0")}`, name: "x", parent_ref: null, source: "domains_api" }))
    wire(() => many)
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} lens="domain" />)
    await type("g1e-scope-domain-search", "Desk")
    await debounce()
    expect(q("g1e-scope-domain-search-full")?.textContent).toBe(fullPageText(ASSET_PAGE_LIMIT))
  })
})
