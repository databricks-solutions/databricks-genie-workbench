// @vitest-environment jsdom
import { readFileSync } from "node:fs"
import { act } from "react"
import type { ReactElement } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { NO_ASSETS_TEXT, NO_DOMAINS_TEXT, SCOPES_NOT_BUILT_TEXT, pickKey } from "@/lib/genie-one-eval-scope"
import type { ScopeAssetOption } from "@/types"
import { SCOPE_ASSET_OPTIONS } from "../fixtures-m3"
import {
  ASSETS_LOAD_ERROR_TEXT,
  DEPRECATED_TEXT,
  NOT_CONFIGURED_TEXT,
  SHARE_DASHBOARD_TEXT,
  TREE_NODE_LOAD_ERROR_TEXT,
  TREE_NO_CHILDREN_TEXT,
  dashboardRecordText,
  fullPageText,
  nothingMatchesText,
  pageFullText,
  unlistedKindText,
} from "./scope-copy"
import { apiError, click, clickEl, deferred, flush, get, q, qa, render, setUp, tearDown, text, type } from "./test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AssetPicker } from "./AssetPicker"

beforeEach(() => {
  vi.clearAllMocks()
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  setUp()
})
afterEach(async () => {
  await tearDown()
  vi.useRealTimers()
})

/** The flat List, the view these tests read (the tree opens first). Calls are counted from the List. */
async function renderList(ui: ReactElement) {
  await render(ui)
  api.listGenieOneEvalScopeAssets.mockClear()
  await click("g1e-scope-assets-view-list")
}

async function debounce() {
  await act(async () => { vi.advanceTimersByTime(250) })
  await flush()
}

function rowOf(ref: string): HTMLElement {
  const row = qa("g1e-scope-asset").find((el) => el.dataset.ref === ref)
  expect(row, ref).toBeDefined()
  return row!
}

describe("AssetPicker (W-05, R-03)", () => {
  it("G3 a repeated result gets one tree node per ref, without merging equal names in different schemas", async () => {
    const orders = { kind: "table", name: "orders", ref: "main.demo.orders" }
    const other = { ...orders, ref: "main.sales.orders" }
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [orders, orders, other] })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(qa("g1e-scope-tree-node").map((el) => el.dataset.ref)).toEqual([orders.ref, other.ref])
    await type("g1e-scope-tree-search", "orders")
    await debounce()
    expect(qa("g1e-scope-tree-search-result").filter((el) => el.dataset.kind === "table").map((el) => el.dataset.ref))
      .toEqual([orders.ref, other.ref])
  })

  it.each(["tree", "domain", "assets"] as const)("G3 %s: a late result after clearing cannot replace browse, selection, scroll or focus", async (view) => {
    const picks = new Set(["table:main.demo.orders", "domain:finance"])
    const onPick = vi.fn()
    await render(<AssetPicker lens={view === "domain" ? "domain" : "catalog"} picked={picks} onPick={onPick} onForbidden={vi.fn()} />)
    if (view === "assets") await click("g1e-scope-assets-view-list")
    const input = `g1e-scope-${view}-search`
    const panel = get(`g1e-scope-${view}-panel`)
    const reply = deferred<unknown>()
    api.listGenieOneEvalScopeAssets.mockReturnValueOnce(reply.promise)
    get(input).focus()
    panel.scrollTop = 137
    await type(input, "late")
    await debounce()
    expect(panel.scrollTop).toBe(0)
    await type(input, "")
    await flush()
    reply.resolve({ built: true, data: [{ kind: "domain", ref: "late", name: "late" }] })
    await flush()
    expect(document.activeElement).toBe(get(input))
    expect(panel.scrollTop).toBe(137)
    expect(panel.querySelector('[data-ref="late"]')).toBeNull()
    expect(panel.querySelector('[data-ref="finance"]')).not.toBeNull()
    expect(panel.getAttribute("aria-busy")).toBe("false")
    expect(onPick).not.toHaveBeenCalled()
  })

  it("G3 List: explains discovered agents and dashboards without offering Add", async () => {
    const dashboard = { kind: "dashboard", name: "Revenue", ref: "dash-1" }
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [...SCOPE_ASSET_OPTIONS, dashboard] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    for (const row of [rowOf(SCOPE_ASSET_OPTIONS[1].ref), rowOf("dash-1")]) {
      expect(q("g1e-scope-asset-add", row)).toBeNull()
      expect(row.textContent).toContain("Found from its tables")
    }
    expect(get("g1e-scope-asset-add", rowOf("main.demo.orders")).getAttribute("aria-label")).toBe("Add Table orders")
  })

  it.each(["tree", "domain", "assets"] as const)("%s acknowledges each burst before debounce, drops stale A → B → A and restores browse on clear", async (view) => {
    const onPick = vi.fn()
    await render(<AssetPicker lens={view === "domain" ? "domain" : "catalog"} picked={new Set()} onPick={onPick} onForbidden={vi.fn()} />)
    if (view === "assets") await click("g1e-scope-assets-view-list")
    const input = `g1e-scope-${view}-search`
    const panel = `g1e-scope-${view}-panel`
    const hit = view === "tree" ? "g1e-scope-tree-search-checkbox" : view === "domain" ? "g1e-scope-tree-node-checkbox" : "g1e-scope-asset-add"
    const option = (name: string) => ({ kind: "domain", name, ref: name })
    const old = deferred<unknown>()
    const latest = deferred<unknown>()
    const read = api.listGenieOneEvalScopeAssets.mockClear()
      .mockResolvedValueOnce({ built: true, data: [option("Sales")] })
      .mockReturnValueOnce(old.promise).mockReturnValueOnce(latest.promise)
    await type(input, "Sa")
    await type(input, "Sales")
    expect(get(panel).getAttribute("aria-busy")).toBe("true")
    expect(text("g1e-scope-search-status")).toContain("Updating")
    expect(read).not.toHaveBeenCalled()
    await debounce()
    expect(text("g1e-scope-search-status")).toContain("1 result")
    expect(read).toHaveBeenCalledTimes(1)
    await type(input, "B")
    expect(qa(hit).filter((el) => !el.closest("[hidden]") && !(el as HTMLButtonElement).disabled)).toHaveLength(0)
    await debounce()
    await type(input, "Sales")
    await debounce()
    expect(read.mock.calls.map(([args]) => args.q)).toEqual(["Sales", "B", "Sales"])
    expect(text("g1e-scope-search-status")).toContain("Updating")
    expect(qa(hit).filter((el) => !el.closest("[hidden]") && !(el as HTMLButtonElement).disabled)).toHaveLength(0)
    latest.resolve({ built: true, data: [option("Sales East")] })
    await flush()
    old.resolve({ built: true, data: [option("Bad")] })
    await flush()
    await clickEl(qa(hit).find((el) => !el.closest("[hidden]"))!)
    expect(onPick).toHaveBeenCalledWith(option("Sales East"))
    await type(input, "")
    await debounce()
    expect(read).toHaveBeenCalledTimes(3)
    expect(get(panel).getAttribute("aria-busy")).not.toBe("true")
  })

  it.each(["tree", "domain"] as const)("%s doesn't call a partial search empty, and retries the current query", async (view) => {
    await render(<AssetPicker lens={view === "domain" ? "domain" : "catalog"} picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    api.listGenieOneEvalScopeAssets.mockResolvedValueOnce({ built: true, data: [], unlisted: ["domain"] })
      .mockResolvedValueOnce({ built: true, data: [] })
    await type(`g1e-scope-${view}-search`, "abc")
    await debounce()
    expect(q(`g1e-scope-${view}-search-empty`)).toBeNull()
    await click("g1e-scope-assets-unlisted-retry")
    expect(text(`g1e-scope-${view}-search-empty`)).toBe(nothingMatchesText("abc"))
  })

  it.each(["tree", "domain", "assets"] as const)("%s waits for IME and a full debounce even when returning to a previous query", async (view) => {
    await render(<AssetPicker lens={view === "domain" ? "domain" : "catalog"} picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    if (view === "assets") await click("g1e-scope-assets-view-list")
    const input = `g1e-scope-${view}-search`
    const page = Array.from({ length: 100 }, (_, i) => ({ kind: "domain", ref: `Sales${i}`, name: `Sales${i}` }))
    const read = api.listGenieOneEvalScopeAssets.mockClear().mockResolvedValue({ built: true, data: page })
    await act(async () => { get(input).dispatchEvent(new CompositionEvent("compositionstart", { bubbles: true })) })
    await type(input, "S")
    await debounce()
    expect(read).not.toHaveBeenCalled()
    await type(input, "Sales")
    await act(async () => { get(input).dispatchEvent(new CompositionEvent("compositionend", { bubbles: true })) })
    await debounce()
    expect(text("g1e-scope-search-status")).toBe("100 results shown")
    expect(read).toHaveBeenCalledTimes(1)
    await type(input, "Sales E")
    await type(input, "Sales")
    await act(async () => { vi.advanceTimersByTime(249) })
    expect(read).toHaveBeenCalledTimes(1)
    await debounce()
    expect(read).toHaveBeenCalledTimes(2)
  })

  it("wi_m3g_16 lists options grouped by kind and picks one", async () => {
    const onPick = vi.fn()
    await renderList(<AssetPicker picked={new Set([pickKey(SCOPE_ASSET_OPTIONS[2])])} onPick={onPick} onForbidden={vi.fn()} />)
    // The List's first open reuses the mount read: no new call, the same rows.
    expect(api.listGenieOneEvalScopeAssets).not.toHaveBeenCalled()
    expect(qa("g1e-scope-assets-group").map((g) => g.dataset.kind)).toEqual(["domain", "genie_agent", "metric_view", "table", "schema"])
    // Already picked: Add is off.
    expect((get("g1e-scope-asset-add", rowOf("main.demo.mv_revenue")) as HTMLButtonElement).disabled).toBe(true)
    await clickEl(get("g1e-scope-asset-add", rowOf("main.demo.orders")))
    expect(onPick).toHaveBeenCalledWith(SCOPE_ASSET_OPTIONS[3])
  })

  it("wi_m3g_16 the kind filter asks for that kind only", async () => {
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await click("g1e-scope-assets-kind-table")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ kind: "table", q: undefined, limit: 100 })
  })

  it("wi_m3g_16 search is debounced 250 ms", async () => {
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await type("g1e-scope-assets-search", "rev")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledTimes(0)
    await act(async () => { vi.advanceTimersByTime(249) })
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledTimes(0)
    await debounce()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ kind: undefined, q: "rev", limit: 100 })
  })

  it("wi_m3g_16 no domains with other kinds says domains may be unreadable", async () => {
    // Unreadable is the list naming domain as unlisted (the backend's answer when tags can't be read)
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: ["domain"] })
    const onPick = vi.fn()
    await renderList(<AssetPicker picked={new Set()} onPick={onPick} onForbidden={vi.fn()} />)
    const domains = qa("g1e-scope-assets-group").find((g) => g.dataset.kind === "domain")!
    expect(domains.textContent).toContain(NO_DOMAINS_TEXT)
    await clickEl(get("g1e-scope-asset-add", rowOf("main.demo.orders")))
    expect(onPick).toHaveBeenCalledOnce()
  })

  it("wi_m3g_16 a full page says to search", async () => {
    const page: ScopeAssetOption[] = Array.from({ length: 100 }, (_, i) => ({ kind: "table", ref: `main.demo.t${i}`, name: `t${i}` }))
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: page })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-assets-full")).toBe(fullPageText(100))
    expect(text("g1e-scope-assets-full")).toBe("Showing the first 100; search to narrow")
    await tearDown(); setUp()
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: page.slice(1) })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-assets-full")).toBeNull()
  })

  it("wi_m3g_16 no assets shows its copy", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-assets-empty")).toBe(NO_ASSETS_TEXT)
    await type("g1e-scope-assets-search", "zzz")
    await debounce()
    expect(text("g1e-scope-assets-empty")).toBe(nothingMatchesText("zzz"))
    expect(text("g1e-scope-assets-empty")).toBe("Nothing matches zzz.")
  })

  it("wi_m3g_16 a stale search reply is dropped", async () => {
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    const early = deferred<unknown>()
    const late = deferred<unknown>()
    api.listGenieOneEvalScopeAssets.mockReturnValueOnce(early.promise).mockReturnValueOnce(late.promise)
    await type("g1e-scope-assets-search", "o")
    await debounce()
    await type("g1e-scope-assets-search", "or")
    await debounce()
    late.resolve({ built: true, data: [{ kind: "table", ref: "main.demo.orders", name: "orders" }] })
    await flush()
    early.resolve({ built: true, data: [{ kind: "table", ref: "main.demo.other", name: "other" }] })
    await flush()
    expect(qa("g1e-scope-asset-name").map((el) => el.textContent)).toEqual(["orders"])
    expect(document.body.textContent).not.toContain("main.demo")
  })

  it("wi_ux2_11 an asset is named in words and its path is only its title; two of one name say which schema", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [
        { kind: "table", ref: "main.finance.orders", name: "orders" },
        { kind: "table", ref: "main.sales.orders", name: "orders" },
        { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue" },
      ],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(qa("g1e-scope-asset-name").map((el) => el.textContent)).toEqual(["mv_revenue", "orders (finance)", "orders (sales)"])
    expect(qa("g1e-scope-asset").map((el) => el.dataset.ref)).toEqual(["main.demo.mv_revenue", "main.finance.orders", "main.sales.orders"])
    expect(document.body.textContent).not.toMatch(/main\.(finance|sales|demo)/)
  })

  it("wi_ux2_11 a domain named by its tag key says it once; its tag key stays in its title", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [
        { kind: "domain", ref: "finance", name: "finance" },
        // The Domains API's name is a resource path; a person reads the tag key's last segment and its path.
        { kind: "domain", ref: "Example Airline Commercial/Loyalty", name: "domains/0000-synthetic", subtitle: "Members and miles" },
        { kind: "table", ref: "main.demo.orders", name: "orders" },
      ],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(rowOf("finance").textContent?.match(/finance/g)).toHaveLength(1)
    const loyalty = rowOf("Example Airline Commercial/Loyalty")
    expect(q("g1e-scope-asset-name", loyalty)?.textContent).toBe("Loyalty")
    expect(q("g1e-scope-domain-path", loyalty)?.textContent).toBe("Example Airline Commercial › Loyalty")
    expect(q("g1e-scope-domain-subtitle", loyalty)?.textContent).toBe("Members and miles")
    expect(loyalty.textContent).not.toContain("domains/")
    expect(loyalty.dataset.ref).toBe("Example Airline Commercial/Loyalty")
    expect(q("g1e-scope-asset-name", rowOf("main.demo.orders"))?.textContent).toBe("orders")
  })

  it("wi_m3g_16 an unknown asset kind can't be picked", async () => {
    const long = "main.demo." + "very_long_name_".repeat(30)
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [
        { kind: "notebook", ref: "main.demo.nb", name: "<b>nb</b>" },
        { kind: "constructor", ref: "main.demo.c", name: "c" },
        { kind: "table", ref: "", name: "no ref" },
        { kind: "table", ref: long, name: "very long name" },
      ],
    })
    const onPick = vi.fn()
    await renderList(<AssetPicker picked={new Set()} onPick={onPick} onForbidden={vi.fn()} />)
    const kinds = qa("g1e-scope-assets-group").map((g) => g.dataset.kind)
    // Domains first (none listed, so its unreadable copy), then the known kinds, then each unknown one.
    expect(kinds).toEqual(["domain", "table", "notebook", "constructor"])
    const notebook = qa("g1e-scope-assets-group").find((g) => g.dataset.kind === "notebook")!
    // Listed by its code, never a label; its name is text, not HTML.
    expect(q("g1e-scope-assets-group-name", notebook)!.textContent).toBe("notebook")
    expect(q("g1e-scope-asset-name", notebook)!.textContent).toBe("an asset")
    expect(notebook.querySelector("b")).toBeNull()
    const constructorGroup = qa("g1e-scope-assets-group").find((g) => g.dataset.kind === "constructor")!
    expect(q("g1e-scope-assets-group-name", constructorGroup)!.textContent).toBe("constructor")
    for (const row of qa("g1e-scope-asset").slice(0, 1).concat(qa("g1e-scope-asset", notebook), qa("g1e-scope-asset", constructorGroup))) {
      expect(row.dataset.pickable).toBe("false")
      expect((get("g1e-scope-asset-add", row) as HTMLButtonElement).disabled).toBe(true)
    }
    const longRow = rowOf(long)
    expect(longRow.dataset.pickable).toBe("true")
    expect(q("g1e-scope-asset-name", longRow)!.className.split(" ")).toEqual(expect.arrayContaining(["min-w-0", "wrap-anywhere"]))
    for (const row of qa("g1e-scope-asset").filter((r) => r.dataset.pickable === "false")) await clickEl(get("g1e-scope-asset-add", row))
    expect(onPick).not.toHaveBeenCalled()
  })

  it("S2 an install with no catalog set (the assets route's 404) says what to set and where, with no futile Try again", async () => {
    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(404))
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-assets-not-configured")?.textContent).toContain(NOT_CONFIGURED_TEXT)
    expect(q("g1e-scope-tree-retry")).toBeNull()
    expect(q("g1e-scope-assets-retry")).toBeNull()
    expect(document.body.textContent).not.toContain(ASSETS_LOAD_ERROR_TEXT)
  })

  it("wi_m3g_16 an asset list shows each error state", async () => {
    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(403))
    const onForbidden = vi.fn()
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={onForbidden} />)
    // The tree mounts first and its catalog read is a 403 too, so the screen hears it twice.
    expect(onForbidden).toHaveBeenCalled()
    await tearDown(); setUp()

    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: false, detail: "x" })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-assets-not-built")).toBe(SCOPES_NOT_BUILT_TEXT)
    await tearDown(); setUp()

    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(502, null, "upstream detail"))
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-assets-upstream")).not.toBeNull()
    expect(document.body.textContent).not.toContain("upstream detail")
    await tearDown(); setUp()

    // The List's first open reuses the mount read, so its error comes from a later read: a kind filter.
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await click("g1e-scope-assets-view-list")
    api.listGenieOneEvalScopeAssets.mockRejectedValueOnce(apiError(500, null, "boom detail"))
    await click("g1e-scope-assets-kind-table")
    expect(q("g1e-scope-assets-error")!.textContent).toContain(ASSETS_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("boom detail")
    await click("g1e-scope-assets-retry")
    expect(qa("g1e-scope-asset")).toHaveLength(SCOPE_ASSET_OPTIONS.length)
  })
})

describe("wi_ux2_11 each asset's use and each group's count (api 1.35)", () => {
  it("wi_ux2_11 a data asset shows its 30-day use, a catalog or schema its asset count, and each group its count", async () => {
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-asset-meta", rowOf("main.demo.mv_revenue"))?.textContent).toBe("140 uses in 30 days")
    expect(q("g1e-scope-asset-meta", rowOf("main.demo.orders"))?.textContent).toBe("1 use in 30 days")  // singular
    expect(q("g1e-scope-asset-meta", rowOf("main.demo"))?.textContent).toBe("12 assets")  // schema child_count
    // Each group's count sits by its heading, in the group's own order.
    expect(qa("g1e-scope-assets-group-count").map((el) => el.textContent)).toEqual(["1", "1", "1", "1", "1"])
  })

  it("wi_ux2_11 an asset with no use or count shows no meta, but a real zero count still shows", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [{ kind: "table", ref: "main.demo.orders", name: "orders" }, { kind: "schema", ref: "main.demo", name: "demo", child_count: 0 }],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-asset-meta", rowOf("main.demo.orders"))).toBeNull()  // use_30d absent: no meta
    expect(q("g1e-scope-asset-meta", rowOf("main.demo"))?.textContent).toBe("0 assets")  // a real 0 still shows
  })
})

describe("wi_m3g_19 each kind lists or fails on its own (api 1.34; the human, 2026-11-13, 13:05)", () => {
  it("wi_m3g_19 a kind that couldn't be listed says so beside the rest, and Try again asks again", async () => {
    const rest = SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "genie_agent")
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: rest, unlisted: ["genie_agent", "dashboard"] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(qa("g1e-scope-asset")).toHaveLength(rest.length)
    expect(qa("g1e-scope-assets-unlisted-kind").map((li) => li.textContent)).toEqual([
      unlistedKindText("genie_agent"), unlistedKindText("dashboard")])
    expect(text("g1e-scope-assets-unlisted-kind")).toBe("Genie Agents couldn't be listed.")
    expect(q("g1e-scope-assets-error")).toBeNull()
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
    await click("g1e-scope-assets-unlisted-retry")
    // Only the retry reads: the List's first open reused the mount read.
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledTimes(1)
    expect(q("g1e-scope-assets-unlisted")).toBeNull()
  })

  it("wi_m3g_19 nothing listed but some kinds unlisted names them, never \"no assets\"", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [], unlisted: ["dashboard"] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-assets-empty")).toBeNull()
    expect(text("g1e-scope-assets-unlisted-kind")).toBe("Dashboards couldn't be listed.")
  })

  // No domain listed and none unlisted is "no domains set up", never the unreadable line.
  it("wi_m3g_22 a list that answers with no domains says none are set up", async () => {
    const rest = SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain")
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: rest, unlisted: [] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-assets-no-domains")).toBe("No domains are set up yet in this workspace")
    expect(q("g1e-scope-domains-retry")).toBeNull()
  })

  it("wi_m3g_19 unlisted domains keep their own line", async () => {
    const rest = SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain")
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: rest, unlisted: ["domain"] })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-assets-no-domains")).toBe(NO_DOMAINS_TEXT)
    expect(q("g1e-scope-assets-unlisted")).toBeNull()
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
    await click("g1e-scope-domains-retry")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledExactlyOnceWith({ kind: undefined, q: undefined, limit: 100 })
    expect(q("g1e-scope-assets-no-domains")).toBeNull()
    expect(rowOf("finance")).toBeDefined()
  })

  it("G3 retries unreadable Domain roots, preserving picks, and only calls a complete empty answer empty", async () => {
    const picked = new Set(["domain:finance"])
    const onPick = vi.fn()
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [], unlisted: ["domain"] })
    await render(<AssetPicker lens="domain" picked={picked} onPick={onPick} onForbidden={vi.fn()} />)
    expect(text("g1e-scope-tree-empty")).toBe(NO_DOMAINS_TEXT)
    expect(text("g1e-scope-domain-browse")).not.toContain("No domains are set up")
    api.listGenieOneEvalScopeAssets.mockClear().mockResolvedValue({ built: true, data: [] })
    await click("g1e-scope-domains-retry")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledExactlyOnceWith({ kind: "domain", limit: 100 })
    expect(text("g1e-scope-tree-empty")).toBe("No domains are set up yet in this workspace")
    expect(q("g1e-scope-domains-retry")).toBeNull()
    expect(onPick).not.toHaveBeenCalled()
    expect([...picked]).toEqual(["domain:finance"])
  })
})

describe("wi_f104 the dashboard group says what the app can see, its age, and the share hint", () => {
  it("a dashboard group shows its record's age and the share hint; a group with no record shows neither", async () => {
    const recorded = new Date(Date.now() - (2 * 60 + 1) * 60 * 1000).toISOString()
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true, data: [{ kind: "dashboard", ref: "dash-1", name: "Revenue", recorded_at: recorded }],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(get("g1e-scope-assets-dashboard-record").textContent).toBe(dashboardRecordText("as of 2 h ago"))
    expect(get("g1e-scope-assets-dashboard-record").textContent).toContain(SHARE_DASHBOARD_TEXT)
    expect(get("g1e-scope-assets-dashboard-record").textContent).toContain("the app")
    expect(get("g1e-scope-assets-dashboard-record").textContent).not.toContain("evaluation role")
  })

  it("a list with no dashboard group has no dashboard record line", async () => {
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(document.querySelector('[data-testid="g1e-scope-assets-dashboard-record"]')).toBeNull()
  })
})

describe("wi_ux2_11 the list marks a deprecated asset (AC-WI-UX2-11.3, api 1.40)", () => {
  it("wi_ux2_11 a deprecated option says so beside its name; others don't", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [
        { kind: "table", ref: "main.demo.invoices_v1", name: "invoices_v1", certification: { status: "deprecated", source: "certified_tag" } },
        { kind: "table", ref: "main.demo.orders", name: "orders", certification: { status: "certified", source: "certified_tag" } },
      ],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(qa("g1e-scope-asset-deprecated").map((el) => el.textContent)).toEqual([DEPRECATED_TEXT])
    expect(qa("g1e-scope-asset").map((row) => q("g1e-scope-asset-deprecated", row) != null)).toEqual([true, false])
  })

  it("AC-WI-UX2-11.16 a certified metric view's row carries ✓ Certified, and other rows don't", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({
      built: true,
      data: [
        { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue", certification: { status: "certified", source: "certified_tag" } },
        { kind: "metric_view", ref: "main.demo.mv_draft", name: "mv_draft", certification: { status: "none", source: null } },
        { kind: "table", ref: "main.demo.orders", name: "orders", certification: { status: "certified", source: "certified_tag" } },
      ],
    })
    await renderList(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-asset-certified", rowOf("main.demo.mv_revenue"))?.textContent).toBe("✓ Certified in Unity Catalog")
    expect(q("g1e-scope-asset-certified", rowOf("main.demo.mv_draft"))).toBeNull()
    expect(q("g1e-scope-asset-certified", rowOf("main.demo.orders"))).toBeNull()
  })
})

describe("wi_ux2_11 the browse tree (AC-WI-UX2-11.2, api 1.36)", () => {
  const CATALOGS: ScopeAssetOption[] = [
    { kind: "catalog", ref: "main", name: "main", child_count: 2 },
    { kind: "catalog", ref: "other", name: "other", child_count: 0 },
  ]
  const SCHEMAS: ScopeAssetOption[] = [
    { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 },
    { kind: "schema", ref: "main.raw", name: "raw", child_count: 2 },
  ]
  const DATA: ScopeAssetOption[] = [
    { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue", use_30d: 140 },
    { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 },
  ]

  /** The tree's calls by their shape: catalogs at the top, then a node's children by its `under`. */
  function wireTree() {
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "main") return Promise.resolve({ built: true, data: SCHEMAS })
      if (query.under === "main.demo") return Promise.resolve({ built: true, data: DATA })
      return Promise.resolve({ built: true, data: [] })  // the List mount
    })
  }

  const node = (ref: string) => qa("g1e-scope-tree-node").find((el) => el.dataset.ref === ref)
  const nodeAt = (ref: string): HTMLElement => {
    const el = node(ref)
    expect(el, ref).toBeDefined()
    return el!
  }

  it("G3 distinguishes an inaccessible catalog or branch from an empty one and retries only that read", async () => {
    wireTree()
    api.listGenieOneEvalScopeAssets.mockResolvedValueOnce({ built: true, data: [], unlisted: ["catalog"] })
      .mockResolvedValueOnce({ built: true, data: [] })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    expect(q("g1e-scope-tree-empty")).toBeNull()
    expect(text("g1e-scope-assets-unlisted-kind")).toBe("Catalogs couldn't be listed.")
    await click("g1e-scope-assets-unlisted-retry")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ kind: "catalog", limit: 100 })
    expect(text("g1e-scope-tree-node-kind")).toBe("Catalog")
    api.listGenieOneEvalScopeAssets.mockResolvedValueOnce({ built: true, data: [], unlisted: ["schema"] })
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    expect(q("g1e-scope-tree-children-empty")).toBeNull()
    expect(text("g1e-scope-assets-unlisted-kind")).toBe("Schemas couldn't be listed.")
    await click("g1e-scope-assets-unlisted-retry")
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ under: "main", limit: 100 })
    expect(q("g1e-scope-assets-unlisted")).toBeNull()
    expect(nodeAt("main.demo")).toBeDefined()
  })

  it("G3 a late branch response cannot reopen or replace a branch after rapid toggles", async () => {
    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    const expand = get("g1e-scope-tree-node-expand", nodeAt("main"))
    const old = deferred<unknown>()
    api.listGenieOneEvalScopeAssets.mockReturnValueOnce(old.promise).mockResolvedValueOnce({ built: true, data: SCHEMAS })
    await clickEl(expand)
    await clickEl(expand)
    await clickEl(expand)
    old.resolve({ built: true, data: [] })
    await flush()
    expect(nodeAt("main.demo")).toBeDefined()
    expect(expand.getAttribute("aria-expanded")).toBe("true")
    await type("g1e-scope-tree-search", "sales")
    await debounce()
    await type("g1e-scope-tree-search", "")
    expect(nodeAt("main.demo")).toBeDefined()
    expect(expand.getAttribute("aria-expanded")).toBe("true")
  })

  async function openTree() {
    await click("g1e-scope-assets-view-tree")
  }

  it("AC-WI-UX2-11.15 List and Tree coexist, with the Tree the default view", async () => {
    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    // The checkbox tree is the first view: its catalogs load, the flat list isn't mounted.
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-scope-assets-search")).toBeNull()
    expect(q("g1e-scope-assets-view-tree")?.getAttribute("aria-pressed")).toBe("true")
    await click("g1e-scope-assets-view-list")
    // List shows; search is there, the tree is put away.
    expect(q("g1e-scope-assets-search")).not.toBeNull()
    expect(q("g1e-scope-tree")).toBeNull()
    await openTree()
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-scope-assets-search")).toBeNull()
  })

  // Smoke C2: one lens and one note, the wizard's; the picker draws neither.
  it("wi_ux2_11 the tree has no lens of its own: View by is the wizard's", async () => {
    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(document.querySelector('[aria-label="View by"]')).toBeNull()
    expect(document.body.textContent).not.toMatch(/coming soon|come later/i)
  })

  it("wi_ux2_11 lists catalogs and lazily expands catalog › schema › asset over `under`", async () => {
    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ kind: "catalog", limit: 100 })
    // Roots are the catalogs, each with its child count; nothing loaded under them yet.
    expect(qa("g1e-scope-tree-node").map((el) => el.dataset.ref)).toEqual(["main", "other"])
    // A catalog's ref is its name: said once, its count on the line under it.
    expect(q("g1e-scope-tree-node-name", nodeAt("main"))?.textContent).toBe("main")
    expect(q("g1e-scope-tree-node-meta", nodeAt("main"))?.textContent).toBe("2 assets")
    expect(q("g1e-scope-tree-children")).toBeNull()

    // Expand a catalog: its schemas come from `under` = the catalog ref.
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ under: "main", limit: 100 })
    expect(qa("g1e-scope-tree-node").map((el) => el.dataset.ref)).toEqual(["main", "main.demo", "main.raw", "other"])
    expect(q("g1e-scope-tree-node-meta", nodeAt("main.demo"))?.textContent).toBe("12 assets")
    expect(q("g1e-scope-tree-node-name", nodeAt("main.demo"))?.textContent).toBe("demo")
    expect(nodeAt("main.demo").dataset.ref).toBe("main.demo")

    // Expand a schema: its data assets come from `under` = catalog.schema, and show their 30-day use.
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main.demo")))
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ under: "main.demo", limit: 100 })
    expect(q("g1e-scope-tree-node-meta", nodeAt("main.demo.mv_revenue"))?.textContent).toBe("140 uses in 30 days")
    expect(q("g1e-scope-tree-node-meta", nodeAt("main.demo.orders"))?.textContent).toBe("1 use in 30 days")  // singular
    // A data asset is a leaf: no expander.
    expect(q("g1e-scope-tree-node-expand", nodeAt("main.demo.orders"))).toBeNull()
  })

  it("wi_ux2_11 a node's checkbox picks it, and a picked node is checked and unchecking it unpicks it", async () => {
    wireTree()
    const onPick = vi.fn()
    const onUnpick = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={onPick} onUnpick={onUnpick} onForbidden={vi.fn()} />)
    await openTree()
    // main is already picked: checked, and enabled, so unchecking it removes it.
    const mainBox = get("g1e-scope-tree-node-checkbox", nodeAt("main")) as HTMLInputElement
    expect(mainBox.checked).toBe(true)
    expect(mainBox.disabled).toBe(false)
    expect(mainBox.getAttribute("aria-label")).toBe("Remove Catalog main")
    await clickEl(mainBox)
    expect(onUnpick).toHaveBeenCalledWith(CATALOGS[0])
    expect(onPick).not.toHaveBeenCalled()
    // other isn't: checking it picks it.
    expect(get("g1e-scope-tree-node-checkbox", nodeAt("other")).getAttribute("aria-label")).toBe("Add Catalog other")
    await clickEl(get("g1e-scope-tree-node-checkbox", nodeAt("other")))
    expect(onPick).toHaveBeenCalledWith(CATALOGS[1])
  })

  it("W1 with edits off, a picked tree node can't be unchecked", async () => {
    wireTree()
    const onUnpick = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={vi.fn()} onUnpick={onUnpick} onForbidden={vi.fn()} disabled />)
    await openTree()
    const mainBox = get("g1e-scope-tree-node-checkbox", nodeAt("main")) as HTMLInputElement
    expect(mainBox.disabled).toBe(true)
    await clickEl(mainBox)
    expect(onUnpick).not.toHaveBeenCalled()
  })

  it("W1 a picked container's children: a schema is checked and off, a data asset keeps its include toggle, and neither unpicks", async () => {
    wireTree()
    const onUnpick = vi.fn()
    const onExclude = vi.fn()
    // main is picked, so its schema is in with it (checked and off), and its data assets keep the include/exclude toggle.
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={vi.fn()} onUnpick={onUnpick} onExclude={onExclude} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    const demo = get("g1e-scope-tree-node-checkbox", nodeAt("main.demo")) as HTMLInputElement
    expect(demo.checked).toBe(true)
    expect(demo.disabled).toBe(true)
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main.demo")))
    const orders = get("g1e-scope-tree-node-checkbox", nodeAt("main.demo.orders")) as HTMLInputElement
    expect(orders.getAttribute("aria-label")).toBe("Include Table orders")
    expect(orders.disabled).toBe(false)
    await clickEl(orders)
    expect(onExclude).toHaveBeenCalledWith(expect.objectContaining({ ref: "main.demo.orders" }), ["catalog:main"])
    expect(onUnpick).not.toHaveBeenCalled()
  })

  it("wi_ux2_24 the tree's search asks the server with q, debounced, and nests each match inside its catalog and schema", async () => {
    const MATCH: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q ? Promise.resolve({ built: true, data: query.q === "orders" ? [MATCH] : [] }) : browse(query)
    ))
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await type("g1e-scope-tree-search", "orders")
    expect(api.listGenieOneEvalScopeAssets).not.toHaveBeenCalledWith({ q: "orders", limit: 100 })
    await debounce()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ q: "orders", limit: 100 })
    // The browse tree is hidden while searching, and the match shows where it lives.
    expect(get("g1e-scope-tree-browse").hidden).toBe(true)
    const result = qa("g1e-scope-tree-search-result").find((el) => el.dataset.ref === "main.demo.orders")!
    expect(result).toBeDefined()
    expect(q("g1e-scope-tree-search-name", result)?.textContent).toBe("orders")
    expect(q("g1e-scope-tree-search-kind", result)?.textContent).toBe("Table")
    // The match sits inside its schema, which sits inside its catalog; no grey path line.
    expect(result.closest('[data-testid="g1e-scope-tree-search-branch"][data-ref="main.demo"]')).not.toBeNull()
    expect(branchOf("main")).not.toBeNull()
    expect(q("g1e-scope-tree-search-path", result)).toBeNull()
    // Clearing the search returns to the tree, which is still there.
    await type("g1e-scope-tree-search", "")
    await debounce()
    expect(get("g1e-scope-tree-browse").hidden).toBe(false)
    expect(q("g1e-scope-tree-search-result")).toBeNull()
  })

  it("W5 (AC-WI-M3G-16.5) a Genie Agent in the search results has no checkbox, only its reason in one muted line", async () => {
    const AGENT: ScopeAssetOption = { kind: "genie_agent", ref: "01f19f413ccc", name: "Flight Ops (twin)" }
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q ? Promise.resolve({ built: true, data: [AGENT] }) : browse(query)
    ))
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onUnpick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await type("g1e-scope-tree-search", "flight")
    await debounce()
    expect(q("g1e-scope-tree-search-checkbox")).toBeNull()
    expect(get("g1e-scope-tree-search-name").textContent).toBe("Flight Ops (twin)")
    expect(get("g1e-scope-tree-search-note").textContent).toBe("Found from its tables when you pick them")
  })

  it("W1 a search match is pickable, and a picked match unchecks to unpick", async () => {
    const MATCH: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q ? Promise.resolve({ built: true, data: [MATCH] }) : browse(query)
    ))
    const onPick = vi.fn()
    const onUnpick = vi.fn()
    await render(<AssetPicker picked={new Set()} onPick={onPick} onUnpick={onUnpick} onForbidden={vi.fn()} />)
    await openTree()
    await type("g1e-scope-tree-search", "orders")
    await debounce()
    const box = get("g1e-scope-tree-search-checkbox") as HTMLInputElement
    expect(box.checked).toBe(false)
    expect(box.getAttribute("aria-label")).toBe("Add Table orders")
    await clickEl(box)
    expect(onPick).toHaveBeenCalledWith(MATCH)
  })

  it("W1 a picked search match is checked, and unchecking it calls onUnpick", async () => {
    const MATCH: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q ? Promise.resolve({ built: true, data: [MATCH] }) : browse(query)
    ))
    const onPick = vi.fn()
    const onUnpick = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(MATCH)])} onPick={onPick} onUnpick={onUnpick} onForbidden={vi.fn()} />)
    await openTree()
    await type("g1e-scope-tree-search", "orders")
    await debounce()
    const box = get("g1e-scope-tree-search-checkbox") as HTMLInputElement
    expect(box.checked).toBe(true)
    expect(box.getAttribute("aria-label")).toBe("Remove Table orders")
    await clickEl(box)
    expect(onUnpick).toHaveBeenCalledWith(MATCH)
    expect(onPick).not.toHaveBeenCalled()
  })

  /** A search for `orders`, `demo` or `invoices`: the given matches, the browse tree as before. */
  function wireSearch(matches: ScopeAssetOption[]) {
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q ? Promise.resolve({ built: true, data: matches }) : browse(query)
    ))
  }
  async function searchFor(term: string) {
    await type("g1e-scope-tree-search", term)
    await debounce()
  }
  const resultOf = (ref: string): HTMLElement => {
    const el = qa("g1e-scope-tree-search-result").find((r) => r.dataset.ref === ref)
    expect(el, ref).toBeDefined()
    return el!
  }

  it("W1 a search match under a picked catalog is in it: its include toggle leaves it out, and it never adds a pick of its own", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    const onPick = vi.fn()
    const onExclude = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={onPick} onExclude={onExclude} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    const row = resultOf("main.demo.orders")
    expect(q("g1e-scope-tree-search-path", row)?.textContent).toBe("in main")
    const box = get("g1e-scope-tree-search-checkbox", row) as HTMLInputElement
    expect(box.getAttribute("aria-label")).toBe("Include Table orders")
    expect(box.checked).toBe(true)
    expect(box.disabled).toBe(false)
    await clickEl(box)
    expect(onExclude).toHaveBeenCalledWith(TABLE, ["catalog:main"])
    expect(onPick).not.toHaveBeenCalled()
  })

  it("W1 a search match under a picked schema names the schema it's in, one level down", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    await render(<AssetPicker picked={new Set([pickKey(SCHEMAS[0])])} onPick={vi.fn()} onExclude={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    expect(q("g1e-scope-tree-search-path", resultOf("main.demo.orders"))?.textContent).toBe("in main › demo")
  })

  it("W1 a schema matched under a picked catalog is checked and off, as the tree shows it", async () => {
    const SCHEMA: ScopeAssetOption = { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 }
    wireSearch([SCHEMA])
    const onPick = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={onPick} onExclude={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("demo")
    const box = get("g1e-scope-tree-search-checkbox", resultOf("main.demo")) as HTMLInputElement
    expect(box.checked).toBe(true)
    expect(box.disabled).toBe(true)
    expect(box.getAttribute("aria-label")).toBe("Include Schema demo")
    expect(onPick).not.toHaveBeenCalled()
  })

  it("W1 a deprecated match inside a picked catalog is left out by default, as a tree node is", async () => {
    const DEPRECATED = { status: "deprecated", source: "system.certification_status" } as const
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.invoices_v1", name: "invoices_v1", certification: DEPRECATED }
    wireSearch([TABLE])
    const onDeprecated = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={vi.fn()} onDeprecated={onDeprecated} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("invoices")
    expect(onDeprecated).toHaveBeenCalledWith([TABLE], ["catalog:main"])
  })

  /** A search branch (a catalog or schema the search shows, matched or only holding its matches), by ref. */
  const branchOf = (ref: string): HTMLElement | undefined =>
    qa("g1e-scope-tree-search-branch").find((el) => el.dataset.ref === ref)

  /** A search branch by ref, asserted to exist, so a missing branch fails as an assertion. */
  const branchAt = (ref: string): HTMLElement => {
    const branch = branchOf(ref)
    expect(branch, ref).toBeDefined()
    return branch!
  }

  /** A search branch's own toggles: the buttons in its row, not in the branches it holds. */
  const ownToggles = (branch: HTMLElement): HTMLElement[] =>
    [...branch.querySelectorAll<HTMLElement>("[aria-expanded]")].filter((el) => el.closest('[data-testid="g1e-scope-tree-search-branch"]') === branch)

  /** The one toggle of a search branch: asserted to exist first, so a missing toggle fails as an assertion. */
  const toggleOf = (branch: HTMLElement): HTMLElement => {
    const toggles = ownToggles(branch)
    expect(toggles).toHaveLength(1)
    return toggles[0]
  }

  /** The node for `ref` inside one branch, so a tree node and a search row with the same ref are told apart. */
  const inBranch = (ref: string, branch: HTMLElement): HTMLElement => {
    const el = qa("g1e-scope-tree-node", branch).find((n) => n.dataset.ref === ref) ?? qa("g1e-scope-tree-search-result", branch).find((n) => n.dataset.ref === ref)
    expect(el, ref).toBeDefined()
    return el!
  }

  it("wi_ux2_24 a search's matches nest inside catalog, then schema, then asset, with the ancestors open and the match highlighted", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    const catalog = branchAt("main")
    expect(catalog).toBeDefined()
    expect(catalog.dataset.match).toBe("false") // an ancestor that doesn't match: shown only to hold its match
    const schema = catalog.querySelector<HTMLElement>('[data-testid="g1e-scope-tree-search-branch"][data-ref="main.demo"]')!
    expect(schema).not.toBeNull()
    expect(schema.dataset.match).toBe("false")
    const row = schema.querySelector<HTMLElement>('[data-testid="g1e-scope-tree-search-result"][data-ref="main.demo.orders"]')!
    expect(row).not.toBeNull()
    // Opened by default: the matches are there with no expand to press.
    expect(q("g1e-scope-tree-search-branch-expand")).toBeNull()
    // The matching text is highlighted in the asset's name.
    expect(q("g1e-scope-tree-search-name", row)?.querySelector("mark")?.textContent).toBe("orders")
  })

  it("wi_ux2_24 a matched schema is its own row inside its catalog, and a table under it, opened, ticks as the browse tree does", async () => {
    const SCHEMA: ScopeAssetOption = { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 }
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([SCHEMA, TABLE])
    const onPick = vi.fn()
    await render(<AssetPicker picked={new Set()} onPick={onPick} onExclude={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("demo")
    expect(branchAt("main").dataset.match).toBe("false")
    expect(branchAt("main.demo").dataset.match).toBe("true")
    // A name-matched schema starts closed, so its tables are listed by opening it, not by the search.
    await clickEl(toggleOf(branchAt("main.demo")))
    const box = get("g1e-scope-tree-node-checkbox", inBranch("main.demo.orders", branchAt("main.demo"))) as HTMLInputElement
    expect(box.getAttribute("aria-label")).toBe("Add Table orders")
    await clickEl(box)
    expect(onPick).toHaveBeenCalledWith(TABLE)
  })

  it("wi_ux2_24 an ancestor catalog is a checkbox that picks it, as the browse tree's catalog does", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    const onPick = vi.fn()
    await render(<AssetPicker picked={new Set()} onPick={onPick} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    const box = get("g1e-scope-tree-search-ancestor-checkbox", branchOf("main")) as HTMLInputElement
    expect(box.getAttribute("aria-label")).toBe("Add Catalog main")
    await clickEl(box)
    expect(onPick).toHaveBeenCalledWith({ kind: "catalog", ref: "main", name: "main" })
  })

  it("wi_ux2_24 the search's catalog and schema rows carry a toggle, and an asset row none (AC-WI-UX2-24.3)", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    const catalog = ownToggles(branchAt("main"))
    expect(catalog).toHaveLength(1)
    expect(catalog[0].tagName).toBe("BUTTON")
    expect(catalog[0].dataset.testid).toBe("g1e-scope-tree-node-expand")
    expect(catalog[0].getAttribute("aria-label")).toBe("Collapse main")
    const schema = ownToggles(branchAt("main.demo"))
    expect(schema).toHaveLength(1)
    expect(schema[0].getAttribute("aria-label")).toBe("Collapse demo")
    expect(q("g1e-scope-tree-node-expand", resultOf("main.demo.orders"))).toBeNull()
  })

  it("wi_ux2_24 the search and the browse tree draw one toggle: the same control, class and label rule (AC-WI-UX2-24.3)", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    const browse = get("g1e-scope-tree-node-expand", nodeAt("main"))
    expect(browse.getAttribute("aria-label")).toBe("Expand main")
    expect(browse.getAttribute("aria-expanded")).toBe("false")
    await searchFor("orders")
    const search = toggleOf(branchAt("main"))
    expect(search.tagName).toBe(browse.tagName)
    expect(search.dataset.testid).toBe(browse.dataset.testid)
    expect(search.className).toBe(browse.className)
    // The same rule for the state: open says Collapse, closed says Expand.
    expect(search.getAttribute("aria-label")).toBe("Collapse main")
    expect(search.getAttribute("aria-expanded")).toBe("true")
  })

  it("wi_ux2_24 there is one toggle in the picker: the tree's and the search's and the domain tree's are all DisclosureToggle (AC-WI-UX2-24.3)", () => {
    // A behavioral test can't tell an identical second copy from the shared control, so the source is counted: one
    // `aria-expanded` button, in the shared component.
    // Read from the frontend root (vitest's cwd): this file runs under jsdom, where import.meta.url isn't a file URL.
    const source = readFileSync("src/components/genie-one-eval/scope/AssetPicker.tsx", "utf8")
    expect(source.match(/aria-expanded=\{/g)).toHaveLength(1)
    expect(source.match(/function DisclosureToggle\(/g)).toHaveLength(1)
  })

  it("wi_ux2_24 an ancestor of a match is open by default, and its toggle closes it and opens it again (AC-WI-UX2-24.4)", async () => {
    const TABLE: ScopeAssetOption = { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 }
    wireSearch([TABLE])
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("orders")
    expect(branchOf("main.demo")).toBeDefined()
    await clickEl(toggleOf(branchAt("main")))
    expect(toggleOf(branchAt("main")).getAttribute("aria-expanded")).toBe("false")
    expect(toggleOf(branchAt("main")).getAttribute("aria-label")).toBe("Expand main")
    expect(branchOf("main.demo")).toBeUndefined()
    await clickEl(toggleOf(branchAt("main")))
    expect(toggleOf(branchAt("main")).getAttribute("aria-expanded")).toBe("true")
    expect(branchOf("main.demo")).toBeDefined()
    expect(resultOf("main.demo.orders")).toBeDefined()
  })

  it("wi_ux2_24 a name-matched schema starts closed, and opening it lists its children through the browse tree's read (AC-WI-UX2-24.4)", async () => {
    const SCHEMA: ScopeAssetOption = { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 }
    wireSearch([SCHEMA])
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("demo")
    const schema = (): HTMLElement => toggleOf(branchAt("main.demo"))
    expect(schema().getAttribute("aria-expanded")).toBe("false")
    expect(schema().getAttribute("aria-label")).toBe("Expand demo")
    // Closed: no read under the schema yet, and none of its tables in the search.
    expect(api.listGenieOneEvalScopeAssets).not.toHaveBeenCalledWith({ under: "main.demo", limit: 100 })
    expect(qa("g1e-scope-tree-search-result", branchAt("main.demo"))).toHaveLength(1)
    api.listGenieOneEvalScopeAssets.mockClear()
    await clickEl(schema())
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ under: "main.demo", limit: 100 })
    expect(schema().getAttribute("aria-expanded")).toBe("true")
    expect(qa("g1e-scope-tree-node", branchAt("main.demo")).map((el) => el.dataset.ref)).toEqual(["main.demo.mv_revenue", "main.demo.orders"])
  })

  it("wi_ux2_24 ticking inside an opened name-matched schema behaves as browse: a data asset leaves out, and the schema reads in its catalog (AC-WI-UX2-24.4)", async () => {
    const SCHEMA: ScopeAssetOption = { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 }
    wireSearch([SCHEMA])
    const onPick = vi.fn()
    const onExclude = vi.fn()
    await render(<AssetPicker picked={new Set([pickKey(CATALOGS[0])])} onPick={onPick} onExclude={onExclude} onForbidden={vi.fn()} />)
    await openTree()
    await searchFor("demo")
    await clickEl(toggleOf(branchAt("main.demo")))
    const orders = get("g1e-scope-tree-node-checkbox", inBranch("main.demo.orders", branchAt("main.demo"))) as HTMLInputElement
    expect(orders.getAttribute("aria-label")).toBe("Include Table orders")
    expect(orders.disabled).toBe(false)
    await clickEl(orders)
    expect(onExclude).toHaveBeenCalledWith(expect.objectContaining({ ref: "main.demo.orders" }), ["catalog:main"])
    expect(onPick).not.toHaveBeenCalled()
    // The schema itself is in its picked catalog: checked and off, as the browse tree shows it.
    const schemaBox = get("g1e-scope-tree-search-checkbox", branchAt("main.demo")) as HTMLInputElement
    expect(schemaBox.checked).toBe(true)
    expect(schemaBox.disabled).toBe(true)
  })

  it("W1 a search that matches nothing says so, and one that fails says so with Try again", async () => {
    wireTree()
    const browse = api.listGenieOneEvalScopeAssets.getMockImplementation()!
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { q?: string } = {}) => (
      query.q === "none" ? Promise.resolve({ built: true, data: [] })
        : query.q === "boom" ? Promise.reject(apiError(500, null, "top boom"))
          : browse(query)
    ))
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await type("g1e-scope-tree-search", "none")
    await debounce()
    expect(text("g1e-scope-tree-search-empty")).toBe(nothingMatchesText("none"))
    await type("g1e-scope-tree-search", "boom")
    await debounce()
    expect(q("g1e-scope-tree-search-error")!.textContent).toContain(ASSETS_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("top boom")
    // Try again asks the same search again.
    const before = api.listGenieOneEvalScopeAssets.mock.calls.filter((c) => c[0]?.q === "boom").length
    await click("g1e-scope-tree-search-retry")
    expect(api.listGenieOneEvalScopeAssets.mock.calls.filter((c) => c[0]?.q === "boom").length).toBe(before + 1)
  })

  it("W1c the tree's root at the page limit says so, and a shorter root list doesn't", async () => {
    const page: ScopeAssetOption[] = Array.from({ length: 100 }, (_, i) => ({ kind: "catalog", ref: `cat${i}`, name: `cat${i}` }))
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: page })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(text("g1e-scope-tree-full")).toBe(fullPageText(100))
    await tearDown(); setUp()

    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(q("g1e-scope-tree-full")).toBeNull()
  })

  it("walk W15: a branch cut at the page limit says so under itself, with 'of N' when its schema's count says how many", async () => {
    const schemas: ScopeAssetOption[] = Array.from({ length: 100 }, (_, i) => ({ kind: "schema", ref: `main.s${i}`, name: `s${i}`, child_count: i === 0 ? 240 : 1 }))
    const tables: ScopeAssetOption[] = Array.from({ length: 100 }, (_, i) => ({ kind: "table", ref: `main.s0.t${i}`, name: `t${i}` }))
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "main") return Promise.resolve({ built: true, data: schemas })
      if (query.under === "main.s0") return Promise.resolve({ built: true, data: tables })
      return Promise.resolve({ built: true, data: [] })
    })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    // A catalog's schemas: its child_count counts tables, not schemas, so no "of N".
    expect(q("g1e-scope-tree-children-full", nodeAt("main"))?.textContent).toBe(fullPageText(100))
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main.s0")))
    expect(q("g1e-scope-tree-children-full", nodeAt("main.s0"))?.textContent).toBe("Showing the first 100 of 240; search to find the rest")
    expect(pageFullText(100, 240)).toBe("Showing the first 100 of 240; search to find the rest")
    expect(pageFullText(100, 100)).toBe(fullPageText(100))
  })

  it("walk W15: a branch shorter than the page limit has no notice", async () => {
    wireTree()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    expect(qa("g1e-scope-tree-node").map((el) => el.dataset.ref)).toContain("main.demo")
    expect(q("g1e-scope-tree-children-full")).toBeNull()
  })

  it("wi_ux2_11 a branch that fails to load says so under itself with Try again, and the rest stay", async () => {
    // The catalogs list; expanding `main` fails once, then succeeds on Try again.
    let mainCalls = 0
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "main") {
        mainCalls += 1
        return mainCalls === 1 ? Promise.reject(apiError(500, null, "branch boom")) : Promise.resolve({ built: true, data: SCHEMAS })
      }
      return Promise.resolve({ built: true, data: [] })
    })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    // This branch alone says it couldn't load — not an empty branch — and the detail never leaks.
    const branchError = q("g1e-scope-tree-children-error", nodeAt("main"))
    expect(branchError?.textContent).toContain(TREE_NODE_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("branch boom")
    // The siblings are untouched.
    expect(node("other")).toBeDefined()
    // Try again on this branch alone re-reads and lists its schemas.
    await clickEl(get("g1e-scope-tree-children-retry", nodeAt("main")))
    expect(q("g1e-scope-tree-children-error", nodeAt("main"))).toBeNull()
    expect(qa("g1e-scope-tree-node").map((el) => el.dataset.ref)).toEqual(["main", "main.demo", "main.raw", "other"])
  })

  it("wi_ux2_11 a branch with nothing to pick says so, never an empty branch", async () => {
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "other") return Promise.resolve({ built: true, data: [] })
      return Promise.resolve({ built: true, data: [] })
    })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("other")))
    expect(q("g1e-scope-tree-children-empty", nodeAt("other"))?.textContent).toBe(TREE_NO_CHILDREN_TEXT)
  })

  it("wi_ux2_11 a forbidden branch tells the screen", async () => {
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "main") return Promise.reject(apiError(403))
      return Promise.resolve({ built: true, data: [] })
    })
    const onForbidden = vi.fn()
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={onForbidden} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    expect(onForbidden).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11 the tree's own top-level load shows each state", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [] })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(text("g1e-scope-tree-empty")).toBe(NO_ASSETS_TEXT)
    await tearDown(); setUp()

    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: false, detail: "x" })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(text("g1e-scope-tree-not-built")).toBe(SCOPES_NOT_BUILT_TEXT)
    await tearDown(); setUp()

    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(500, null, "top boom"))
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    expect(q("g1e-scope-tree-error")!.textContent).toContain(ASSETS_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("top boom")
  })

  it("AC-WI-UX2-11.16 in the tree, a certified metric view's row carries ✓ Certified", async () => {
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: CATALOGS })
      if (query.under === "main") return Promise.resolve({ built: true, data: SCHEMAS })
      if (query.under === "main.demo") {
        return Promise.resolve({ built: true, data: [{ ...DATA[0], certification: { status: "certified", source: "certified_tag" } }, DATA[1]] })
      }
      return Promise.resolve({ built: true, data: [] })
    })
    await render(<AssetPicker picked={new Set()} onPick={vi.fn()} onForbidden={vi.fn()} />)
    await openTree()
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main.demo")))
    expect(q("g1e-scope-tree-node-certified", nodeAt("main.demo.mv_revenue"))?.textContent).toBe("✓ Certified in Unity Catalog")
    expect(q("g1e-scope-tree-node-certified", nodeAt("main.demo.orders"))).toBeNull()
  })
})
