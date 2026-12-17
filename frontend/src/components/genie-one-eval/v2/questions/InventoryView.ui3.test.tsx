// @vitest-environment jsdom
// UI-3 (the mock question-inventory.html): the answer inventory at the mock's fidelity. Its
// heading reads its words (TermMark alone rendered only the ⓘ), a Reads line badges its asset as the run's scope
// records it, a fact's figures stop after the first few with the rest on hover, and the summary keeps its words.
// Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { InventoryLine, InventoryRow, Resolution } from "@/types"
import { InventoryView } from "./InventoryView"
import { NO_SOURCE_WORDS, sourceWordsOf } from "./source-words"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, values: [], ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})
const asset = (ref: string, status: "certified" | "deprecated" | "none") =>
  ({ ref, kind: "metric_view", included_because: [], certification: { status, source: null }, has_comment: null,
     use_30d: null, status: "ok" })
const RESOLUTION = { assets: [asset("main.fin.mv_revenue", "certified"), asset("main.fin.fct_invoices_v1", "deprecated"),
  asset("main.fin.orders", "none")], excluded: [] } as unknown as Resolution

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

async function render(rows: InventoryRow[], words = NO_SOURCE_WORDS) {
  await act(async () => root.render(<InventoryView rows={rows} state="wrong" words={words} />))
}
const q = (testId: string) => host.querySelector(`[data-testid='${testId}']`)
const qa = (testId: string) => Array.from(host.querySelectorAll(`[data-testid='${testId}']`))

describe("UI-3: the answer inventory at the mock's fidelity", () => {
  it("the heading reads its words, not only the glossary mark", async () => {
    await render([row({ expected: line({ ref: "main.fin.orders" }), observed: line({ ref: "main.fin.orders" }) })])
    expect(q("g1e-inventory")?.querySelector("#g1e-inventory-title")?.textContent).toContain("What the answer used")
  })

  it("a Reads line badges its asset as the scope records it: certified, deprecated, or nothing", async () => {
    const words = sourceWordsOf(null, null, RESOLUTION)
    await render([
      row({ expected: line({ ref: "main.fin.mv_revenue" }), grade: "missing", check_id: "citation_match" }),
      row({ observed: line({ ref: "main.fin.fct_invoices_v1" }), grade: "extra" }),
      row({ expected: line({ ref: "main.fin.orders" }), observed: line({ ref: "main.fin.orders" }) }),
    ], words)
    const badges = qa("g1e-inventory-badge").map((b) => [b.getAttribute("data-badge"), b.textContent])
    expect(badges).toEqual([["certified", "✓ Certified in Unity Catalog"], ["deprecated", "⚠ Deprecated"]])
  })

  it("an unreadable asset gets no badge: its line keeps the generic term only", async () => {
    const hidden = { assets: [{ ...asset("main.fin.mv_revenue", "certified"), status: "no_metadata_access" }], excluded: [] } as unknown as Resolution
    await render([row({ expected: line({ ref: "main.fin.mv_revenue" }) })], sourceWordsOf(null, null, hidden))
    expect(qa("g1e-inventory-badge")).toHaveLength(0)
  })

  it("a fact's figures stop after the first six, the rest counted and kept on hover", async () => {
    const values = Array.from({ length: 10 }, (_, i) => String(2010 + i))
    await render([row({ group: "said", kind: "fact", observed: line({ kind: "fact", columns: ["year"], row_count: 10, values }),
      grade: "missing", check_id: "rows_match" })])
    const cell = q("g1e-inventory-observed")
    expect(cell?.textContent).toBe("year · 10 rows · 2010, 2011, 2012, 2013, 2014, 2015 +4 more")
    expect(cell?.querySelector("[title]")?.getAttribute("title")).toBe(values.join(", "))
  })

  it("a fact with few figures shows them all, with no hover list", async () => {
    await render([row({ group: "said", kind: "fact", observed: line({ kind: "fact", columns: ["net"], row_count: 1, values: ["3.9%"] }) })])
    expect(q("g1e-inventory-observed")?.textContent).toBe("net · 1 row · 3.9%")
    expect(q("g1e-inventory-observed")?.querySelector("[title]")).toBeNull()
  })

  it("the summary's marks carry their grade's tone and its words stay as they were", async () => {
    await render([row({ grade: "matched" }), row({ grade: "extra" })])
    const summary = q("g1e-inventory-summary")
    expect(summary?.textContent).toBe("✓ 1 matched✕ 0 missing or wrong+ 1 extra? 0 not checked")
    const marks = Array.from(summary?.querySelectorAll("[aria-hidden]") ?? [], (m) => m.className)
    expect(marks[0]).toContain("text-success-foreground")
    expect(marks[2]).toContain("text-info-foreground")
  })
})
