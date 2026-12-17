// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { BenchmarkItem } from "@/types"
import { BenchmarkQuestionPanel } from "./BenchmarkQuestionPanel"

const item = (n: number, over: Partial<BenchmarkItem> = {}): BenchmarkItem => ({
  item_id: `item${n}`, scope_id: "finance-revenue", scope_version: 2, benchmark_version: 1,
  question: `Question ${n}?`, restatement: `Means ${n}`, item_kind: "keyed", expect: "answer", turns: [], personas: {},
  golden_route: { asset_refs: [{ kind: "metric_view", ref: "main.finance.mv_revenue" }], sql: `SELECT ${n}` } as BenchmarkItem["golden_route"],
  key_strength: "governed", provenance: { schema_version: 1, origin: "generated", source: null },
  pattern_id: "revenue.net:aggregation", qualification: {} as BenchmarkItem["qualification"],
  holdout: false, review: "auto_qualified", retired_reason: null, ...over,
})
const ITEMS = [item(1), item(2, { holdout: true, expect: "no_data", golden_route: null }), item(3, { retired_reason: "stale" })]

/** A stand-in for the Benchmark's table: one Open control per row, the panel opened on one. */
function Host({ withRows = true }: { withRows?: boolean }) {
  const [open, setOpen] = useState<number | null>(null)
  const rowFor = (id: string) => document.querySelector<HTMLElement>(`[data-row='${id}'] button`)
  return (
    <div>
      <button type="button" data-testid="elsewhere">Elsewhere</button>
      <table><tbody>
        {ITEMS.map((it, i) => (
          <tr key={it.item_id} data-row={it.item_id}><td><button type="button" onClick={() => setOpen(i)}>{it.question}</button></td></tr>
        ))}
      </tbody></table>
      {open != null && (
        <BenchmarkQuestionPanel
          item={ITEMS[open]}
          position={{ index: open + 1, total: ITEMS.length }}
          adds={<p data-testid="adds">Governed · Pattern revenue.net, 4 questions <button type="button">Approve pattern</button></p>}
          rowFor={withRows ? rowFor : () => null}
          onPrev={() => setOpen((o) => (o != null && o > 0 ? o - 1 : o))}
          onNext={() => setOpen((o) => (o != null && o < ITEMS.length - 1 ? o + 1 : o))}
          onClose={() => setOpen(null)}
        />
      )}
    </div>
  )
}

let container: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  // SqlCodeBlock's useTheme reads localStorage and matchMedia.
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  container = document.createElement("div")
  document.body.appendChild(container)
  root = createRoot(container)
})

afterEach(() => {
  act(() => root.unmount())
  container.remove()
  vi.unstubAllGlobals()
})

const q = (testId: string) => document.querySelectorAll(`[data-testid='${testId}']`)
const press = (key: string) => act(() => { window.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true })) })
const frame = () => act(async () => { await new Promise((resolve) => requestAnimationFrame(() => resolve(null))) })
const openRow = (id: string) => act(() => {
  const button = document.querySelector<HTMLButtonElement>(`[data-row='${id}'] button`)!
  button.focus()
  button.click()
})

describe("AC-WI-UX2-13.7: the Question panel opened from the Benchmark", () => {
  it("test_wi_ux2_13_the_benchmark_opens_the_question_panel_not_a_second_one", () => {
    act(() => root.render(<Host />))
    openRow("item1")
    expect(q("g1e-panel")).toHaveLength(1)
    const panel = q("g1e-panel")[0] as HTMLElement
    expect(panel.getAttribute("aria-labelledby")).toBe("g1e-panel-title")
    expect(panel.querySelector("[data-testid='g1e-panel-position']")?.textContent).toBe("Question 1 of 3")
    for (const control of ["g1e-panel-prev", "g1e-panel-next", "g1e-panel-close"]) expect(panel.querySelector(`[data-testid='${control}']`)).not.toBeNull()
    expect(panel.querySelector("[data-testid='g1e-panel-expand']")).toBeNull()  // no page of its own
    expect(panel.querySelector("[data-testid='g1e-panel-title']")?.textContent).toBe("Question 1?")
    expect(panel.querySelector("[data-testid='g1e-panel-expect']")?.textContent).toBe("Genie One should answer it.")
    expect(panel.querySelector("[data-testid='g1e-panel-benchmark'] [data-testid='adds']")?.textContent).toContain("Approve pattern")
    expect(panel.querySelector("[data-testid='g1e-panel-key-sql']")?.textContent).toContain("Calculation")
    expect(panel.textContent).not.toMatch(/the query that sets the answer|answer[ -]keys?/i)
    expect(panel.querySelector("[data-testid='g1e-panel-meta']")).toBeNull()
  })

  it("test_wi_ux2_13_focus_moves_to_the_heading_and_follows_j_and_k", () => {
    act(() => root.render(<Host />))
    openRow("item1")
    expect(document.activeElement?.getAttribute("data-testid")).toBe("g1e-panel-title")
    press("j")
    expect(q("g1e-panel-position")[0].textContent).toBe("Question 2 of 3")
    expect(document.activeElement?.textContent).toBe("Question 2?")
    expect(q("g1e-panel-meta")[0].textContent).toBe("Held out")
    expect(q("g1e-panel-expect")[0].textContent).toBe("Genie One should say the data doesn't hold this.")
    expect(q("g1e-panel-key-sql")).toHaveLength(0)  // no route, no query
    press("j")
    expect(q("g1e-panel-meta")[0].textContent).toBe("Retired")
    press("k")
    expect(document.activeElement?.textContent).toBe("Question 2?")
    act(() => {  // stepped from the control: focus leaves it for the new question's heading
      const next = q("g1e-panel-next")[0] as HTMLButtonElement
      next.focus()
      next.click()
    })
    expect(document.activeElement?.textContent).toBe("Question 3?")
  })

  it("test_wi_ux2_13_retired_and_set_aside_read_as_on_the_benchmark", () => {
    const meta = (over: Partial<BenchmarkItem>) => {
      act(() => root.render(<BenchmarkQuestionPanel item={item(9, over)} position={null} onPrev={() => {}} onNext={() => {}} onClose={() => {}} />))
      return q("g1e-panel-meta")[0]?.textContent ?? null
    }
    const excluded = { state: "excluded" } as BenchmarkItem["qualification"]
    expect(meta({ retired_reason: "stale" })).toBe("Retired")  // taken out of the set
    expect(meta({ qualification: excluded })).toBe("Set aside")  // never qualified
    expect(meta({ retired_reason: "stale", qualification: excluded })).toBe("Retired")
    expect(meta({ holdout: true, retired_reason: "stale" })).toBe("Held out · Retired")
    expect(meta({})).toBeNull()
  })

  it("test_wi_ux2_13_close_returns_focus_to_the_closed_questions_row", async () => {
    act(() => root.render(<Host />))
    openRow("item1")
    press("j")
    press("Escape")
    await frame()
    expect(q("g1e-panel")).toHaveLength(0)
    expect(document.activeElement?.closest("[data-row]")?.getAttribute("data-row")).toBe("item2")
  })

  it("test_wi_ux2_13_with_no_row_on_screen_focus_returns_to_the_opener", async () => {
    act(() => root.render(<Host withRows={false} />))
    openRow("item3")
    press("k")
    act(() => (q("g1e-panel-close")[0] as HTMLButtonElement).click())
    await frame()
    expect(q("g1e-panel")).toHaveLength(0)
    expect(document.activeElement?.closest("[data-row]")?.getAttribute("data-row")).toBe("item3")
  })
})
