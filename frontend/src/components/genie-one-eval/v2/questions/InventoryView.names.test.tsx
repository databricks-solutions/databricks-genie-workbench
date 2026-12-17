// @vitest-environment jsdom
// The inventory names what it shows. A read is named (never "an asset"), a Genie Agent by its name
// (never its ID), and a snippet by its description with the text Genie One cited, said once when there is none.
// Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { InventoryLine, InventoryRow } from "@/types"
import { INVENTORY_SNIPPET_NO_TEXT, InventoryView } from "./InventoryView"
import { sourceWordsOf } from "./source-words"
import type { ObservationView, QuestionDetail, Resolution } from "@/types"

const AGENT = "0123456789abcdef0123456789abcdef"
const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, values: [], ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})

const detail = {
  sources: { outcome: "fail", answer_status: "checked", repeat: 1, cited: [], extra: [], missing: [],
    expected: [{ kind: "agent", ref: AGENT, name: "Airline Flight Operations", label: null }] },
} as unknown as QuestionDetail

const observation = (final: string | null, citations: { kind: string; ref: string; label: string; url: string }[]) =>
  ({ final_answer: final, citations, path: [] }) as unknown as ObservationView

const ROWS: InventoryRow[] = [
  row({ group: "looked", kind: "read", observed: line({ ref: "finance.commercial_yield", asset_kind: null }), grade: "extra", check_id: null }),
  row({ group: "did", kind: "agent", expected: line({ kind: "agent", ref: AGENT, asset_kind: "genie_agent" }),
    observed: line({ kind: "agent", ref: AGENT, asset_kind: "genie_agent", observed_by: "handoff" }), grade: "matched", check_id: "route_match" }),
  row({ group: "looked", kind: "snippet", observed: line({ kind: "snippet", ref: "1249baaa" }), grade: "not_checked", reason: "shown_only" }),
]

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

async function render(rows: InventoryRow[], words: ReturnType<typeof sourceWordsOf>) {
  await act(async () => root.render(<InventoryView rows={rows} state="wrong" words={words} />))
}
const text = () => host.textContent ?? ""
const cells = (testId: string) => Array.from(host.querySelectorAll(`[data-testid='${testId}']`), (c) => c.textContent)

describe("W14, W15: a line is named, never 'an asset' or an ID", () => {
  it("names a read by its Unity Catalog name, and a Genie Agent by the name the question gives", async () => {
    await render(ROWS, sourceWordsOf(detail, null))
    expect(text()).toContain("commercial_yield")
    expect(text()).not.toContain("an asset")
    expect(text()).toContain("Airline Flight Operations")
    expect(text()).not.toContain(AGENT)
  })

  it("names an agent by its kind, never its ID, when the question holds no name for it", async () => {
    await render(ROWS, sourceWordsOf(null, null))
    expect(text()).toContain("a Genie Agent")
    expect(text()).not.toContain(AGENT)
  })
})

// The run's scope resolution names its readable assets; one it couldn't read keeps its generic term and says why.
const READABLE: Resolution = {
  assets: [{ ref: AGENT, kind: "genie_agent", status: "ok" }, { ref: "finance.commercial_yield", kind: "metric_view", status: "ok" }],
  excluded: [],
} as unknown as Resolution
const UNREADABLE: Resolution = {
  assets: [{ ref: AGENT, kind: "genie_agent", status: "no_metadata_access" }, { ref: "finance.commercial_yield", kind: "metric_view", status: "no_metadata_access" }],
  excluded: [],
} as unknown as Resolution
const TITLES = new Map([[AGENT, "Airline Flight Operations"]])

describe("F-152: a readable asset is named from the scope, an unreadable one keeps its generic term and says why", () => {
  it("F-152 a readable Genie Agent is named from the scope's title, though the question names nothing for it", async () => {
    await render(ROWS, sourceWordsOf(null, null, READABLE, TITLES))
    expect(text()).toContain("Airline Flight Operations")
    expect(text()).toContain("commercial_yield")
    expect(text()).not.toContain("a Genie Agent")
    expect(text()).not.toContain(AGENT)
  })

  it("F-152 an unreadable asset shows its generic term and why, and neither its name nor the question's name for it", async () => {
    await render(ROWS, sourceWordsOf(detail, null, UNREADABLE, TITLES))
    expect(text()).not.toContain("Airline Flight Operations")
    expect(text()).not.toContain("commercial_yield")
    expect(text()).not.toContain(AGENT)
    expect(cells("g1e-inventory-expected")).toContain("a Genie Agent · No read access")
    expect(cells("g1e-inventory-observed")).toContain("an asset · No read access")
  })

  it("F-152 with no resolution, the question's own name still names the agent (the names fall back, never gone)", async () => {
    await render(ROWS, sourceWordsOf(detail, null, null, TITLES))
    expect(text()).toContain("Airline Flight Operations")
  })
})

describe("W13: a snippet shows its description and its text, once with the note when there is none", () => {
  it("shows the citation's description and the cited text, two lines at most", async () => {
    const words = sourceWordsOf(detail, observation("Revenue is up.\n\n<a id=\"source-1249baaa\"></a>\n**Source 1: Knowledge snippet**\nA flight counts once per leg flown.",
      [{ kind: "snippet", ref: "1249baaa", label: "Flight-count notes", url: "" }]))
    await render(ROWS, words)
    expect(text()).toContain("Flight-count notes")
    expect(text()).toContain("A flight counts once per leg flown.")
    expect(host.querySelector("[data-testid='g1e-inventory-snippet-text']")?.className).toContain("line-clamp-2")
    expect(host.querySelector("[data-testid='g1e-inventory-snippet-no-text']")).toBeNull()
  })

  it("says once that Genie One didn't return the snippet's text when the record holds none", async () => {
    await render(ROWS, sourceWordsOf(detail, observation(null, [])))
    expect(text().split(INVENTORY_SNIPPET_NO_TEXT).length).toBe(2)
    expect(text()).not.toContain("Knowledge snippet, no description")
  })
})
