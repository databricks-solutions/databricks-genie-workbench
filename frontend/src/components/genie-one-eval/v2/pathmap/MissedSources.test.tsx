// @vitest-environment jsdom
/**
 * Lane Q27l (CM-5 (b)): the Coverage tab's "the expected sources missed most": a row per source with its layer, how
 * many questions missed it, and a button that opens those questions. Behaviour only. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { MapQuestion, OntologyGraph, OntologyGraphNode, RunMap } from "@/types"
import { MissedSources } from "./MissedSources"
import { MISSED_NONE, missedCompareLabel } from "./missed-sources"

const node = (id: string, kind: string, label: string): OntologyGraphNode => ({ id, label, kind, x: 0, y: 0, size: 1 })
const MV = "table:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"
const graph: OntologyGraph = {
  domains: { nodes: [], edges: [], truncated: false },
  assets: { nodes: [node(MV, "metric_view", "mv_revenue"), node(FCT, "table", "fct_refunds")], edges: [], truncated: false },
  layout: "tree", node_count: 2, edge_count: 0, state: "fresh",
}
const q = (question_id: string, missing_ids: string[]): MapQuestion => ({ question_id, path_ids: [], missing_ids, held_out: false })
const mapOf = (questions: MapQuestion[]): RunMap => ({ run_id: "run-1", scope: "estate", status: "ready", graph, questions, reason: null })

let host: HTMLDivElement
let root: Root
const $ = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)

beforeEach(() => {
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

describe("lane Q27l CM-5 (b): the expected sources missed most", () => {
  it("lists each source with its layer and how many questions missed it", async () => {
    const onOpen = vi.fn()
    await act(async () => root.render(<MissedSources runId="run-1" map={mapOf([q("q1", [MV, FCT]), q("q2", [MV])])} onOpenQuestions={onOpen} />))
    const rows = [...host.querySelectorAll("[data-testid='g1e-missed-row']")]
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringContaining("mv_revenue"),
      expect.stringContaining("fct_refunds"),
    ])
    expect(rows[0].textContent).toContain("Metric views")
    expect(rows[1].textContent).toContain("Tables and views")
    expect(rows[0].textContent).toContain("2")
    expect($("g1e-missed-more")).toBeNull()
  })

  it("opens those questions from the row's button: the run, filtered to the questions that missed the source", async () => {
    const onOpen = vi.fn()
    await act(async () => root.render(<MissedSources runId="run-1" map={mapOf([q("q1", [MV, FCT]), q("q2", [MV])])} onOpenQuestions={onOpen} />))
    const button = host.querySelector<HTMLButtonElement>("[data-testid='g1e-missed-row'] button")!
    expect(button.textContent).toBe(missedCompareLabel(2))
    expect(button.getAttribute("aria-label")).toContain("mv_revenue")
    await act(async () => button.click())
    expect(onOpen).toHaveBeenCalledWith("run-1", { label: "Missed: mv_revenue", questionIds: ["q1", "q2"] })
  })

  it("says so when no counted question missed a source", async () => {
    await act(async () => root.render(<MissedSources runId="run-1" map={mapOf([q("q1", [])])} onOpenQuestions={() => {}} />))
    expect($("g1e-missed-none")?.textContent).toBe(MISSED_NONE)
    expect($("g1e-missed-table")).toBeNull()
  })
})
