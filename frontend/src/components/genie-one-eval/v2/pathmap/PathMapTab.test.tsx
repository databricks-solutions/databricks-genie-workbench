// @vitest-environment jsdom
/**
 * F-161, the run's Path map tab (ux-spec Screen 9, frame 09-pathmap). AC-WI-UX2-15.1's frame parity: one test per
 * element the frame shows, for Map, Route flow, Text view, Not an owner and No path data. AC-WI-M3b-03.1 and 03.2:
 * the replay. The tab's own states: loading, running, not built and failed with its retry.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { FIXTURE_V2 as F, questionIdOf } from "../fixtures-v2"
import { findings, screenText } from "../quality-rules"
import {
  AGENT_REVENUE, FCT_INVOICES, HELD_OUT, MV_REVENUE, PAGE_REVENUE, Q7, Q_NO_PATH, QUESTIONS_WITH_ROUTE, RUN_MAP,
  emptyDetail, erroredDetail, pathMapDetail, q7Detail,
} from "./fixtures-pathmap"
import { KIND_WORD, LEGEND, NO_DATA_BODY, NO_DATA_TITLE, NOT_OWNER, NO_OBSERVED_PATH, PATH_OBSERVED, RUNNING, SHOW_STRIP } from "./pathmap-copy"
import { MAP_BANDS } from "./map-layers"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PathMapTab } from "./PathMapTab"

let host: HTMLDivElement
let root: Root
const calls = { question: [] as string[], fix: 0, filters: [] as { label: string; questionIds: string[] }[] }
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  calls.question = []; calls.fix = 0; calls.filters = []
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_run: string, id: string) => ({
    built: true, data: id === Q7 ? q7Detail() : id === Q_NO_PATH ? emptyDetail() : q7Detail({ question_id: id }),
  }))
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

const $ = <T extends Element = HTMLElement>(sel: string) => host.querySelector<T>(sel)
const $$ = (sel: string) => [...host.querySelectorAll<HTMLElement>(sel)]
const text = (sel: string) => $(sel)?.textContent?.replace(/\s+/g, " ").trim() ?? null

async function settle() {
  for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
}

async function renderTab(over: Partial<Parameters<typeof PathMapTab>[0]> = {}) {
  const detail = pathMapDetail()
  let current = over.questionId ?? Q7
  const props = {
    runId: F.current.run_id, detail, stopped: false, heldOut: HELD_OUT,
    questionId: current, onQuestionChange: (id: string) => { current = id },
    onOpenQuestion: (id: string) => calls.question.push(id), onOpenFix: () => { calls.fix += 1 },
    onOpenQuestions: (f: { label: string; questionIds: string[] }) => calls.filters.push(f), onForbidden: () => {},
    ...over,
  }
  await act(async () => root.render(<PathMapTab {...props} />))
  await settle()
  return props
}

async function chooseView(view: "Map" | "Route flow" | "Text view") {
  const button = $$("[data-testid='g1e-pathmap-views'] button").find((b) => b.textContent === view)!
  await act(async () => button.click())
}

const node = (id: string) => host.querySelector(`[data-node-id="${id}"]`)

describe("wi_ux2_15 frame 09-pathmap, Map: one test per element", () => {
  it("wi_ux2_15 map: the view switch, Map pressed by default, then Route flow and Text view", async () => {
    await renderTab()
    const buttons = $$("[data-testid='g1e-pathmap-views'] button")
    expect(buttons.map((b) => b.textContent)).toEqual(["Map", "Route flow", "Text view"])
    expect(buttons.map((b) => b.getAttribute("aria-pressed"))).toEqual(["true", "false", "false"])
  })
  it("wi_ux2_15 map: the Path, as observed label", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-pathmap-observed']")).toBe(PATH_OBSERVED)
  })
  it("wi_ux2_15 map: the replay picker, on the question replayed", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-replay-label']")).toBe("Replay")
    const select = $<HTMLSelectElement>("[data-testid='g1e-replay-question']")!
    expect(select.getAttribute("aria-label")).toBe("Question to replay")
    expect(select.selectedOptions[0].textContent).toBe(QUESTIONS_WITH_ROUTE[6].question)
    expect(select.options.length).toBe(60)
  })
  it("wi_ux2_15 map: step back and step forward", async () => {
    await renderTab()
    expect($("[data-testid='g1e-replay-back']")?.getAttribute("aria-label")).toBe("Previous step")
    expect($("[data-testid='g1e-replay-forward']")?.getAttribute("aria-label")).toBe("Next step")
  })
  it("wi_ux2_15 map: Play", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-replay-play']")).toBe("▶▶ Play")
  })
  it("wi_ux2_15 map: the step line, Step 3 of 6 · Finding the sources", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-replay-step']")).toBe("Step 3 of 6 · Finding the sources")
  })
  it("wi_ux2_15 map: the domains are a column of their own, Finance with its sub-domain, the whole run shaded by the questions that touched each", async () => {
    await renderTab()
    await act(async () => $$("[data-testid='g1e-pathmap-focus'] button")[1].click())
    expect(node("domain:finance")?.getAttribute("aria-label")).toContain("Finance")
    expect(node("domain:finance_revenue")?.getAttribute("data-column")).toBe("2")
    expect(node("domain:finance")?.getAttribute("data-touched")).toMatch(/^\d+$/)
  })
  it("wi_ux2_15 map: the observed path in step order, Page: Revenue, then the Revenue agent, then fct_invoices_v1", async () => {
    await renderTab()
    const path = [PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES]
    // At step 3 the agent isn't reached yet; at the end each has its number.
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.click())
    expect(path.map((id) => node(id)?.getAttribute("data-step"))).toEqual(["1", "2", "3"])
    // The node reads by its name, in its column, with its step (the flow's words, not a canvas text line).
    expect(node(PAGE_REVENUE)?.getAttribute("aria-label")).toContain("Revenue")
    expect(node(PAGE_REVENUE)?.getAttribute("aria-label")).toContain(`step 1`)
    expect(KIND_WORD.page).toBeTruthy()
  })
  it("wi_ux2_15 map: fct_invoices_v1 hatched as deprecated", async () => {
    await renderTab()
    expect(node(FCT_INVOICES)?.getAttribute("data-deprecated")).toBe("true")
    expect(node(FCT_INVOICES)?.textContent).toContain("⚠")
  })
  it("wi_ux2_15 map: mv_revenue dashed, certified and not cited", async () => {
    await renderTab()
    expect(node(MV_REVENUE)?.getAttribute("data-expected")).toBe("true")
    expect(node(MV_REVENUE)?.textContent).toContain("mv_revenue ✓")
    // Expected, not reached by this question's path: missing, in the expected row.
    expect(node(MV_REVENUE)?.textContent).toContain("Missing")
  })
  it("wi_ux2_15 map: the expected route is drawn dotted between the route's sources (none between one source)", async () => {
    await renderTab()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.click())
    // One expected source is a node, not a route: the flow draws no edge until the route has two of its own.
    expect($$("[data-edge='golden']").length).toBe(0)
    expect(node(MV_REVENUE)?.getAttribute("data-expected")).toBe("true")
  })
  it("lane M map: opens focused on the question replayed, the run's other nodes drawn quiet; Whole run turns the focus off", async () => {
    await renderTab()
    const focus = () => $$("[data-testid='g1e-pathmap-focus'] button")
    expect(focus().map((b) => b.getAttribute("aria-pressed"))).toEqual(["true", "false"])
    // The focus draws the question's own nodes; the rest of the run is in the whole-run view, not as quiet dots.
    expect(node("table:sales.mv_orders")).toBeNull()
    expect(node(FCT_INVOICES)?.getAttribute("data-quiet")).toBeNull()
    await act(async () => focus()[1].click())
    expect(focus().map((b) => b.getAttribute("aria-pressed"))).toEqual(["false", "true"])
    expect(node("table:sales.mv_orders")).not.toBeNull()
    expect($$("[data-quiet]")).toHaveLength(0)
  })
  it("lane M map: the count line states how many held-out questions the run includes, of all of them", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-pathmap-counts']")).toContain(`${HELD_OUT.size} of ${QUESTIONS_WITH_ROUTE.length}`)
  })
  it("lane M map: with no domain on the map, the count line still states its count, never a blank", async () => {
    const graph = { ...RUN_MAP.graph, domains: { ...RUN_MAP.graph.domains, nodes: [] },
      assets: { ...RUN_MAP.graph.assets, nodes: RUN_MAP.graph.assets.nodes.map((n) => ({ ...n, domain_id: null, parent_id: null })) } }
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: { ...RUN_MAP, graph, reason: "domains_unreadable" } })
    await renderTab()
    const line = text("[data-testid='g1e-pathmap-counts']")!
    expect(line).toContain(`${HELD_OUT.size} of ${QUESTIONS_WITH_ROUTE.length}`)
    expect(line).not.toMatch(/:\s*\./)
  })
  it("wi_ux2_15 map: the legend, each encoding named", async () => {
    await renderTab()
    expect($$("[data-legend]").map((e) => e.querySelector(":scope > span")?.textContent)).toEqual(Object.values(LEGEND))
  })
  it("wi_ux2_15 map: the step panel's title", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-step-title']")).toBe("Step 3 of 6 · Finding the sources")
    // W78 (F-120 10.3, Lighthouse heading-order): a top-level section of the tab, so an h2 under the page's h1.
    expect(host.querySelector("[data-testid='g1e-step-title']")?.tagName).toBe("H2")
  })
  it("wi_ux2_15 map: the step panel names what was read, deprecated marked", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-step-read']")).toBe("Read Page: Revenue, fct_invoices_v1 ⚠ Deprecated")
  })
  it("wi_ux2_15 map: the step panel names what was expected instead", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-step-expected']")).toBe("Expected instead: mv_revenue (certified), dashed on the map.")
  })
  it("wi_ux2_15 map: the step panel marks the first divergence from the golden route", async () => {
    await renderTab()
    expect(text("[data-testid='g1e-step-divergence']")).toBe("First divergence from the golden route: here.")
  })
  it("wi_ux2_15 map: the step panel's links to the question and the fix", async () => {
    await renderTab()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-step-open-question']")!.click())
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-step-open-fix']")!.click())
    expect(calls.question).toEqual([Q7])
    expect(calls.fix).toBe(1)
    expect(text("[data-testid='g1e-step-open-question']")).toBe("▸ Open the question")
    expect(text("[data-testid='g1e-step-open-fix']")).toContain("View run fixes")
  })
  it.each([
    { ids: ["only"], label: "Review suggested fix" },
    { ids: ["a", "b", "b", " "], label: "Review 2 related fixes" },
  ])("opens every linked suggestion for the replayed question: $label", async ({ ids, label }) => {
    const onOpenFixes = vi.fn()
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail({ recommendation_ids: ids }) })
    await renderTab({ onOpenFixes })
    const button = $("[data-testid='g1e-step-open-fix']")!
    expect(button.textContent).toBe(label)
    await act(async () => button.click())
    expect(onOpenFixes).toHaveBeenCalledWith(ids.length === 1 ? ["only"] : ["a", "b"])
    expect(calls.fix).toBe(0)
  })
  it("does not link recommendations returned for a different question", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail({ question_id: "other" }) })
    await renderTab({ onOpenFixes: vi.fn() })
    expect($("[data-testid='g1e-step-open-fix']")).toBeNull()
  })
})

describe("wi_ux2_15 frame 09-pathmap, Route flow: one test per element", () => {
  it("wi_ux2_15 route: Route flow pressed", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect($$("[data-testid='g1e-pathmap-views'] button").map((b) => b.getAttribute("aria-pressed"))).toEqual(["false", "true", "false"])
  })
  it("wi_ux2_15 route: the line naming the view, its questions and its bands", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-line']")).toBe("View: Route flow · 60 questions · each column adds up to 60; held-out and not-evaluable questions have bands of their own · select a band to filter the questions")
  })
  it("wi_ux2_15 route: the Domain column, Finance 30, Sales 16, Not evaluable 4, Held out 10", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-domain'] h2")).toBe("Domain (60)")
    expect($$("[data-testid='g1e-flow-domain'] li").map((li) => li.textContent)).toEqual(["Finance 30", "Sales 16", "Not evaluable 4", "Held out 10"])
  })
  it("wi_ux2_15 route: the Route column, On-route 34, Off-route 12, Not evaluable 4, Held out 10", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-route'] h2")).toBe("Route (60)")
    expect($$("[data-testid='g1e-flow-route'] li").map((li) => li.textContent)).toEqual([
      "On-route (a Certified or Defined source reached) 34", "Off-route 12", "Not evaluable 4", "Held out 10",
    ])
  })
  it("wi_ux2_15 route: the Outcome column, all 46 evaluable, Right 33, Wrong 13, Not evaluable 4, Held out 10", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-outcome'] h2")).toBe("Outcome (60)")
    expect(text("[data-testid='g1e-flow-outcome-note']")).toBe("The 46 evaluable questions, right or wrong (not the run's headline score)")
    expect($$("[data-testid='g1e-flow-outcome'] li").map((li) => li.textContent)).toEqual(["✓ Right 33", "✕ Wrong 13", "Not evaluable 4", "Held out 10"])
  })
  it("wi_ux2_15 route: each band filters the questions", async () => {
    await renderTab()
    await chooseView("Route flow")
    const off = $$("[data-testid='g1e-flow-route'] li button").find((b) => b.textContent === "Off-route")!
    await act(async () => off.click())
    expect(calls.filters).toHaveLength(1)
    expect(calls.filters[0].label).toBe("Route: Off-route")
    expect(calls.filters[0].questionIds).toHaveLength(12)
  })
  it("wi_ux2_15 route: the bands between the columns, collapsed", async () => {
    await renderTab()
    await chooseView("Route flow")
    const details = $<HTMLDetailsElement>("[data-testid='g1e-flow-bands']")!
    expect(details.open).toBe(false)
    expect(details.querySelector("summary")?.textContent).toBe("Bands between the columns")
    const rows = [...details.querySelectorAll("table")].map((t) => [...t.querySelectorAll("tbody td:last-child")].reduce((n, td) => n + Number(td.textContent), 0))
    expect(rows).toEqual([60, 60])
  })
  it("wi_ux2_15 route: the definition of on-route and off-route", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-definition']")).toBe("On-route: a Certified or Defined source was reached. Off-route: some other source was used.")
  })
  it("wi_ux2_15 route: the line naming where most wrong answers pass", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-flow-hotspot']")).toBe("Most wrong answers went through: fct_invoices_v1 (5 of 5 wrong) · off-route overall 9 of 12 wrong, on-route 4 of 34")
  })
  it("wi_ux2_15 route: the replay row stays", async () => {
    await renderTab()
    await chooseView("Route flow")
    expect(text("[data-testid='g1e-replay-step']")).toBe("Step 3 of 6 · Finding the sources")
  })
})

describe("wi_ux2_15 frame 09-pathmap, Text view, Not an owner and No path data", () => {
  it("wi_ux2_15 text: Text view pressed", async () => {
    await renderTab()
    await chooseView("Text view")
    expect($$("[data-testid='g1e-pathmap-views'] button").map((b) => b.getAttribute("aria-pressed"))).toEqual(["false", "false", "true"])
  })
  it("wi_ux2_15 text: the same path in words, as an ordered list", async () => {
    await renderTab()
    await chooseView("Text view")
    expect($$("[data-testid='g1e-text-view'] > li").map((li) => li.textContent)).toEqual([
      "Question",
      "Understanding the question",
      "Finding the sources: Page: Revenue, fct_invoices_v1 (deprecated), expected mv_revenue (certified) — first divergence from the golden route",
      "Routing: Revenue agent",
      "Querying: 2 rows",
      "Answering: wrong",
    ])
    expect($("[data-testid='g1e-text-view']")?.tagName).toBe("OL")
  })
  it("HW-3 map: a vertical ladder, the observed route on its rail, the golden route dotted, the divergence rung marked", async () => {
    await renderTab()
    expect($("[data-testid='g1e-ladder']")?.getAttribute("data-layout")).toBe("ladder")
    expect($("[data-testid='g1e-ladder-rail-observed']")).not.toBeNull()
    expect($("[data-testid='g1e-ladder-rail-golden']")).not.toBeNull()
    const rungs = $$("[data-testid='g1e-ladder-rung']")
    expect(rungs.map((r) => r.getAttribute("data-column-label"))).toEqual(MAP_BANDS.map((b) => b.label))
    expect($("[data-testid='g1e-ladder-diverges']")).not.toBeNull()
    // An untouched layer is a thin, quiet rung with its name, not a missing one.
    expect(rungs.some((r) => r.getAttribute("data-empty") === "true")).toBe(true)
  })
  it("HW-3 text: the divergence names the run's wrong turn in its own words, from its diagnosis", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail({ diagnosis: {
      run_id: F.current.run_id, question_id: Q7, step: 2, category: "missing_context", category_label: "Missing context",
      layer: "context", sublayer: null, owner_role: "curator", asset_ref: null, reason: "", confidence: "exact",
      provisional: false, inconsistent: false, secondary: [],
    } }) })
    await renderTab()
    await chooseView("Text view")
    expect(text("[data-testid='g1e-text-divergence']")).toBe("Wrong turn: Finding the sources · Missing context.")
  })
  it("wi_ux2_15 text: the current step in bold", async () => {
    await renderTab()
    await chooseView("Text view")
    const current = $$("[data-testid='g1e-text-view'] > li").filter((li) => li.getAttribute("aria-current") === "step")
    expect(current.map((li) => li.textContent?.slice(0, 19))).toEqual(["Finding the sources"])
    expect(current[0].className).toContain("font-semibold")
  })
  it("wi_ux2_15 notowner: the banner on assets you can't read", async () => {
    const detail = pathMapDetail({ questions: QUESTIONS_WITH_ROUTE.map((q) => (q.question_id === Q7 ? q : { ...q, redaction: { reason: "cites_unreadable_asset" as const, owner_check_incomplete: false } })) })
    await renderTab({ detail })
    expect(text("[data-testid='g1e-pathmap-not-owner']")).toBe(NOT_OWNER)
  })
  it("wi_ux2_15 notowner: a node the viewer can't read is drawn as Hidden, with no name", async () => {
    const detail = pathMapDetail({ questions: QUESTIONS_WITH_ROUTE.map((q) => (q.question_id === Q7 ? q : { ...q, redaction: { reason: "cites_unreadable_asset" as const, owner_check_incomplete: false } })) })
    await renderTab({ detail })
    await act(async () => $$("[data-testid='g1e-pathmap-focus'] button")[1].click())
    const dot = node("table:sales.mv_orders")!
    expect(dot.getAttribute("data-hidden")).toBe("true")
    expect(dot.textContent).toContain("Hidden")
    expect(dot.textContent).not.toContain("mv_orders")
  })
  it("wi_ux2_15 notowner: a redacted question's replay steps read Hidden", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail({ redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false } }) })
    await renderTab()
    await chooseView("Text view")
    expect($$("[data-testid='g1e-text-view'] > li").every((li) => li.textContent?.endsWith(": Hidden"))).toBe(true)
  })
  it("wi_ux2_15 nodata: Nothing observable to draw for this question, the strip as text and Show the strip", async () => {
    await renderTab({ questionId: Q_NO_PATH })
    expect(text("[data-testid='g1e-pathmap-nodata'] h2")).toBe(NO_DATA_TITLE)
    expect(text("[data-testid='g1e-pathmap-nodata'] p")).toBe(NO_DATA_BODY)
    const show = $<HTMLButtonElement>("[data-testid='g1e-pathmap-show-strip']")!
    expect(show.textContent).toBe(SHOW_STRIP)
    await act(async () => show.click())
    expect(calls.question).toEqual([Q_NO_PATH])
    expect($("[data-testid='g1e-estate-map']")).toBeNull()
  })
})

describe("wi_m3b_03 the replay (AC-WI-M3b-03.1, 03.2)", () => {
  const step = () => text("[data-testid='g1e-replay-step']")
  const newest = () => $$("[data-newest='true']").map((e) => e.getAttribute("data-node-id"))
  it("wi_m3b_03 step forward and step back show the events up to that step and highlight the newest node", async () => {
    await renderTab()
    expect(newest()).toEqual([PAGE_REVENUE, FCT_INVOICES])
    expect(node(AGENT_REVENUE)?.getAttribute("data-path") ?? null).toBeNull()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.click())
    expect(step()).toBe("Step 4 of 6 · Routing")
    expect(newest()).toEqual([AGENT_REVENUE])
    expect(node(AGENT_REVENUE)?.getAttribute("data-path")).toBe("true")
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-back']")!.click())
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-back']")!.click())
    expect(step()).toBe("Step 2 of 6 · Understanding the question")
    expect($$("[data-path='true']")).toHaveLength(0)
    expect(text("[data-testid='g1e-step-divergence']")).toBe("First divergence from the golden route: step 3 · Finding the sources.")
  })
  it("wi_m3b_03 scrub jumps to a step", async () => {
    await renderTab()
    const scrub = $<HTMLInputElement>("[data-testid='g1e-replay-scrub']")!
    expect([scrub.min, scrub.max, scrub.value]).toEqual(["1", "6", "3"])
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
      setter.call(scrub, "5")
      scrub.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(step()).toBe("Step 5 of 6 · Querying")
  })
  it("wi_m3b_03 play steps on to the end, then stops", async () => {
    vi.useFakeTimers()
    await renderTab()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-play']")!.click())
    expect(text("[data-testid='g1e-replay-play']")).toBe("▶▶ Pause")
    await act(async () => { vi.advanceTimersByTime(1300) })
    expect(step()).toBe("Step 4 of 6 · Routing")
    await act(async () => { vi.advanceTimersByTime(5000) })
    expect(step()).toBe("Step 6 of 6 · Answering")
    expect(text("[data-testid='g1e-replay-play']")).toBe("▶▶ Play")
  })
  it("wi_m3b_03 arrows step and Space plays", async () => {
    await renderTab()
    const bar = $("[data-testid='g1e-replay']")!
    await act(async () => bar.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true })))
    expect(step()).toBe("Step 4 of 6 · Routing")
    await act(async () => bar.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true })))
    expect(step()).toBe("Step 3 of 6 · Finding the sources")
    await act(async () => bar.dispatchEvent(new KeyboardEvent("keydown", { key: " ", bubbles: true })))
    expect(text("[data-testid='g1e-replay-play']")).toBe("▶▶ Pause")
  })
  it("wi_m3b_03 an errored repeat's replay stops at its error and says so", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: erroredDetail() })
    await renderTab()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.click())
    expect(step()).toBe("Step 4 of 4 · Routing")
    expect($<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.disabled).toBe(true)
    expect(text("[data-testid='g1e-step-errored']")).toBe("This repeat stopped here with an error. Nothing after it was observed.")
  })
  it("wi_m3b_03 a path with no events disables the stepper with No observed path for this question", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: emptyDetail() })
    await renderTab({ questionId: Q_NO_PATH })
    expect(text("[data-testid='g1e-replay-step']")).toBe(NO_OBSERVED_PATH)
    for (const id of ["g1e-replay-back", "g1e-replay-forward", "g1e-replay-play"]) expect($<HTMLButtonElement>(`[data-testid='${id}']`)!.disabled).toBe(true)
    expect($<HTMLInputElement>("[data-testid='g1e-replay-scrub']")!.disabled).toBe(true)
  })
  it("wi_m3b_03 choosing another question replays it", async () => {
    const props = await renderTab()
    const select = $<HTMLSelectElement>("[data-testid='g1e-replay-question']")!
    const spy = vi.fn()
    await act(async () => root.render(<PathMapTab {...props} onQuestionChange={spy} />))
    await act(async () => {
      select.value = questionIdOf(13)
      select.dispatchEvent(new Event("change", { bubbles: true }))
    })
    expect(spy).toHaveBeenCalledWith(questionIdOf(13))
  })
  it("wi_m3b_03 every view reads Path, as observed and nothing says reasoning or thought process", async () => {
    await renderTab()
    for (const view of ["Map", "Route flow", "Text view"] as const) {
      await chooseView(view)
      expect(host.textContent).toContain(PATH_OBSERVED)
      expect(host.textContent).not.toMatch(/reasoning|thought process/i)
    }
  })
})

describe("wi_m3b_07 the tab's states", () => {
  it("never treats a pending or failed replay as an empty path in Map or Text view", async () => {
    let fail!: (error: Error) => void
    api.getGenieOneEvalRunQuestion.mockReturnValueOnce(new Promise((_, reject) => { fail = reject }))
    await renderTab()
    expect(text("[data-testid='g1e-replay-step']")).toContain("Reading")
    expect(host.textContent).not.toContain(NO_OBSERVED_PATH)
    await chooseView("Text view")
    expect(host.textContent).not.toContain(NO_OBSERVED_PATH)
    await act(async () => fail(new ApiError("Missing", 404)))
    expect(host.textContent).not.toContain(NO_OBSERVED_PATH)
    await act(async () => $("[data-testid='g1e-step-load-error'] button")!.click())
    expect($("[data-testid='g1e-text-view']")).not.toBeNull()
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(2)
  })

  it("does not request steps or show a map belonging to a different run", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValueOnce({ built: true, data: { ...RUN_MAP, run_id: "other" } })
    await renderTab()
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
    expect($("[data-testid='g1e-pathmap-error']")).not.toBeNull()
    await act(async () => $("[data-testid='g1e-pathmap-retry']")!.click())
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledExactlyOnceWith(F.current.run_id, Q7)
  })

  it("wi_m3b_07 a running map says it fills in once graded, with Check again", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: { ...RUN_MAP, status: "running" } })
    await renderTab()
    expect(text("[data-testid='g1e-pathmap-running'] p")).toBe(RUNNING)
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-pathmap-running'] button")!.click())
    await settle()
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledTimes(2)
  })
  it("wi_m3b_07 a failed map request shows its error and a retry that loads it", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValueOnce(new ApiError("Reading the run's map failed", 500))
    await renderTab()
    expect(text("[data-testid='g1e-pathmap-error'] p")).toBe("Couldn't load the Path map.")
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-pathmap-retry']")!.click())
    await settle()
    expect($("[data-testid='g1e-pathmap-error']")).toBeNull()
    expect($("[data-testid='g1e-ladder']")).not.toBeNull()
  })
  it("wi_m3b_07 a map route not in this version says so", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: false, detail: "Not built" })
    await renderTab()
    expect(text("[data-testid='g1e-pathmap-not-built']")).toBe("The Path map isn't in this version yet.")
  })
  it("wi_ux2_15 a real run's map: the Held out band from each question's held_out, no held-out list passed", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({
      built: true, data: { ...RUN_MAP, questions: RUN_MAP.questions.map((q) => (HELD_OUT.has(q.question_id) ? { ...q, held_out: true } : q)) },
    })
    await renderTab({ heldOut: undefined })
    await chooseView("Route flow")
    expect($$("[data-testid='g1e-flow-domain'] li").map((li) => li.textContent)).toEqual(["Finance 30", "Sales 16", "Not evaluable 4", "Held out 10"])
  })
  it("wi_ux2_15 a real run's map: a missing_definition node drawn as a ghost, never as an expected source", async () => {
    const ghost = "missing_definition:question:q7"
    api.getGenieOneEvalRunMap.mockResolvedValue({
      built: true, data: {
        ...RUN_MAP,
        graph: { ...RUN_MAP.graph, assets: { ...RUN_MAP.graph.assets, nodes: [...RUN_MAP.graph.assets.nodes, {
          id: ghost, label: "net revenue", kind: "missing_definition", domain_id: "domain:finance_revenue",
          parent_id: "domain:finance_revenue", parent_name: "Revenue", x: 0, y: 0, size: 1,
        }] } },
        questions: RUN_MAP.questions.map((q) => (q.question_id === Q7 ? { ...q, missing_ids: [...q.missing_ids, ghost] } : q)),
      },
    })
    await renderTab()
    expect(node(ghost)?.getAttribute("data-ghost")).toBe("true")
    expect(node(ghost)?.textContent).toContain("\"net revenue\"")
    expect(text("[data-testid='g1e-step-expected']")).toBe("Expected instead: mv_revenue (certified), dashed on the map.")
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-replay-forward']")!.click())
    expect($$("[data-edge='golden']").length).toBe(0)  // the route has no edge to the ghost, nor between one source and it
    expect(node(ghost)?.getAttribute("data-expected")).toBeNull()
  })
  it("wi_m3b_07 the display guard: no raw ID and no rule broken on any view", async () => {
    await renderTab()
    for (const view of ["Map", "Route flow", "Text view"] as const) {
      await chooseView(view)
      expect(findings(screenText(host))).toEqual([])
      for (const t of [...host.querySelectorAll("text")]) expect(displayProblems(t.textContent ?? "")).toEqual([])
    }
  })
})
