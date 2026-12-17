// @vitest-environment jsdom
/**
 * UX-v2-13 (the scope's Benchmark, ux-spec Screen 7) and ADR-058's words on it
 * Versions, the level mix with scored and held out, coverage by
 * domain or asset and shape, the imported sets, the questions, Generate through
 * the Plan with its band, an older version's runs and Compare, and the quality
 * gate's offline legs. Hand-written items.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { CONFIG_EXAMPLE } from "../../fixtures"
import { GLOSSARY, LEVEL_TERM_KEYS, LEVEL_TERM_OF, glossaryEntry, termTokens } from "@/lib/genie-one-eval-glossary"
import { BACK_TO_SCOPES_TEXT, KEY_STRENGTH_LABEL, SCOPES_NOT_BUILT_TEXT } from "@/lib/genie-one-eval-scope"
import { buildAppRouteUrl, parseAppRoute } from "@/lib/navigation"
import type {
  BenchmarkItem, BenchmarkVersionInfo, GenerateRun, KeyStrength, PatternCard, PatternDecision, QuestionShape, Recommendation, Resolution, ResolvedAsset,
  RunRecommendations, RunSummary,
} from "@/types"
import { Shell } from "../shell/Shell"
import { KEY_DISPLAY, LEVELS, WORD_OF } from "./answer-key"
import { OLDER_VERSION_DECIDE_TEXT, READY_NOTHING_TO_DECIDE_TEXT } from "./BenchmarkPanelAdds"
import { FIX_RUNS_READ, NOTHING_GENERATED_FIXES_TEXT, NO_VISIBLE_ASSETS_TEXT, domainCoverageOf, figuresOf, fixRunsOf, isAskable, keyWrongFixesOf, setAsideLineText, setAsideReasonsOf } from "./benchmark-view"
import { GENERATE_POLL_MS } from "./GenerateBand"
import { stopReasonOf, stoppedText } from "./generate-view"
import { OLD_WORDS, findings, primaries, screenText } from "../quality-rules"
import { THEMES, applyTheme, expectDeadEnd } from "../../scope/test-dom"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalBenchmarkItems: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
  listGenieOneEvalImportedQuestions: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  decideGenieOneEvalPattern: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getAskingGroupChoice: vi.fn(),
  checkGenieOneEvalGroup: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import {
  AMBIGUITY_TESTS_TEXT, BENCHMARK_LOAD_ERROR_TEXT, BenchmarkScreen, NO_BENCHMARK_TEXT, NO_MATCH_TEXT, OUT_OF_SCOPE_MEANS_TEXT, SHOW_ALL_TEXT,
} from "./BenchmarkScreen"

const SCOPE = "finance-sales"
const ORDERS = "main.sales.orders"
const REVENUE = "main.finance.mv_revenue"

function version(n: number, over: Partial<BenchmarkVersionInfo> = {}): BenchmarkVersionInfo {
  return { scope_id: SCOPE, benchmark_version: n, scope_version: n + 1, plan_version: n, generate_run_id: null, dataset_ref: `main.g1e.benchmark_synthetic_v${n}`, item_count: 8, created_at: "2026-11-04T10:00:00Z", summary: null, ...over }
}

let seq = 0
function item(strength: KeyStrength, over: Partial<BenchmarkItem> & { asset?: string; shape?: QuestionShape } = {}): BenchmarkItem {
  const { asset = REVENUE, shape = "aggregation", ...rest } = over
  seq += 1
  return {
    item_id: `item${seq}`, scope_id: SCOPE, scope_version: 2, benchmark_version: 1,
    question: `Question ${seq}?`, restatement: `Means ${seq}`,
    item_kind: "keyed", expect: "answer", turns: [], personas: {},
    golden_route: { asset_refs: [{ kind: "metric_view", ref: asset }] } as BenchmarkItem["golden_route"],
    key_strength: strength, provenance: { schema_version: 1, origin: "generated", source: null },
    pattern_id: `revenue.net:${shape}`, qualification: { state: "qualified", reasons: [] } as unknown as BenchmarkItem["qualification"],
    holdout: false, review: "auto_qualified", retired_reason: null, ...rest,
  }
}

const ITEMS: BenchmarkItem[] = [
  item("governed"), item("governed", { shape: "comparison" }), item("trusted", { asset: ORDERS, shape: "top_n" }),
  item("governed", { holdout: true }), item("corroborated", { asset: ORDERS, shape: "lookup" }),
  item("corroborated", { asset: ORDERS, shape: "lookup", holdout: true, review: "reviewed" }),
  item("routing", { golden_route: null, item_kind: "keyed", pattern_id: "agent:lookup" }),
  item("draft", { item_kind: "out_of_scope", golden_route: null, pattern_id: "oos:lookup" }),
  item("governed", { retired_reason: "key_wrong" }),
  item("corroborated", { qualification: { state: "excluded", reasons: ["duplicate:duplicate_of"] } as BenchmarkItem["qualification"] }),
]

const KEY_WRONG_ID = ITEMS.find((i) => i.retired_reason === "key_wrong")!.item_id
const fixRun = (runId: string, benchmarkVersion: number | null, over: Partial<RunSummary> = {}) =>
  ({ run_id: runId, scope_id: SCOPE, benchmark_version: benchmarkVersion, started_at: "2026-11-05T10:00:00Z", ...over }) as RunSummary
const benchFix = (targetRef: string, lever: Recommendation["lever"] = "benchmark_fix") =>
  ({ recommendation_id: `fix:${targetRef}`, lever, target_ref: targetRef }) as Recommendation
const recsOf = (runId: string, recs: Recommendation[]): RunRecommendations =>
  ({ run_id: runId, status: "succeeded", ready: true, groups: [{ owner_role: "question_set_author", owner_ref: "owners", levers: [{ lever: "benchmark_fix", recommendations: recs }] }] })

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1), version(2)] })
  api.listGenieOneEvalBenchmarkItems.mockImplementation(async (_id, n: number) =>
    ({ built: true, data: ITEMS.map((row) => ({ ...row, benchmark_version: n })) }))
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE, version: 4, readiness: {
    scope_version: 3, forecast_governed_or_trusted_share: { value: 0.25, label: "Proposed" }, forecast_certified_or_defined_share: { value: 0.6, label: "Proposed" },
  } } })
  // The lookup pattern (item5 and item6) waits for a look, as the review's approval rule says.
  withPatterns()
  api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: false })
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false })
  api.getGenieOneEvalScopeEstimate.mockImplementation(async (scope_id: string, plan_version: number) => ({
    built: true, data: { scope_id, scope_version: plan_version + 1, plan_version, repeats: 3 },
  }))
  api.getAskingGroupChoice.mockResolvedValue({ name: "Group A", source: "default" })
  api.checkGenieOneEvalGroup.mockImplementation(async (name: string) => ({ name, status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" }))
  api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED_RUN, job_run_id: 1 })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

const STARTED_RUN = "00000000-0000-4000-8000-000000000027"
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const handlers = {
  access: ACCESS, onForbidden: vi.fn(), onOpenPlan: vi.fn(), onStartReview: vi.fn(), onBackToBenchmarks: vi.fn(), onOpenFix: vi.fn(),
  onOpenRun: vi.fn(), onOpenSetup: vi.fn(),
}
async function show(version?: number) {
  await act(async () => root.render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey="bench"><BenchmarkScreen scopeId={SCOPE} version={version} {...handlers} /></Shell>))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll(`[data-testid="${id}"]`)]
const text = (id: string) => q(id)?.textContent ?? ""
const levelCount = (level: string) => host.querySelector(`[data-testid="g1e-bench-level"][data-level="${level}"] [data-testid="g1e-bench-level-count"]`)?.textContent

describe("wi_ux2_20 one set of answer-key words", () => {
  it("wi_ux2_20 the Plan and the review label each strength as the Benchmark does", () => {
    for (const [strength, word] of Object.entries(WORD_OF)) expect(KEY_STRENGTH_LABEL[strength as KeyStrength]).toBe(KEY_DISPLAY[word].word)
  })

  it("wi_ux2_20 the glossary has each word the Benchmark shows, and a stored row's old term reads as one (AC-WI-UX2-20.1)", () => {
    for (const [strength, word] of Object.entries(WORD_OF)) {
      const key = (LEVELS as readonly string[]).includes(strength) ? strength : LEVEL_TERM_OF[strength]
      expect(glossaryEntry(key)?.term, strength).toBe(KEY_DISPLAY[word].word)
      if (key !== strength) expect(glossaryEntry(strength), `${strength} is only a reading`).toBeUndefined()
    }
    expect(glossaryEntry(LEVEL_TERM_OF.gov_or_trusted)?.term).toBe("Certified or Defined")
    expect(glossaryEntry("gov_or_trusted")).toBeUndefined()
    for (const key of LEVEL_TERM_KEYS) {
      const e = glossaryEntry(key)!
      expect(GLOSSARY).toContain(e)
      expect(termTokens(e.term).map((t) => t.key), key).toEqual([key])
    }
    expect(glossaryEntry("certified")!.explanation).toContain("certified definition")
    expect(glossaryEntry("defined")!.explanation).toContain("owner's definition")
    expect(glossaryEntry("inferred")!.explanation).toBe("The calculation or source needs confirmation. Shown apart from the headline")
    for (const key of ["handoff_check", "not_scored"]) expect(glossaryEntry(key)!.explanation, key).toMatch(/^Not a level: /)
  })

  it("wi_ux2_20 no glossary entry says governed, trusted, corroborated, Routing or Draft (AC-WI-UX2-20.4)", () => {
    expect(GLOSSARY.filter((e) => OLD_WORDS.test(`${e.term} ${e.explanation}`)).map((e) => e.key)).toEqual([])
    expect(glossaryEntry("off_route")!.explanation).toContain("other than the Certified or Defined source")
    expect(glossaryEntry("golden_route")!.explanation).toContain("to the Certified or Defined source")
  })

  it("wi_ux2_20 the headline wins at a tie, and certified metric views aren't the level", () => {
    expect(termTokens("46 of 60 (77%) Certified or Defined").map((t) => t.key)).toEqual(["certified_or_defined"])
    expect(termTokens("3 certified metric views · Certified metric views 3")).toEqual([])
    expect(termTokens("Also: Hand-off check 2 · Not scored 1").map((t) => t.key)).toEqual(["handoff_check", "not_scored"])
  })
})

describe("wi_ux2_13 the scope's Benchmark", () => {
  it("wi_ux2_13 opens the newest version as current, with its date, scope version and size", async () => {
    await show()
    expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenCalledWith(SCOPE, 2)
    expect((q("g1e-bench-version") as HTMLSelectElement).value).toBe("2")
    expect([...(q("g1e-bench-version") as HTMLSelectElement).options].map((o) => o.text)).toEqual(["v2 (current)", "v1"])
    expect(q("g1e-page-head")?.textContent).toContain("from scope version 3 · 8 questions")
    expect(q("g1e-bench-older")).toBeNull()
  })

  it("wi_ux2_13 an older version is read-only, says so, and offers the current one back", async () => {
    await show()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenLastCalledWith(SCOPE, 1)
    expect(text("g1e-bench-older-text")).toBe("v1 (used by 0 runs), read-only. Runs on it keep their results.")
    expect(q("g1e-bench-generate")).toBeNull()
    await act(async () => (q("g1e-bench-current") as HTMLButtonElement).click())
    expect(q("g1e-bench-older")).toBeNull()
  })

  it("wi_ux2_22 the Ground truth card and table use the same terms, and one link explains the levels", async () => {
    await show()
    const card = q("g1e-bench-levels")!
    expect(card.querySelector("h2")?.textContent).toBe("Ground truth")
    expect([...q("g1e-bench-questions")!.querySelectorAll("thead th")].map((h) => h.textContent)).toEqual(["Question", "Means", "Ground truth", "From"])
    expect(qa("g1e-bench-level").map((l) => l.querySelector('[data-testid="g1e-level-marker"]')?.textContent)).toEqual(["✓ Certified", "◆ Defined", "◇ Inferred"])
    expect(card.querySelector('[data-testid="g1e-level-explainer-open"]')?.textContent).toBe("What is this based on?")
    await act(async () => (q("g1e-level-explainer-open") as HTMLButtonElement).click())
    expect(q("g1e-level-explainer")?.querySelector("h2")?.textContent).toBe("What is this based on?")
    expect(OLD_WORDS.test(screenText(document.body))).toBe(false)
    expect(screenText(host)).not.toMatch(/\bkeys?\b|vouches|two AI models/i)
  })

  it("keeps an unknown ground truth level distinct from Not scored, including in the held-out split", async () => {
    const unknown = item("future" as KeyStrength)
    const held = item("constructor" as KeyStrength, { holdout: true })
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [unknown, held, item("draft")] })
    await show()
    expect(text("g1e-bench-unlevelled")).toBe("Also: Not scored 1 · Level unavailable 2")
    expect(text("g1e-bench-scored")).toContain("Not scored 1 · Level unavailable 1")
    expect(text("g1e-bench-held-out")).toContain("Level unavailable 1")
    expect(text("g1e-bench-strong")).not.toContain("%")
    expect(host.querySelector('[data-filter="not_scored"]')?.textContent).toBe("○ Not scored 1")
    expect(opener(unknown.item_id).closest("tr")?.textContent).toContain("Level unavailable")
    await openQuestion(unknown.item_id)
    expect(text("g1e-panel-bench-level")).toBe("Level unavailable")
    expect(q("g1e-panel-bench-vouches")).toBeNull()
  })

  it("wi_ux2_13 the level mix counts live questions by level, set-aside ones apart, Inferred shown apart", async () => {
    await show()
    expect([levelCount("certified"), levelCount("defined"), levelCount("inferred")]).toEqual(["4", "0", "2shown apart"])
    expect(q("g1e-bench-strong")?.textContent).toBe("4 of 8 (50%) Certified or Defined")
    expect(q("g1e-bench-unlevelled")?.textContent).toBe("Also: Hand-off check 1 · Not scored 1")
    expect(q("g1e-bench-forecast")?.textContent).toBe("Plan forecast: about 60% Certified or Defined")
    expect(host.querySelector('[data-level="inferred"] [data-testid="g1e-bench-level-bar"]')?.hasAttribute("data-dotted")).toBe(true)
    expect(host.querySelector('[data-level="certified"] [data-testid="g1e-bench-level-bar"]')?.hasAttribute("data-dotted")).toBe(false)
    expect(q("g1e-bench-set-aside")?.textContent).toBe("Also: 1 more generated question was set aside and isn't among the 8")
    expect(q("g1e-bench-why")).toBeNull()
    await act(async () => (q("g1e-bench-why-toggle") as HTMLButtonElement).click())
    expect(qa("g1e-bench-why-reason").map((r) => r.textContent)).toEqual(["1 duplicate"])
  })

  it("wi_ux2_13 more set aside than Set aside lists: the line says how many of them it lists, so the two numbers agree", async () => {
    const summary = { excluded_by_reason: { "duplicate:duplicate_of": 4, "quality:undecidable": 1 } } as unknown as BenchmarkVersionInfo["summary"]
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1), version(2, { summary })] })
    await show()
    expect(q("g1e-bench-set-aside")?.textContent).toBe("Also: 5 more generated questions were set aside and aren't among the 8; 1 of them is listed under Set aside")
    expect(host.querySelector('[data-filter="set_aside"]')?.textContent).toBe("Set aside 1")
    expect(setAsideLineText(1, 8, 1)).toBe("Also: 1 more generated question was set aside and isn't among the 8")
  })

  it("wi_m3g_34 given Defined keys, the card shows Defined between Certified and Inferred and the headline counts it (AC-WI-M3G-34.8)", async () => {
    const live = ITEMS.filter(isAskable)
    const definedCount = live.filter((i) => i.key_strength === "trusted").length
    expect(definedCount).toBeGreaterThan(0)
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({
      built: true, data: ITEMS.map((i) => (i.key_strength === "trusted" ? { ...i, key_strength: "defined" as const } : i)) })
    await show()
    expect(qa("g1e-bench-level").map((l) => l.getAttribute("data-level"))).toEqual(["certified", "defined", "inferred"])
    expect(levelCount("defined")).toBe(String(definedCount))
    expect(levelCount("certified")).toBe(String(4 - definedCount))
    expect(q("g1e-bench-strong")?.textContent).toBe("4 of 8 (50%) Certified or Defined")
  })

  it("wi_ux2_13 the held-out slice: scored and held out, each by level, and its parts add up to its count", async () => {
    await show()
    expect(q("g1e-bench-scored")?.textContent).toBe("Main set6: ✓ Certified 3 · ◆ Defined 0 · ◇ Inferred 1 · Hand-off check 1 · Not scored 1")
    expect(q("g1e-bench-held-out")?.textContent).toBe("Held out2: ✓ Certified 1 · ◆ Defined 0 · ◇ Inferred 1")
    for (const id of ["g1e-bench-scored", "g1e-bench-held-out"]) {
      const [count, parts] = q(id)!.querySelector("dd")!.textContent!.split(": ")
      expect(parts.split(" · ").reduce((sum, p) => sum + Number(p.slice(p.lastIndexOf(" ") + 1)), 0)).toBe(Number(count))
    }
  })

  it("lane B17: each count wraps with its key, never alone on a line, and no line starts with a separator", async () => {
    await show()
    const parts = [...q("g1e-bench-scored")!.querySelectorAll<HTMLElement>('[data-testid="g1e-bench-split-part"]')]
    expect(parts.map((p) => p.textContent)).toEqual(
      ["✓ Certified 3 ·", "◆ Defined 0 ·", "◇ Inferred 1 ·", "Hand-off check 1 ·", "Not scored 1"])
    expect(parts.every((p) => p.className.split(" ").includes("whitespace-nowrap"))).toBe(true)
  })

  it("wi_ux2_13 a hand-off question's Genie Agent is a coverage row named as the Plan names it, never by its ID", async () => {
    const AGENT = "01f0aaaabbbbccccddddeeeeffff0000"
    const handoff = { ...ITEMS.find(isAskable)!, item_id: "handoff-agent", pattern_id: `agent.${AGENT}.lookup:lookup`,
      key_strength: "routing" as const, golden_route: { ...ITEMS.find(isAskable)!.golden_route!, asset_refs: [{ kind: "genie_agent" as const, ref: AGENT }] } }
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [...ITEMS, handoff] })
    await show()
    const labels = qa("g1e-bench-coverage-row").map((r) => r.children[0].textContent)
    expect(labels).toContain("Via a Genie Agent")
    expect(q("g1e-bench-coverage")?.textContent).not.toContain(AGENT)
  })

  it("wi_ux2_13 coverage is asset by question shape over keyed questions; other kinds are counted under it", async () => {
    await show()
    const rows = qa("g1e-bench-coverage-row").map((r) => [...r.children].map((c) => c.textContent))
    expect([...q("g1e-bench-coverage")!.querySelectorAll("thead th")].map((h) => h.textContent)).toEqual(["Asset", "Aggregation", "Lookup", "Comparison", "Top N"])
    // A table or metric view reads by its name, never its three-part path.
    expect(rows).toEqual([["mv_revenue", "2", "0", "1", "0"], ["orders", "0", "2", "0", "1"]].sort((a, b) => a[0].localeCompare(b[0])))
    expect(q("g1e-bench-other-kinds")?.textContent).toBe("Also: out of scope 1")
  })

  it("wi_ux2_13 the filter chips narrow the questions, and search reads the question and what it means", async () => {
    await show()
    const chips = Object.fromEntries(qa("g1e-bench-filter").map((c) => [c.getAttribute("data-filter"), c.textContent]))
    // A level filter carries the level's one marker, as every screen shows it.
    expect(chips).toEqual({ all: "All 8", certified: "✓ Certified 4", defined: "◆ Defined 0", inferred: "◇ Inferred 2", handoff: "↪ Hand-off check 1", not_scored: "○ Not scored 1", held_out: "Held out 2", needs_review: "Needs review 2", set_aside: "Set aside 1", retired: "Retired 1" })
    const pick = async (f: string) => act(async () => (host.querySelector(`[data-filter="${f}"]`) as HTMLButtonElement).click())
    await pick("needs_review")
    expect(qa("g1e-bench-question").map((r) => r.querySelector("[data-testid='g1e-bench-question-open']")?.getAttribute("data-item-id"))).toEqual(["item5", "item6"])
    await pick("set_aside")
    expect(qa("g1e-bench-question")).toHaveLength(1)
    expect(qa("g1e-bench-question")[0].textContent).toContain("Set aside")
    await pick("retired")
    expect(qa("g1e-bench-question")).toHaveLength(1)
    expect(text("g1e-bench-question-retired")).toBe("Retired: the ground truth was marked wrong (benchmark fix)")
    expect(qa("g1e-bench-question")[0].querySelector("[data-testid='g1e-bench-question-open']")?.className).toContain("line-through")
    await pick("all")
    const input = q("g1e-bench-search") as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Means 3")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(qa("g1e-bench-question").map((r) => r.textContent)).toEqual([expect.stringContaining("Means 3")])
  })

  it("wi_ux2_13 a key-wrong question's Retired line links to its Benchmark fix, in the table and the panel (AC-WI-UX2-13.10)", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([
      fixRun("run-other-scope", 1, { scope_id: "another-scope" }),
      fixRun("run-on-v1", 1),
      fixRun("run-on-v2", 2),
    ])
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (runId: string) =>
      ({ built: true, data: recsOf(runId, runId === "run-on-v1" ? [benchFix(`question:${KEY_WRONG_ID}`), benchFix("question:item1", "comment")] : []) }))
    await show()
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.map((c) => c[0])).toEqual(["run-on-v1"])
    await pickFilter("retired")
    const line = q("g1e-bench-question-retired") as HTMLButtonElement
    expect(line.tagName).toBe("BUTTON")
    expect(line.textContent).toContain("Review suggested fix")
    await act(async () => line.click())
    expect(handlers.onOpenFix).toHaveBeenCalledWith("run-on-v1", [`fix:question:${KEY_WRONG_ID}`])
    await openQuestion(KEY_WRONG_ID)
    const panelLine = q("g1e-panel-bench-level") as HTMLButtonElement
    expect(panelLine.tagName).toBe("BUTTON")
    await act(async () => panelLine.click())
    expect(handlers.onOpenFix).toHaveBeenCalledTimes(2)
    expect(handlers.onOpenFix).toHaveBeenLastCalledWith("run-on-v1", [`fix:question:${KEY_WRONG_ID}`])
  })

  it("offers only the run list when a retired question's linked fix lacks an ID", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([fixRun("source", 1)])
    const rec = { ...benchFix(`question:${KEY_WRONG_ID}`), recommendation_id: "" }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf("source", [rec]) })
    await show()
    await pickFilter("retired")
    const link = q("g1e-bench-question-retired")!
    expect(link.textContent).toContain("View run fixes")
    await act(async () => link.click())
    expect(handlers.onOpenFix).toHaveBeenCalledWith("source")
  })

  it("does not link corrections that belong to a different run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([fixRun("source", 1)])
    const rec = benchFix(`question:${KEY_WRONG_ID}`)
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf("other", [rec]) })
    await show()
    await pickFilter("retired")
    expect(q("g1e-bench-question-retired")?.tagName).toBe("SPAN")
    expect(keyWrongFixesOf(ITEMS, [recsOf("source", [{ ...rec, run_id: "other" }])]).size).toBe(0)
  })

  it("wi_ux2_13 with no fix found, or the fixes unread, the Retired line is its reason alone", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([fixRun("run-on-v1", 1)])
    api.listGenieOneEvalRunRecommendations.mockRejectedValue(new ApiError("down", 500))
    await show()
    await pickFilter("retired")
    expect(q("g1e-bench-question-retired")?.tagName).toBe("SPAN")
    expect(text("g1e-bench-question-retired")).toBe("Retired: the ground truth was marked wrong (benchmark fix)")
    expect(handlers.onForbidden).not.toHaveBeenCalled()
  })

  it("wi_ux2_13 the fix is read from the scope's runs before the version, newest first, at most FIX_RUNS_READ", () => {
    const runs = [
      fixRun("a", 1, { started_at: "2026-11-01T00:00:00Z" }), fixRun("b", 1, { started_at: "2026-11-03T00:00:00Z" }),
      fixRun("c", 3), fixRun("d", 2), fixRun("e", 2, { scope_id: "another-scope" }), fixRun("f", null),
      ...Array.from({ length: 6 }, (_, i) => fixRun(`old${i}`, 1, { started_at: "2026-10-01T00:00:00Z" })),
    ]
    expect(fixRunsOf(runs, SCOPE, 3)).toEqual(["d", "b", "a", "old0", "old1"].slice(0, FIX_RUNS_READ))
    const fix = benchFix(`question:${KEY_WRONG_ID}`)
    expect(keyWrongFixesOf(ITEMS, [null, recsOf("x", [fix, fix, { ...fix, recommendation_id: "second" }]),
      recsOf("y", [{ ...fix, recommendation_id: "older" }])]))
      .toEqual(new Map([[KEY_WRONG_ID, { runId: "x", recommendationIds: [`fix:question:${KEY_WRONG_ID}`, "second"] }]]))
    expect(keyWrongFixesOf(ITEMS, [recsOf("x", [benchFix("question:item1")])]).size).toBe(0)
  })

  it("wi_ux2_13 a 501 on the versions says why and links back to the scopes list", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: false })
    await show()
    expect(text("g1e-bench-not-built-text")).toBe(SCOPES_NOT_BUILT_TEXT)
    await act(async () => (q("g1e-bench-not-built-back") as HTMLButtonElement).click())
    expect(handlers.onBackToBenchmarks).toHaveBeenCalledOnce()
  })

  it("wi_ux2_13 a 501 on the questions says why and links back to the scopes list", async () => {
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: false })
    await show()
    expect(text("g1e-bench-items-not-built-text")).toBe(SCOPES_NOT_BUILT_TEXT)
    await act(async () => (q("g1e-bench-items-not-built-back") as HTMLButtonElement).click())
    expect(handlers.onBackToBenchmarks).toHaveBeenCalledOnce()
  })

  it("wi_ux2_13 Regenerate asks first; Create opens the Plan, where the estimate and the cost cap gate it", async () => {
    await show()
    // Run benchmark is the current version's primary; Regenerate sits beside it, outlined (frame 07-benchmark).
    expect(primaries(host)).toEqual(["Run benchmark"])
    expect(q("g1e-bench-regenerate")?.textContent).toBe("Regenerate")
    await act(async () => (q("g1e-bench-regenerate") as HTMLButtonElement).click())
    expect(text("g1e-bench-regenerate-confirm")).toContain(
      "Create v3 from scope v4? v2 stays as it is; runs on v2 keep their results. Held-out questions rotate.",
    )
    expect(primaries(host)).toEqual(["Create v3"])
    expect(document.activeElement).toBe(q("g1e-bench-regenerate-cancel"))
    expect(handlers.onOpenPlan).not.toHaveBeenCalled()
    await act(async () => (q("g1e-bench-regenerate-cancel") as HTMLButtonElement).click())
    expect(q("g1e-bench-regenerate-confirm")).toBeNull()
    expect(document.activeElement).toBe(q("g1e-bench-regenerate"))
    await act(async () => (q("g1e-bench-regenerate") as HTMLButtonElement).click())
    await act(async () => (q("g1e-bench-regenerate-create") as HTMLButtonElement).click())
    expect(handlers.onOpenPlan).toHaveBeenCalledOnce()
  })

  it("wi_ux2_13 the version line, the forecast only for its scope version, and a failed scope read shows neither", async () => {
    await show()
    expect(text("g1e-bench-version-line")).toMatch(/^· generated .*2026 from scope version 3 · 8 questions$/)
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-bench-forecast")).toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScope.mockRejectedValue(new ApiError("no", 403))
    await show()
    expect(q("g1e-bench-forecast")).toBeNull()
    expect(handlers.onForbidden).not.toHaveBeenCalled()
  })

  it("wi_m3g_34 the forecast beside Certified or Defined is api 1.48's share; a scope resolved before it shows none, never the older share", async () => {
    await show()
    expect(q("g1e-bench-forecast")?.textContent).toBe("Plan forecast: about 60% Certified or Defined")
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE, version: 4, readiness: {
      scope_version: 3, forecast_governed_or_trusted_share: { value: 0.25, label: "Proposed" },
    } } })
    await show()
    expect(q("g1e-bench-level")).not.toBeNull()
    expect(q("g1e-bench-forecast")).toBeNull()
    expect(document.body.textContent).not.toContain("25%")
  })

  it("wi_ux2_13 an out-of-scope question expects refusal; a suggested key offers Review ▸ on the current version only", async () => {
    await show()
    const refusal = qa("g1e-bench-question").find((r) => r.querySelector('[data-testid="g1e-bench-question-refusal"]'))!
    expect(refusal.textContent).toContain("Expect refusal")
    expect(refusal.textContent).toContain(OUT_OF_SCOPE_MEANS_TEXT)
    expect(qa("g1e-bench-question-review")).toHaveLength(2)
    // Lane M24h (3 L3-22): Review ▸ opens that question in place, with its pattern's Approve and Reject, never the
    // New scope wizard.
    await act(async () => (qa("g1e-bench-question-review")[0] as HTMLButtonElement).click())
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(handlers.onStartReview).not.toHaveBeenCalled()
    expect(q("g1e-panel-bench")).not.toBeNull()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(qa("g1e-bench-question-review")).toHaveLength(0)
  })

  it("pre-walk review 2 B17: a version whose questions are all retired says so once, never also that no question matches", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1, { item_count: 2 })] })
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [item("governed", { retired_reason: "key_wrong" }), item("governed", { retired_reason: "stale" })] })
    await show()
    expect(q("g1e-bench-nothing")).not.toBeNull()
    expect(q("g1e-bench-no-match")).toBeNull()
  })

  it("wi_ux2_13 nothing generated says why with the usual fixes; set-aside reasons read in the Plan's words, ambiguity tests apart", async () => {
    const aside = (reason: string) => item("governed", { qualification: { state: "excluded", reasons: [reason] } as BenchmarkItem["qualification"] })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1, { item_count: 0 })] })
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [aside("round_trip:key_not_reproduced"), aside("round_trip:key_not_reproduced"), aside("quality:undecidable")] })
    await show()
    expect(text("g1e-bench-nothing-text")).toBe("No questions could be generated: read more than one way, kept as ambiguity tests")
    expect(qa("g1e-bench-why-reason").map((r) => r.textContent)).toEqual(["2 read more than one way, kept as ambiguity tests", "1 the quality judge couldn't decide"])
    expect(q("g1e-bench-nothing")?.textContent).toContain(NOTHING_GENERATED_FIXES_TEXT)
    expect(q("g1e-bench-levels")).toBeNull()
    // A version with no question has nothing to run, so Regenerate stays the primary.
    expect(primaries(host)).toEqual(["Regenerate"])
    expect(q("g1e-bench-run")).toBeNull()

    const summary = { excluded_by_reason: { "duplicate:duplicate_of": 2, "phrase:one_per_cell": 4, "leaks_context:question_in_context": 1 } } as unknown as BenchmarkVersionInfo["summary"]
    expect(setAsideReasonsOf({ summary }, [])).toEqual({ total: 3, reasons: [{ text: "duplicate", count: 2 }, { text: "gives away the answer", count: 1 }] })
    const kept = item("draft", { item_kind: "ambiguous", qualification: { state: "ambiguity_test", reasons: [] } as unknown as BenchmarkItem["qualification"] })
    expect(figuresOf([kept, ...ITEMS]).ambiguityTests).toBe(1)
    expect(figuresOf([kept, ...ITEMS]).live).toBe(figuresOf(ITEMS).live + 1)
    expect(AMBIGUITY_TESTS_TEXT).toBe("read more than one way, kept as ambiguity tests")
  })

  it("wi_ux2_13 the optional review by pattern shows under the current version when a pattern is readable", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns: [] } })
    await show()
    expect(q("g1e-review-start")).toBeNull()
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledExactlyOnceWith(SCOPE, 2)
  })

  it("wi_m3_22_10 a non-owner sees the questions, with Means, Key and SQL Hidden, under the line that says why", async () => {
    const withheld = ITEMS.map((i) => ({ ...i, restatement: "", golden_route: i.golden_route && { ...i.golden_route, sql: null } }))
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: withheld, keysHidden: true })
    await show()
    expect(q("g1e-bench-keys-hidden")?.textContent).toBe("You can see the questions. Ground truth and calculations are hidden because you're not an owner of this scope.")
    const rows = qa("g1e-bench-question")
    expect(rows.length).toBeGreaterThan(0)
    for (const row of rows) {
      expect(row.querySelector("[data-testid='g1e-bench-question-open']")?.textContent).not.toBe("")
      expect(row.querySelector("[data-testid='g1e-bench-means']")?.textContent).toBe("Hidden")
      expect(row.querySelector("[data-testid='g1e-bench-key']")?.textContent).toBe("Hidden")
    }
    await act(async () => (q("g1e-bench-question-open") as HTMLButtonElement).click())
    await flush()
    expect(q("g1e-panel-key-sql")?.textContent).toBe("Hidden")
  })

  it("wi_m3_22_10 an owner's items read whole, with no hidden line", async () => {
    await show()
    expect(q("g1e-bench-keys-hidden")).toBeNull()
    expect(qa("g1e-bench-means").some((m) => m.textContent !== "Hidden")).toBe(true)
  })

  it("lane Q10 the Needs review chip and the review line agree: nothing waits, so neither asks for a look", async () => {
    // Inferred and Not scored questions whose patterns the approval rule calls Ready or decided.
    withPatterns(patternCard({ section: "ready", decision: decision("reject") }))
    await show()
    expect(q("g1e-review-start-line")).not.toBeNull()
    expect(host.querySelector('[data-filter="needs_review"]')).toBeNull()
    expect(qa("g1e-bench-question-review")).toHaveLength(0)
  })

  it("lane Q10 the Needs review chip counts the questions of the patterns the review line says wait", async () => {
    await show()
    expect(text("g1e-review-start-line")).toMatch(/1 pattern/)
    expect(host.querySelector('[data-filter="needs_review"]')?.textContent).toMatch(/2$/)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledExactlyOnceWith(SCOPE, 2)
    await act(async () => (q("g1e-review-start-button") as HTMLButtonElement).click())
    expect(handlers.onStartReview).toHaveBeenCalledWith(2)
  })

  it("wi_ux2_13 no version yet: says what to do, and Generate opens the Plan", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    await show()
    expect(q("g1e-bench-empty")?.textContent).toBe(NO_BENCHMARK_TEXT)
    expect(primaries(host)).toEqual(["Plan and generate"])
  })

  it("wi_ux2_13 a failed read says so with Try again, and a refused one goes to no access", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockRejectedValueOnce(new ApiError("boom", 400))
    await show()
    expect(q("g1e-bench-error")?.textContent).toContain("Couldn't load the benchmark.")
    api.listGenieOneEvalScopeBenchmarks.mockRejectedValueOnce(new ApiError("no", 403))
    await act(async () => root.unmount())
    root = createRoot(host)
    await show()
    expect(handlers.onForbidden).toHaveBeenCalled()
  })
})

function asset(ref: string, via: ResolvedAsset["included_because"], status: ResolvedAsset["status"] = "ok"): ResolvedAsset {
  return { ref, kind: "metric_view", included_because: via, certification: { status: "none", source: null } as unknown as ResolvedAsset["certification"], has_comment: null, use_30d: null, status, read_as: "app_sp" }
}

function generateRun(status: GenerateRun["status"], over: Partial<GenerateRun> = {}): GenerateRun {
  return {
    generate_run_id: "gr", scope_id: SCOPE, scope_version: 4, plan_version: 3, benchmark_version: null, status, phase: "qualify",
    triggered_by: "someone", job_run_id: null, started_at: "2026-11-15T10:00:00Z", finished_at: null, error: null, summary: null,
    progress: { schema_version: 1, planned: 10, generated: 4, ready: 3, set_aside: 1, seconds_left: 130, stop_reason: null, updated_at: "2026-11-15T10:01:00Z" },
    ...over,
  }
}

describe("wi_ux2_13 the Benchmark, part 2: coverage by domain, imported sets, older versions, Generating", () => {
  it("wi_ux2_13 coverage counts by domain for the version's own resolution, and names each domain not covered with why", async () => {
    const resolution = {
      scope_version: 3, excluded: [],
      assets: [
        asset(REVENUE, [{ via: "domain", ref: "Finance" }]),
        asset(ORDERS, [{ via: "explicit", ref: ORDERS }]),
        asset("main.sales.pipeline", [{ via: "domain", ref: "Sales" }]),
        asset("main.sales.quotes", [{ via: "domain", ref: "Sales" }]),
        asset("main.billing.invoices", [{ via: "domain", ref: "Billing" }]),
        asset("main.refunds.lines", [{ via: "domain", ref: "Refunds" }], "no_metadata_access"),
      ],
    } as unknown as Resolution
    const domains = [
      { domain_id: null, tag_key: "Finance",name: "Finance" }, { domain_id: null, tag_key: "Sales",name: "Sales" },
      { domain_id: null, tag_key: "Billing",name: "Billing" }, { domain_id: null, tag_key: "Customer churn",name: "Customer churn" },
      { domain_id: null, tag_key: "Refunds", name: "Refunds" },
    ]
    const access = (identity: string, scope_version = 3) => ({
      built: true,
      data: {
        scope_id: SCOPE, scope_version, identity, checked_at: "2026-11-15T10:00:00Z",
        assets: [
          { ref: "main.sales.pipeline", status: identity === "observed" ? "missing" : "not_confirmed" },
          { ref: "main.sales.quotes", status: identity === "observed" ? "cant_tell" : "not_confirmed" },
          { ref: "main.billing.invoices", status: identity === "observed" ? "readable" : "not_confirmed" },
        ],
      },
    })
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE, version: 3, definition: { domains }, resolution, readiness: null } })
    api.getGenieOneEvalScopeAccess.mockResolvedValue(access("observed"))
    await show()
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledWith(SCOPE)
    expect([...q("g1e-bench-coverage")!.querySelectorAll("thead th")].map((h) => h.textContent)).toEqual(["Domain", "Aggregation", "Lookup", "Comparison", "Top N"])
    expect(qa("g1e-bench-coverage-row").map((r) => [...r.children].map((c) => c.textContent))).toEqual([["Finance", "2", "0", "1", "0"], ["orders", "0", "2", "0", "1"]])
    expect(text("g1e-bench-not-covered")).toBe(
      "⚠ Not covered: Sales (Genie One can't read), Billing (no questions generated), Customer churn (0 assets with data), Refunds (Couldn't establish ground truth)")

    // Before the identity is observed, and for another scope version's access, Genie One's read isn't claimed.
    for (const unclaimed of [access("not_yet_observed"), access("observed", 2), { built: false }]) {
      await act(async () => root.unmount())
      root = createRoot(host)
      api.getGenieOneEvalScopeAccess.mockResolvedValue(unclaimed)
      await show()
      expect(text("g1e-bench-not-covered")).toBe(
        "⚠ Not covered: Sales (no questions generated), Billing (no questions generated), Customer churn (0 assets with data), Refunds (Couldn't establish ground truth)")
    }

    // A scope that has moved on is covered in its own domains: the next tests (AC-WI-UX2-13.15, restated from the
    // earlier rule that fell back to asset rows here).
  })

  // A version's coverage is by the domains of the scope version it was generated from, read at that version.
  const thead = () => [...q("g1e-bench-coverage")!.querySelectorAll("thead th")].map((h) => h.textContent)
  const coverageLabels = () => qa("g1e-bench-coverage-row").map((r) => r.querySelector("th")?.textContent)
  const scopeAtVersion3 = {
    scope_id: SCOPE, version: 3,
    definition: { domains: [{ domain_id: null, tag_key: "Finance",name: "Finance" }, { domain_id: null, tag_key: "Sales",name: "Sales" }, { domain_id: null, tag_key: "Customer churn",name: "Customer churn" }] },
    resolution: {
      scope_version: 3, excluded: [],
      assets: [asset(REVENUE, [{ via: "domain", ref: "Finance" }]), asset(ORDERS, [{ via: "domain", ref: "Sales" }])],
    } as unknown as Resolution,
    readiness: null,
  }
  const scopeMovedOn = {
    scope_id: SCOPE, version: 5,
    definition: { domains: [{ domain_id: null, tag_key: "People", name: "People" }] },
    resolution: { scope_version: 5, excluded: [], assets: [asset("main.hr.staff", [{ via: "domain", ref: "People" }])] } as unknown as Resolution,
    readiness: null,
  }

  it("wi_ux2_13 a version whose scope has moved on is covered in its own domains, read at the version's scope_version", async () => {
    api.getGenieOneEvalScope.mockImplementation((_id: string, v?: number) =>
      Promise.resolve({ built: true, data: v === 3 ? scopeAtVersion3 : scopeMovedOn }))
    await show()
    // v2 is the current version and was generated from scope version 3; the scope is now at 5.
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE, 3)
    expect(thead()).toEqual(["Domain", "Aggregation", "Lookup", "Comparison", "Top N"])
    expect(coverageLabels()).toEqual(["Finance", "Sales"])
    expect(text("g1e-bench-not-covered")).toBe("⚠ Not covered: Customer churn (0 assets with data)")
    expect(text("g1e-bench-coverage")).not.toContain("People")
    expect(q("g1e-bench-domain-unknown")).toBeNull()
  })

  it("wi_ux2_13 a version's scope that can't be read says so in one line and shows asset rows, never another version's domains", async () => {
    api.getGenieOneEvalScope.mockImplementation((_id: string, v?: number) =>
      v === 3 ? Promise.reject(new ApiError("boom", 500)) : Promise.resolve({ built: true, data: scopeMovedOn }))
    await show()
    expect(thead()).toEqual(["Asset", "Aggregation", "Lookup", "Comparison", "Top N"])
    expect(text("g1e-bench-domain-unknown")).toBe("Coverage by domain isn't shown: couldn't read scope version 3. Coverage is by asset.")
    expect(text("g1e-bench-coverage")).not.toContain("People")
    expect(text("g1e-bench-coverage")).not.toContain("Customer churn")
  })

  it("wi_ux2_13 a version with no scope_version says so in one line and reads no scope version", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1), version(2, { scope_version: undefined as unknown as number })] })
    api.getGenieOneEvalScope.mockImplementation((_id: string, v?: number) =>
      Promise.resolve({ built: true, data: v === undefined ? scopeMovedOn : scopeAtVersion3 }))
    await show()
    expect(api.getGenieOneEvalScope.mock.calls.every((call) => call.length === 1)).toBe(true)
    expect(thead()).toEqual(["Asset", "Aggregation", "Lookup", "Comparison", "Top N"])
    expect(text("g1e-bench-domain-unknown")).toBe("Coverage by domain isn't shown: this version's scope version is unknown. Coverage is by asset.")
  })

  it("wi_ux2_13 the matching version reads the scope once, as before: its domains, and no line", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAtVersion3 })
    await show()
    expect(api.getGenieOneEvalScope.mock.calls).toEqual([[SCOPE]])
    expect(thead()).toEqual(["Domain", "Aggregation", "Lookup", "Comparison", "Top N"])
    expect(q("g1e-bench-domain-unknown")).toBeNull()
  })

  it("wi_ux2_13 a domain no complete tag read shows a visible asset for reads 0 assets the app can see, never none, and an unreadable one no answer key", () => {
    const resolution = {
      scope_version: 3, assets: [],
      excluded: [
        { kind: "domain", ref: "Customer churn", reason: "no_visible_tagged_assets" },
        { kind: "domain", ref: "HR", reason: "tags_unreadable" },
      ],
    } as unknown as Resolution
    const domains = [
      { domain_id: null, tag_key: "Customer churn",name: "Customer churn" }, { domain_id: null, tag_key: "HR", name: "HR" },
    ]
    expect(domainCoverageOf([], domains, resolution).notCovered).toEqual([
      { label: "Customer churn", why: NO_VISIBLE_ASSETS_TEXT }, { label: "HR", why: "Couldn't establish ground truth" }])
    expect(NO_VISIBLE_ASSETS_TEXT).toBe("0 assets the app can see")
  })

  it("wi_ux2_13 the imported-set line, and From import lists the imported questions counted in no other figure", async () => {
    const imported_sets = { target: { kind: "target", file: "q4-finance.yaml", ref: "r", version: "1", question_count: 2 }, must_never_break: null }
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1), version(2, { summary: { imported_sets } as unknown as BenchmarkVersionInfo["summary"] })] })
    api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: true, data: [
      { set_kind: "target", question_id: "t1", question: "What was Q4 revenue?", has_reference_sql: true },
      { set_kind: "target", question_id: "t2", question: "Which region grew most?", has_reference_sql: false },
    ] })
    await show()
    expect(api.listGenieOneEvalImportedQuestions).toHaveBeenCalledWith(SCOPE, 2)
    expect(text("g1e-bench-imported-text")).toBe("What we want: q4-finance.yaml (2) ✓ · Must never break: none")
    const chips = Object.fromEntries(qa("g1e-bench-filter").map((c) => [c.getAttribute("data-filter"), c.textContent]))
    expect(chips.all).toBe("All 8")
    expect(chips.from_import).toBe("From import 2")
    await act(async () => (host.querySelector('[data-filter="from_import"]') as HTMLButtonElement).click())
    expect(q("g1e-bench-questions")).toBeNull()
    expect(qa("g1e-bench-imported-question").map((r) => [...r.children].map((c) => c.textContent))).toEqual([
      // Lane Q26i (From reads the one origin map, as the authored benchmark's does.
      ["What was Q4 revenue?", "Imported", "Calculation", "CSV import"],
      ["Which region grew most?", "Imported", "Sources only", "CSV import"],
    ])
    // The imported table's columns are Question, Means, Ground truth (a pill) and From.
    expect([...q("g1e-bench-imported-questions")!.querySelectorAll("thead th")].map((h) => h.textContent)).toEqual(["Question", "Means", "Ground truth", "From"])
    expect(qa("g1e-bench-imported-question").map((r) => r.children[2].querySelector("[data-tone]")?.textContent?.trim())).toEqual(["Calculation", "Sources only"])
    await act(async () => (q("g1e-bench-imported-add") as HTMLButtonElement).click())
    expect(handlers.onOpenPlan).toHaveBeenCalledOnce()
    expect(primaries(host)).toEqual(["Run benchmark"])
  })

  it("wi_ux2_13 an imported-only scope: a banner names the set and says key strength isn't measured, and the imported table shows under it", async () => {
    const imported_sets = { target: { kind: "target", file: "finance-revenue.yaml", ref: "r", version: "1", question_count: 2 }, must_never_break: null }
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1, { summary: { imported_sets } as unknown as BenchmarkVersionInfo["summary"] })] })
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [] })
    api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: true, data: [
      { set_kind: "target", question_id: "t1", question: "What was net revenue by region last quarter?", has_reference_sql: false },
      { set_kind: "target", question_id: "t2", question: "Which customers ordered most in October?", has_reference_sql: false },
    ] })
    await show()
    // The banner's words, then only the imported table.
    expect(q("g1e-bench-imported-only")?.textContent).toBe("Imported set only: finance-revenue.yaml. Imported questions have no ground truth level.")
    expect(q("g1e-bench-imported-questions")).not.toBeNull()
    expect(q("g1e-bench-nothing")).toBeNull()
    expect(q("g1e-bench-levels")).toBeNull()
  })

  it("wi_ux2_13 a version with no imported set reads none for each kind, with Add on the current version only, and asks for no questions", async () => {
    await show()
    expect(text("g1e-bench-imported-text")).toBe("What we want: none · Must never break: none")
    expect(q("g1e-bench-imported-add")).not.toBeNull()
    expect(api.listGenieOneEvalImportedQuestions).not.toHaveBeenCalled()
    expect(host.querySelector('[data-filter="from_import"]')).toBeNull()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-bench-imported")).toBeNull()
  })

  it("compares qualified calculations and expectations even with the same level and preview", async () => {
    api.listGenieOneEvalBenchmarkItems.mockImplementation(async (_s, v: number) => ({
      built: true, data: ITEMS.map(i => ({
        ...i, benchmark_version: v,
        ...(i.item_id === "item1" && { golden_route: { ...i.golden_route, sql: v === 1 ? "SELECT gross" : "SELECT net" } }),
        ...(i.item_id === "item2" && v === 2 && { correction: {
          expected_answer: "Private corrected answer", expected_facts: [], expected_sources: null, corrected_by: "Owner", corrected_at: "now",
        } }),
      })),
    }))
    await show(1)
    await clickTestId("g1e-bench-compare")
    await flush()
    expect(text("g1e-bench-compare-summary")).toBe("Against v2: 0 added · 0 retired · 2 changed")
    expect(text("g1e-bench-compare-group")).toContain("Question 1? · Calculation")
    expect(text("g1e-bench-compare-group")).toContain("Question 2? · Expectations")
    expect(text("g1e-bench-compare-result")).not.toMatch(/SELECT|Private corrected answer/)
  })

  it.each([1, 2])("doesn't infer a change or zero changes when v%s withholds ground truth", async (hidden) => {
    api.listGenieOneEvalBenchmarkItems.mockImplementation(async (_s, v: number) => ({
      built: true, keysHidden: v === hidden,
      data: ITEMS.map(i => ({ ...i, benchmark_version: v, restatement: v === hidden ? "" : i.restatement })),
    }))
    await show(1)
    await clickTestId("g1e-bench-compare")
    await flush()
    expect(text("g1e-bench-compare-summary")).toContain("0 added · 0 retired")
    expect(text("g1e-bench-compare-summary")).not.toMatch(/\d+ changed/)
    expect(text("g1e-bench-compare-result")).toMatch(/ground truth is hidden/i)
    expect(q("g1e-bench-compare-group")).toBeNull()
  })

  it("doesn't count an incomplete version read as retired questions", async () => {
    api.listGenieOneEvalBenchmarkItems.mockImplementation(async (_s, v: number) => ({
      built: true, data: (v === 1 ? ITEMS : ITEMS.slice(1)).map(i => ({ ...i, benchmark_version: v })),
    }))
    await show(1)
    await clickTestId("g1e-bench-compare")
    await flush()
    expect(q("g1e-bench-compare-summary")).toBeNull()
    expect(text("g1e-bench-compare-error")).toContain("Couldn't load both versions")
  })

  it("wi_ux2_13 an older version says how many runs used it, and Compare lists what the current version added, retired and changed", async () => {
    const run = (scope_id: string, benchmark_version: number) => ({ run_id: `${scope_id}-${benchmark_version}`, scope_id, benchmark_version })
    api.listGenieOneEvalRuns.mockResolvedValue([run(SCOPE, 1), run(SCOPE, 1), run(SCOPE, 2), run("another-scope", 1)])
    const oldOnly = item("governed", { question: "Dropped question?" })
    const older = [{ ...ITEMS[1], key_strength: "corroborated" as const }, ...ITEMS.slice(2), oldOnly]
    api.listGenieOneEvalBenchmarkItems.mockImplementation(async (_s: string, v: number) => ({
      built: true, data: (v === 1 ? older : ITEMS).map(i => ({ ...i, benchmark_version: v })),
    }))
    await show()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    // api 1.73: the scope's runs, read by scope_id (only that read carries each run's scope and version).
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, undefined, SCOPE)
    expect(text("g1e-bench-older-text")).toBe("v1 (used by 2 runs), read-only. Runs on it keep their results.")
    expect(q("g1e-bench-compare-result")).toBeNull()
    await act(async () => (q("g1e-bench-compare") as HTMLButtonElement).click())
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(text("g1e-bench-compare-summary")).toBe("Against v2: 1 added · 1 retired · 1 changed")
    const groups = Object.fromEntries(qa("g1e-bench-compare-group").map((g) => [g.getAttribute("data-group"), [...g.querySelectorAll("li")].map((l) => l.textContent)]))
    expect(groups).toEqual({ added: [ITEMS[0].question], retired: ["Dropped question?"], changed: [`${ITEMS[1].question} · Level`] })
    expect(q("g1e-bench-compare")?.getAttribute("aria-expanded")).toBe("true")
  })

  it("wi_ux2_13 an unreadable run list leaves the count out, never a wrong one", async () => {
    api.listGenieOneEvalRuns.mockRejectedValue(new ApiError("boom", 500))
    await show()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(text("g1e-bench-older-text")).toBe("v1, read-only. Runs on it keep their results.")
    expect(handlers.onForbidden).not.toHaveBeenCalled()
  })

  it("wi_ux2_13 Generating shows the band with progress and reads the new version when the run finishes", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalLatestGenerateRun
      .mockResolvedValueOnce({ built: true, data: generateRun("running") })
      .mockResolvedValueOnce({ built: true, data: generateRun("succeeded", { benchmark_version: 3 }) })
    await act(async () => root.render(<BenchmarkScreen scopeId={SCOPE} {...handlers} />))
    for (let i = 0; i < 4; i++) await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(q("g1e-generate-band")?.getAttribute("data-state")).toBe("generating")
    expect(text("g1e-generate-band-text")).toBe("Generating 4 of 10 · 3 kept · 1 set aside · about 2 min left")
    const bar = q("g1e-generate-band-bar")!
    expect([bar.getAttribute("role"), bar.getAttribute("aria-valuenow"), bar.getAttribute("aria-valuemax")]).toEqual(["progressbar", "4", "10"])
    expect(q("g1e-generate-band")?.textContent).toContain("You can leave and return from Benchmarks.")
    expect(api.listGenieOneEvalScopeBenchmarks).toHaveBeenCalledTimes(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(GENERATE_POLL_MS) })
    for (let i = 0; i < 4; i++) await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(q("g1e-generate-band")).toBeNull()
    expect(api.listGenieOneEvalScopeBenchmarks).toHaveBeenCalledTimes(2)
  })

  it("wi_ux2_11 a run stopped at the scope's model-call cap says so, with the run linked and Try again; its version is kept", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    const capped = generateRun("partial", {
      benchmark_version: 2, job_run_url: "https://jobs.example.com/run/1",
      progress: { ...generateRun("partial").progress!, stop_reason: "model_call_cap" },
    })
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: capped })
    await show()
    expect(q("g1e-generate-band")?.getAttribute("data-state")).toBe("stopped")
    expect(text("g1e-generate-band-text")).toBe("Generation stopped at the scope's model-call cap. The questions that qualified are kept.")
    expect(q("g1e-generate-band-job-run")).not.toBeNull()
    await act(async () => (q("g1e-generate-band-retry") as HTMLButtonElement).click())
    expect(handlers.onOpenPlan).toHaveBeenCalledOnce()
  })

  it("wi_ux2_13 a run that stopped before writing a version says why, with Try again through the Plan; one that wrote a version shows no band", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("failed", { progress: { ...generateRun("failed").progress!, stop_reason: "no_llm_endpoint" } }) })
    await show()
    expect(q("g1e-generate-band")?.getAttribute("data-state")).toBe("stopped")
    expect(text("g1e-generate-band-text")).toBe("Generation stopped: no model endpoint is set up.")
    await act(async () => (q("g1e-generate-band-retry") as HTMLButtonElement).click())
    expect(handlers.onOpenPlan).toHaveBeenCalledOnce()
    expect(q("g1e-bench-empty")).not.toBeNull()

    expect(stopReasonOf({ status: "failed", error: "qualify: round_trip_model_missing KeyError", progress: null })).toBe("the second model that checks answers isn't set up")
    expect(stopReasonOf({ status: "cancelled", error: null, progress: null })).toBe("it was cancelled")
    expect(stopReasonOf({ status: "failed", error: "store: brand_new_code Boom", progress: null })).toBe("something went wrong")

    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("failed", { benchmark_version: 2 }) })
    await show()
    expect(q("g1e-generate-band")).toBeNull()
  })
})

const LOOKUP = "revenue.net:lookup"
function patternCard(over: Partial<PatternCard> = {}): PatternCard {
  return { pattern_id: LOOKUP, question: "Question 5?", restatement: "Means 5", key_preview: null, expected_path: [], item_count: 2, key_strength: "corroborated", decision: null, ...over }
}
/** The lookup pattern's card as the backend sends it while it waits: Inferred, undecided (api 1.63). */
function waitingCard(over: Partial<PatternCard> = {}): PatternCard {
  return patternCard({ section: "needs_approval", approval_reasons: ["inferred"], ...over })
}
function decision(value: "approve" | "reject", over: Partial<PatternDecision> = {}): PatternDecision {
  return { scope_id: SCOPE, pattern_id: LOOKUP, decision: value, reason: null, decided_by: "Ana", decided_at: "2026-11-05T10:00:00Z", ...over }
}
const flush = async () => { for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const opener = (id: string) => host.querySelector<HTMLButtonElement>(`[data-testid="g1e-bench-question-open"][data-item-id="${id}"]`)!
async function openQuestion(id: string) {
  opener(id).focus()
  await act(async () => opener(id).click())
  await flush()
}
const press = (key: string) => act(() => { window.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true })) })
const frame = () => act(async () => { await new Promise((resolve) => requestAnimationFrame(() => resolve(null))) })
const pickFilter = (f: string) => act(async () => (host.querySelector(`[data-filter="${f}"]`) as HTMLButtonElement).click())

describe("wi_ux2_13 the Benchmark, part 3: a question opens the Question panel", () => {
  it("shows East's existing approval separately from the renewal for West, even when filtered", async () => {
    withPatterns(waitingCard({ question: "West sales?", waiting_count: 1, approval_blocked: false }))
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS.map(i => ({
      ...i, benchmark_version: 2,
      ...(i.pattern_id === LOOKUP && {
        question: i.item_id === "item6" ? "East sales?" : "West sales?",
        holdout: false, awaiting_approval: i.item_id === "item5",
      }),
    })) })
    await show()
    await openQuestion("item6")
    expect(text("g1e-panel-bench-decision")).toBe("Already approved")
    expect(text("g1e-panel-bench-related")).toContain("West sales?")
    expect(text("g1e-panel-bench-related")).not.toContain("East sales?")
    expect(text("g1e-panel-bench-approve")).toContain("Approve reviewable questions")
    await press("Escape")
    await pickFilter("needs_review")
    await openQuestion("item5")
    expect(text("g1e-panel-bench-decision")).toBe("Left out until approved.")
    expect(text("g1e-panel-bench-related")).toContain("West sales?")
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
  })

  it("names waiting siblings without suggesting that held-out questions will be approved", async () => {
    withPatterns(waitingCard({ waiting_count: 2, approval_blocked: false }))
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS.map(i => ({
      ...i, benchmark_version: 2, review: "auto_qualified", awaiting_approval: i.pattern_id === LOOKUP,
    })) })
    await show()
    await openQuestion("item5")
    expect(text("g1e-panel-bench-related")).toContain("Question 5?")
    expect(text("g1e-panel-bench-related")).not.toContain("Question 6?")
    expect(text("g1e-panel-bench-related")).toContain("Held-out questions stay pending")
  })

  it("does not turn a legacy review tag alone into a confirmed member approval", async () => {
    withPatterns(waitingCard({ waiting_count: 1, approval_blocked: false }))
    await show()
    await openQuestion("item6")
    expect(text("g1e-panel-bench-decision")).toBe("Approval status unavailable")
  })

  it("distinguishes an automatic sibling from an inferred one even without a prior decision", async () => {
    withPatterns(waitingCard({ waiting_count: 1, approval_blocked: false }))
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS.map(i => ({
      ...i, benchmark_version: 2, review: "auto_qualified" as const, awaiting_approval: i.item_id === "item5",
    })) })
    await show()
    await openQuestion("item6")
    expect(text("g1e-panel-bench-decision")).toBe("No approval required")
    await press("Escape")
    await pickFilter("needs_review")
    expect(qa("g1e-bench-question-open").map(b => b.getAttribute("data-item-id"))).toEqual(["item5"])
  })

  it("renews only uncovered members and sends the version visible in Questions", async () => {
    withPatterns(waitingCard({ waiting_count: 1, approval_blocked: false }))
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: decision("approve") })
    await show()
    await pickFilter("needs_review")
    expect(qa("g1e-bench-question-open").map(b => b.getAttribute("data-item-id"))).toEqual(["item5"])
    await openQuestion("item5")
    expect(text("g1e-panel-bench-related")).toContain("1 waiting")
    await act(async () => (q("g1e-panel-bench-approve") as HTMLButtonElement).click())
    await flush()
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE, LOOKUP,
      { decision: "approve", reason: null, benchmark_version: 2 })
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
    expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenCalledTimes(2)
    // The read still says one waiting. Never substitute a whole-pattern approval.
    expect(qa("g1e-bench-question-review")).toHaveLength(1)
  })

  it("does not invite approval through the panel when the remaining coverage cannot be inspected", async () => {
    withPatterns(waitingCard({ waiting_count: 1, approval_blocked: true }))
    await show()
    await openQuestion("item5")
    expect((q("g1e-panel-bench-approve") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-panel-bench-related")).toContain("can’t be reviewed")
  })

  it("respects traversal to a specific version, and never substitutes a missing version", async () => {
    await show(2)
    await show(1)
    expect((q("g1e-bench-version") as HTMLSelectElement).value).toBe("1")
    await show(9)
    expect(text("g1e-bench-missing-version")).toContain("v9")
    expect(q("g1e-bench-run")).toBeNull()
    expect(q("g1e-bench-questions")).toBeNull()
    await act(async () => (q("g1e-bench-current") as HTMLButtonElement).click())
    expect((q("g1e-bench-version") as HTMLSelectElement).value).toBe("2")
  })

  it.each([
    ["another version", { benchmark_version: 1 }],
    ["another scope", { scope_id: "foreign" }],
    ["partial cards", { patterns: [waitingCard()] }],
    ["unreadable sibling", { patterns: [...cards(), null] }],
    ["duplicate sibling", { patterns: [...cards(), waitingCard()] }],
    ["invalid visibility", { viewer_is_owner: false }],
    ["misassigned counts", { patterns: cards(waitingCard({ item_count: 1 })).map((c, i) => i === 1 ? { ...c, item_count: c.item_count + 1 } : c) }],
  ])("no stale panel writes or fake empty status for %s", async (_label, over) => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns: cards(), ...over } })
    await show()
    expect(q("g1e-review-start-line")).toBeNull()
    expect(text("g1e-bench-review-unavailable")).toContain("approval")
    await openQuestion("item5")
    expect(q("g1e-panel-bench-approve")).toBeNull()
    expect(q("g1e-panel-bench-reject")).toBeNull()
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
  })

  it("doesn't count unknown qualifications as live, excluded or zero", async () => {
    const unknown = { ...ITEMS[0], qualification: {} as BenchmarkItem["qualification"] }
    expect(figuresOf([unknown]).live).toBe(0)
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [unknown] })
    await show()
    expect(q("g1e-bench-nothing")).toBeNull()
    expect(q("g1e-bench-levels")).toBeNull()
    expect(q("g1e-bench-error")).not.toBeNull()
  })

  it("keeps a pending and then uncertain decision locked across panel dismissal and sibling navigation", async () => {
    let lose!: (error: Error) => void
    api.decideGenieOneEvalPattern.mockImplementation(() => new Promise((_, reject) => { lose = reject }))
    await show()
    await openQuestion("item5")
    await clickTestId("g1e-panel-bench-approve")
    await press("Escape")
    const locked = async () => {
      for (const id of ["g1e-bench-run", "g1e-bench-version", "g1e-bench-regenerate"]) {
        expect((q(id) as HTMLButtonElement).disabled, id).toBe(true)
      }
      await clickTestId("g1e-bench-run")
      expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    }
    await locked()
    await openQuestion("item6")
    expect((q("g1e-panel-bench-approve") as HTMLButtonElement).disabled).toBe(true)
    await act(async () => lose(new TypeError("connection reset")))
    await press("Escape")
    await locked()
    await openQuestion("item5")
    expect(q("g1e-panel-bench-failed")?.getAttribute("data-outcome")).toBe("unconfirmed")
    expect((q("g1e-panel-bench-reject") as HTMLButtonElement).disabled).toBe(true)
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledOnce()
    let resume!: () => void
    api.listGenieOneEvalScopePatterns.mockImplementationOnce(() => new Promise((resolve) => {
      resume = () => resolve({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns: [] } })
    }))
    withPatterns(patternCard({ decision: decision("approve") }))
    await clickTestId("g1e-panel-bench-reload")
    await locked()
    await act(async () => resume())
    await locked()
    await act(async () => q("g1e-bench-review-unavailable")!.querySelector("button")!.click())
    await flush()
    expect(text("g1e-panel-bench-decision")).toBe("Approved by Ana")
    expect((q("g1e-bench-run") as HTMLButtonElement).disabled).toBe(false)
  })

  it("names matching groups and refreshes decisions for aliases without guessing precedence", async () => {
    const alias = `mv_${LOOKUP}`
    const pair = [waitingCard({ item_count: 1 }), waitingCard({ pattern_id: alias, item_count: 1 })]
    const patterns = [...pair, ...cards().slice(1)]
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS.map((i) =>
      ({ ...i, benchmark_version: 2, pattern_id: i.item_id === "item6" ? alias : i.pattern_id })) })
    const saved = decision("approve")
    api.listGenieOneEvalScopePatterns.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns } })
      .mockResolvedValue({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns:
        patterns.map((card, n) => n < 2 ? { ...card, section: "ready", decision: saved } : card) } })
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: saved })
    await show()
    await openQuestion("item5")
    expect(text("g1e-panel-bench-related")).toContain("1 other question")
    await clickTestId("g1e-panel-bench-approve")
    await flush()
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
    expect(host.querySelector('[data-filter="needs_review"]')).toBeNull()
    await press("j")
    expect(text("g1e-panel-bench-decision")).toBe("Approved by Ana")
  })

  it("wi_ux2_13 Question opens the one Question panel with its ground truth level and basis, pattern count, and Approve and Reject pattern", async () => {
    await show()
    await openQuestion("item5")
    expect(qa("g1e-panel")).toHaveLength(1)
    expect(text("g1e-panel-title")).toBe("Question 5?")
    expect(document.activeElement?.getAttribute("data-testid")).toBe("g1e-panel-title")
    expect(q("g1e-panel-bench-level")?.getAttribute("data-level")).toBe("inferred")
    expect(text("g1e-panel-bench")).toContain("Ground truth")
    expect(text("g1e-panel-bench-vouches")).toBe(KEY_DISPLAY.inferred.vouches)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 2)
    expect(text("g1e-panel-bench-pattern-text")).toBe("Net (orders) · Lookup · 2 questions")
    expect(text("g1e-panel-bench-decision")).toBe("Left out until approved.")
    expect(text("g1e-panel-bench-approve")).toBe("✓ Approve pattern")
    expect(text("g1e-panel-bench-reject")).toBe("✕ Reject pattern")
    expect(q("g1e-panel-bench-read-only")).toBeNull()
  })

  it("wi_ux2_13 J and K step through the table's questions as shown, and closing returns focus to the closed question's row", async () => {
    await show()
    const rows = qa("g1e-bench-question").length
    await openQuestion("item5")
    expect(text("g1e-panel-position")).toBe(`Question 5 of ${rows}`)
    await press("j")
    expect(text("g1e-panel-title")).toBe("Question 6?")
    await press("k")
    await press("k")
    expect(text("g1e-panel-title")).toBe("Question 4?")
    await press("Escape")
    await frame()
    expect(q("g1e-panel")).toBeNull()
    expect(document.activeElement).toBe(opener("item4"))

    await pickFilter("inferred")
    const shown = qa("g1e-bench-question-open").map((b) => b.getAttribute("data-item-id")!)
    await openQuestion(shown[shown.length - 1])
    expect(text("g1e-panel-position")).toBe(`Question ${shown.length} of ${shown.length}`)
    await press("j")
    expect(text("g1e-panel-position")).toBe(`Question ${shown.length} of ${shown.length}`)
  })

  it("wi_ux2_13 Approve pattern stores the decision for the pattern, and its questions no longer need review", async () => {
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: decision("approve") })
    await show()
    await pickFilter("needs_review")
    expect(qa("g1e-bench-question-open").map((b) => b.getAttribute("data-item-id"))).toEqual(["item5", "item6"])
    await openQuestion("item5")
    await act(async () => (q("g1e-panel-bench-approve") as HTMLButtonElement).click())
    await flush()
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE, LOOKUP, { decision: "approve", reason: null })
    expect(text("g1e-panel-bench-decision")).toBe("Approved by Ana")
    expect(q("g1e-panel-bench-saved")).not.toBeNull()
    expect((q("g1e-panel-bench-approve") as HTMLButtonElement).disabled).toBe(true)
    expect(qa("g1e-bench-question-open")).toHaveLength(0)
    expect(text("g1e-panel-position")).toBe("Question")
  })

  it("wi_ux2_13 Reject pattern asks for an optional reason, and a reply that doesn't confirm it closes the buttons until the patterns are read again", async () => {
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: decision("reject", { reason: "something else" }) })
    await show()
    await openQuestion("item5")
    await act(async () => (q("g1e-panel-bench-reject") as HTMLButtonElement).click())
    expect(text("g1e-panel-bench-reject-form")).toMatch(/2 questions.*retire.*can’t undo/)
    const input = q("g1e-panel-bench-reason-input") as HTMLTextAreaElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input, "  wrong period  ")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => (q("g1e-panel-bench-reject-confirm") as HTMLButtonElement).click())
    await flush()
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE, LOOKUP, { decision: "reject", reason: "wrong period" })
    expect(q("g1e-panel-bench-failed")?.getAttribute("data-outcome")).toBe("unconfirmed")
    expect((q("g1e-panel-bench-approve") as HTMLButtonElement).disabled).toBe(true)
    const reads = api.listGenieOneEvalScopePatterns.mock.calls.filter((c) => c[1] === 2).length
    await act(async () => (q("g1e-panel-bench-reload") as HTMLButtonElement).click())
    await flush()
    expect(api.listGenieOneEvalScopePatterns.mock.calls.filter((c) => c[1] === 2)).toHaveLength(reads + 1)
    expect((q("g1e-panel-bench-approve") as HTMLButtonElement).disabled).toBe(false)
  })

  it("wi_ux2_13 a decision moved with J holds for the pattern's other question; an older version shows it read-only", async () => {
    withPatterns(patternCard({ decision: decision("approve") }))
    await show()
    const select = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => { select.value = "1"; select.dispatchEvent(new Event("change", { bubbles: true })) })
    await flush()
    await openQuestion("item5")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 1)
    expect(text("g1e-panel-bench-decision")).toBe("Approved by Ana")
    expect(q("g1e-panel-bench-approve")).toBeNull()
    expect(text("g1e-panel-bench-read-only")).toBe(OLDER_VERSION_DECIDE_TEXT)
    await press("j")
    expect(text("g1e-panel-title")).toBe("Question 6?")
    expect(text("g1e-panel-bench-decision")).toBe("Approved by Ana")
  })

  it("pre-walk 4.3: a Ready pattern is offered no Approve or Reject, as on the review; it says why", async () => {
    withPatterns(patternCard({ section: "ready" }))
    await show()
    await openQuestion("item5")
    expect(q("g1e-panel-bench-approve")).toBeNull()
    expect(q("g1e-panel-bench-reject")).toBeNull()
    expect(text("g1e-panel-bench-decision")).toBe("No approval required")
    expect(text("g1e-panel-bench-ready")).toBe(READY_NOTHING_TO_DECIDE_TEXT)
    expect(READY_NOTHING_TO_DECIDE_TEXT).toBe("Ready to run doesn't guarantee every question will be asked or scored.")
  })

  it("pre-walk 4.2: a rejected pattern has no action to approve or reject again", async () => {
    withPatterns(patternCard({ section: "ready", decision: decision("reject") }))
    await show()
    await openQuestion("item5")
    expect(text("g1e-panel-bench-decision")).toContain("Rejected")
    expect(q("g1e-panel-bench-approve")).toBeNull()
    expect(q("g1e-panel-bench-reject")).toBeNull()
  })

  it("wi_ux2_13 a retired or set-aside question says so instead of a level; a pattern with no asked question has no count and no decision", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: SCOPE, benchmark_version: 2, patterns: [] } })
    await show()
    await pickFilter("retired")
    await openQuestion("item9")
    expect(text("g1e-panel-bench-level")).toBe("Retired: the ground truth was marked wrong (benchmark fix)")
    expect(text("g1e-panel-bench-pattern-text")).toBe("Net (mv_revenue) · Aggregation")
    expect(q("g1e-panel-bench-approve")).toBeNull()
    await press("Escape")
    await frame()
    await pickFilter("set_aside")
    await openQuestion("item10")
    expect(text("g1e-panel-bench-level")).toBe("Set aside: duplicate")
    expect(q("g1e-panel-bench-vouches")).toBeNull()
  })

  it("wi_ux2_13 an unreadable pattern list leaves the count and the decision out, never a wrong one", async () => {
    api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("The warehouse didn't answer.", 400))
    await show()
    await openQuestion("item5")
    expect(text("g1e-panel-bench-pattern-text")).toBe("Net (orders) · Lookup")
    expect(q("g1e-panel-bench-decision")).toBeNull()
    expect(handlers.onForbidden).not.toHaveBeenCalled()
  })
})

describe("wi_ux2_13 the Benchmark's route", () => {
  it("wi_ux2_13 (BH-1) a scope's benchmark step's link opens its benchmark's Questions", () => {
    const url = buildAppRouteUrl({ view: "genie-one-eval", scopeId: SCOPE, scopeStep: "benchmark" }, "https://app.example/?view=genie-one-eval")
    expect(parseAppRoute(new URL(url, "https://app.example/").search))
      .toEqual({ view: "genie-one-eval", benchmarkId: SCOPE.replace(/-/g, "_"), benchmarkTab: "questions" })
  })
})

describe("wi_ux2_20 ADR-058's words on the Benchmark", () => {
  it("wi_ux2_20 the mapping: governed and trusted read Certified, corroborated Inferred, routing the Hand-off check, draft Not scored", () => {
    expect(Object.fromEntries(Object.entries(WORD_OF).map(([s, w]) => [s, KEY_DISPLAY[w].word]))).toEqual({
      governed: "Certified", trusted: "Certified", corroborated: "Inferred", routing: "Hand-off check", draft: "Not scored",
      certified: "Certified", defined: "Defined", inferred: "Inferred",
    })
  })

  it("wi_ux2_20 f141 a version in the levels reads as one in the old words, and Defined counts as itself", () => {
    const NEW_WORD: Partial<Record<KeyStrength, KeyStrength>> = { governed: "certified", trusted: "certified", corroborated: "inferred" }
    const renamed = ITEMS.map((i) => ({ ...i, key_strength: NEW_WORD[i.key_strength] ?? i.key_strength }))
    expect(figuresOf(renamed).words).toEqual(figuresOf(ITEMS).words)
    const defined = ITEMS.map((i) => (i.key_strength === "trusted" ? { ...i, key_strength: "defined" as const } : i))
    const live = ITEMS.filter(isAskable)
    expect(figuresOf(defined).words.defined).toBe(live.filter((i) => i.key_strength === "trusted").length)
    expect(KEY_STRENGTH_LABEL.defined).toBe("Defined")
  })

  it("wi_ux2_20 each level explains what the ground truth is based on", async () => {
    await show()
    for (const level of ["certified", "defined", "inferred"] as const) {
      expect(host.querySelector(`[data-testid="g1e-bench-level"][data-level="${level}"]`)?.textContent).toContain(KEY_DISPLAY[level].vouches)
    }
  })

  it("wi_ux2_20 a stored version is relabelled, never re-graded: the counts are the stored strengths' counts", () => {
    const f = figuresOf(ITEMS)
    const live = ITEMS.filter(isAskable)
    expect(f.words.certified).toBe(live.filter((i) => i.key_strength === "governed" || i.key_strength === "trusted").length)
    expect(f.words.inferred).toBe(live.filter((i) => i.key_strength === "corroborated").length)
    expect(f.words.defined).toBe(0)
  })
})

interface GateState {
  name: string
  arrange?: () => void
  /** What a user does once the screen shows, to reach the state. */
  reach?: () => Promise<void>
  /** Proof the state rendered: an element's test ID. */
  shows: string
  primaries: string[]
  /** Why a state shows other than exactly one primary. */
  why?: string
  deadEnd?: { state: string; reason: string; action: string }
}

const pickVersion = async (v: number) => {
  const select = q("g1e-bench-version") as HTMLSelectElement
  await act(async () => { select.value = String(v); select.dispatchEvent(new Event("change", { bubbles: true })) })
  await flush()
}
const typeSearch = async (value: string) => {
  const input = q("g1e-bench-search") as HTMLInputElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value)
    input.dispatchEvent(new Event("input", { bubbles: true }))
  })
}
const clickTestId = (id: string) => act(async () => (q(id) as HTMLButtonElement).click())
// Pre-walk 4.3: the panel offers Approve and Reject on a pattern that waits for approval, so the gate's panel is one.
function cards(lookup = waitingCard()) {
  return [lookup, ...["revenue.net:aggregation", "revenue.net:comparison", "revenue.net:top_n", "agent:lookup", "oos:lookup"]
    .map((pattern_id, i) => patternCard({ pattern_id, item_count: i === 0 ? 2 : 1, section: "ready" }))]
}
function withPatterns(lookup = waitingCard()) {
  api.listGenieOneEvalScopePatterns.mockImplementation(async (_scope, n?: number) =>
    ({ built: true, data: { scope_id: SCOPE, benchmark_version: n ?? 2, patterns: cards(lookup) } }))
}
const STOPPED = generateRun("failed", { progress: null, error: "phrase: no_llm_endpoint RuntimeError" })
const GATE_DOMAINS = [{ domain_id: null, tag_key: "Finance",name: "Finance" }, { domain_id: null, tag_key: "Customer churn",name: "Customer churn" }]
const GATE_RESOLUTION = { scope_version: 3, excluded: [], assets: [asset(REVENUE, [{ via: "domain", ref: "Finance" }])] } as unknown as Resolution
const IMPORTED_SETS = { target: { kind: "target", file: "q4-finance.yaml", ref: "r", version: "1", question_count: 1 }, must_never_break: null }

/** Each Benchmark state above. */
const BENCHMARK_STATES: GateState[] = [
  { name: "current version", shows: "g1e-bench-questions", primaries: ["Run benchmark"] },
  { name: "loading", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockReturnValue(new Promise(() => {})), shows: "g1e-bench", primaries: [], why: "nothing while loading" },
  {
    name: "no version", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] }), shows: "g1e-bench-empty",
    primaries: ["Plan and generate"], deadEnd: { state: "g1e-bench", reason: NO_BENCHMARK_TEXT, action: "Plan and generate" },
  },
  {
    name: "failed", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockRejectedValue(new ApiError("The warehouse didn't answer.", 400)), shows: "g1e-bench-error",
    primaries: [], why: "Try again isn't filled, as on the run and home screens", deadEnd: { state: "g1e-bench-error", reason: BENCHMARK_LOAD_ERROR_TEXT, action: "Try again" },
  },
  {
    name: "not built", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: false }), shows: "g1e-bench-not-built",
    primaries: [], why: "a 501, a dead end: its way back to the scopes list is a link, not a filled primary",
    deadEnd: { state: "g1e-bench", reason: SCOPES_NOT_BUILT_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
  {
    name: "questions not built", arrange: () => api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: false }), shows: "g1e-bench-items-not-built",
    primaries: ["Run benchmark"], deadEnd: { state: "g1e-bench-items-not-built", reason: SCOPES_NOT_BUILT_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
  { name: "Regenerate asks first", reach: () => clickTestId("g1e-bench-regenerate"), shows: "g1e-bench-regenerate-confirm", primaries: ["Create v3"] },
  { name: "an older version", reach: () => pickVersion(1), shows: "g1e-bench-older", primaries: [], why: "an older version is read-only; ux-spec Screen 7 names no primary for it" },
  {
    name: "an older version, Compare", reach: async () => { await pickVersion(1); await clickTestId("g1e-bench-compare"); await flush() }, shows: "g1e-bench-compare-result",
    primaries: [], why: "an older version is read-only; ux-spec Screen 7 names no primary for it",
  },
  {
    name: "coverage by domain, not covered",
    arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE, version: 3, definition: { domains: GATE_DOMAINS }, resolution: GATE_RESOLUTION, readiness: null } }),
    shows: "g1e-bench-not-covered", primaries: ["Run benchmark"],
  },
  {
    name: "imported sets, From import",
    arrange: () => {
      api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(1), version(2, { summary: { imported_sets: IMPORTED_SETS } as unknown as BenchmarkVersionInfo["summary"] })] })
      api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: true, data: [{ set_kind: "target", question_id: "t1", question: "What was Q4 revenue?", has_reference_sql: false }] })
    },
    reach: () => pickFilter("from_import"), shows: "g1e-bench-imported-question", primaries: ["Run benchmark"],
  },
  { name: "Needs review", reach: () => pickFilter("needs_review"), shows: "g1e-bench-question-review", primaries: ["Run benchmark"] },
  { name: "Set aside", reach: () => pickFilter("set_aside"), shows: "g1e-bench-question", primaries: ["Run benchmark"] },
  { name: "Retired", reach: () => pickFilter("retired"), shows: "g1e-bench-question-retired", primaries: ["Run benchmark"] },
  {
    name: "no question matches", reach: () => typeSearch("no such question"), shows: "g1e-bench-no-match",
    primaries: ["Run benchmark"], deadEnd: { state: "g1e-bench-no-match", reason: NO_MATCH_TEXT, action: SHOW_ALL_TEXT },
  },
  {
    name: "nothing generated",
    arrange: () => api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS.map((i) => ({ ...i, qualification: { state: "excluded", reasons: ["duplicate:duplicate_of"] } as BenchmarkItem["qualification"] })) }),
    shows: "g1e-bench-nothing", primaries: ["Run benchmark"],
    deadEnd: { state: "g1e-bench-nothing", reason: "No questions could be generated", action: "Open the plan" },
  },
  { name: "generating", arrange: () => api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("running") }), shows: "g1e-generate-band-bar", primaries: ["Run benchmark"] },
  {
    name: "stopped",
    arrange: () => {
      api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
      api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: STOPPED })
    },
    shows: "g1e-generate-band-retry", primaries: ["Plan and generate"],
    deadEnd: { state: "g1e-generate-band", reason: stoppedText(STOPPED), action: "Try again" },
  },
  { name: "the Question panel", arrange: withPatterns, reach: () => openQuestion("item5"), shows: "g1e-panel-bench-approve", primaries: ["Run benchmark"] },
  {
    name: "the Question panel, rejecting", arrange: withPatterns,
    reach: async () => { await openQuestion("item5"); await clickTestId("g1e-panel-bench-reject") }, shows: "g1e-panel-bench-reject-form", primaries: ["Run benchmark"],
  },
  {
    name: "the Question panel, an older version", arrange: withPatterns, reach: async () => { await pickVersion(1); await openQuestion("item5") }, shows: "g1e-panel-bench-read-only",
    primaries: [], why: "an older version is read-only; ux-spec Screen 7 names no primary for it",
  },
]

describe.each(THEMES)("wi_ux2_13 the Benchmark through the quality gate's offline legs (AC-WI-UX2-13.12), %s", (theme) => {
  beforeEach(() => applyTheme(theme))
  afterEach(() => applyTheme("light"))
  for (const s of BENCHMARK_STATES) {
    const primary = s.why ? `not yet one primary (${s.why})` : "one primary"
    it(`wi_ux2_13 wi_ux2_10 ${theme}, ${s.name}: no raw text or old answer-key word; ${primary}${s.deadEnd ? "; the reason and one next action" : ""}`, async () => {
      s.arrange?.()
      await show()
      await s.reach?.()
      expect(q(s.shows), s.shows).not.toBeNull()
      expect(document.documentElement.classList.contains("dark")).toBe(theme === "dark")
      expect(findings(screenText(document.body))).toEqual([])
      expect(primaries(document.body)).toEqual(s.primaries)
      if (!s.why) expect(s.primaries).toHaveLength(1)
      if (s.deadEnd) expectDeadEnd(q(s.deadEnd.state) as HTMLElement | null, s.deadEnd.reason, s.deadEnd.action)
    })
  }
})

describe("wi_ux2_10 the Benchmark's scan", () => {
  it("wi_ux2_13 Show all questions clears the search and the filter", async () => {
    await show()
    await pickFilter("needs_review")
    await typeSearch("no such question")
    await clickTestId("g1e-bench-show-all")
    expect((q("g1e-bench-search") as HTMLInputElement).value).toBe("")
    expect(host.querySelector('[data-filter="all"]')?.getAttribute("aria-pressed")).toBe("true")
    expect(qa("g1e-bench-question")).toHaveLength(ITEMS.filter(isAskable).length)
  })

  it("wi_ux2_10 the scan catches an old answer-key word", () => {
    const el = document.createElement("div")
    el.innerHTML = "<p>34 governed</p><p>Corroborated</p><p>Routing keys</p>"
    expect(findings(screenText(el)).map((f) => f.split(":")[0])).toEqual(["an old answer-key word", "an old answer-key word", "an old answer-key word"])
    el.innerHTML = "<p>Governed tags couldn't be read</p><p>No domains to pick: governed tags may be unreadable</p>"
    expect(findings(screenText(el))).toEqual([])
  })
})

describe("wi_ux2_27 Run benchmark on the Benchmark, for the version shown (AC-WI-UX2-27.1)", () => {
  const going = (benchmarkVersion: number) =>
    fixRun(STARTED_RUN, benchmarkVersion, { status: "running", phase: "ask", finished_at: null } as Partial<RunSummary>)

  async function editGroup(name: string) {
    const input = q("g1e-asking-group-name") as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, name)
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
  }

  async function checkGroupB() {
    await clickTestId("g1e-asking-group-change")
    await editGroup("Group B")
    await clickTestId("g1e-asking-group-check")
    expect(api.checkGenieOneEvalGroup).toHaveBeenCalledWith("Group B")
  }

  it.each(["switch version", "regenerate then cancel"])("wi_ux2_27 a checked group belongs only to its mounted version: %s", async (action) => {
    await show()
    await checkGroupB()
    expect(text("g1e-asking-group-line-words")).toContain("Group B")
    if (action === "switch version") await pickVersion(1)
    else {
      await clickTestId("g1e-bench-regenerate")
      expect(q("g1e-bench-run")).toBeNull()
      await clickTestId("g1e-bench-regenerate-cancel")
    }
    expect(text("g1e-asking-group-line-words")).toContain("Group A")
    await clickTestId("g1e-bench-run")
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: version(action === "switch version" ? 1 : 2).dataset_ref, repeats: 3, clear_history: true, asking_group: "Group A",
    })
  })

  it("wi_ux2_27 Run waits for the choice and unfinished edits, then sends the checked group", async () => {
    let finish!: () => void
    api.getAskingGroupChoice.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ name: "Group A", source: "default" })
    }))
    await show()
    const run = q("g1e-bench-run") as HTMLButtonElement
    expect(run.disabled).toBe(true)
    await clickTestId("g1e-bench-run")
    await act(async () => finish())
    expect(run.disabled).toBe(false)
    await clickTestId("g1e-asking-group-change")
    await editGroup("Group B")
    expect(run.disabled).toBe(true)
    await clickTestId("g1e-bench-run")
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    await clickTestId("g1e-asking-group-check")
    expect(text("g1e-asking-group-line-words")).toContain("Group B")
    await clickTestId("g1e-bench-run")
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: version(2).dataset_ref, repeats: 3, clear_history: true, asking_group: "Group B",
    })
  })

  it.each(["edit", "keep current", "unmount"])("wi_ux2_27 ignores a late check after %s", async (action) => {
    let finish!: () => void
    api.checkGenieOneEvalGroup.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ name: "Group B", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    }))
    await show()
    await checkGroupB()
    if (action === "edit") await editGroup("Group C")
    else if (action === "keep current") await clickTestId("g1e-asking-group-change")
    else {
      await clickTestId("g1e-bench-regenerate")
      await clickTestId("g1e-bench-regenerate-cancel")
    }
    await act(async () => finish())
    expect(q("g1e-asking-group-result")).toBeNull()
    expect(text("g1e-asking-group-line-words")).toContain("Group A")
    if (action === "edit") {
      expect((q("g1e-bench-run") as HTMLButtonElement).disabled).toBe(true)
      await clickTestId("g1e-asking-group-change")
    }
    await clickTestId("g1e-bench-run")
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: version(2).dataset_ref, repeats: 3, clear_history: true, asking_group: "Group A",
    })
  })

  it("wi_ux2_27 the current version's Run benchmark is the primary; it runs that version's dataset and opens the run", async () => {
    await show()
    expect(primaries(host)).toEqual(["Run benchmark"])
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, undefined, SCOPE)
    await clickTestId("g1e-bench-run")
    await flush()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE, 2)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v2", repeats: 3, clear_history: true, asking_group: "Group A" })
    expect(handlers.onOpenRun).toHaveBeenCalledWith(STARTED_RUN)
  })

  it("wi_ux2_27 an older version shown runs that version, as a secondary action on the read-only version", async () => {
    await show()
    await pickVersion(1)
    expect(primaries(host)).toEqual([])
    expect(q("g1e-bench-run")?.textContent).toBe("Run benchmark")
    await clickTestId("g1e-bench-run")
    await flush()
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v1", repeats: 3, clear_history: true, asking_group: "Group A" })
  })

  it("wi_ux2_27 while a run of the scope is going, the action reads as running and View run opens it", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([going(2)])
    await show()
    const button = q("g1e-bench-run") as HTMLButtonElement
    expect([button.textContent, button.disabled]).toEqual(["Running…", true])
    expect(text("g1e-bench-run-going")).toBe("A run of this scope is going. View run")
    await act(async () => (q("g1e-bench-run-going")!.querySelector("button") as HTMLButtonElement).click())
    expect(handlers.onOpenRun).toHaveBeenCalledWith(STARTED_RUN)
  })

  it("wi_ux2_27 a refusal shows its reason in words", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("This benchmark version's questions can't be found.", 422))
    await show()
    await clickTestId("g1e-bench-run")
    await flush()
    expect(text("g1e-bench-run-error")).toBe("This benchmark version's questions can't be found.")
    expect(handlers.onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_ux2_27 setup not ready says why and stops the run", async () => {
    await act(async () => root.render(
      <BenchmarkScreen scopeId={SCOPE} {...handlers} access={{ ...ACCESS, config: { ...CONFIG_EXAMPLE, can_start: false } }} />,
    ))
    await flush()
    expect((q("g1e-bench-run") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-bench-run-blocked")).toBe("A required grant is missing. Open setup")
    await act(async () => (q("g1e-bench-run-blocked")!.querySelector("button") as HTMLButtonElement).click())
    expect(handlers.onOpenSetup).toHaveBeenCalledOnce()
  })
})
