// @vitest-environment jsdom
/**
 * BH-1 phase 1 (a BH-1 brief, approved by a): a benchmark's page is its one
 * home. Tabs: Overview, Questions, Runs, Fixes, Coverage (only with a scope), Settings. What moved here: the scope
 * page's Overview, Runs, Benchmark (now Questions), Fixes and Map (now Coverage), and the set page's tabs. The hosted
 * screens are stood in: this pins what the page puts where, each screen's own tests pin the screen.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { Benchmark, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, runSummary } from "../../fixtures"

const api = vi.hoisted(() => ({ listBenchmarks: vi.fn(), listBenchmarkVersions: vi.fn(), listBenchmarkVersionItems: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
const { stub, captured } = vi.hoisted(() => ({
  stub: (name: string) => (props: Record<string, unknown>) => (
    <div data-testid={`stub-${name}`} data-props={JSON.stringify(Object.fromEntries(Object.entries(props).filter(([, v]) => typeof v !== "function" && typeof v !== "object")))} />
  ),
  captured: { setPage: null as Record<string, unknown> | null, runs: [] as RunSummary[], review: null as ((version: number) => void) | null,
    lock: null as ((locked: boolean) => void) | null },
}))
vi.mock("../scope-page/ScopeResults", () => ({ ScopeResults: stub("scope-results") }))
vi.mock("../benchmark/BenchmarkScreen", () => ({ BenchmarkScreen: (props: Record<string, unknown>) => {
  captured.review = props.onStartReview as typeof captured.review
  captured.lock = props.onReviewLock as typeof captured.lock
  return stub("benchmark-screen")(props)
} }))
vi.mock("../benchmarks/BenchmarkView", () => ({ BenchmarkView: stub("benchmark-view") }))
vi.mock("../set/SetPage", () => ({ SetPage: (props: Record<string, unknown>) => {
  captured.setPage = props
  return stub("set-page")(props)
} }))
vi.mock("../home/useSets", async (importOriginal) => ({ ...(await importOriginal<typeof import("../home/useSets")>()),
  useSets: () => ({ loading: false, error: null, groups: [], sets: [], runs: captured.runs, reload: vi.fn(), refresh: vi.fn() }) }))
vi.mock("./BenchmarkSettings", () => ({ BenchmarkSettings: stub("benchmark-settings") }))

import { BenchmarkPage } from "./BenchmarkPage"

const GENERATED: Benchmark = {
  benchmark_id: "finance_revenue", name: "Finance revenue", owner: "owner@example.com", source: "generated", origin: "generated",
  question_set_ref: "main.demo.benchmark_finance_revenue__b3", kind: null, scope_id: "finance-revenue", latest_version: 3,
  created_at: "2026-11-05T09:52:00Z",
}
const AUTHORED: Benchmark = {
  benchmark_id: "finance_checks", name: "finance checks", owner: "member@example.com", source: "authored", origin: "chat",
  question_set_ref: "main.demo.benchmark_finance_checks__b2", kind: null, scope_id: null, latest_version: 2, created_at: "2026-12-04T10:00:00Z",
}
const IMPORTED: Benchmark = {
  benchmark_id: "set_0123456789ab", name: "finance_target", owner: "", source: "imported", origin: "imported",
  question_set_ref: "/Volumes/main/demo/question_sets/finance_target.yaml", kind: "target", scope_id: null, latest_version: 1,
  created_at: "1970-01-01T00:00:00Z",
}
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  captured.runs = []
  api.listBenchmarks.mockResolvedValue([GENERATED, AUTHORED, IMPORTED])
  api.listBenchmarkVersions.mockResolvedValue([{ benchmark_id: AUTHORED.benchmark_id, version: 2, dataset_ref: AUTHORED.question_set_ref }])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const props = (over: Record<string, unknown> = {}) => ({
  access: ACCESS, tab: "overview" as const, onTabChange: vi.fn(), onOpenRun: vi.fn(), onOpenSetup: vi.fn(), onForbidden: vi.fn(),
  onOpenScopeStep: vi.fn(), onBackToBenchmarks: vi.fn(), onOpenBenchmark: vi.fn(), onNewScope: vi.fn(), onOpenChat: vi.fn(), ...over,
})
async function show(p: ReturnType<typeof props>) {
  await act(async () => root.render(<BenchmarkPage {...p} />))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const tabs = () => [...host.querySelectorAll<HTMLElement>("[role='tab']")].map((t) => t.textContent)
const stubProps = (name: string) => JSON.parse(q(`stub-${name}`)!.dataset.props!)

describe("BH-1 a benchmark's page is its one home", () => {
  it("keeps a pending Questions decision from being bypassed through Add, other tabs or keyboard activation", async () => {
    const leaveGuard = { current: null as ((leave: () => void) => void) | null }
    const p = props({ benchmarkId: GENERATED.benchmark_id, tab: "questions", leaveGuard })
    await show(p)
    expect(captured.lock).toBeTypeOf("function")
    await act(async () => captured.lock!(true))
    for (const id of ["g1e-benchmark-page-add-generate", "g1e-benchmark-page-add-chat", "g1e-benchmark-page-add-csv", "g1e-benchmark-tab-overview", "g1e-benchmark-tab-runs"]) {
      expect((q(id) as HTMLButtonElement).disabled, id).toBe(true)
      await act(async () => q(id)!.click())
    }
    await act(async () => { q("g1e-benchmark-tab-questions")!.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true })) })
    expect(p.onTabChange).not.toHaveBeenCalled()
    expect(p.onOpenScopeStep).not.toHaveBeenCalled()
    expect(p.onOpenChat).not.toHaveBeenCalled()
    const leave = vi.fn()
    const prompt = vi.spyOn(window, "confirm").mockReturnValue(false)
    try {
      leaveGuard.current!(leave)
      expect(leave).not.toHaveBeenCalled()
      expect(prompt).toHaveBeenCalledWith(expect.stringContaining("decision"))
    } finally {
      prompt.mockRestore()
    }
    await act(async () => captured.lock!(false))
    leaveGuard.current!(leave)
    expect(leave).toHaveBeenCalledOnce()
    await act(async () => q("g1e-benchmark-tab-overview")!.click())
    expect(p.onTabChange).toHaveBeenCalledExactlyOnceWith("overview")
  })

  it("asks before leaving an in-flight decision via history and holds a previously opened upload", async () => {
    const navigation = new EventTarget()
    const traverse = () => navigation.dispatchEvent(Object.assign(new Event("navigate", { cancelable: true }), {
      navigationType: "traverse", destination: { sameDocument: true },
    }))
    const unload = () => window.dispatchEvent(new Event("beforeunload", { cancelable: true }))
    vi.stubGlobal("navigation", navigation)
    const prompt = vi.spyOn(window, "confirm").mockReturnValue(false)
    try {
      await show(props({ benchmarkId: GENERATED.benchmark_id, tab: "questions" }))
      await act(async () => q("g1e-benchmark-page-add-csv")!.click())
      expect(traverse()).toBe(true)
      await act(async () => captured.lock!(true))
      expect(unload()).toBe(false)
      expect(traverse()).toBe(false)
      expect(prompt).toHaveBeenCalledWith(expect.stringContaining("decision"))
      expect(q("g1e-benchmark-page")!.querySelector("fieldset:disabled")).not.toBeNull()
      prompt.mockReturnValue(true)
      expect(traverse()).toBe(true)
      await act(async () => captured.lock!(false))
      expect(unload()).toBe(true)
      expect(q("g1e-benchmark-page")!.querySelector("fieldset:disabled")).toBeNull()
    } finally {
      prompt.mockRestore()
      vi.unstubAllGlobals()
    }
  })

  it("honors a reviewed version before and after traversal and returns to the version shown", async () => {
    const p = props({ benchmarkId: GENERATED.benchmark_id, tab: "questions", version: 2 })
    await show(p)
    expect(stubProps("benchmark-screen")).toMatchObject({ scopeId: "finance-revenue", version: 2 })
    await show(props({ ...p, version: 3 }))
    expect(stubProps("benchmark-screen").version).toBe(3)
    captured.review!(3)
    expect(p.onOpenScopeStep).toHaveBeenCalledWith("finance-revenue", "review", 3)
  })

  it("explains warehouse startup through the automatic retry on a direct link", async () => {
    vi.useFakeTimers()
    try {
      let finish!: (list: Benchmark[]) => void
      api.listBenchmarks
        .mockRejectedValueOnce(new ApiError("Starting", 503, null, { code: "warehouse_starting", detail: "Starting" }, 3))
        .mockReturnValueOnce(new Promise<Benchmark[]>((resolve) => { finish = resolve }))
      await act(async () => root.render(<BenchmarkPage {...props()} benchmarkId={GENERATED.benchmark_id} />))
      const status = () => host.querySelector('[role="status"]')
      expect(status()?.textContent).toContain("Starting the SQL warehouse")
      expect(status()?.closest('[aria-busy="true"]')).toBeNull()
      await act(async () => { vi.advanceTimersByTime(2999) })
      expect(api.listBenchmarks).toHaveBeenCalledExactlyOnceWith("first_paint")
      await act(async () => { vi.advanceTimersByTime(1) })
      expect(api.listBenchmarks).toHaveBeenCalledTimes(2)
      expect(status()?.textContent).toContain("Starting the SQL warehouse")
      await act(async () => finish([GENERATED]))
      expect(q("g1e-benchmark-page")?.dataset.state).toBe("ready")
      expect(host.textContent).not.toContain("Starting the SQL warehouse")
    } finally {
      vi.useRealTimers()
    }
  })

  it("R1 does not present a stale first-paint version as current when the saved definition changed", async () => {
    api.listBenchmarkVersions.mockResolvedValue([
      { benchmark_id: AUTHORED.benchmark_id, version: 2, dataset_ref: AUTHORED.question_set_ref },
      { benchmark_id: AUTHORED.benchmark_id, version: 3, dataset_ref: "main.demo.benchmark_finance_checks__b3" },
    ])
    captured.runs = [runSummary({ question_set_ref: AUTHORED.question_set_ref! })]
    const onShownRun = vi.fn()
    await show(props({ benchmarkId: AUTHORED.benchmark_id, onShownRun }))
    expect(onShownRun).toHaveBeenLastCalledWith(null)
    expect(q("stub-set-page")).toBeNull()
    expect(host.textContent).toContain("Reload")
  })

  it.each(["chat", "upload"] as const)("R1 a new %s version does not inherit the old asking group", async (origin) => {
    const entry = (version: number) => ({ benchmark_id: AUTHORED.benchmark_id, version, dataset_ref: `main.demo.benchmark_finance_checks__b${version}` })
    api.listBenchmarks.mockResolvedValue([{ ...AUTHORED, origin, latest_version: 5, question_set_ref: entry(5).dataset_ref }])
    api.listBenchmarkVersions.mockResolvedValue([entry(4), entry(5)])
    api.listBenchmarkVersionItems.mockResolvedValue([])
    captured.runs = [runSummary({ question_set_ref: entry(4).dataset_ref, eval_principal_name: "Previous group", status: "partial" })]
    const onShownRun = vi.fn()
    const p = props({ benchmarkId: AUTHORED.benchmark_id, onShownRun })
    await show(p)
    expect(captured.setPage).toMatchObject({ currentVersion: 5, setRef: entry(5).dataset_ref })
    expect(onShownRun).toHaveBeenLastCalledWith(null)
    expect(q("g1e-review-benchmark")?.textContent).toContain("Review benchmark questions")
    await act(async () => q("g1e-review-benchmark")!.click())
    expect(p.onTabChange).toHaveBeenCalledWith("questions")
    expect(p.onOpenRun).not.toHaveBeenCalled()
  })

  it("BH-1 a generated benchmark has every tab, Coverage included, and names where its questions came from", async () => {
    await show(props({ benchmarkId: "finance_revenue" }))
    expect(tabs()).toEqual(["Overview", "Questions", "Runs", "Fixes", "Coverage", "Settings"])
    expect(q("g1e-benchmark-page-origin")?.textContent).toBe("Generated from Finance revenue")
    expect(stubProps("scope-results")).toMatchObject({ scopeId: "finance-revenue", tab: "overview" })
  })

  it("BH-1 the scope page's tabs moved here: Questions is its Benchmark, Coverage its Map, Runs and Fixes its own", async () => {
    for (const [tab, testId, expected] of [
      ["questions", "benchmark-screen", { scopeId: "finance-revenue" }],
      ["runs", "scope-results", { scopeId: "finance-revenue", tab: "runs" }],
      ["fixes", "scope-results", { scopeId: "finance-revenue", tab: "fixes" }],
      ["coverage", "scope-results", { scopeId: "finance-revenue", tab: "map" }],
      ["settings", "benchmark-settings", { scopeId: "finance-revenue" }],
    ] as const) {
      await show(props({ benchmarkId: "finance_revenue", tab }))
      expect(stubProps(testId), tab).toMatchObject(expected)
    }
    // Coverage reaches the scope, a library of sources.
    await show(props({ benchmarkId: "finance_revenue", tab: "coverage" }))
    const p = props({ benchmarkId: "finance_revenue", tab: "coverage" })
    await show(p)
    await act(async () => q("g1e-benchmark-page-open-scope")!.click())
    expect(p.onOpenScopeStep).toHaveBeenCalledWith("finance-revenue", "settings")
  })

  it("BH-1 a benchmark with no scope has no Coverage; its questions are its own view, its runs and fixes the set page's", async () => {
    await show(props({ benchmarkId: "finance_checks" }))
    expect(tabs()).toEqual(["Overview", "Questions", "Runs", "Fixes", "Settings"])
    expect(q("g1e-benchmark-page-origin")?.textContent).toBe("Written in Chat")
    expect(stubProps("set-page")).toMatchObject({ setRef: "main.demo.benchmark_finance_checks__b2", tab: "overview" })
    await show(props({ benchmarkId: "finance_checks", tab: "questions" }))
    expect(stubProps("benchmark-view")).toMatchObject({ benchmarkId: "finance_checks" })
    // A tab it doesn't have opens its Overview.
    await show(props({ benchmarkId: "finance_checks", tab: "coverage" }))
    expect(stubProps("set-page")).toMatchObject({ tab: "overview" })
  })

  it("CH-2: an unrun authored benchmark's set page reads its own versions, so it has its items and Run before any run", async () => {
    const version = (n: number) => ({ benchmark_id: "finance_checks", version: n, dataset_ref: `main.demo.benchmark_finance_checks__b${n}`,
      item_count: null, created_at: null })
    api.listBenchmarkVersions.mockResolvedValue([version(1), version(2)])
    api.listBenchmarkVersionItems.mockResolvedValue([{ question_id: "q1" }, { question_id: "q2" }])
    await show(props({ benchmarkId: "finance_checks" }))

    expect(api.listBenchmarkVersions).toHaveBeenCalledWith("finance_checks")
    expect(api.listBenchmarkVersionItems).toHaveBeenCalledWith("finance_checks", 2)
    const set = captured.setPage as { setRef: string; data: { groups: { current: { ref: string; question_count: number } | null;
      versions: { ref: string }[]; runs: unknown[] }[] } }
    expect(set.setRef).toBe(AUTHORED.question_set_ref)
    const [group] = set.data.groups
    expect(group.versions.map((v) => v.ref)).toEqual([version(2).dataset_ref, version(1).dataset_ref])
    expect(group.current).toMatchObject({ ref: version(2).dataset_ref, question_count: 2 })
    expect(group.runs).toEqual([])
  })

  it("CV1 E: an authored benchmark's set page is hosted: the page's tabs drive it, and it shows no tabs or heading of its own", async () => {
    await show(props({ benchmarkId: "finance_checks", tab: "runs" }))
    expect(captured.setPage).toMatchObject({ tab: "runs", hosted: true })
  })

  it("walk: one h1 per screen. The page's own name is its h1, so the hosted Overview's title (the same name) is a level-2 heading", async () => {
    await show(props({ benchmarkId: "finance_revenue" }))
    expect(q("g1e-benchmark-page")?.querySelector("h1")?.textContent).toBe("Finance revenue")
    expect(stubProps("scope-results")).toMatchObject({ tab: "overview", headingLevel: 2 })
    await show(props({ benchmarkId: "set_0123456789ab", tab: "overview" }))
    expect(stubProps("set-page")).toMatchObject({ tab: "overview", headingLevel: 2 })
    await show(props({ benchmarkId: "finance_revenue", tab: "questions" }))
    expect(stubProps("benchmark-screen")).toMatchObject({ scopeId: "finance-revenue", headingLevel: 2 })
    await show(props({ benchmarkId: "finance_checks", tab: "questions" }))
    expect(stubProps("benchmark-view")).toMatchObject({ benchmarkId: "finance_checks", headingLevel: 2 })
  })

  it("BH-1 Add questions offers Generate (from its scope), Chat and a CSV", async () => {
    const p = props({ benchmarkId: "finance_revenue" })
    await show(p)
    await act(async () => q("g1e-benchmark-page-add-generate")!.click())
    expect(p.onOpenScopeStep).toHaveBeenCalledWith("finance-revenue", "plan")
    await act(async () => q("g1e-benchmark-page-add-chat")!.click())
    expect(p.onOpenChat).toHaveBeenCalledOnce()
    expect(q("g1e-benchmark-page-add-csv")).not.toBeNull()
    // With no scope, Generate starts a scope of its own.
    const a = props({ benchmarkId: "finance_checks" })
    await show(a)
    await act(async () => q("g1e-benchmark-page-add-generate")!.click())
    expect(a.onNewScope).toHaveBeenCalledOnce()
    await act(async () => q("g1e-benchmark-page-add-chat")!.click())
    expect(a.onOpenChat).toHaveBeenCalledWith({ benchmarkId: "finance_checks", name: AUTHORED.name, version: 2 })
  })

  it("BH-1 an old ?set= link resolves to its benchmark: an imported set's ref, or a version's dataset", async () => {
    await show(props({ setRef: IMPORTED.question_set_ref }))
    expect(q("g1e-benchmark-page-origin")?.textContent).toBe("Imported (target)")
    expect(stubProps("set-page")).toMatchObject({ setRef: IMPORTED.question_set_ref })
    const p = props({ setRef: "main.demo.benchmark_finance_checks__b1" })
    await show(p)
    expect(p.onOpenBenchmark).toHaveBeenCalledWith("finance_checks")
  })

  it("BH-1 a benchmark the reader doesn't list says so, with the way Home", async () => {
    await show(props({ benchmarkId: "nope" }))
    expect(q("g1e-benchmark-page-not-found")).not.toBeNull()
  })

  it("wi_ux2_23 (PF1): the page reads the list's first paint once, and its questions tab takes that list, not a read of its own", async () => {
    await show(props({ benchmarkId: "finance_checks", tab: "questions" }))
    expect(api.listBenchmarks).toHaveBeenCalledTimes(1)
    expect(api.listBenchmarks).toHaveBeenCalledWith("first_paint")
    expect(q("g1e-benchmark-page")?.dataset.state).toBe("ready")
  })
})
