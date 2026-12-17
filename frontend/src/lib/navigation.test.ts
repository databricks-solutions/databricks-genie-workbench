import { describe, expect, it } from "vitest"
import { BENCHMARK_TABS, buildAppRouteUrl, parseAppRoute, routesEqual } from "./navigation"

describe("app navigation routes", () => {
  it("defaults to the Agent list", () => {
    expect(parseAppRoute("")).toEqual({ view: "list" })
  })

  it("restores a directly linked optimization run", () => {
    expect(parseAppRoute("?view=detail&space=agent-1&tab=optimize&run=run-1")).toEqual({
      view: "detail",
      spaceId: "agent-1",
      tab: "optimize",
      runId: "run-1",
    })
  })

  it("infers detail view from a space and rejects invalid tabs", () => {
    expect(parseAppRoute("?space=agent-1&tab=unknown&run=run-1")).toEqual({
      view: "detail",
      spaceId: "agent-1",
      tab: "score",
    })
  })

  it("does not retain a run outside the Optimize tab", () => {
    expect(parseAppRoute("?view=detail&space=agent-1&tab=history&run=run-1")).toEqual({
      view: "detail",
      spaceId: "agent-1",
      tab: "history",
    })
  })

  it("preserves platform parameters while replacing app navigation", () => {
    expect(buildAppRouteUrl(
      { view: "detail", spaceId: "agent-1", tab: "optimize", runId: "run-1" },
      "https://example.test/apps/workbench?o=123&view=admin#section",
    )).toBe("/apps/workbench?o=123&view=detail&space=agent-1&tab=optimize&run=run-1#section")
  })

  it("compares all persisted route fields", () => {
    expect(routesEqual(
      { view: "detail", spaceId: "agent-1", tab: "optimize", runId: "run-1" },
      { view: "detail", spaceId: "agent-1", tab: "optimize", runId: "run-1" },
    )).toBe(true)
    expect(routesEqual(
      { view: "detail", spaceId: "agent-1", tab: "optimize", runId: "run-1" },
      { view: "detail", spaceId: "agent-1", tab: "optimize" },
    )).toBe(false)
  })
})

describe("wi_m3g_16 Genie One Eval scope routes (A-06)", () => {
  const here = "https://app.example.com/?view=genie-one-eval"

  it("wi_m3g_16 a scope and its step round-trip through the URL", () => {
    for (const route of [
      { view: "genie-one-eval" as const, scopeId: "finance-revenue", scopeStep: "scope" as const },
      { view: "genie-one-eval" as const, scopeId: "finance-revenue", scopeStep: "plan" as const },
      { view: "genie-one-eval" as const, scopeId: "finance-revenue", scopeStep: "review" as const },
      { view: "genie-one-eval" as const, scopeId: "finance-revenue", scopeStep: "review" as const, benchmarkVersion: 3 },
      // A scope named `new` is a scope like any other, at either step.
      { view: "genie-one-eval" as const, scopeId: "new", scopeStep: "scope" as const },
      { view: "genie-one-eval" as const, scopeId: "new", scopeStep: "plan" as const },
      { view: "genie-one-eval" as const, newScope: true as const },
    ]) {
      expect(parseAppRoute(new URL(buildAppRouteUrl(route, here), here).search)).toEqual(route)
    }
  })

  it("BH-1 an old scope tab's link opens its benchmark's tab; the scope keeps its Settings", () => {
    // The lead's BH-1 brief: a benchmark's page is its one home; old links keep working. A scope's
    // generated benchmark is keyed by its scope key (the scope's ID with "-" written as "_").
    const tabs = { overview: "overview", runs: "runs", benchmark: "questions", fixes: "fixes", map: "coverage" } as const
    for (const [step, benchmarkTab] of Object.entries(tabs)) {
      expect(parseAppRoute(`?view=genie-one-eval&scope=finance-revenue&step=${step}`))
        .toEqual({ view: "genie-one-eval", benchmarkId: "finance_revenue", benchmarkTab })
    }
    const settings = { view: "genie-one-eval" as const, scopeId: "finance-revenue", scopeStep: "settings" as const }
    expect(buildAppRouteUrl(settings, here)).toBe("/?view=genie-one-eval&scope=finance-revenue&step=settings")
    expect(parseAppRoute(new URL(buildAppRouteUrl(settings, here), here).search)).toEqual(settings)
  })

  it("BH-1 a benchmark's page and each of its tabs round-trip through the URL", () => {
    for (const benchmarkTab of BENCHMARK_TABS) {
      const route = { view: "genie-one-eval" as const, benchmarkId: "finance_checks", benchmarkTab }
      expect(buildAppRouteUrl(route, here)).toBe(`/?view=genie-one-eval&benchmark=finance_checks&tab=${benchmarkTab}`)
      expect(parseAppRoute(new URL(buildAppRouteUrl(route, here), here).search)).toEqual(route)
    }
    // No tab, or one it doesn't have, is its Overview; a version link keeps its version.
    expect(parseAppRoute("?view=genie-one-eval&benchmark=finance_checks")).toEqual({ view: "genie-one-eval", benchmarkId: "finance_checks", benchmarkTab: "overview" })
    expect(parseAppRoute("?view=genie-one-eval&benchmark=finance_checks&tab=map")).toEqual({ view: "genie-one-eval", benchmarkId: "finance_checks", benchmarkTab: "overview" })
    expect(parseAppRoute("?view=genie-one-eval&benchmark=finance_checks&version=2"))
      .toEqual({ view: "genie-one-eval", benchmarkId: "finance_checks", benchmarkTab: "overview", benchmarkVersion: 2 })
  })

  it("BH-1 the benchmarks list is Home; UI-2: the old Scopes link opens Benchmarks, and its URL is Benchmarks' own", () => {
    expect(parseAppRoute("?view=genie-one-eval&benchmarks=1")).toEqual({ view: "genie-one-eval" })
    const old = parseAppRoute("?view=genie-one-eval&scopes=1")
    expect(old).toEqual({ view: "genie-one-eval", benchmarks: true })
    expect(buildAppRouteUrl(old, "https://app.example.com/?view=genie-one-eval&scopes=1")).toBe("/?view=genie-one-eval")
  })

  it("DOC-5 (moved by the 2026-12-11 decision): the old ?view=genie-one-eval&tab=how link redirects to How It Works' Genie One Eval tab", () => {
    expect(parseAppRoute("?view=genie-one-eval&tab=how")).toEqual({ view: "how-it-works", howItWorksTab: "genie-one-eval" })
    expect(parseAppRoute(new URL(buildAppRouteUrl(parseAppRoute("?view=genie-one-eval&tab=how"), here), here).search))
      .toEqual({ view: "how-it-works", howItWorksTab: "genie-one-eval" })
  })

  it("BH-1 an old ?set= link keeps its set; the page resolves it to its benchmark", () => {
    expect(parseAppRoute("?view=genie-one-eval&set=%2FVolumes%2Fc%2Fs%2Fquestion_sets%2Ft.yaml&tab=runs"))
      .toEqual({ view: "genie-one-eval", questionSet: "/Volumes/c/s/question_sets/t.yaml", scopeTab: "runs" })
  })

  it("wi_m3g_16 a missing or unknown step is the picker", () => {
    expect(parseAppRoute("?view=genie-one-eval&scope=finance-revenue")).toEqual({ view: "genie-one-eval", scopeId: "finance-revenue", scopeStep: "scope" })
    expect(parseAppRoute("?view=genie-one-eval&scope=finance-revenue&step=report")).toEqual({ view: "genie-one-eval", scopeId: "finance-revenue", scopeStep: "scope" })
  })

  it("wi_m3g_16 creating a scope is its own route state, apart from every scope ID (review r1 P1-4)", () => {
    expect(parseAppRoute("?view=genie-one-eval&new_scope=1")).toEqual({ view: "genie-one-eval", newScope: true })
    expect(buildAppRouteUrl({ view: "genie-one-eval", newScope: true }, here)).toBe("/?view=genie-one-eval&new_scope=1")
    // The ID `new` is an existing scope, and plans.
    expect(parseAppRoute("?view=genie-one-eval&scope=new&step=plan")).toEqual({ view: "genie-one-eval", scopeId: "new", scopeStep: "plan" })
    // An ID wins over the creation flag; anything but 1 isn't creation.
    expect(parseAppRoute("?view=genie-one-eval&scope=new&new_scope=1")).toEqual({ view: "genie-one-eval", scopeId: "new", scopeStep: "scope" })
    expect(parseAppRoute("?view=genie-one-eval&new_scope=true")).toEqual({ view: "genie-one-eval" })
    expect(routesEqual({ view: "genie-one-eval", newScope: true }, { view: "genie-one-eval", scopeId: "new", scopeStep: "scope" })).toBe(false)
    expect(routesEqual({ view: "genie-one-eval", newScope: true }, { view: "genie-one-eval" })).toBe(false)
  })

  it("wi_m3g_16 a run wins over a scope, and the Runs screen drops both", () => {
    expect(parseAppRoute("?view=genie-one-eval&run=r1&scope=finance-revenue&step=plan")).toEqual({ view: "genie-one-eval", runId: "r1", evalTab: "overview" })
    expect(buildAppRouteUrl({ view: "genie-one-eval" }, `${here}&scope=finance-revenue&step=plan`)).toBe("/?view=genie-one-eval")
  })

  it("wi_m3g_16 routes that differ only in scope or step are different", () => {
    expect(routesEqual({ view: "genie-one-eval", scopeId: "a", scopeStep: "scope" }, { view: "genie-one-eval", scopeId: "a", scopeStep: "plan" })).toBe(false)
    expect(routesEqual({ view: "genie-one-eval", scopeId: "a", scopeStep: "scope" }, { view: "genie-one-eval", scopeId: "b", scopeStep: "scope" })).toBe(false)
  })

  it("wi_ux2_05 a run's filters, sort and open question round-trip through the URL, filters sorted and unique", () => {
    const route = parseAppRoute("?view=genie-one-eval&run=r1&tab=questions&filter=is:wrong,cause:x,is:wrong&sort=id&q=q-7")
    expect(route).toEqual({ view: "genie-one-eval", runId: "r1", evalTab: "questions", filters: ["cause:x", "is:wrong"], sort: "id", question: "q-7" })
    expect(parseAppRoute(new URL(buildAppRouteUrl(route, "https://app.example.com/"), "https://app.example.com/").search)).toEqual(route)
  })

  it("wi_ux2_06 ⤢ is its own URL, and only with an open question", () => {
    const page = parseAppRoute("?view=genie-one-eval&run=r1&tab=questions&q=q-7&qpage=1")
    expect(page.questionPage).toBe(true)
    expect(new URL(buildAppRouteUrl(page, "https://app.example.com/"), "https://app.example.com/").searchParams.get("qpage")).toBe("1")
    expect(parseAppRoute("?view=genie-one-eval&run=r1&tab=questions&qpage=1").questionPage).toBeUndefined()
    expect(new URL(buildAppRouteUrl({ view: "genie-one-eval", runId: "r1", questionPage: true }, "https://app.example.com/"), "https://app.example.com/").searchParams.has("qpage")).toBe(false)
    expect(routesEqual(page, { ...page, questionPage: undefined })).toBe(false)
  })
})

describe("How It Works: one page, two tabs (Agents, Genie One Eval)", () => {
  const here = "https://app.example.com/?view=list"

  it("the page defaults to the Agents tab, and each tab round-trips through the URL", () => {
    expect(parseAppRoute("?view=how-it-works")).toEqual({ view: "how-it-works", howItWorksTab: "agents" })
    expect(parseAppRoute("?view=how-it-works&tab=agents")).toEqual({ view: "how-it-works", howItWorksTab: "agents" })
    expect(parseAppRoute("?view=how-it-works&tab=genie-one-eval")).toEqual({ view: "how-it-works", howItWorksTab: "genie-one-eval" })
    expect(buildAppRouteUrl({ view: "how-it-works", howItWorksTab: "agents" }, here)).toBe("/?view=how-it-works&tab=agents")
    expect(buildAppRouteUrl({ view: "how-it-works", howItWorksTab: "genie-one-eval" }, here)).toBe("/?view=how-it-works&tab=genie-one-eval")
  })

  it("an unknown tab is the Agents tab", () => {
    expect(parseAppRoute("?view=how-it-works&tab=nonsense")).toEqual({ view: "how-it-works", howItWorksTab: "agents" })
  })

  it("the tab is part of the route, so back and forward move between tabs", () => {
    expect(routesEqual({ view: "how-it-works", howItWorksTab: "agents" }, { view: "how-it-works", howItWorksTab: "genie-one-eval" })).toBe(false)
    expect(routesEqual({ view: "how-it-works", howItWorksTab: "agents" }, { view: "how-it-works", howItWorksTab: "agents" })).toBe(true)
  })

  it("the tab param is dropped when the route moves to another view", () => {
    expect(buildAppRouteUrl({ view: "list" }, "https://app.example.com/?view=how-it-works&tab=genie-one-eval")).toBe("/")
  })
})
