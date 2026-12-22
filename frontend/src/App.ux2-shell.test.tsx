// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { CONFIG_EXAMPLE, MISSING_REQUIRED_GRANT, config } from "@/components/genie-one-eval/fixtures"
import { buildAppRouteUrl, parseAppRoute, routesEqual } from "@/lib/navigation"
import type { AppRoute } from "@/lib/navigation"

const api = vi.hoisted(() => ({
  getSpaceDetail: vi.fn(),
  getGenieOneEvalAvailability: vi.fn(),
  getGenieOneEvalConfig: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

// Only the header and the route are under test; the views and the theme are stubbed.
vi.mock("@/pages/SpaceList", () => ({ SpaceList: () => <div>space-list</div> }))
vi.mock("@/pages/SpaceDetail", () => ({ SpaceDetail: () => <div>space-detail</div> }))
vi.mock("@/pages/AdminDashboard", () => ({ AdminDashboard: () => <div>admin</div> }))
vi.mock("@/pages/HowItWorks", () => ({ HowItWorks: () => <div>how-it-works</div> }))
vi.mock("@/components/CreateAgentChat", () => ({ CreateAgentChat: () => <div>create-agent</div> }))
vi.mock("@/components/ThemeToggle", () => ({ ThemeToggle: () => null }))
vi.mock("@/hooks/useTheme", () => ({ useTheme: () => undefined }))
vi.mock("@/pages/GenieOneEval", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/pages/GenieOneEval")>()),
  // The page's own setup indicator, as the real page renders it (it left the app header 2026-12-22).
  GenieOneEval: ({ access, onOpenSetup, runId, setup, evalTab, onEvalTabChange, questionsRoute, onQuestionsRouteChange }: {
    access: import("@/hooks/useGenieOneEvalAccess").GenieOneEvalAccess; onOpenSetup?: () => void
    runId?: string; setup?: boolean; evalTab?: string; onEvalTabChange?: (tab: "overview" | "questions") => void
    questionsRoute?: { filters?: string[]; sort?: string; question?: string }
    onQuestionsRouteChange?: (next: { filters?: string[]; sort?: string; question?: string }) => void
  }) => (
    <>
      <PageSetupIndicator access={access} onOpen={() => onOpenSetup?.()} />
      <div data-testid="page">{`page run=${runId ?? "-"} setup=${setup === true}`}</div>
      <div data-testid="questions-route">{`tab=${evalTab ?? "-"} filters=${(questionsRoute?.filters ?? []).join(",")} sort=${questionsRoute?.sort ?? "-"} q=${questionsRoute?.question ?? "-"}`}</div>
      <button type="button" data-testid="to-overview" onClick={() => onEvalTabChange?.("overview")} />
      <button type="button" data-testid="to-questions" onClick={() => onEvalTabChange?.("questions")} />
      <button type="button" data-testid="filter-and-open" onClick={() => onQuestionsRouteChange?.({ filters: ["is:wrong"], sort: "id", question: "q-07" })} />
    </>
  ),
}))

import App from "./App"
import { PageSetupIndicator } from "@/components/genie-one-eval/v2/shell/SetupIndicator"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  // The tab's gate (api 1.62) answers ready unless a test says otherwise; /config is read after it.
  api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: true, configured: true })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  window.history.replaceState(null, "", "/")
})

const indicator = () => host.querySelector('[data-testid="g1e-setup-indicator"]') as HTMLButtonElement | null
const page = () => host.querySelector('[data-testid="page"]')?.textContent

/** Each page loads at its own boundary; this lets a page's module arrive past its loading state. */
async function settle() {
  for (let i = 0; i < 200 && host.querySelector('[data-testid="page-loading"]'); i++) {
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 10)) })
  }
}

async function mount(url: string) {
  window.history.replaceState(null, "", url)
  await act(async () => root.render(<App />))
  await settle()
}

async function traverse(step: "back" | "forward") {
  const popped = new Promise((resolve) => window.addEventListener("popstate", resolve, { once: true }))
  window.history[step]()
  await act(async () => { await popped })
}

describe("the setup indicator on Genie One Eval pages", () => {
  it("wi_ux2_01 it shows on Genie One Eval pages and nowhere else", async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(config({ grants: [CONFIG_EXAMPLE.grants[0]] }))
    await mount("/")
    expect(host.textContent).toContain("space-list")
    expect(indicator()).toBeNull()
    await act(async () => (host.querySelector('[data-testid="g1e-nav"]') as HTMLButtonElement).click())
    await settle()
    expect(indicator()?.textContent).toBe("Setup: ✓")
  })

  it("wi_ux2_01 a missing required grant reads required, and pressing it opens Setup and access", async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(config({ grants: [MISSING_REQUIRED_GRANT], can_start: false }))
    await mount("/?view=genie-one-eval&run=r1&tab=questions")
    expect(indicator()?.textContent).toBe("Setup: 1 required")
    await act(async () => indicator()!.click())
    expect(window.location.search).toBe("?view=genie-one-eval&setup=1")
    expect(page()).toBe("page run=- setup=true")
  })

  it("wi_ux2_01 a config that couldn't load reads Setup: ?, never ✓", async () => {
    api.getGenieOneEvalConfig.mockRejectedValue(new ApiError("Service Unavailable", 503))
    await mount("/?view=genie-one-eval")
    expect(indicator()?.textContent).toBe("Setup: ?")
  })

  it("wi_ux2_01 without access there is no indicator", async () => {
    api.getGenieOneEvalAvailability.mockRejectedValue(new ApiError("Forbidden", 403))
    await mount("/?view=genie-one-eval")
    expect(indicator()).toBeNull()
  })
})

describe("every v2 view's state is in the URL", () => {
  const ROUTES: AppRoute[] = [
    { view: "genie-one-eval" },
    { view: "genie-one-eval", setup: true },
    { view: "genie-one-eval", questionSet: "dataset_finance_sales", scopeTab: "runs" },
    { view: "genie-one-eval", runId: "r1", evalTab: "questions", question: "q-007", filters: ["regressed", "governed"].sort(), sort: "change" },
    { view: "genie-one-eval", scopeId: "s1", scopeStep: "plan" },
    { view: "genie-one-eval", newScope: true },
  ]

  it("wi_ux2_01 each route survives the URL: scope, run, tab, question, filters, sort", () => {
    for (const route of ROUTES) {
      const url = buildAppRouteUrl(route, "https://app.example/?o=1")
      expect(routesEqual(parseAppRoute(new URL(url, "https://app.example").search), route), url).toBe(true)
    }
  })

  it("wi_ux2_01 no two of them share a URL", () => {
    const urls = ROUTES.map((r) => buildAppRouteUrl(r, "https://app.example/"))
    expect(new Set(urls).size).toBe(ROUTES.length)
  })

  it("wi_ux2_01 filters are a set: their order and repeats don't change the view", () => {
    const a = parseAppRoute("?view=genie-one-eval&run=r1&filter=wrong,governed,wrong")
    const b = parseAppRoute("?view=genie-one-eval&run=r1&filter=governed,wrong")
    expect(a.filters).toEqual(["governed", "wrong"])
    expect(routesEqual(a, b)).toBe(true)
  })

  it("wi_ux2_01 a question, filter or sort belongs to a run; a set's tab is the scope's", () => {
    expect(parseAppRoute("?view=genie-one-eval&q=q-1&filter=wrong&sort=x")).toEqual({ view: "genie-one-eval" })
    expect(parseAppRoute("?view=genie-one-eval&set=s&tab=fixes")).toEqual({ view: "genie-one-eval", questionSet: "s", scopeTab: "fixes" })
    expect(parseAppRoute("?view=genie-one-eval&set=s&tab=report")).toEqual({ view: "genie-one-eval", questionSet: "s", scopeTab: "overview" })
  })

  it("wi_ux2_01 opening a URL restores the view, and back and forward move between views", async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount("/?view=genie-one-eval&run=r1&tab=questions&q=q-007")
    expect(page()).toBe("page run=r1 setup=false")
    await act(async () => indicator()!.click())
    expect(page()).toBe("page run=- setup=true")
    await traverse("back")
    expect(window.location.search).toBe("?view=genie-one-eval&run=r1&tab=questions&q=q-007")
    expect(page()).toBe("page run=r1 setup=false")
    await traverse("forward")
    expect(page()).toBe("page run=- setup=true")
  })
})

describe("wi_ux2_05 Questions keeps its filters across tabs, through the app's own router", () => {
  const state = () => host.querySelector('[data-testid="questions-route"]')?.textContent
  const press = (id: string) => act(async () => (host.querySelector(`[data-testid="${id}"]`) as HTMLButtonElement).click())

  it("wi_ux2_05 another tab and back keeps the filters and sort; the open question closes with the tab", async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(config({}))
    await mount("/?view=genie-one-eval&run=r1&tab=questions")
    await press("filter-and-open")
    expect(state()).toBe("tab=questions filters=is:wrong sort=id q=q-07")

    await press("to-overview")
    expect(state()).toBe("tab=overview filters=is:wrong sort=id q=-")
    await press("to-questions")
    expect(state()).toBe("tab=questions filters=is:wrong sort=id q=-")
    await traverse("back")
    await traverse("back")
    expect(state()).toBe("tab=questions filters=is:wrong sort=id q=q-07")
  })
})
