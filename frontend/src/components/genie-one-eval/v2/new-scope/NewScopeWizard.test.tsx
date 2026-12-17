// @vitest-environment jsdom
/**
 * UX-v2-11 (New scope, ux-spec Screen 2): five steps in the URL, Choose by
 * catalog with the domain lens off until domains land, Access from the
 * resolution, the Plan the page loads, Generate's band with the optional review,
 * and Run leading to the Benchmark; with the quality gate's offline legs on each step. Hand-written data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { buildAppRouteUrl, parseAppRoute } from "@/lib/navigation"
import type { AssetAccess, BenchmarkVersionInfo, GenerateRun, GenerateSummary, Scope, ScopeAccess } from "@/types"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import { CONFIG_EXAMPLE, runSummary } from "../../fixtures"
import { BACK_TO_SCOPES_TEXT, SCOPES_NOT_BUILT_TEXT } from "@/lib/genie-one-eval-scope"
import { GENERATE_POLL_MS } from "../benchmark/GenerateBand"
import { EVERY_SET_ASIDE_TEXT } from "../benchmark/generate-view"
import { PATTERN_CARD_EXAMPLE, SCOPE_ASSET_OPTIONS, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE, costEstimate, patternList, scope } from "../../fixtures-m3"
import { OLD_WORDS, findings, primaries, screenText } from "../quality-rules"
import { THEMES, applyTheme, deferred, expectDeadEnd, type as enterText } from "../../scope/test-dom"
import { Shell } from "../shell/Shell"
import {
  ACCESS_ERROR_TEXT, COPY_ONLY_TEXT, COULDNT_CHECK_TEXT, IDENTITY_NOT_OBSERVED_TEXT, MAILTO_LIMIT,
  NOT_CONFIRMED_TEXT, NOT_RESOLVED_ACCESS_TEXT, CONTINUE_GUIDE, RECHECK_FAILED_TEXT, accessViewOf, grantsLineText,
  requestAccessHref, sentText,
} from "./access-view"
import { LENS_DOMAIN_LATER_TEXT, NOT_CONFIRMED_RECORD_TEXT, SHARE_AGENT_TEXT } from "../../scope/scope-copy"
import { NOTHING_GENERATED_TEXT, NO_RUN_TIME_TEXT, RESULTS_WHERE_TEXT } from "./RunStep"
import { ANSWERS_AS_TEXT, answersAsText, runSummaryText } from "./run-step-view"
import { WIZARD_STEPS, type WizardStep } from "./wizard-steps"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopeAssets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
  decideGenieOneEvalPattern: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getAskingGroupChoice: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { NewScopeWizard, type NewScopeWizardProps } from "./NewScopeWizard"

const benchmark = (n: number, over: Partial<BenchmarkVersionInfo> = {}): BenchmarkVersionInfo => ({
  scope_id: SCOPE_ID, benchmark_version: n, scope_version: 2, plan_version: 1, generate_run_id: null, dataset_ref: `main.g1e.benchmark_synthetic_v${n}`,
  item_count: 30, created_at: `2026-11-0${n}T10:00:00Z`, summary: null, ...over,
})
const SUMMARY: GenerateSummary = {
  schema_version: 1, status: "succeeded", planned: 40, qualified: 32, excluded_by_reason: { "phrase:one_per_cell": 8 },
  strength_split: {}, holdout_count: 4, retired_count: 0, holdout_seed: 7, holdout_share: 0.15,
}

// Synthetic owners and identity: owner addresses are runtime data (08:55).
const PERSON = "dana.okafor@corp.example"
const IDENTITY = "eval-identity"
const AGENT_ID = SCOPE_EXAMPLE.definition.assets[0].ref
const grant = (privilege: string, on: string, name: string) => `GRANT ${privilege} ON ${on} ${name} TO \`${IDENTITY}\`;`
const asset = (over: Partial<AssetAccess>): AssetAccess => ({
  kind: "table", ref: "main.demo.orders", owner: PERSON, owner_kind: "user", status: "readable",
  missing: [], grant_sql: [], app_read: null, ...over,
})
const ORDERS_MISSING = asset({ status: "missing", missing: ["SELECT"], grant_sql: [grant("SELECT", "TABLE", "`main`.`demo`.`orders`")] })
const AGENT_ROW = asset({ kind: "genie_agent", ref: AGENT_ID, owner: null, owner_kind: null, status: "not_confirmed", app_read: "share_needed" })
const access = (assets: AssetAccess[], over: Partial<ScopeAccess> = {}): ScopeAccess => ({
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets, ...over,
})
const ACCESS_EXAMPLE = access([asset({ kind: "metric_view", ref: "main.demo.mv_revenue" }), ORDERS_MISSING, AGENT_ROW])
const ALL_READABLE = access([asset({ kind: "metric_view", ref: "main.demo.mv_revenue" }), asset({})])

let host: HTMLDivElement
let root: Root
const writeText = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: ACCESS_EXAMPLE })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1), benchmark(2, { item_count: 32, summary: SUMMARY })] })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: costEstimate() })
  // Pre-walk 4.9: the review reads the version the latest generate run wrote, as it does live.
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, benchmark_version: 3, patterns: [] } })
  api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.getAskingGroupChoice.mockResolvedValue({ name: "Group A", group_id: null, source: "default" })
  api.startGenieOneEvalRun.mockResolvedValue({ run_id: SYNTHETIC_RUN_ID, job_run_id: 1 })
  host = document.createElement("div")
  // jsdom can't follow a mailto: link; the test reads its href instead.
  host.addEventListener("click", (e) => { if ((e.target as HTMLElement).closest("a[href^='mailto:']")) e.preventDefault() })
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

const SYNTHETIC_RUN_ID = "00000000-0000-4000-8000-000000000027"
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const handlers = {
  access: ACCESS,
  onForbidden: vi.fn(), onOpenStep: vi.fn(), onOpenScope: vi.fn(), onCreated: vi.fn(), onCancel: vi.fn(), onOpenSetup: vi.fn(), onOpenRun: vi.fn(),
  renderPlan: vi.fn<NewScopeWizardProps["renderPlan"]>(() => <div data-testid="the-plan">The plan grid</div>),
}
async function show(step: WizardStep, scopeId: string | null = SCOPE_ID) {
  await act(async () => root.render(
    <Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={`wizard:${step}`}>
      <NewScopeWizard step={step} scopeId={scopeId} {...handlers} />
    </Shell>,
  ))
  if (step === "access") await act(async () => { await import("./AccessStep") })
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (id: string) => {
  const control = q(id)
  expect(control, `Wizard action ${id}`).not.toBeNull()
  await act(async () => control!.click())
}

it("keeps Back and a recovery path if the access screen can't load, without misreporting a permission problem", async () => {
  vi.doMock("./AccessStep", () => { throw new Error("bundle fetch failed") })
  try {
    await act(async () => root.render(<NewScopeWizard step="access" scopeId={SCOPE_ID} {...handlers} />))
    await act(async () => { await vi.dynamicImportSettled() })
    expect(q("g1e-access-open-error")?.textContent).toContain("Couldn’t open Check access")
    expect(host.textContent).not.toContain("bundle fetch failed")
    expect(api.getGenieOneEvalScopeAccess).not.toHaveBeenCalled()
    expect(handlers.onForbidden).not.toHaveBeenCalled()
    await click("g1e-wizard-back")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "scope")
  } finally {
    vi.doUnmock("./AccessStep")
  }
})

describe("Choose with late domain discovery", () => {
  const domain = { kind: "domain", ref: "Sales", name: "Sales" }
  const catalog = { kind: "catalog", ref: "sales", name: "sales" }
  const orders = { kind: "table", ref: "sales.demo.orders", name: "orders" }
  async function open() {
    const discovery = deferred<unknown>()
    const search = deferred<unknown>()
    api.listGenieOneEvalScopeAssets.mockImplementation(({ kind, q, under }) => {
      if (q) return search.promise
      if (under) return Promise.resolve({ built: true, data: [orders] })
      if (kind) return Promise.resolve({ built: true, data: [kind === "domain" ? domain : catalog] })
      return discovery.promise
    })
    await show("scope", null)
    expect(q("g1e-scope-tree-node")).not.toBeNull()
    const discover = () => act(async () => discovery.resolve({ built: true, data: [domain] }))
    return { discover, search, input: q("g1e-scope-tree-search") as HTMLInputElement }
  }

  it.each(Array.from({ length: 20 }, (_, i) => i))("keeps the active Catalog search and caret, reply order %i", async (i) => {
    const { discover, search, input } = await open()
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })
    await act(async () => input.focus())
    await enterText("g1e-scope-tree-search", "order")
    input.setSelectionRange(2, 2)
    await act(async () => { vi.advanceTimersByTime(250) })
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledTimes(3)
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenLastCalledWith({ q: "order", limit: 100 })
    if (i % 2 === 0) await discover()
    await act(async () => {
      vi.advanceTimersByTime(200 + i)
      search.resolve({ built: true, data: [orders] })
    })
    if (i % 2 !== 0) await discover()
    expect(q("g1e-scope-tree-search")).toBe(input)
    expect(document.activeElement).toBe(input)
    expect([input.value, input.selectionStart, input.selectionEnd]).toEqual(["order", 2, 2])
    expect(q("g1e-scope-tree-search-result")?.dataset.ref).toBe(orders.ref)
    await click("g1e-scope-tree-search-checkbox")
    expect(q("g1e-scope-chip")?.dataset.key).toBe(`table:${orders.ref}`)
    await click("g1e-lens-domain")
    expect(q("g1e-scope-domain-tree")).not.toBeNull()
  })

  it.each(["focus", "compositionstart", "keydown", "pointerdown", "input", "unpick"])("keeps Catalog after %s alone", async (event) => {
    const { discover, input } = await open()
    if (event === "focus") await act(async () => input.focus())
    else if (event === "input") await enterText("g1e-scope-tree-search", "sales")
    else if (event === "unpick") {
      await click("g1e-scope-tree-node-checkbox")
      await click("g1e-scope-chip-remove")
    } else await act(async () => { input.dispatchEvent(new Event(event, { bubbles: true })) })
    await discover()
    expect(q("g1e-scope-tree-search")).toBe(input)
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
  })

  it("keeps an expanded branch, picks and exclusions through discovery and a deliberate view change", async () => {
    const { discover } = await open()
    await click("g1e-scope-tree-node-expand")
    await click("g1e-scope-tree-node-checkbox")
    await act(async () => qa("g1e-scope-tree-node-checkbox")[1].click())
    const children = q("g1e-scope-tree-children")
    await discover()
    expect(q("g1e-scope-tree-children")).toBe(children)
    await click("g1e-lens-domain")
    expect(q("g1e-scope-excluding-item")?.textContent).toContain("orders")
    expect(q("g1e-scope-chip")?.dataset.key).toBe("catalog:sales")
  })

  it("retains the chosen lens on Back while re-reading the saved definition", async () => {
    await show("scope")
    await click("g1e-lens-catalog")
    await show("access")
    await click("g1e-wizard-back")
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "scope")
    await show("scope")
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(3)
  })
})

describe("wi_ux2_11 New scope's steps", () => {
  it("names the five user decisions, with review separate from creating questions and asking Genie", async () => {
    await show("scope")
    expect(WIZARD_STEPS.map(({ step, name }) => [step, name])).toEqual([
      ["scope", "Choose data"], ["access", "Check access"], ["plan", "Plan questions"], ["review", "Review"], ["run", "Run"],
    ])
    expect(q("g1e-wizard-title")?.textContent).toContain("Which data should Genie use?")
    const domain = q("g1e-lens-domain")!
    expect(domain.textContent).toBe("Domain")
    expect(q("g1e-lens-catalog")?.textContent).toBe("Catalog")
    domain.focus()
    await act(async () => { domain.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true })) })
    expect(document.activeElement).toBe(q("g1e-lens-catalog"))
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
    expect(domain.tabIndex).toBe(-1)
  })

  it.each(WIZARD_STEPS.map((s, i) => [s.step, i] as const))("wi_ux2_11 step %s is step %i + 1 of 5, named, and marked current", async (step, i) => {
    // Initial app load doesn't move focus; the shell focuses the heading on navigation.
    await act(async () => root.render(<Shell crumbs={[]} routeKey="benchmarks"><h1>Benchmarks</h1></Shell>))
    await show(step)
    expect(q("g1e-wizard-title")?.textContent).toBe(`Step ${i + 1} of 5 · ${WIZARD_STEPS[i].title}`)
    expect(document.activeElement === q("g1e-wizard-title")).toBe(true)
    const marks = qa("g1e-wizard-step").map((li) => li.dataset.state)
    expect(marks).toEqual(WIZARD_STEPS.map((_, j) => (j < i ? "done" : j === i ? "current" : "next")))
    expect(host.querySelectorAll('[aria-current="step"]')).toHaveLength(1)
  })

  it("q24 every step pill shows its number; a done step adds a check, and only the current one is highlighted", async () => {
    await show("plan")
    const pills = qa("g1e-wizard-step")
    expect(pills.map((li) => li.querySelector('[data-testid="g1e-wizard-step-number"]')?.textContent))
      .toEqual(WIZARD_STEPS.map((_, i) => String(i + 1)))
    expect(pills.map((li) => li.querySelector('[data-testid="g1e-wizard-step-check"]') != null)).toEqual(WIZARD_STEPS.map((_, i) => i < 2))
    expect(pills.map((li) => li.querySelector("[data-highlight]") != null)).toEqual(WIZARD_STEPS.map((_, i) => i === 2))
    expect(pills.every((li) => li.textContent?.includes(WIZARD_STEPS[pills.indexOf(li)].name))).toBe(true)
  })

  it("wi_ux2_11 a new scope is only Choose: no other step opens until it's saved", async () => {
    await show("plan", null)
    expect(q("g1e-wizard")?.dataset.step).toBe("scope")
    expect(host.querySelectorAll('[data-testid="g1e-wizard-steps"] button')).toHaveLength(0)
    await click("g1e-wizard-cancel")
    expect(handlers.onCancel).toHaveBeenCalledTimes(1)
  })

  it.each([
    ["scope", "g1e-scope-picker-not-found-back", () => api.getGenieOneEvalScope.mockRejectedValue(new ApiError("gone", 404))],
    ["scope", "g1e-scope-picker-not-built-back", () => api.getGenieOneEvalScope.mockResolvedValue({ built: false })],
    ["access", "g1e-access-not-built-back", () => api.getGenieOneEvalScope.mockResolvedValue({ built: false })],
    ["run", "g1e-run-step-not-built-back", () => api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: false })],
  ] as const)("wi_ux2_10 step %s's dead end %s leaves the wizard for the scopes list", async (step, back, arrange) => {
    arrange()
    await show(step)
    await click(back)
    expect(handlers.onCancel).toHaveBeenCalledTimes(1)
  })

  it("wi_ux2_11 each step's URL round-trips, and the step list and Back open steps by URL", async () => {
    for (const s of WIZARD_STEPS) {
      const url = buildAppRouteUrl({ view: "genie-one-eval", scopeId: SCOPE_ID, scopeStep: s.step }, "https://app.example/?view=genie-one-eval")
      expect(parseAppRoute(new URL(url, "https://app.example/").search)).toMatchObject({ scopeId: SCOPE_ID, scopeStep: s.step })
    }
    await show("plan")
    await click("g1e-wizard-back")
    const [scopeStep] = host.querySelectorAll<HTMLButtonElement>('[data-testid="g1e-wizard-steps"] button')
    await act(async () => scopeStep.click())
    expect(handlers.onOpenStep.mock.calls).toEqual([[SCOPE_ID, "access"], [SCOPE_ID, "scope"]])
  })

  it("wi_ux2_11 Choose views by catalog first; with no domain listed the domain lens is off and says why", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: ["domain"] })
    await show("scope")
    const group = host.querySelector('[role="radiogroup"]')!
    expect(group.getAttribute("aria-labelledby")).toBe("g1e-lens-label")
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
    expect(q("g1e-lens-domain")?.getAttribute("aria-checked")).toBe("false")
    expect((q("g1e-lens-domain") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-lens-note")?.textContent).toBe(LENS_DOMAIN_LATER_TEXT)
    expect(q("g1e-scope-plan")?.textContent).toBe("Continue")
    await click("g1e-scope-plan")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "access")
  })

  // With a domain listed, View by Domain opens the domain › sub-domain › asset tree.
  // Lane Q26i (with a domain listed, Choose opens on View by Domain.
  it("OC-1 with a domain listed, Choose opens on Domain's tree, and Catalog brings the catalogs back and stays", async () => {
    await show("scope")
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-lens-domain")?.getAttribute("aria-checked")).toBe("true")
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("false")
    expect(q("g1e-scope-domain-tree")).not.toBeNull()
    expect(api.listGenieOneEvalScopeAssets).toHaveBeenCalledWith({ kind: "domain", limit: 100 })
    expect(q("g1e-lens-note")).toBeNull()
    await click("g1e-lens-catalog")
    expect(q("g1e-scope-domain-tree")).toBeNull()
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
    await click("g1e-lens-domain")
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-scope-domain-tree")).not.toBeNull()
  })

  // The note decides on mount, from the one unfiltered read, with the tree first (no List opened).
  it("AC-WI-UX2-11.20 on mount with no domain listed, the lens note says domains come later", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: ["domain"] })
    await show("scope")
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-lens-note")?.textContent).toBe(LENS_DOMAIN_LATER_TEXT)
  })

  it("smoke C2: the scope step draws one View by and one domains note, from scope-copy", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: ["domain"] })
    await show("scope")
    expect(document.querySelectorAll("[data-testid=g1e-wizard-lens]")).toHaveLength(1)
    expect(document.querySelectorAll('[aria-label="View by"], [aria-labelledby="g1e-lens-label"]')).toHaveLength(1)
    expect((document.body.textContent ?? "").match(/can't read Domains yet|come later|coming soon/gi)).toHaveLength(1)
  })

  it("walk W19: an unreadable domain list says why and opens Setup and access, where the grant is", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: ["domain"] })
    await show("scope")
    expect(q("g1e-lens-note")?.textContent).toBe("The app can't read Domains yet, so this shows catalogs. Setup and access shows the grant.")
    handlers.onOpenSetup.mockClear()
    await click("g1e-lens-open-setup")
    expect(handlers.onOpenSetup).toHaveBeenCalledTimes(1)
  })

  it("walk W19: a workspace with no domains set up has no Setup link (nothing to grant)", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: [] })
    await show("scope")
    expect(q("g1e-lens-note")).not.toBeNull()
    expect(q("g1e-lens-open-setup")).toBeNull()
  })

  // A workspace with no domains opens on Catalog and says so in the words the frame shows.
  it("wi_m3g_22 a workspace with no domains opens on Catalog with the setup words", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS.filter((o) => o.kind !== "domain"), unlisted: [] })
    await show("scope")
    expect(q("g1e-lens-catalog")?.getAttribute("aria-checked")).toBe("true")
    expect(q("g1e-lens-note")?.textContent).toBe("No domains are set up yet in this workspace")
  })

  it("AC-WI-UX2-11.20 on mount with domains listed, no lens note (OC-1: the domain tree)", async () => {
    await show("scope")
    expect(q("g1e-scope-domain-tree")).not.toBeNull()
    expect(q("g1e-lens-note")).toBeNull()
  })

  it("wi_ux2_11 Access: \"N of M assets\", each unreadable asset with its type, why and owner, and no trip to Setup", async () => {
    await show("access")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledWith(SCOPE_ID)
    expect(q("g1e-access-count")?.textContent).toBe("1 of 2 assets")
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 asset needs grants from 1 owner · 1 the app can't read")
    expect(q("g1e-access-source-issues")?.textContent).toBe("1 Genie Agent check unconfirmed")
    expect(qa("g1e-access-owner-row").map((r) => r.textContent)).toEqual([
      expect.stringContaining(PERSON),
      expect.stringContaining("Not known"),
    ])
    const rows = qa("g1e-access-row")
    expect(rows.map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent))).toEqual([
      ["✕ orders", "Table", "Can't read its rows · SELECT"],
      // api 1.68: with no complete evaluation-identity snapshot the agent is not confirmed, and says why
      // An agent with no name read is its kind and short ID, never the kind word alone, never the whole ID.
      [`? Genie Agent …${AGENT_ID.slice(-8)}`, "Genie Agent", `${NOT_CONFIRMED_TEXT}. ${NOT_CONFIRMED_RECORD_TEXT} ${SHARE_AGENT_TEXT}`],
    ])
    expect(host.textContent).not.toContain(AGENT_ID)
    expect(q("g1e-access-or-continue")?.textContent).toContain(CONTINUE_GUIDE.shows)
    expect(q("g1e-access-readers")?.textContent).toBe("App: 1 of 2 definitions")
    expect(q("g1e-access-identity")?.textContent).toContain("No asking group identified. Choose one before running.")
    expect(q("g1e-access-not-observed")).toBeNull()
    // the step sets up what it needs itself; it never sends the person to Setup and access.
    expect(q("g1e-access-setup")).toBeNull()
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(1)
  })

  it("wi_ux2_11 Access: \"k grant statements for n owners\", the SQL open (lane GR3), and Copy copies them", async () => {
    await show("access")
    expect(q("g1e-access-grants-line")?.textContent).toBe("1 grant statement for 1 owner · one email draft per person")
    expect(q("g1e-access-sql")?.textContent).toBe(ORDERS_MISSING.grant_sql[0])
    expect(q("g1e-access-sql")?.hasAttribute("data-code")).toBe(true)
    expect(q("g1e-access-group-sql")?.textContent).toBe("Hide SQL")
    await click("g1e-access-copy")
    expect(writeText).toHaveBeenCalledWith(ORDERS_MISSING.grant_sql[0])
  })

  it("wi_ux2_11 Access: Request access opens an email draft, never claims delivery, and checks again on Continue", async () => {
    await show("access")
    await click("g1e-access-request")
    const href = q("g1e-access-send-to")?.getAttribute("href") ?? ""
    expect(href.startsWith(`mailto:${encodeURIComponent(PERSON)}?subject=`)).toBe(true)
    expect(decodeURIComponent(href)).toContain(ORDERS_MISSING.grant_sql[0])
    expect(decodeURIComponent(href)).toContain('the scope "Finance revenue"')
    expect(q("g1e-access-sent")).toBeNull()
    await click("g1e-access-send-to")
    expect(q("g1e-access-sent")?.textContent).toBe(sentText([PERSON]))
    expect(q("g1e-access-sent")?.textContent).not.toMatch(/sent to/i)
    // Still unreadable on the second check: it says so and stays; the next Continue goes on.
    await click("g1e-access-continue")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(handlers.onOpenStep).not.toHaveBeenCalled()
    expect(q("g1e-access-still")?.textContent).toBe("The group still needs access to 1 asset. Continue opens the plan.")
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
  })

  it("wi_ux2_11 Access: sent, then readable on the second check, Continue goes straight on (a Genie Agent waits for the run)", async () => {
    await show("access")
    await click("g1e-access-request")
    await click("g1e-access-send-to")
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([...ALL_READABLE.assets, AGENT_ROW]) })
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })

  it("wi_ux2_11 Access: a second check that fails says so, and Continue goes on", async () => {
    await show("access")
    await click("g1e-access-request")
    await click("g1e-access-send-to")
    api.getGenieOneEvalScopeAccess.mockRejectedValue(new Error("upstream"))
    await click("g1e-access-continue")
    expect(q("g1e-access-recheck-failed")?.textContent).toBe(RECHECK_FAILED_TEXT)
    expect(handlers.onOpenStep).not.toHaveBeenCalled()
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })

  it("wi_ux2_11 Access: a group, a service principal or no known owner gets Copy only, with the reason", async () => {
    const sql = (t: string) => [grant("SELECT", "TABLE", `\`main\`.\`demo\`.\`${t}\``)]
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      asset({ ref: "main.demo.a", owner: "finance-owners", owner_kind: "group", status: "missing", missing: ["SELECT"], grant_sql: sql("a") }),
      asset({ ref: "main.demo.b", owner: "svc-loader", owner_kind: "service_principal", status: "cant_tell", missing: ["USE_CATALOG", "USE_SCHEMA", "SELECT"], grant_sql: sql("b") }),
      asset({ ref: "main.demo.c", owner: null, owner_kind: null, status: "missing", missing: ["USE_SCHEMA", "SELECT"], grant_sql: sql("c") }),
    ]) })
    await show("access")
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-group-sql")).not.toBeNull()
    expect(q("g1e-access-copy-only")?.textContent).toBe(COPY_ONLY_TEXT)
    expect(qa("g1e-access-owner-row").map((r) => r.textContent)).toEqual([expect.stringContaining("finance-owners (group)"), expect.stringContaining("Not known")])
    expect(qa("g1e-access-why").map((td) => td.textContent)).toEqual(["Can't read its rows", "Can't use its schema"])
    expect(qa("g1e-access-couldnt-row").map((r) => r.textContent)).toEqual([expect.stringContaining(COULDNT_CHECK_TEXT)])
    expect(q("g1e-access-grants-line")?.textContent).toBe("2 grant statements for 1 owner")
    expect(findings(screenText(host))).toEqual([])
  })

  it("wi_ux2_11 Access before Genie One has run as its identity: not confirmed, never blocking, no Request access", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      asset({ ref: "main.demo.orders", status: "not_confirmed", missing: ["USE_CATALOG", "USE_SCHEMA", "SELECT"], grant_sql: [grant("SELECT", "TABLE", "`main`.`demo`.`orders`")] }),
    ], { identity: "not_yet_observed" }) })
    await show("access")
    expect(q("g1e-access-count")?.textContent).toBe("Unknown")
    expect(q("g1e-access-breakdown")?.textContent).toContain("1 unconfirmed")
    expect(q("g1e-access-not-observed")?.textContent).toBe(IDENTITY_NOT_OBSERVED_TEXT)
    expect(qa("g1e-access-why").map((td) => td.textContent)).toEqual([NOT_CONFIRMED_TEXT])
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-copy-only")).toBeNull()
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })

  it("wi_ux2_11 Access: a failed read says so, never blocks, and retries", async () => {
    api.getGenieOneEvalScopeAccess.mockRejectedValueOnce(new Error("upstream"))
    await show("access")
    expect(q("g1e-access-error")?.textContent).toContain(ACCESS_ERROR_TEXT)
    expect(findings(screenText(host))).toEqual([])
    expect(primaries(host)).toEqual(["Continue"])
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
    await click("g1e-access-retry")
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-access-count")?.textContent).toBe("1 of 2 assets")
    expect(q("g1e-access-source-issues")?.textContent).toBe("1 Genie Agent check unconfirmed")
    await click("g1e-access-continue")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })

  it("wi_ux2_11 Access counts an asset left out of the resolution for access; an unresolved scope reads nothing and can't continue", async () => {
    const excluded: Scope = scope({
      resolution: { ...SCOPE_EXAMPLE.resolution!, excluded: [{ kind: "schema", ref: "main.hidden", reason: "no_metadata_access" }, { kind: "schema", ref: "main.tags", reason: "tags_unreadable" }] },
    })
    const view = accessViewOf(ACCESS_EXAMPLE, excluded)
    // Walk 3 L3-49: an asset the resolve couldn't read was never checked for the identity, so it's in
    // neither count; it's listed on its own line (unresolved), its own name and why kept.
    expect(view).toMatchObject({ readable: 1, total: 2, notConfirmed: 0, need: 1, sourceIssues: "1 Genie Agent check unconfirmed", grantable: 1, owners: 1, sendTo: [PERSON], copyOnly: 0 })
    expect(view.groups.flatMap((g) => g.rows).map((r) => [r.name, r.why])).toEqual([
      ["orders", "Can't read its rows"], ["a Genie Agent", expect.stringContaining(NOT_CONFIRMED_TEXT)],
    ])
    expect(view.unresolved.map((r) => [r.name, r.why])).toEqual([["hidden", "No metadata access"]])  // a schema reads by its own name
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope({ resolution: null, readiness: null, plan: null }) })
    await show("access")
    expect(api.getGenieOneEvalScopeAccess).not.toHaveBeenCalled()
    expect(q("g1e-access-unresolved")?.textContent).toBe(NOT_RESOLVED_ACCESS_TEXT)
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(true)
    await click("g1e-access-to-choose")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "scope")
  })

  it("wi_ux2_11 Access: the same GRANT is listed once, and an email too long for a link points to the app", () => {
    const shared = grant("USE CATALOG", "CATALOG", "`main`")
    const twice = access([
      asset({ ref: "main.demo.a", status: "missing", missing: ["USE_CATALOG", "SELECT"], grant_sql: [shared, grant("SELECT", "TABLE", "`main`.`demo`.`a`")] }),
      asset({ ref: "main.demo.b", status: "missing", missing: ["USE_CATALOG", "SELECT"], grant_sql: [shared, grant("SELECT", "TABLE", "`main`.`demo`.`b`")] }),
    ])
    const view = accessViewOf(twice, SCOPE_EXAMPLE)
    expect(view.statements).toHaveLength(3)
    expect(grantsLineText(view)).toBe("3 grant statements for 1 owner")
    expect(view.groups.flatMap((g) => g.rows).map((r) => r.why)).toEqual(["Can't use its catalog", "Can't use its catalog"])
    const many = Array.from({ length: 40 }, (_, i) => grant("SELECT", "TABLE", `\`main\`.\`demo\`.\`t${i}\``))
    const href = requestAccessHref([PERSON], "Finance revenue", many)
    expect(href.length).toBeLessThanOrEqual(MAILTO_LIMIT)
    expect(decodeURIComponent(href)).toContain("on the scope's Access step")
    expect(decodeURIComponent(href)).not.toContain("GRANT")
  })

  it("wi_ux2_11 steps 2 to 5: one Back, at the bottom after the step's content, none in the header (AC-WI-UX2-11.27; review P2-5)", async () => {
    for (const step of ["access", "plan", "review", "run"] as const) {
      await show(step)
      const backs = [...host.querySelectorAll("button")].filter((b) => /^Back(?: to plan)?$/.test(b.textContent?.trim() ?? ""))
      expect(backs, step).toHaveLength(1)
      expect(backs[0].textContent).toBe(step === "review" ? "Back to plan" : "Back")
      const title = q("g1e-wizard-title")!
      const head = title.closest("header") ?? title.parentElement!
      expect(head.contains(backs[0]), `${step}: Back in the header`).toBe(false)
      const steps = q("g1e-wizard-steps")!
      expect(steps.compareDocumentPosition(backs[0]) & Node.DOCUMENT_POSITION_FOLLOWING, step).toBeTruthy()
    }
  })

  it("wi_ux2_11 once the plan's Generate starts, step 4 opens on Generating (AC-WI-UX2-11.34)", async () => {
    await show("plan")
    const [, wiring] = handlers.renderPlan.mock.calls.at(-1) as unknown as [string, { onGenerateStarted: () => void }]
    await act(async () => wiring.onGenerateStarted())
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "review")
  })

  describe("lane Q26i (pre-walk review 2 A16): Generate and Run open from the pills only once a plan exists", () => {
    const pillButtons = () => qa("g1e-wizard-step").map((li) => li.querySelector("button") != null)
    async function showPlanned(step: WizardStep, planned: boolean | null) {
      await act(async () => root.render(
        <Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={`wizard:${step}`}>
          <NewScopeWizard step={step} scopeId={SCOPE_ID} planned={planned} onOpenQuestions={vi.fn()} {...handlers} />
        </Shell>,
      ))
      for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    }

    it("with no plan, a saved scope's pills open Choose, Access and Plan, never Generate or Run", async () => {
      await showPlanned("access", false)
      // Choose (done), Access (current: never a button), Plan, then Generate and Run locked.
      expect(pillButtons()).toEqual([true, false, true, false, false])
      expect(q("g1e-scope-open-benchmark")).toBeNull()
      const run = qa("g1e-wizard-step")[4]
      expect(run.dataset.locked).toBe("true")
      expect(run.querySelector("[title]")?.getAttribute("title")).toBe("Opens once the plan is saved")
    })

    it("with a plan, every step but the current one opens", async () => {
      await showPlanned("access", true)
      expect(pillButtons()).toEqual([true, false, true, true, true])
    })

    it("Back from an unconfirmed review cannot silently switch to the newest questions or open Run", async () => {
      api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
      api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([], 3) })
      await showPlanned("review", true)
      expect(q("g1e-review-card-unreadable")).not.toBeNull()
      expect(q("g1e-scope-open-benchmark")).toBeNull()
      await showPlanned("plan", true)
      expect(pillButtons()).toEqual([true, true, false, true, false])
      expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    })

    it("once the plan's Generate starts, Generate and Run open", async () => {
      await showPlanned("plan", false)
      expect(pillButtons()).toEqual([true, true, false, false, false])
      const [, wiring] = handlers.renderPlan.mock.calls.at(-1) as unknown as [string, { onGenerateStarted: () => void }]
      await act(async () => wiring.onGenerateStarted())
      expect(pillButtons()).toEqual([true, true, false, true, true])
    })

    it("a step the URL already opened stays open from its own pills", async () => {
      await showPlanned("run", false)
      expect(pillButtons()).toEqual([true, true, true, true, false])
    })
  })

  it("wi_ux2_11 See progress on a run in flight opens step 4 too (AC-WI-UX2-11.32)", async () => {
    await show("plan")
    const [, wiring] = handlers.renderPlan.mock.calls.at(-1)!
    await act(async () => wiring.onOpenGenerate("observed-attempt"))
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "review")
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    await show("review")
    expect(q("g1e-generate-band-error")?.textContent).toContain("another generation")
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
  })

  it("protects edits on See progress but follows a confirmed start without asking to discard the saved plan", async () => {
    await show("plan")
    const wiring = () => handlers.renderPlan.mock.calls.at(-1)![1]
    await act(async () => wiring().onUnsavedChange(true))
    await act(async () => wiring().onOpenGenerate("observed"))
    expect(handlers.onOpenStep).not.toHaveBeenCalled()
    await click("g1e-wizard-unsaved-stay")
    await act(async () => wiring().onGenerateStarted("accepted"))
    expect(handlers.onOpenStep).toHaveBeenCalledExactlyOnceWith(SCOPE_ID, "review")
    expect(q("g1e-wizard-unsaved")).toBeNull()
  })

  it("GR3 the Plan step's way to the grants opens the Access step at the app's grant block", async () => {
    await show("plan")
    const [, wiring] = handlers.renderPlan.mock.calls.at(-1) as unknown as [string, { onOpenAccess: () => void }]
    await act(async () => wiring.onOpenAccess())
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "access")
  })

  it("wi_ux2_11 Plan is the page's plan grid, and its one Back sits at the bottom, after the plan (AC-WI-UX2-11.27)", async () => {
    await show("plan")
    expect(handlers.renderPlan).toHaveBeenCalledWith(SCOPE_ID, {
      onGenerateStarted: expect.any(Function), onOpenGenerate: expect.any(Function), onOpenAccess: expect.any(Function), onPlannedChange: expect.any(Function),
      onUnsavedChange: expect.any(Function), onConfirmReload: expect.any(Function),
    })
    const plan = q("the-plan")!
    expect(plan).not.toBeNull()
    const backs = qa("g1e-wizard-back")
    expect(backs).toHaveLength(1)
    expect(plan.compareDocumentPosition(backs[0]) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-wizard-to-review")).toBeNull()
    await click("g1e-wizard-back")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "access")
  })

  it("wi_ux2_11 Run sums up the scope, its assets, questions (held out) and repeats, and who Genie One answers as", async () => {
    await show("run")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID, 2)
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE_ID, 1)
    const assets = SCOPE_EXAMPLE.resolution!.assets.length
    expect(q("g1e-run-step-summary")?.textContent).toBe(
      `Finance revenue · ${assets} asset${assets === 1 ? "" : "s"} · 32 questions (4 held out) · 2 repeats`)
    expect(q("g1e-run-step-answers-as")?.textContent).toBe("Who Genie One answers for")
    expect(q("g1e-run-step-answers-as")?.textContent).not.toContain("persona")
    expect(q("g1e-run-step-run-clears")?.textContent).toBe("Each run clears earlier Genie One chats for every group it uses.")
    expect(q("g1e-run-step-version")?.textContent).toBe("Benchmark v2, from scope version 2")
    expect(q("g1e-run-step-note")).toBeNull()
    await click("g1e-run-step-open")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "benchmark")
  })

  it("wi_m3g_11 Run benchmark is the step's primary, and starts the run on the latest version (AC-WI-M3G-11.4)", async () => {
    await show("run")
    expect(primaries(host)).toEqual(["Run benchmark"])
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, undefined, SCOPE_ID)
    await click("g1e-run-step-run")
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    // The latest version's dataset as the question set (api 1.15), the plan's repeats, history cleared.
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v2", repeats: 2, clear_history: true, asking_group: "Group A" })
    expect(handlers.onOpenRun).toHaveBeenCalledWith(SYNTHETIC_RUN_ID)
  })

  it("wi_m3g_11 while a run of the scope is going, Run benchmark reads as running and View run opens it", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([
      runSummary({ run_id: SYNTHETIC_RUN_ID, status: "running", phase: "ask", finished_at: null, scope_id: SCOPE_ID, benchmark_version: 2 }),
    ])
    await show("run")
    const button = q("g1e-run-step-run") as HTMLButtonElement
    expect(button.textContent).toBe("Running…")
    expect(button.disabled).toBe(true)
    expect(q("g1e-run-step-run-going")?.textContent).toBe("A run of this scope is going. View run")
    await act(async () => (q("g1e-run-step-run-going")!.querySelector("button") as HTMLButtonElement).click())
    expect(handlers.onOpenRun).toHaveBeenCalledWith(SYNTHETIC_RUN_ID)
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("wi_m3g_11 a refused start says why in words, and nothing opens", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("Missing grants", 409, null, { detail: "Missing grants", missing_grants: ["can_manage_run"] }))
    await show("run")
    await click("g1e-run-step-run")
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-run-step-run-error")?.textContent).toBe("Required grants are missing: can_manage_run. See the setup checklist.")
    expect(handlers.onOpenRun).not.toHaveBeenCalled()
    expect((q("g1e-run-step-run") as HTMLButtonElement).disabled).toBe(false)
  })

  it("wi_ux2_11 Run's time is the run only, from the estimate; without one it says so", async () => {
    await show("run")
    expect(q("g1e-run-step-time")?.textContent).toBe(`${NO_RUN_TIME_TEXT} ${RESULTS_WHERE_TEXT}`)
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { ...costEstimate(), estimated_minutes: { generate: 4, run: 16.6 } } })
    await show("run")
    expect(q("g1e-run-step-time")?.textContent).toBe(`About 17 min. ${RESULTS_WHERE_TEXT}`)
  })

  it.each([[null, null], [-1, null], [Number.NaN, null], [0, "0 USD"], [1.5, "1.5 USD"]] as const)(
    "distinguishes the whole plan's model estimate (%s) from a price for this run", async (amount, shown) => {
      api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { ...costEstimate(),
        estimated_cost: { amount, unit: "USD", label: "Proposed" } } })
      await show("run")
      const line = q("g1e-run-step-price")!
      expect(line.closest("details")).toBeNull()
      expect(line.textContent).toContain("Run cost unavailable.")
      if (shown) expect(line.textContent).toContain(`Whole plan: ${shown} (Proposed)`)
      else expect(line.textContent).not.toContain("USD")
      expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    },
  )

  it.each([new TypeError("connection lost"), new ApiError("timeout", 408), new ApiError("gateway timeout", 504)])(
    "reconciles an uncertain start via a read, never another POST (%s)", async (failure) => {
      const pending = deferred<unknown>()
      api.listGenieOneEvalRuns.mockResolvedValueOnce([]).mockReturnValueOnce(pending.promise)
      api.startGenieOneEvalRun.mockRejectedValue(failure)
      await show("run")
      await click("g1e-run-step-run")
      expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
      expect(q("g1e-run-step-run-error")?.textContent).toMatch(/couldn’t confirm/i)
      expect((q("g1e-run-step-run") as HTMLButtonElement).disabled).toBe(true)
      await click("g1e-run-step-run")
      await act(async () => pending.resolve([runSummary({ run_id: SYNTHETIC_RUN_ID, status: "running", phase: "ask",
        finished_at: null, scope_id: SCOPE_ID, benchmark_version: 2 })]))
      expect(q("g1e-run-step-run-going")?.textContent).toContain("View run")
      expect(api.startGenieOneEvalRun).toHaveBeenCalledTimes(1)
      expect(handlers.onOpenRun).not.toHaveBeenCalled()
    },
  )

  it("a successful response without a run ID does not open a different run", async () => {
    api.startGenieOneEvalRun.mockResolvedValue({})
    await show("run")
    await click("g1e-run-step-run")
    expect(handlers.onOpenRun).not.toHaveBeenCalled()
    expect(q("g1e-run-step-run-error")?.textContent).toMatch(/couldn’t confirm/i)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
  })

  it("wi_ux2_11 Finish without running leaves the wizard, with the scope and benchmark already saved", async () => {
    await show("run")
    const link = q("g1e-run-step-save-without-running")!
    // it doesn't save (the scope is saved already), so it doesn't say Save.
    expect(link.textContent).toBe("Finish without running")
    expect(primaries(host)).toEqual(["Run benchmark"])
    await click("g1e-run-step-save-without-running")
    expect(handlers.onCancel).toHaveBeenCalledTimes(1)
  })

  it("opens the current scope's personas from Run without submitting a run or changing groups", async () => {
    await show("run")
    expect(q("g1e-run-step-personas")?.textContent).toContain("can’t run a benchmark as yourself")
    await click("g1e-run-step-check-personas")
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "access")
    await show("access")
    expect(document.activeElement).toBe(q("g1e-access-personas"))
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    await click("g1e-wizard-back")
    await show("scope")
    await show("access")
    expect(document.activeElement).not.toBe(q("g1e-access-personas"))
  })

  it("wi_ux2_11 Run with the scope and estimate unread still sums up the questions, and blocks nothing", async () => {
    api.getGenieOneEvalScope.mockRejectedValue(new Error("down"))
    api.getGenieOneEvalScopeEstimate.mockRejectedValue(new Error("down"))
    await show("run")
    expect(q("g1e-run-step-summary")?.textContent).toBe("32 questions (4 held out)")
    expect(q("g1e-run-step-answers-as")?.textContent).toBe(ANSWERS_AS_TEXT)
    expect(q("g1e-run-step-time")?.textContent).toBe(`${NO_RUN_TIME_TEXT} ${RESULTS_WHERE_TEXT} Default repeats apply.`)
    expect(primaries(host)).toEqual(["Run benchmark"])
    // Without the plan's estimate, the run takes the server's default repeats.
    await click("g1e-run-step-run")
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v2", clear_history: true, asking_group: "Group A" })
  })

  it("wi_ux2_11 a benchmark without a summary leaves out held out, never 0", () => {
    expect(runSummaryText(benchmark(1, { item_count: 1 }), null, null)).toBe("1 question")
    // A historical scope definition isn't the current persona registry.
    expect(answersAsText({ ...SCOPE_EXAMPLE, definition: { ...SCOPE_EXAMPLE.definition, personas: [{} as never, {} as never] } }))
      .toBe("Every saved persona for Finance revenue runs alongside this group. You must belong to each group. You can’t run a benchmark as yourself.")
  })

  it("never reports an unknown count as zero or an impossible subset as held out", () => {
    for (const item_count of [Number.NaN, -1, 1.5]) {
      expect(runSummaryText(benchmark(1, { item_count, summary: SUMMARY }), null, null)).toBe("Question count unavailable")
    }
    expect(runSummaryText(benchmark(1, { item_count: 1, summary: SUMMARY }), null, null)).toBe("1 question")
  })

  it("does not start v4 if it appeared while I was reviewing v3", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([{ ...PATTERN_CARD_EXAMPLE, item_count: 32 }], 3) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(4), benchmark(3)] })
    await show("review")
    await click("g1e-review-continue")
    await show("run")
    expect(q("g1e-run-step-changed")?.textContent).toMatch(/v3.*v4/)
    expect(q("g1e-run-step-run")).toBeNull()
    await click("g1e-run-step-open")
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "benchmark")
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it.each([31, -1, Number.NaN, undefined])("won’t launch after reviewing 32 questions when the same version reports %s", async (item_count) => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 2, summary: DONE }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([{ ...PATTERN_CARD_EXAMPLE, item_count: 32 }], 2) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ ...benchmark(2), item_count }] })
    await show("review")
    await click("g1e-review-continue")
    await show("run")
    expect(q("g1e-run-step-run")).toBeNull()
    expect(q("g1e-run-step-changed")?.textContent).toMatch(/couldn’t confirm.*v2.*review/i)
    expect(q("g1e-run-step-save-without-running")).not.toBeNull()
    expect(q("g1e-run-step-open")).not.toBeNull()
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("distinguishes the version size from eligibility at review and starts precisely that dataset once", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 2, summary: DONE }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([
      { ...PATTERN_CARD_EXAMPLE, item_count: 26 },
      { ...PATTERN_CARD_EXAMPLE, pattern_id: "sales.net:lookup", section: "needs_approval", item_count: 6 },
    ], 2) })
    await show("review")
    await click("g1e-review-continue")
    await show("run")
    expect(q("g1e-run-step-eligibility")?.textContent).toMatch(/26 ready.*6 waiting/)
    expect(q("g1e-run-step-summary")?.textContent).toContain("32 questions")
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    await act(async () => {
      q("g1e-run-step-run")!.click()
      q("g1e-run-step-run")!.click()
    })
    expect(api.startGenieOneEvalRun).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v2", repeats: 2, clear_history: true, asking_group: "Group A" })
  })

  it("wi_ux2_11 Run with nothing generated says so", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    await show("run")
    expect(q("g1e-run-step-nothing")?.textContent).toBe(NOTHING_GENERATED_TEXT)
    await click("g1e-run-step-plan")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
  })
})

const generateRun = (status: GenerateRun["status"], over: Partial<GenerateRun> = {}): GenerateRun => ({
  generate_run_id: "gr", scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, benchmark_version: null, status, phase: "qualify",
  triggered_by: "someone", job_run_id: null, started_at: "2026-11-15T10:00:00Z", finished_at: null, error: null, summary: null,
  progress: { schema_version: 1, planned: 40, generated: 12, ready: 10, set_aside: 2, seconds_left: 30, stop_reason: null, updated_at: "2026-11-15T10:01:00Z" },
  ...over,
})
const DONE: GenerateSummary = {
  ...SUMMARY, qualified: 32, holdout_count: 4, carried: { count: 0, strength_split: {} },
  strength_split: { governed: 14, trusted: 6, defined: 2, corroborated: 8, routing: 2 },
  excluded_by_reason: { "phrase:one_per_cell": 8, "duplicate:duplicate_of": 3, "quality:undecidable": 1 },
}

describe("wi_ux2_11 step 4, Generate questions: the band, then the review", () => {
  it("warns before leaving by the page navigation while a decision is pending or uncertain, without trapping the reviewer", async () => {
    const receipt = deferred<unknown>()
    const leaveGuard = { current: null as ((leave: () => void) => void) | null }
    const leave = vi.fn()
    const waiting = { ...PATTERN_CARD_EXAMPLE, item_count: 32, section: "needs_approval" as const, approval_reasons: ["inferred"], decision: null }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([waiting], 3) })
    api.decideGenieOneEvalPattern.mockReturnValueOnce(receipt.promise)
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} leaveGuard={leaveGuard} {...handlers} />))
    await click("g1e-review-card-approve")
    await act(async () => leaveGuard.current!(leave))
    expect(leave).not.toHaveBeenCalled()
    expect(q("g1e-wizard-unsaved")?.textContent).toContain("decision")
    await click("g1e-wizard-unsaved-stay")
    await act(async () => receipt.resolve({ built: true, data: null }))
    await act(async () => leaveGuard.current!(leave))
    expect(leave).not.toHaveBeenCalled()
    expect(q("g1e-wizard-unsaved-leave")?.textContent).toBe("Leave anyway")
    await click("g1e-wizard-unsaved-leave")
    expect(leave).toHaveBeenCalledOnce()
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledOnce()
  })

  it("wi_ux2_22 the done band's levels are the Benchmark's markers, with one link to the explanation", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    const levels = qa("g1e-generate-band-level")
    expect(levels.map((el) => el.dataset.level)).toEqual(["certified", "defined", "inferred"])
    expect(levels.map((el) => el.querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level"))).toEqual(["certified", "defined", "inferred"])
    expect(q("g1e-generate-band-mix")?.textContent).not.toMatch(/governed|trusted|corroborated|routing|draft/)
    await act(async () => (q("g1e-level-explainer-open") as HTMLButtonElement).click())
    expect(q("g1e-level-explainer")?.querySelector("h2")?.textContent).toBe("What is this based on?")
    expect(OLD_WORDS.test(screenText(host))).toBe(false)
  })

  it("wi_ux2_11 the done band gives the version's one size, carried and new together, as the Benchmark counts it", async () => {
    const carried = { ...DONE, carried: { count: 6, strength_split: { governed: 4, corroborated: 2 } } }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: carried }) })
    api.listGenieOneEvalScopePatterns.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    expect(q("g1e-generate-band-text")?.textContent).toBe("✓ 38 questions kept")
    expect(q("g1e-generate-band-carried")?.textContent).toBe("6 carried, 32 new")
    expect(qa("g1e-generate-band-level").map((el) => el.textContent)).toEqual(["✓ Certified 24", "◆ Defined 2", "◇ Inferred 10"])
    expect(q("g1e-generate-band-other")?.textContent).toBe("Hand-off check 2")
    expect(q("g1e-generate-band-other")!.closest("details")).toBeNull()
    expect(q("g1e-generate-band")?.querySelector('[data-testid="g1e-level-explainer-open"]')?.textContent).toBe("What is this based on?")
    expect(q("g1e-generate-band-strong")?.textContent).toBe("26 of 38 kept (68%) are Certified or Defined · 4 held out to check fixes fairly")

    for (const none of [{ ...DONE, carried: { count: 0, strength_split: {} } }, { ...DONE, carried: null }]) {
      await act(async () => root.unmount())
      root = createRoot(host)
      api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: none }) })
      await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
      for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
      expect([q("g1e-generate-band-text")?.textContent, q("g1e-generate-band-carried")]).toEqual([
        none.carried === null ? "Question count unavailable" : "✓ 32 questions kept", null,
      ])
    }
  })

  it("wi_ux2_11 the done band reads N questions kept until the review list loads", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    api.listGenieOneEvalScopePatterns.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    expect(q("g1e-generate-band-text")?.textContent).toBe("✓ 32 questions kept")
  })

  it("wi_ux2_11 the done band reads the review's own section counts once the review list loads", async () => {
    const summary = { ...DONE, qualified: 24, strength_split: { defined: 19, corroborated: 5 }, excluded_by_reason: { duplicate: 6 } }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary }) })
    const ready = { ...PATTERN_CARD_EXAMPLE, pattern_id: "revenue_ready.net:comparison", item_count: 19, section: "ready" as const, decision: null }
    const approval = { ...PATTERN_CARD_EXAMPLE, pattern_id: "revenue_approval.net:lookup", item_count: 5, section: "needs_approval" as const, approval_reasons: ["inferred"], decision: null }
    const asideItem = (n: number) => ({ item_id: `aside-${n}`, question: `Set aside question ${n}`, reason: "duplicate", assets: [], cross_asset: false })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({
      built: true,
      data: { ...patternList([ready, approval], 3), set_aside: [1, 2, 3, 4, 5, 6].map(asideItem) },
    })
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() })
    expect(q("g1e-generate-band-text")?.textContent).toBe("19 ready · 5 need approval · 6 set aside")
  })

  // Lane M24h (3 L3-23): one count. The band's set aside is the run's (every question set aside), with how many
  // the review lists, so the band's two lines and the Benchmark never disagree.
  it("M24h the band counts every set-aside question, says how many are listed, and its second line says the same", async () => {
    const summary: GenerateSummary = { ...DONE, qualified: 7, strength_split: { governed: 2, corroborated: 5 },
      excluded_by_reason: { "duplicate:duplicate_of": 15, "quality:undecidable": 8 } }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary }) })
    const ready = { ...PATTERN_CARD_EXAMPLE, pattern_id: "r.net:comparison", item_count: 2, section: "ready" as const, decision: null }
    const waiting = { ...PATTERN_CARD_EXAMPLE, pattern_id: "w.net:lookup", item_count: 5, section: "needs_approval" as const, approval_reasons: ["inferred"], decision: null }
    const aside = (n: number) => ({ item_id: `aside-${n}`, question: `Set aside ${n}`, reason: "duplicate", assets: [], cross_asset: false })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true,
      data: { ...patternList([ready, waiting], 3), set_aside: Array.from({ length: 15 }, (_, i) => aside(i)) } })
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() })
    expect(q("g1e-generate-band-text")?.textContent).toBe("2 ready · 5 need approval · 23 set aside (15 listed)")
    expect(q("g1e-generate-band-set-aside")?.textContent).toBe("23 set aside")
  })

  it("wi_ux2_11 while generating, the band shows progress and Continue waits; when done, the outcome and the new patterns", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalLatestGenerateRun
      .mockResolvedValueOnce({ built: true, data: generateRun("running") })
      .mockResolvedValueOnce({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) })
    await act(async () => root.render(<NewScopeWizard step="review" scopeId={SCOPE_ID} {...handlers} />))
    for (let i = 0; i < 4; i++) await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(q("g1e-generate-band-text")?.textContent).toBe("Generating 12 of 40 · 10 kept · 2 set aside · under a minute left")
    expect(q("g1e-generate-band")?.textContent).toContain("You can leave and return from Benchmarks.")
    expect(q("g1e-wizard-title")?.textContent).toContain("Creating questions…")
    expect(qa("g1e-wizard-step")[3].textContent).toContain("Creating questions…")
    expect(qa("g1e-wizard-step").at(-1)?.querySelector("button")).toBeNull()
    await click("g1e-review-leave")
    expect(handlers.onCancel).toHaveBeenCalledOnce()
    expect(q("g1e-review-skip")).toBeNull()
    expect(q("g1e-review-continue")).toBeNull()
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()

    await act(async () => { await vi.advanceTimersByTimeAsync(GENERATE_POLL_MS) })
    for (let i = 0; i < 4; i++) await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(q("g1e-generate-band")?.dataset.state).toBe("done")
    expect(qa("g1e-wizard-step")[3].textContent).toContain("Review")
    // An empty review reply cannot turn 32 kept into a fabricated total of four.
    expect(q("g1e-generate-band-text")?.textContent).toBe("✓ 32 questions kept")
    expect(qa("g1e-generate-band-level").map((el) => el.textContent)).toEqual(["✓ Certified 20", "◆ Defined 2", "◇ Inferred 8"])
    expect(q("g1e-generate-band-other")?.textContent).toBe("Hand-off check 2")
    expect(q("g1e-generate-band-other")!.closest("details")).toBeNull()
    expect(q("g1e-generate-band-set-aside")?.textContent).toBe("4 set aside")
    await act(async () => q("g1e-generate-band-why-toggle")!.click())
    expect(qa("g1e-generate-band-why")[0].textContent).toBe("3 duplicate1 the quality judge couldn't decide")
    // The set-aside reasons' home is the Benchmark, linked from the Why.
    await act(async () => (q("g1e-generate-band-benchmark") as HTMLElement).click())
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "benchmark")
    expect(q("g1e-generate-band-strong")?.textContent).toBe("22 of 32 kept (69%) are Certified or Defined · 4 held out to check fixes fairly")
    expect(q("g1e-generate-band-job-run")).toBeNull()  // no job run URL on this run
    expect(q("g1e-generate-band-carried")).toBeNull()  // zero carried
    expect(q("g1e-review-continue-held")).toBeNull()
    expect(q("g1e-review-continue")).toBeNull()
    expect(q("g1e-review-skip")).toBeNull()
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE_ID, 3)
    expect(q("g1e-review-card-unreadable")?.textContent).toContain("don’t match")
    expect(qa("g1e-wizard-step").at(-1)?.querySelector("button")).toBeNull()
    await click("g1e-review-inspect")
    expect(handlers.onOpenStep).toHaveBeenLastCalledWith(SCOPE_ID, "benchmark")
    expect(handlers.onOpenStep).not.toHaveBeenCalledWith(SCOPE_ID, "run")
  })

  it("wi_ux2_11 every question set aside: \"No questions could be checked\", with the causes and the usual fixes", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: { ...DONE, qualified: 0, strength_split: {} } }) })
    await show("review")
    expect(q("g1e-generate-band")?.dataset.state).toBe("none_checked")
    expect(q("g1e-generate-band-text")?.textContent).toBe("No questions could be checked")
    expect(q("g1e-generate-band")?.textContent).toContain(EVERY_SET_ASIDE_TEXT)
    expect((q("g1e-generate-band-set-aside-details") as HTMLDetailsElement).open).toBe(false)  // the reasons one click away
    await click("g1e-generate-band-show-set-aside")
    expect((q("g1e-generate-band-set-aside-details") as HTMLDetailsElement).open).toBe(true)
    expect(q("g1e-generate-band-why")?.textContent).toBe("3 duplicate1 the quality judge couldn't decide")
    await click("g1e-generate-band-plan")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")

    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("failed", { benchmark_version: 3, error: "store: none_qualified NoneQualified", progress: null }) })
    await show("review")
    expect(q("g1e-generate-band")?.dataset.state).toBe("none_checked")
  })

  it("wi_ux2_11 a stopped run says why with Try again, here even when it kept what it generated", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("failed", { benchmark_version: 3, error: "qualify: round_trip_model_missing KeyError", progress: null }) })
    await show("review")
    expect(q("g1e-generate-band-text")?.textContent).toBe("Generation stopped: the second model that checks answers isn't set up.")
    await click("g1e-generate-band-retry")
    expect(handlers.onOpenStep).toHaveBeenCalledWith(SCOPE_ID, "plan")
    expect(q("g1e-review-skip")).toBeNull()
    expect(q("g1e-generate-band-kept")).not.toBeNull()
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
  })

  it("wi_ux2_11_37 progress alone doesn’t prove a version was kept; the job link and retry remain", async () => {
    const progress = { schema_version: 1, planned: 40, generated: 12, ready: 10, set_aside: 2, seconds_left: null, stop_reason: "no_llm_endpoint", updated_at: "2026-11-15T10:01:00Z" }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({
      built: true, data: generateRun("failed", { error: "phrase: no_llm_endpoint RuntimeError", progress, job_run_url: "https://workspace.example.test/jobs/run-page" }),
    })
    await show("review")
    expect(q("g1e-generate-band-text")?.textContent).toBe("Generation stopped: no model endpoint is set up.")
    expect(q("g1e-generate-band-kept")).toBeNull()
    expect(q("g1e-review-not-found")?.textContent).toContain("no confirmed version")
    expect(q("g1e-generate-band-job-run")?.textContent).toBe("Open the job run ↗")
    expect(q("g1e-generate-band-retry")?.textContent).toBe("Try again")
  })

  it("wi_ux2_11 no generate run, or one that can't be read: no band, and Continue never waits", async () => {
    await show("review")
    expect(q("g1e-generate-band")).toBeNull()
    expect(q("g1e-review-continue-held")).toBeNull()
    expect(q("g1e-review-skip")).toBeNull()
    expect(q("g1e-review-back")?.textContent).toBe("Back to plan")
  })
})

interface GateState {
  name: string
  step: WizardStep
  scopeId?: string | null
  arrange?: () => void
  /** What a user does once the step shows, to reach the state. */
  reach?: () => Promise<void>
  /** Proof the state rendered: an element's test ID. */
  shows: string
  primaries: string[]
  /** Why a state shows other than exactly one primary. */
  why?: string
  deadEnd?: { state: string; reason: string; action: string }
}

const STOPPED_RUN = generateRun("failed", { error: "phrase: no_llm_endpoint RuntimeError", progress: null })
const COPY_ONLY_ACCESS = access([asset({ ref: "main.demo.a", owner: "finance-owners", owner_kind: "group", status: "missing", missing: ["SELECT"], grant_sql: [grant("SELECT", "TABLE", "`main`.`demo`.`a`")] })])

/** Each New scope step and state above. Choose's own states are ScopePicker's legs. */
const WIZARD_STATES: GateState[] = [
  { name: "choose, a new scope", step: "scope", scopeId: null, shows: "g1e-scope-picker", primaries: ["Save and check data"] },
  { name: "choose, a saved scope, unchanged", step: "scope", shows: "g1e-scope-picker", primaries: ["Continue"] },
  { name: "access, the SQL shown and the email sent", step: "access", reach: async () => { await click("g1e-access-request"); await click("g1e-access-send-to") }, shows: "g1e-access-sent", primaries: ["Continue"] },
  { name: "access, copy only", step: "access", arrange: () => api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: COPY_ONLY_ACCESS }), shows: "g1e-access-copy-only", primaries: ["Continue"] },
  {
    name: "access, not confirmed yet", step: "access",
    arrange: () => api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([asset({ status: "not_confirmed" })], { identity: "not_yet_observed" }) }),
    shows: "g1e-access-not-observed", primaries: ["Continue"],
  },
  { name: "access, everything readable", step: "access", arrange: () => api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: ALL_READABLE }), shows: "g1e-access-count", primaries: ["Continue"] },
  { name: "access, a failed read", step: "access", arrange: () => api.getGenieOneEvalScopeAccess.mockRejectedValue(new Error("upstream")), shows: "g1e-access-error", primaries: ["Continue"] },
  {
    name: "access, an unresolved scope", step: "access",
    arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope({ resolution: null, readiness: null, plan: null }) }),
    shows: "g1e-access-unresolved", primaries: ["Continue"],
    deadEnd: { state: "g1e-access-unresolved-state", reason: NOT_RESOLVED_ACCESS_TEXT, action: "Back to Choose data" },
  },
  {
    name: "access, not built", step: "access", arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: false }),
    shows: "g1e-access-not-built", primaries: [], why: "a 501, a dead end: its way back to the scopes list is a link, not a filled primary",
    deadEnd: { state: "g1e-access-not-built", reason: SCOPES_NOT_BUILT_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
  { name: "plan", step: "plan", shows: "the-plan", primaries: [], why: "the Plan grid the page mounts holds Generate, its primary (PlanGrid's own legs)" },
  { name: "review, no generate run", step: "review", shows: "g1e-review-not-found", primaries: ["Back to plan"] },
  { name: "review, with pattern cards", step: "review", arrange: () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 1 }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1, { generate_run_id: "gr", item_count: 9 })] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
  }, shows: "g1e-review-card", primaries: ["Continue with 9 ready"] },
  { name: "review, generating", step: "review", arrange: () => api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("running") }), shows: "g1e-generate-band-bar", primaries: ["Return to Benchmarks"] },
  {
    name: "review, done", step: "review",
    arrange: () => api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: DONE }) }),
    shows: "g1e-generate-band-mix", primaries: ["Open the benchmark"],
  },
  {
    name: "review, every question set aside", step: "review",
    arrange: () => api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 3, summary: { ...DONE, qualified: 0, strength_split: {} } }) }),
    shows: "g1e-generate-band-plan", primaries: ["Adjust the plan"],
    deadEnd: { state: "g1e-generate-band", reason: "No questions could be checked", action: "Adjust the plan" },
  },
  {
    name: "review, stopped", step: "review", arrange: () => api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: STOPPED_RUN }),
    shows: "g1e-generate-band-retry", primaries: ["Try again"],
    deadEnd: { state: "g1e-generate-band", reason: "Generation stopped: ", action: "Try again" },
  },
  { name: "run", step: "run", shows: "g1e-run-step-summary", primaries: ["Run benchmark"] },
  {
    name: "run, the scope and estimate unread", step: "run",
    arrange: () => { api.getGenieOneEvalScope.mockRejectedValue(new Error("down")); api.getGenieOneEvalScopeEstimate.mockRejectedValue(new Error("down")) },
    shows: "g1e-run-step-summary", primaries: ["Run benchmark"],
  },
  {
    name: "run, a run of the scope going", step: "run",
    arrange: () => api.listGenieOneEvalRuns.mockResolvedValue([
      runSummary({ run_id: SYNTHETIC_RUN_ID, status: "running", phase: "ask", finished_at: null, scope_id: SCOPE_ID, benchmark_version: 2 })]),
    shows: "g1e-run-step-run-going", primaries: ["Running…"],
  },
  {
    name: "run, nothing generated", step: "run", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] }),
    shows: "g1e-run-step-nothing", primaries: ["Open the plan"],
    deadEnd: { state: "g1e-run-step-nothing-state", reason: NOTHING_GENERATED_TEXT, action: "Open the plan" },
  },
  {
    name: "run, a failed read", step: "run", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockRejectedValue(new ApiError("The warehouse didn't answer.", 400)),
    shows: "g1e-run-step-error", primaries: [], why: "Try again isn't filled, as on the run and home screens",
    deadEnd: { state: "g1e-run-step-error", reason: "Couldn't load the benchmark.", action: "Try again" },
  },
  {
    name: "run, not built", step: "run", arrange: () => api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: false }),
    shows: "g1e-run-step-not-built", primaries: [], why: "a 501, a dead end: its way back to the scopes list is a link, not a filled primary",
    deadEnd: { state: "g1e-run-step-not-built", reason: SCOPES_NOT_BUILT_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
]

describe.each(THEMES)("wi_ux2_11 New scope through the quality gate's offline legs (AC-WI-UX2-11.12), %s", (theme) => {
  beforeEach(() => applyTheme(theme))
  afterEach(() => applyTheme("light"))
  for (const s of WIZARD_STATES) {
    const primary = s.why ? `not yet one primary (${s.why})` : "one primary"
    it(`wi_ux2_11 wi_ux2_10 ${theme}, ${s.name}: no raw text or old answer-key word; ${primary}${s.deadEnd ? "; the reason and one next action" : ""}`, async () => {
      s.arrange?.()
      await show(s.step, s.scopeId === undefined ? SCOPE_ID : s.scopeId)
      await s.reach?.()
      expect(q(s.shows), s.shows).not.toBeNull()
      expect(document.documentElement.classList.contains("dark")).toBe(theme === "dark")
      expect(findings(screenText(document.body))).toEqual([])
      expect(primaries(document.body)).toEqual(s.primaries)
      if (!s.why) expect(s.primaries).toHaveLength(1)
      if (s.deadEnd) expectDeadEnd(q(s.deadEnd.state), s.deadEnd.reason, s.deadEnd.action)
    })
  }
})

describe("wi_ux2_10 New scope passes the quality gate's offline legs", () => {
  it.each([
    ["generating", generateRun("running")],
    ["done", generateRun("succeeded", { benchmark_version: 3, summary: DONE })],
    ["none checked", generateRun("succeeded", { benchmark_version: 3, summary: { ...DONE, qualified: 0, strength_split: {} } })],
    ["stopped", generateRun("failed", { error: "phrase: no_llm_endpoint RuntimeError", progress: null })],
  ])("wi_ux2_10 Generate, %s: no raw text, no old answer-key word, one primary", async (name, run) => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run })
    await show("review")
    expect(findings(screenText(host))).toEqual([])
    const next = { generating: "Return to Benchmarks", done: "Open the benchmark", "none checked": "Adjust the plan", stopped: "Try again" }
    expect(primaries(host)).toEqual([next[name as keyof typeof next]])
  })

  it.each(WIZARD_STEPS.map((s) => s.step))("wi_ux2_10 step %s: no raw text, no old answer-key word, one primary", async (step) => {
    await show(step)
    expect(findings(screenText(host))).toEqual([])
    expect(primaries(host)).toHaveLength(step === "plan" ? 0 : 1)
  })

  it.each([
    ["the SQL shown and the email sent", ACCESS_EXAMPLE],
    ["not confirmed yet", access([asset({ status: "not_confirmed", missing: ["SELECT"], grant_sql: [grant("SELECT", "TABLE", "`main`.`demo`.`orders`")] })], { identity: "not_yet_observed" })],
    ["identity unknown", access([asset({ status: "not_confirmed" })], { identity: "unknown" })],
    ["everything readable", ALL_READABLE],
  ])("wi_ux2_10 Access, %s: no raw text, one primary", async (_, data) => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data })
    await show("access")  // The owner's SQL is open already
    if (q("g1e-access-request")) { await click("g1e-access-request"); await click("g1e-access-send-to") }
    expect(findings(screenText(host))).toEqual([])
    expect(primaries(host)).toEqual(["Continue"])
  })

  it("wi_ux2_10 the review's pattern cards show ADR-058's words, not the old ones", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { benchmark_version: 1 }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1, { generate_run_id: "gr", item_count: 9 })] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
    await show("review")
    expect(host.querySelectorAll('[data-testid="g1e-review-screen"]').length + host.querySelectorAll('[data-testid^="g1e-review-card"]').length).toBeGreaterThan(1)
    expect(findings(screenText(host))).toEqual([])
  })
})
