// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError, BriefProposalFailed } from "@/lib/api"
import {
  BRIEF_INVALID_TEXT,
  BRIEF_MAX_LENGTH,
  BRIEF_TOO_LONG_TEXT,
  SEMANTICS_MISSING_TEXT,
  DEFAULT_PLAN_TEXT,
  EMPTY_BRIEF_PLAN_TEXT,
  GENERATE_NOT_BUILT_TEXT,
  GENERATE_NOT_CONFIGURED_TEXT,
  GENERATE_NO_RUN_ID_TEXT,
  GENERATE_RUNNING_TEXT,
  GENERATION_STARTED_TEXT,
  LOAD_LATEST_TEXT,
  NO_CELLS_TEXT,
  NOT_COUNTED_TEXT,
  NO_ESTIMATE_TEXT,
  RESOLVE_FIRST_TEXT,
  SCOPES_NOT_BUILT_TEXT,
  SCOPE_NOT_FOUND_TEXT,
  STALE_TEXT,
  USER_TIMEZONE_MISSING_TEXT,
  WEAK_KEYS_BANNER_TEXT,
  ZERO_QUESTIONS_TEXT,
  NO_TIME_HOW_TEXT,
  NO_TIME_TEXT,
  estimatedMinutesOf,
  modelCallTotal,
  overCapText,
  planTimeText,
  runTimeText,
} from "@/lib/genie-one-eval-scope"
import type {
  BenchmarkVersionInfo, BriefFailure, BriefFailureCode, CostEstimate, GenerateRun, GenerateSummary, ImportedSet, NotPlannedCell, Plan, PlanCell, QuestionSetInfo, Readiness, Resolution, SavePlanRequest,
} from "@/types"
import {
  GENERATE_STARTED_EXAMPLE,
  PLAN_CELLS,
  READINESS_EXAMPLE,
  RESOLUTION_EXAMPLE,
  SCOPE_EXAMPLE,
  SCOPE_ID,
  costEstimate as exampleEstimate,
  plan,
} from "../fixtures-m3"

// Keep the API fixture's generation counts; this grid starts with seven targets and no run criteria.
function costEstimate(overrides: Partial<CostEstimate> = {}): CostEstimate {
  const questions = overrides.questions ?? 7
  return exampleEstimate({ questions, repeats: 2, personas: 1, asks: questions * 4,
    model_calls: { ...exampleEstimate().model_calls, rubric: 0 }, ...overrides })
}

/** The fixture's model calls, so a kind the estimate gains (repair, at F-141 step d) moves these pins with it. */
function fixtureCalls(): number {
  const total = modelCallTotal(costEstimate())
  if (total.kind !== "known") throw new Error("the fixture's model calls aren't all counted")
  return total.value
}

const api = vi.hoisted(() => ({
  getGenieOneEvalScopePlan: vi.fn(),
  saveGenieOneEvalScopePlan: vi.fn(),
  proposeGenieOneEvalScopePlanFromBrief: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  startGenieOneEvalGenerate: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  checkGenieOneEvalGroup: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { OLD_WORDS, findings, primaries, screenText } from "../v2/quality-rules"
import { GRID_EXPLAINER_TEXT, SET_ASIDE_REASON_TEXT, VALUES_UNREAD_REASON_TEXT } from "./plan-view"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { JOB_RUN_TEXT } from "../v2/benchmark/generate-view"
import { SETS_UNREAD_TEXT } from "./ImportedSetPicker"
import {
  BRIEF_PLACEHOLDER,
  NOT_ITEMISED_TEXT,
  OTHER_ASSETS_TEXT,
  PROPOSAL_SAME_TEXT,
  PlanGrid,
} from "./PlanGrid"
import {
  BRIEF_ERROR_TEXT,
  BRIEF_FAILURE_TEXT,
  BRIEF_PROPOSING_TEXT,
  ESTIMATE_ERROR_TEXT,
  GENERATE_ERROR_TEXT,
  GENERATING_NOW_TEXT,
  SEE_PROGRESS_TEXT,
  ITEMISED_ROWS,
  NOT_PLANNED_HEADING,
  NOT_PLANNED_REASON_TEXT,
  NOT_PLANNED_UNKNOWN_TEXT,
  NO_FORECAST_TEXT,
  PLAN_LOAD_ERROR_TEXT,
  PLAN_SAVE_ERROR_TEXT,
  UNSAVED_CHANGES_TEXT,
  estimateLineText,
  modelCallsSentence,
  notPlannedReasonText,
  planSummaryText,
  rowLabelsOf,
  setAsideReasonText,
} from "./plan-view"
import type { UnsavedEdit } from "./plan-view"

const AGENT_REF = "0123456789abcdef0123456789abcdef"
const MV_CELL = PLAN_CELLS[0].cell_id // main.demo.mv_revenue, comparison × metric_view, governed, 4
const AGENT_CELL = PLAN_CELLS[1].cell_id // the agent, aggregation × agent_handoff, routing, 3
/**
 * A slot's test ids: one count per asset and shape, so the slot is keyed by them, never by a cell.
 * `cell` is the slot's frame (its error and changed marks); `count` its input; `locked` the read-only form.
 */
const slot = (asset: string, shape: string) => {
  const id = `${asset}-${shape}`
  return { cell: `g1e-plan-slot-${id}`, count: `g1e-plan-count-${id}`, locked: `g1e-plan-locked-${id}`, lockedCount: `g1e-plan-locked-count-${id}`, lockedCodes: `g1e-plan-locked-codes-${id}` }
}
const MV = slot("main.demo.mv_revenue", "comparison")
const AGENT = slot(AGENT_REF, "aggregation")
const COST_CAP = SCOPE_EXAMPLE.definition.cost_cap
/** Never on screen: an error's detail is the server's, not the view's copy. */
const SECRET_DETAIL = "internal detail: stack trace at line 42"

/** The example resolution plus the agent the second example cell plans for. */
const RESOLUTION: Resolution = {
  ...RESOLUTION_EXAMPLE,
  assets: [
    ...RESOLUTION_EXAMPLE.assets,
    {
      ref: AGENT_REF, kind: "genie_agent", included_because: [{ via: "explicit", ref: AGENT_REF }],
      certification: { status: "none", source: null }, has_comment: null, use_30d: null, status: "ok", read_as: "app_sp",
    },
  ],
}

function apiError(status: number, body: unknown = { detail: SECRET_DETAIL }): ApiError {
  return new ApiError(SECRET_DETAIL, status, null, body)
}
const scopeError = (status: number, code: string, fields: Record<string, unknown> = {}) =>
  apiError(status, { detail: SECRET_DETAIL, code, ...fields })

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

const SET_INFO = { name: "q4-finance", scope: "finance", error: null }
const TARGET_INFO: QuestionSetInfo = { ...SET_INFO, ref: "/Volumes/main/demo/sets/q4-finance.yaml", kind: "target", question_count: 12, version: "ab".repeat(32) }
const NEVER_INFO: QuestionSetInfo = {
  ...SET_INFO, ref: "/Volumes/main/demo/sets/margin-guard.yml", name: "margin-guard", kind: "must_never_break", question_count: 5, version: "cd".repeat(32),
}
const TARGET_SET: ImportedSet = { kind: "target", file: "q4-finance.yaml", ref: TARGET_INFO.ref, version: TARGET_INFO.version!, question_count: 12 }
const NEVER_SET: ImportedSet = { kind: "must_never_break", file: "margin-guard.yml", ref: NEVER_INFO.ref, version: NEVER_INFO.version!, question_count: 5 }

const built = <T,>(data: T) => ({ built: true as const, data })
const notBuilt = { built: false as const, detail: SECRET_DETAIL }

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  // Reset, not clear: a queued …Once reply a test never consumed must not answer the next test.
  vi.resetAllMocks()
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan()))
  // A server that answers exactly. follow-up (uc 1.59): a plan save writes no scope version, so every plan
  // is saved on the fixtures' scope version 2, in place.
  api.getGenieOneEvalScopeEstimate.mockImplementation(async (_id: string, planVersion: number) => {
    const source = planVersion === 1 ? api.getGenieOneEvalScopePlan : api.saveGenieOneEvalScopePlan
    const { data }: { data: Plan } = await source.mock.results.at(-1)!.value
    const questions = data.cells.reduce((sum, c) => sum + c.target_count, 0)
    const model_calls = { ...exampleEstimate().model_calls, rubric: questions * 4 * data.rubric_items.length }
    return built(costEstimate({ scope_version: 2, plan_version: planVersion, questions, model_calls }))
  })
  api.saveGenieOneEvalScopePlan.mockImplementation(async (_id: string, request: SavePlanRequest) =>
    built(plan({
      scope_version: 2, plan_version: 2, source: request.source, brief: request.brief ?? null, cells: request.cells, rubric_items: request.rubric_items ?? [],
      ...(request.imported_sets != null ? { imported_sets: request.imported_sets } : {}),
    })))
  api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
    built(plan({ plan_version: null, source: "brief", brief })))
  api.startGenieOneEvalGenerate.mockResolvedValue(built(GENERATE_STARTED_EXAMPLE))
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([]))
  api.listGenieOneEvalQuestionSets.mockResolvedValue([TARGET_INFO, NEVER_INFO])
  // No run yet: the scope's newest run is not built (the default for a read the test doesn't set).
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValue(notBuilt)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.restoreAllMocks()
})

async function flush() {
  for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
}

interface Props {
  scopeName?: string
  standalone?: boolean
  back?: React.ReactNode
  reread?: number
  rechecking?: boolean
  scopeVersion?: number
  savedPlanVersion?: number | null
  lastPlanVersion?: number | null
  readiness?: Readiness | null
  resolution?: Resolution | null
  carriedEdits?: UnsavedEdit[]
}
const handlers = { onForbidden: vi.fn(), onBackToScope: vi.fn(), onLoadLatest: vi.fn(), onGenerateStarted: vi.fn(), onOpenGenerate: vi.fn() }
async function render(props: Props = {}) {
  await act(async () => root.render(
    <PlanGrid
      scopeId={SCOPE_ID}
      scopeName={props.scopeName}
      back={props.back}
      reread={props.reread}
      rechecking={props.rechecking}
      scopeVersion={props.scopeVersion ?? 2}
      savedPlanVersion={props.savedPlanVersion === undefined ? 1 : props.savedPlanVersion}
      lastPlanVersion={props.lastPlanVersion === undefined ? 1 : props.lastPlanVersion}
      readiness={props.readiness === undefined ? READINESS_EXAMPLE : props.readiness}
      resolution={props.resolution === undefined ? RESOLUTION : props.resolution}
      costCap={COST_CAP}
      onForbidden={handlers.onForbidden}
      onBackToScope={handlers.onBackToScope}
      onLoadLatest={handlers.onLoadLatest}
      carriedEdits={props.carriedEdits}
      onGenerateStarted={props.standalone ? undefined : handlers.onGenerateStarted}
      onOpenGenerate={handlers.onOpenGenerate}
    />,
  ))
  await flush()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string) => q(testId)?.textContent ?? null
async function click(testId: string) {
  const el = q(testId) as HTMLButtonElement | null
  expect(el, testId).not.toBeNull()
  await act(async () => { el!.click() })
  await flush()
}
async function typeInto(testId: string, value: string) {
  const el = q(testId) as HTMLInputElement | HTMLTextAreaElement | null
  expect(el, testId).not.toBeNull()
  const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype
  Object.getOwnPropertyDescriptor(proto, "value")!.set!.call(el, value)
  await act(async () => { el!.dispatchEvent(new Event("input", { bubbles: true })) })
  await flush()
}
const generateButton = () => q("g1e-plan-generate") as HTMLButtonElement
const countValue = (testId: string) => (q(testId) as HTMLInputElement | null)?.value ?? null

/** Generate is off: disabled, a press sends nothing, and nothing was ever sent (fe-04-verify step 4). */
async function expectGenerateOff() {
  expect(generateButton().disabled).toBe(true)
  await click("g1e-plan-generate")
  expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
}
const expectNoDetail = () => expect(host.textContent).not.toContain(SECRET_DETAIL)

describe("G4 Plan preview: the selected targets, not the largest cell or the saved estimate", () => {
  const defined: PlanCell = {
    ...PLAN_CELLS[0], cell_id: "d", shape: "aggregation", route_type: "table_sql", measure: "units_sold",
    group_by: ["store"], time_grain: null, forecast_strength: "defined", forecast_reason: "owner_definition", target_count: 6,
  }
  const inferred: PlanCell = {
    ...PLAN_CELLS[0], cell_id: "i", route_type: "table_sql", forecast_strength: "inferred",
    forecast_reason: "no_owner_definition", target_count: 6,
  }
  const mixed = (cells: PlanCell[]) => api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
  const distribution = (el: Element | null) =>
    [...(el?.querySelectorAll('[data-testid="g1e-plan-forecast-part"]') ?? [])].map((e) => e.textContent)

  it("shows 6 Defined AND 6 Inferred on the same row, with their own reasons; edits update both views", async () => {
    mixed([defined, inferred])
    await render()
    const row = q("g1e-plan-row-key")
    const forecast = q("g1e-plan-forecast")
    expect(row?.textContent).toContain("6 ◆ Defined")
    expect(row?.textContent).toContain("6 ◇ Inferred")
    expect(distribution(row)).toEqual(["6 ◆ Defined", "6 ◇ Inferred"])
    expect(distribution(forecast)).toEqual(["6 ◆ Defined", "6 ◇ Inferred"])
    expect(text("g1e-plan-level-guide")).toContain("Check Inferred calculations and sources in Review")
    expect(qa("g1e-plan-row-key-reason").map((n) => n.textContent)).toEqual([
      "An owner's definition of the measure",
      "No owner definition of what it measures. Add one to make it Defined",
    ])
    expect(text("g1e-plan-summary")).toContain("12 questions")
    await typeInto(MV.count, "1")
    expect(distribution(row)).toEqual(["6 ◆ Defined", "1 ◇ Inferred"])
    expect(distribution(forecast)).toEqual(["6 ◆ Defined", "1 ◇ Inferred"])
    expect(text("g1e-plan-summary")).toContain("7 questions")
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(text("g1e-plan-generate-label")).toContain("checks the estimate")
    await typeInto(MV.count, "0")
    expect(row?.textContent).not.toContain("Inferred")
    expect(distribution(forecast)).toEqual(["6 ◆ Defined"])
    expect(text("g1e-plan-level-guide")).not.toContain("Inferred")
    expect(text("g1e-plan-level-guide")).toContain("business definitions")
    expect(text("g1e-plan-topics")).not.toContain("Net revenue")
    await typeInto(slot(defined.asset_ref, defined.shape).count, "0")
    expect(row?.textContent).toBe("—")
    expect(q("g1e-plan-forecast")).toBeNull()
    expect(q("g1e-plan-level-guide")).toBeNull()
    expect(q("g1e-plan-topics")).toBeNull()
    expect(text("g1e-plan-summary")).toContain("0 questions")
    expect(text("g1e-plan-gap")).toContain("mv_revenue")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
  })

  it("applies and undoes a change in ground truth mix even when the asset, shape, route and slot total stay the same", async () => {
    const first = { ...defined, shape: inferred.shape }
    const brief = "More questions about units sold"
    mixed([first, inferred])
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValueOnce(built(plan({
      plan_version: null, source: "brief", brief,
      cells: [{ ...inferred, target_count: 3 }, { ...first, target_count: 9 }],
    })))
    await render()
    await typeInto("g1e-plan-brief-input", brief)
    await click("g1e-plan-brief-submit")
    expect(countValue(MV.count)).toBe("12")
    expect(distribution(q("g1e-plan-forecast"))).toEqual(["9 ◆ Defined", "3 ◇ Inferred"])
    expect(distribution(q("g1e-plan-row-key"))).toEqual(["9 ◆ Defined", "3 ◇ Inferred"])
    expect(q(MV.cell)?.getAttribute("data-changed")).toBe("true")
    expect(text("g1e-plan-coverage-summary")).toContain("2 counts changed")
    expect(text("g1e-plan-undo")).toBe(`Applied "${brief}": 2 counts changed · Undo`)
    expect(q("g1e-plan-estimate")).toBeNull()
    await click("g1e-plan-undo-button")
    expect(distribution(q("g1e-plan-forecast"))).toEqual(["6 ◆ Defined", "6 ◇ Inferred"])
    expect(q(MV.cell)?.getAttribute("data-changed")).toBe("false")
    expect(text("g1e-plan-coverage-summary")).not.toContain("changed")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(q("g1e-plan-estimate")).not.toBeNull()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("splits an edited shared slot before forecasting; mandatory and imported questions stay separate", async () => {
    const cells: PlanCell[] = [
      { ...defined, shape: "comparison" }, inferred, PLAN_CELLS[1],
      { ...defined, cell_id: "a", route_type: "ambiguous", target_count: 8 },
    ]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({
      cells, imported_sets: { target: TARGET_SET, must_never_break: NEVER_SET }, rubric_items: ["Name the quarter"],
    })))
    await render()
    await typeInto(MV.count, "5")
    expect(distribution(q("g1e-plan-row-key"))).toEqual(["3 ◆ Defined", "2 ◇ Inferred"])
    expect(distribution(q("g1e-plan-forecast"))).toEqual(["3 ◆ Defined", "2 ◇ Inferred", "3 ↪ Hand-off check"])
    expect(text("g1e-plan-summary")).toContain("8 questions")
    expect(text("g1e-plan-summary")).toContain("8 more under Also")
    expect(text("g1e-plan-actions")).toContain("8 planned + 8 under Also")
    expect(text("g1e-plan-coverage-summary")).toContain("8 ambiguous")
    expect(q("g1e-plan-imports-details")?.querySelector("summary")?.textContent).toContain("What we want: q4-finance.yaml (12)")
    expect(q("g1e-plan-imports-details")?.querySelector("summary")?.textContent).toContain("Must never break: margin-guard.yml (5)")
    expect(q("g1e-plan-rules-details")?.querySelector("summary")?.textContent).toContain("1 rule")
    expect(q("g1e-plan-label")?.closest("details")).toBeNull()
    await click("g1e-plan-generate")
    const sent = api.saveGenieOneEvalScopePlan.mock.calls[0][1] as SavePlanRequest
    expect(sent.cells.map((c) => c.target_count)).toEqual([3, 2, 3, 8])
    expect(sent.imported_sets).toEqual({ target: TARGET_SET, must_never_break: NEVER_SET })
    expect(sent.rubric_items).toEqual(["Name the quarter"])
    expect(text("g1e-plan-estimate-line")).toContain("16 questions")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledWith(SCOPE_ID, 2)
  })

  it("discloses agent calls for selected hand-offs without suggesting a benchmark run", async () => {
    await render()
    expect(text("g1e-plan-actions")).toContain("This creates the benchmark without running it.")
    expect(text("g1e-plan-actions")).toContain("Generation may ask a Genie Agent as the asking group to check a hand-off.")
    expect(host.textContent).not.toMatch(/won’t ask Genie yet|Asking Genie happens only/)
    await typeInto(AGENT.count, "0")
    expect(text("g1e-plan-actions")).not.toContain("ask a Genie Agent")
    expect(text("g1e-plan-actions")).toContain("This creates the benchmark. It won’t ask Genie yet.")
  })

  it("separates hand-offs and unscored items from the three ground truth levels", async () => {
    mixed([PLAN_CELLS[1], { ...defined, forecast_strength: "draft", forecast_reason: null }])
    await render()
    expect(distribution(q("g1e-plan-forecast"))).toEqual(["3 ↪ Hand-off check", "6 ○ Not scored"])
    expect(q("g1e-plan-level-guide")).toBeNull()
    expect(text("g1e-plan-forecast")).toContain("Other checks")
    expect(text("g1e-plan-forecast")).not.toMatch(/Ground truth forecast|Inferred|Defined|Certified/)
  })

  it("unknown ground truth is separate, never a weaker level or a zero", async () => {
    mixed([defined, { ...inferred, forecast_strength: "platinum" as PlanCell["forecast_strength"], forecast_reason: null }])
    await render()
    expect(distribution(q("g1e-plan-forecast"))).toEqual(["6 ◆ Defined", "6 Unknown"])
    expect(text("g1e-plan-row-key")).toContain("platinum")
    expect(text("g1e-plan-row-key")).not.toMatch(/Inferred|Not scored/)
    expect(text("g1e-plan-forecast")).not.toContain("platinum")
  })

  it.each([null, -1, 0.5, Number.MAX_SAFE_INTEGER])("unusable count %s never becomes a partial or zero total", async (bad) => {
    mixed([defined, { ...inferred, target_count: bad as number }])
    await render()
    expect(text("g1e-plan-error")).toContain(PLAN_LOAD_ERROR_TEXT)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(q("g1e-plan-summary")).toBeNull()
    expect(q("g1e-plan-generate")).toBeNull()
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalled()
  })

  it("shows real topics and one action before four independent closed controls, with no writes on disclosure", async () => {
    mixed([defined, inferred])
    await render({ scopeName: "Finance revenue", back: <button data-testid="wizard-back">Back</button> })
    expect(q("g1e-plan")?.querySelector("h2")?.textContent).toBe("What will this benchmark test?")
    expect(host.textContent).not.toContain("Plan the questions")
    expect(text("g1e-plan-summary")).toBe("12 questions from Finance revenue, with your changes.")
    expect(text("g1e-plan-topics")).toContain("Planned topics")
    expect(text("g1e-plan-topics")).toContain("Units sold by store")
    expect(text("g1e-plan-topics")).toContain("Net revenue by region")
    expect(text("g1e-plan-topics")).not.toMatch(/2026-Q|main\.demo|How did|SUM|Average|Total|net_revenue/)
    expect(primaries(host)).toEqual(["Generate questions"])
    expect(text("g1e-plan-actions")).toContain("This creates the benchmark. It won’t ask Genie yet.")
    expect(text("g1e-plan-actions")).not.toContain("Each rule adds")
    expect(q("g1e-plan-actions")?.contains(q("wizard-back"))).toBe(true)
    expect(q("g1e-plan-actions")?.contains(generateButton())).toBe(true)
    expect(q("g1e-plan-brief")?.querySelector("label")?.textContent).toBe("Describe a change")
    expect(q("g1e-plan-brief")?.querySelector("label")?.classList.contains("sr-only")).toBe(false)
    for (const id of ["summary", "coverage", "forecast", "topics", "estimate-line", "actions", "brief"]) {
      const item = q(`g1e-plan-${id}`)!
      expect(item.closest("details")).toBeNull()
      expect(item.compareDocumentPosition(q("g1e-plan-grid")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    }
    for (const [id, name, inside] of [
      ["coverage-details", "Adjust coverage", "grid"], ["imports-details", "Imported question sets", "imported"],
      ["rules-details", "Answer rules", "rubric"], ["estimate-how", "How we estimated this", "estimate-calls"],
    ]) {
      const details = q(`g1e-plan-${id}`) as HTMLDetailsElement
      expect(details.tagName).toBe("DETAILS")
      expect(details.open).toBe(false)
      expect(details.querySelector("summary")?.textContent).toContain(name)
      expect(details.contains(q(`g1e-plan-${inside}`))).toBe(true)
      await act(async () => details.querySelector("summary")!.click())
      expect(details.open).toBe(true)
    }
    expect(q("g1e-plan-grid")?.querySelector('th[scope="row"]')?.textContent).toContain("mv_revenue")
    expect(q(MV.count)?.getAttribute("aria-label")).toContain("mv_revenue, Comparison")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.proposeGenieOneEvalScopePlanFromBrief).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
  })
})

describe("wi_m3g_16 Plan grid: the grid and saving it (AC-08)", () => {
  it("wi_m3g_16 the grid has a row per asset and a column per shape, never a route column (AC-WI-UX2-11.28)", async () => {
    await render()
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledWith(SCOPE_ID)
    expect(qa("g1e-plan-row-asset").map((el) => el.querySelector("span")?.textContent)).toEqual(["mv_revenue", "Via a Genie Agent"])
    expect(qa("g1e-plan-column").map((el) => el.textContent)).toEqual(["Lookup", "Aggregation", "Comparison", "Top N", "Time filter"])
    // Two assets × five shapes, one cell each: the other eight slots are "—".
    expect(qa("g1e-plan-slot-empty")).toHaveLength(8)
    expect(countValue(MV.count)).toBe("4")
    expect(countValue(AGENT.count)).toBe("3")
    expect(qa("g1e-plan-row-key")[0].firstChild?.textContent).toBe("✓ Certified")
    expect(qa("g1e-plan-row-key")[1].firstChild?.textContent).toBe("↪ Hand-off check")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE_ID, 1)
  })

  it("wi_ux2_11 one plain line says what the numbers are, between the summary and the grid (AC-WI-UX2-11.28)", async () => {
    await render()
    expect(text("g1e-plan-explainer")).toBe(GRID_EXPLAINER_TEXT)
    const summary = q("g1e-plan-summary")!
    const explainer = q("g1e-plan-explainer")!
    const grid = q("g1e-plan-grid")!
    expect(summary.compareDocumentPosition(explainer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(explainer.compareDocumentPosition(grid) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it("wi_ux2_11 each of the five shape headings carries its glossary term, so its ⓘ can show", async () => {
    await render()
    expect(qa("g1e-plan-column").map((el) => el.querySelector("[data-term-use]")?.getAttribute("data-term-use")))
      .toEqual(["shape_lookup", "shape_aggregation", "shape_comparison", "shape_top_n", "shape_time_filter"])
  })

  it("wi_ux2_11 the coverage line leads the grid and counts only the assets in the plan (AC-WI-UX2-11.28)", async () => {
    await render()
    expect(text("g1e-plan-coverage")).toBe("Covers all 2 assets in this plan.")
    expect(q("g1e-plan-coverage")!.compareDocumentPosition(q("g1e-plan-grid")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it("wi_ux2_11 a count set to 0 moves its asset out of coverage, live, with the one line naming it (AC-WI-UX2-11.28)", async () => {
    await render()
    await typeInto(MV.count, "0")
    expect(text("g1e-plan-coverage")).toBe("Covers 1 of 2 assets in this plan.")
    expect(text("g1e-plan-gap")).toBe("No questions for mv_revenue. Open Adjust coverage to raise a count.")
    expect(q("g1e-plan-gap")?.closest("details")).toBeNull()
  })

  it("wi_ux2_11 a zero asset in All other assets is covered by the line, which names Show them until it is shown (AC-WI-UX2-11.28)", async () => {
    // Nine assets: the grid itemises eight, so the ninth, at 0, is in All other assets.
    const cells = Array.from({ length: 9 }, (_, i) => ({ ...PLAN_CELLS[0], cell_id: `c-t${i}`, asset_ref: `main.demo.t${i}`, target_count: i < 8 ? 5 : 0 }))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    expect(text("g1e-plan-coverage")).toBe("Covers 8 of 9 assets in this plan.")
    expect(text("g1e-plan-gap")).toBe("No questions for t8. Open Adjust coverage and select Show them to see the read-only counts.")
    await click("g1e-plan-coverage-summary")
    ;(q("g1e-plan-show-all") as HTMLButtonElement).focus()
    await click("g1e-plan-show-all")
    expect(qa("g1e-plan-row")).toHaveLength(9)
    expect(document.activeElement).toBe(qa("g1e-plan-row-asset")[8])
    expect(text("g1e-plan-coverage")).toBe("Covers 8 of 9 assets in this plan.")
    expect(text("g1e-plan-gap")).toBe("No questions for t8. Open Adjust coverage to see the read-only counts.")
    expect(text(slot("main.demo.t8", "comparison").lockedCount)).toBe("0")
  })

  it("jumps past hundreds of fields and back to the plan by keyboard without submitting or losing edits", async () => {
    const cells = Array.from({ length: 500 }, (_, i) => ({
      ...PLAN_CELLS[0], cell_id: `c-q${i}`, asset_ref: `main.demo.sales_${String(i).padStart(3, "0")}`, target_count: 1,
    }))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render({ resolution: { ...RESOLUTION, assets: cells.map((c) => ({ ...RESOLUTION.assets[0], ref: c.asset_ref })) } })
    await click("g1e-plan-coverage-summary")
    expect(q("g1e-plan-actions")?.className).not.toContain("sticky")
    const select = q("g1e-plan-asset-select") as HTMLSelectElement
    select.focus()
    await act(async () => { select.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true, cancelable: true })) })
    expect(select.selectedIndex).toBe(499)
    expect(document.activeElement).toBe(select)
    expect(qa("g1e-plan-row")).toHaveLength(ITEMISED_ROWS)
    await click("g1e-plan-asset-jump")
    expect(document.activeElement).toBe(qa("g1e-plan-row-asset").at(-1))
    expect(document.activeElement?.textContent).toContain("sales_499")
    const last = slot(cells[499].asset_ref, "comparison").count
    const field = q(last) as HTMLInputElement
    field.focus()
    await typeInto(last, "6")
    await act(async () => { field.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(document.activeElement?.textContent).toBe("What will this benchmark test?")
    expect(text("g1e-plan-summary")).toContain("505 questions")
    expect(countValue(last)).toBe("6")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("keeps all 500 assets editable without mounting every input; totals and edits span pages", async () => {
    const cells = Array.from({ length: 500 }, (_, i) => ({
      ...PLAN_CELLS[0], cell_id: `c-s${i}`, asset_ref: `main.demo.sales_${String(i).padStart(3, "0")}`, target_count: 1,
    }))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render({ resolution: { ...RESOLUTION, assets: cells.map((c) => ({ ...RESOLUTION.assets[0], ref: c.asset_ref })) } })
    await click("g1e-plan-coverage-summary")
    await click("g1e-plan-show-all")
    expect(qa("g1e-plan-row").length).toBeLessThanOrEqual(12)
    expect(document.activeElement === qa("g1e-plan-row-asset")[8]).toBe(true)
    const first = slot(cells[0].asset_ref, "comparison").count
    await typeInto(first, "4")
    const select = q("g1e-plan-asset-select") as HTMLSelectElement
    expect(select.options).toHaveLength(500)
    select.focus()
    for (const index of [41, 42, 499]) {
      select.selectedIndex = index
      await act(async () => { select.dispatchEvent(new Event("change", { bubbles: true })) })
      expect(document.activeElement).toBe(select)
      expect(select.selectedIndex).toBe(index)
      expect(countValue(first)).toBe("4")
    }
    await click("g1e-plan-asset-jump")
    expect(document.activeElement).toBe(qa("g1e-plan-row-asset").at(-1))
    expect(document.activeElement?.textContent).toContain("sales_499")
    await typeInto(slot(cells[499].asset_ref, "comparison").count, "2")
    expect(text("g1e-plan-total")).toBe("504")
    select.selectedIndex = 0
    await act(async () => { select.dispatchEvent(new Event("change", { bubbles: true })) })
    await click("g1e-plan-asset-jump")
    expect(countValue(first)).toBe("4")
    expect(text("g1e-plan-summary")).toContain("504 questions")
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
  })

  it("wi_ux2_11 one filled button, Generate questions, saved or not; unsaved, it says it saves and starts (AC-WI-UX2-11.32)", async () => {
    await render()
    expect(primaries(host)).toEqual(["Generate questions"])
    expect(q("g1e-plan-generate-label")).toBeNull()
    await typeInto(MV.count, "7")
    expect(primaries(host)).toEqual(["Generate questions"])
    expect(generateButton().disabled).toBe(false)
    expect(text("g1e-plan-generate-label")).toBe("Saves as plan v2, checks the estimate and starts if within limits.")
  })

  it("wi_m3g_16 Generate saves the edited plan as source edited, with only target_count changed", async () => {
    await render()
    await typeInto(MV.count, "7")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    const [id, body] = api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest]
    expect(id).toBe(SCOPE_ID)
    expect(body).toEqual({ source: "edited", brief: null, cells: [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]], rubric_items: [], imported_sets: null })
    expect(text("g1e-plan-label")).toBe("Plan v2")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
    expect(countValue(MV.count)).toBe("7")
  })

  it("wi_m3g_16 a count that isn't a whole number is not taken", async () => {
    await render()
    await typeInto(MV.count, "-2")
    await typeInto(MV.count, "1.5")
    expect(countValue(MV.count)).toBe("4")
    expect(text("g1e-plan-label")).toBe("Plan v1")
  })

  it("wi_m3g_16 upstream text renders as text and wraps", async () => {
    const hostile = "main.demo.<b>bold</b><img src=x onerror=alert(1)>_" + "x".repeat(200)
    const cells: PlanCell[] = [{ ...PLAN_CELLS[0], asset_ref: hostile }]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({ questions: 4 })))
    const resolution: Resolution = { ...RESOLUTION, assets: [{ ...RESOLUTION.assets[0], ref: hostile }] }
    await render({ resolution })
    const cell = q("g1e-plan-row-asset")!
    const name = cell.querySelector("span")!
    expect(name.textContent).toBe(hostile.slice(hostile.lastIndexOf(".") + 1))
    expect(name.className).toContain("wrap-anywhere")
    expect(cell.className).toContain("min-w-0")
    expect(host.querySelector("b")).toBeNull()
    expect(host.querySelector("img")).toBeNull()
  })
})

describe("wi_m3g_16 Plan grid: the weak-keys banner (AC-10)", () => {
  it("wi_m3g_16 the weak-keys banner shows only with no certified metric views and no curated SQL", async () => {
    await render({ readiness: { ...READINESS_EXAMPLE, certified_metric_views: 0, curated_sql: 0 } })
    expect(text("g1e-plan-banner")).toBe(WEAK_KEYS_BANNER_TEXT)
    // The banner sits above the grid.
    const banner = q("g1e-plan-banner")!
    expect(banner.compareDocumentPosition(q("g1e-plan-grid")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    await render({ readiness: { ...READINESS_EXAMPLE, certified_metric_views: 0, curated_sql: 4 } })
    expect(q("g1e-plan-banner")).toBeNull()
    await render({ readiness: { ...READINESS_EXAMPLE, certified_metric_views: 1, curated_sql: 0 } })
    expect(q("g1e-plan-banner")).toBeNull()
    await render({ readiness: null })
    expect(q("g1e-plan-banner")).toBeNull()
  })
})

describe("wi_m3g_16 R-07 getScopePlan (AC-08, AC-10, AC-12, AC-13)", () => {
  it("wi_m3g_16 scope_not_resolved offers Resolve", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValue(scopeError(409, "scope_not_resolved"))
    await render()
    expect(q("g1e-plan-not-resolved")?.textContent).toContain(RESOLVE_FIRST_TEXT)
    await click("g1e-plan-resolve")
    expect(handlers.onBackToScope).toHaveBeenCalledTimes(1)
    expect(q("g1e-plan-grid")).toBeNull()
    expectNoDetail()
    // No plan, so no Generate to press.
    expect(generateButton()).toBeNull()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 the plan read shows each error state", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValueOnce(apiError(403))
    await render()
    expect(handlers.onForbidden).toHaveBeenCalledTimes(1)
    expect(q("g1e-plan-grid")).toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)

    api.getGenieOneEvalScopePlan.mockRejectedValueOnce(apiError(404))
    await render()
    expect(text("g1e-plan-not-found")).toBe(SCOPE_NOT_FOUND_TEXT)
    await act(async () => root.unmount())
    root = createRoot(host)

    api.getGenieOneEvalScopePlan.mockResolvedValueOnce(notBuilt)
    await render()
    expect(text("g1e-plan-not-built")).toBe(SCOPES_NOT_BUILT_TEXT)
    await act(async () => root.unmount())
    root = createRoot(host)

    api.getGenieOneEvalScopePlan.mockRejectedValueOnce(apiError(502))
    await render()
    expect(q("g1e-plan-upstream")).not.toBeNull()
    expectNoDetail()
    await act(async () => root.unmount())
    root = createRoot(host)

    api.getGenieOneEvalScopePlan.mockRejectedValueOnce(apiError(500))
    await render()
    expect(q("g1e-plan-error")?.textContent).toContain(PLAN_LOAD_ERROR_TEXT)
    expectNoDetail()
    await click("g1e-plan-retry")
    expect(q("g1e-plan-grid")).not.toBeNull()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a plan read shows the grid skeleton while loading", async () => {
    const pending = deferred<unknown>()
    api.getGenieOneEvalScopePlan.mockReturnValue(pending.promise)
    await render()
    expect(q("g1e-plan-loading")).not.toBeNull()
    expect(generateButton()).toBeNull()
    pending.resolve(built(plan()))
    await flush()
    expect(q("g1e-plan-loading")).toBeNull()
    expect(q("g1e-plan-grid")).not.toBeNull()
  })

  it("wi_m3g_16 an unsaved default plan asks for no estimate", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ plan_version: null, source: "default" })))
    // The scope version has no plan of its own, so GET /plan is its default plan.
    await render({ savedPlanVersion: null })
    expect(text("g1e-plan-label")).toBe(DEFAULT_PLAN_TEXT)
    expect(q("g1e-plan-grid")).not.toBeNull()
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalled()
    expect(q("g1e-plan-estimate")).toBeNull()
    // Generate saves the untouched default, keeping its source, and starts once its estimate is read.
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-generate")
    expect((api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1].source).toBe("default")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE_ID, 2)
  })

  it("wi_m3g_16 an empty plan can't be saved", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [] })))
    await render()
    expect(text("g1e-plan-empty")).toBe(NO_CELLS_TEXT)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(generateButton().disabled).toBe(true)
    expect(generateButton().title).toBe(NO_CELLS_TEXT)
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a plan for an older scope version is dropped: the stale state, and the reload is the parent's (P1-6)", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValueOnce(built(plan({ scope_version: 1 })))
    await render({ scopeVersion: 2 })
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(q("g1e-plan-stale-text")?.classList.contains("text-danger-foreground")).toBe(true)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(q("g1e-plan-retry")).toBeNull()
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalled()
    await click("g1e-plan-load-latest")
    expect(handlers.onLoadLatest).toHaveBeenCalledWith([])
    // The grid doesn't reread against the versions it holds.
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("keeps edits visible through a recheck and carries them to the parent even when the in-place read is stale", async () => {
    await render()
    await typeInto(MV.count, "8")
    await render({ rechecking: true })
    expect(countValue(MV.count)).toBe("8")
    expect((q(MV.count) as HTMLInputElement).disabled).toBe(true)
    expect(text("g1e-plan-actions")).toContain("Re-checking the scope and plan…")
    const latest = deferred<unknown>()
    api.getGenieOneEvalScopePlan.mockReturnValueOnce(latest.promise)
    await render({ reread: 1 })
    expect(countValue(MV.count)).toBe("8")
    expect(generateButton().disabled).toBe(true)
    latest.resolve(built(plan({ scope_version: 1 })))
    await flush()
    expect(q("g1e-plan-grid")).toBeNull()
    expect(text("g1e-plan-unsaved-list")).toContain("4 → 8")
    await click("g1e-plan-load-latest")
    expect(handlers.onLoadLatest).toHaveBeenCalledWith([expect.objectContaining({ cellId: MV_CELL, from: 4, to: 8 })])
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_ux2_22 the Ground truth column shows each level with its marker and one link opens the shared explanation", async () => {
    await render()
    const keys = qa("g1e-plan-row-key")
    expect(text("g1e-plan-key-column")).toBe("Ground truth")
    expect(keys[0].querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe("certified")
    expect(keys[0].textContent).toBe("✓ Certified")
    expect(qa("g1e-level-explainer-open")).toHaveLength(1)
    expect(text("g1e-level-explainer-open")).toBe("What is this based on?")
    expect(q("g1e-level-explainer-open")?.closest("details")).toBeNull()
    await click("g1e-level-explainer-open")
    expect(q("g1e-level-explainer")!.querySelector("h2")!.textContent).toBe("What is this based on?")
    expect(host.textContent).not.toMatch(/\banswer keys?\b/i)
    expect(OLD_WORDS.test(screenText(host))).toBe(false)
  })

  it("wi_m3g_16 a cell outside the resolution shows its codes and is locked", async () => {
    const cells = [
      { ...PLAN_CELLS[0], cell_id: "c-outside", asset_ref: "main.other.secret_table" },
      { ...PLAN_CELLS[0], cell_id: "c-unknown", shape: "pivot", forecast_strength: "platinum" },
      PLAN_CELLS[1],
    ] as unknown as PlanCell[]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    const outside = slot("main.other.secret_table", "comparison")
    const unknown = slot("main.demo.mv_revenue", "pivot")
    for (const s of [outside, unknown]) {
      expect(q(s.count), s.count).toBeNull()
      expect(q(s.locked), s.locked).not.toBeNull()
      expect(q(s.cell)?.getAttribute("data-editable")).toBe("false")
    }
    expect(text(outside.lockedCount)).toBe("4")
    expect(text(unknown.lockedCodes)).toBe("Metric view")
    // An unknown strength shows its code, never a label; a shape the contract doesn't name is a column of its own.
    expect(qa("g1e-plan-row-key").map((el) => el.firstChild?.textContent)).toContain("platinum")
    expect(qa("g1e-plan-column").map((el) => el.textContent)).toContain("pivot")
    expect(countValue(AGENT.count)).toBe("3")
  })

  it("wi_m3g_16 a plan reply for another scope fails closed", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ scope_id: "other-scope", cells: [{ ...PLAN_CELLS[0], asset_ref: "leaked.asset" }] })))
    await render()
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(host.textContent).not.toContain("leaked.asset")
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 with no resolution every cell is read-only", async () => {
    await render({ resolution: null })
    expect(q(MV.count)).toBeNull()
    expect(q(MV.locked)).not.toBeNull()
  })
})

describe("wi_m3g_16 R-08 planFromBrief (AC-09, AC-13)", () => {
  it("wi_m3g_16 a described change applied to the plan is unsaved until Generate saves it (AC-WI-UX2-11.29)", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built(plan({ plan_version: null, source: "brief", brief, cells: plan().cells.map((c) => (c.cell_id === MV_CELL ? { ...c, target_count: 9 } : c)) })))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(api.proposeGenieOneEvalScopePlanFromBrief).toHaveBeenCalledWith(SCOPE_ID, "Revenue by region")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(countValue(MV.count)).toBe("9")
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    // Saved exactly as applied: a brief plan, recording its description (as before the mock's Apply).
    expect([body.source, body.brief]).toEqual(["brief", "Revenue by region"])
    expect(body.cells.find((c) => c.cell_id === MV_CELL)?.target_count).toBe(9)
    expect(text("g1e-plan-label")).toBe("Plan v2")
  })

  it("wi_m3g_16 the brief box stops at 4000 characters and counts them", async () => {
    await render()
    const box = q("g1e-plan-brief-input") as HTMLTextAreaElement
    expect(box.maxLength).toBe(BRIEF_MAX_LENGTH)
    await typeInto("g1e-plan-brief-input", "abc")
    expect(text("g1e-plan-brief-count")).toBe(`3 / ${BRIEF_MAX_LENGTH}`)
  })

  it("wi_m3g_16 a brief error keeps the shown plan", async () => {
    const cases: [unknown, () => void][] = [
      [scopeError(422, "asset_outside_scope", { asset: "main.other.t" }), () => expect(text("g1e-plan-brief-error")).toBe("main.other.t isn't in this scope.")],
      // Review r1 P1-5: a 422 is a length error only on verified evidence (loc body.brief, type string_too_long).
      [apiError(422, { detail: [{ msg: SECRET_DETAIL }] }), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      [apiError(422, { detail: [{ type: "string_too_long", loc: ["body", "brief"], msg: SECRET_DETAIL }] }), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_TOO_LONG_TEXT)],
      [apiError(422, { detail: [{ type: "string_too_long", loc: ["body", "other"], msg: SECRET_DETAIL }] }), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      [scopeError(409, "scope_not_resolved"), () => {
        expect(text("g1e-plan-brief-error")).toBe(RESOLVE_FIRST_TEXT)
        expect(q("g1e-plan-brief-error-resolve")).not.toBeNull()
      }],
      [apiError(502), () => expect(q("g1e-plan-brief-error-upstream")).not.toBeNull()],
      [apiError(500), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      // Review r1 P1-5: an unknown code, and a known code the brief route doesn't document, are the generic copy.
      [scopeError(422, "not_a_code"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      [scopeError(422, "filtered_dimension_grouped", { cell_id: MV_CELL }), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      [scopeError(409, "over_cost_cap", { asks: 1, model_calls: 1 }), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)],
      [apiError(403), () => expect(handlers.onForbidden).toHaveBeenCalled()],
    ]
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    for (const [error, check] of cases) {
      api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(error)
      await click("g1e-plan-brief-submit")
      check()
      expect(text("g1e-plan-label")).toBe("Plan v1")
      expect(countValue(MV.count)).toBe("4")
      expectNoDetail()
    }
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValueOnce(notBuilt)
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-error")).toBe(SCOPES_NOT_BUILT_TEXT)
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  }, 15_000) // 15 s, not 5 s: one test runs 11 submit-then-check cycles, each re-rendering the whole plan grid (2.7 s in total under load).

  // Apply said only "Couldn't propose a change." after 30 s. The brief is
  // proposed in the background (api 1.212): the screen says so while it runs, then shows the proposal or why it failed.
  it("w20 the screen says it's proposing until the proposal comes, then applies it unsaved", async () => {
    const pending = deferred<unknown>()
    api.proposeGenieOneEvalScopePlanFromBrief.mockReturnValue(pending.promise)
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-proposing")).toBe(BRIEF_PROPOSING_TEXT)
    expect(text("g1e-plan-brief-submit")).toBe("Applying…")
    expect(q("g1e-plan-brief-submit")?.getAttribute("aria-busy")).toBe("true")
    expect(q("g1e-plan-brief-proposing")?.closest("details")).toBeNull()
    expect(q("g1e-plan-brief-error")).toBeNull()
    pending.resolve(built(plan({ plan_version: null, source: "brief", brief: "Revenue by region",
      cells: plan().cells.map((c) => (c.cell_id === MV_CELL ? { ...c, target_count: 9 } : c)) })))
    await flush()
    expect(q("g1e-plan-brief-proposing")).toBeNull()
    expect(countValue(MV.count)).toBe("9")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)  // never saved until the person saves it
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("w20 each failed proposal says why in words, and keeps the shown plan", async () => {
    const failure = (code: BriefFailureCode, fields: Partial<BriefFailure> = {}) =>
      new BriefProposalFailed(code, { code, detail: SECRET_DETAIL, asset: null, cell_id: null, rule: null, ...fields })
    const cases: [unknown, () => void][] = [
      [failure("model_timeout"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.model_timeout)],
      [failure("model_rate_limited"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.model_rate_limited)],
      [failure("model_unavailable"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.model_unavailable)],
      [failure("brief_call_failed"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.brief_call_failed)],
      [failure("upstream_error"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.upstream_error)],
      [new BriefProposalFailed("proposal_timed_out"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.proposal_timed_out)],
      [new BriefProposalFailed("proposal_lost"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_FAILURE_TEXT.proposal_lost)],
      // the refused brief names the outside asset, as the old route's 422 did
      [failure("asset_outside_scope", { asset: "main.hr.salaries" }), () => expect(text("g1e-plan-brief-error")).toBe("main.hr.salaries isn't in this scope.")],
      [failure("brief_invalid"), () => expect(text("g1e-plan-brief-error")).toBe(BRIEF_INVALID_TEXT)],
      // api 1.213: the rule that failed, in words
      [failure("brief_invalid", { rule: "measure" }), () => expect(text("g1e-plan-brief-error")).toBe(
        "Couldn't turn that brief into a plan. The proposal named a measure its asset doesn't have. Reword it, or edit the default plan.")],
      [failure("asset_outside_scope", { asset: "Payroll", rule: "answer_names_outside_asset" }), () => expect(text("g1e-plan-brief-error")).toBe(
        "Couldn't turn that brief into a plan. The proposal named an asset this scope doesn't hold. Reword it, or edit the default plan.")],
      [failure("scope_not_resolved"), () => {
        expect(text("g1e-plan-brief-error")).toBe(RESOLVE_FIRST_TEXT)
        expect(q("g1e-plan-brief-error-resolve")).not.toBeNull()
      }],
    ]
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    for (const [error, check] of cases) {
      api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(error)
      await click("g1e-plan-brief-submit")
      check()
      expect(q("g1e-plan-brief-proposing")).toBeNull()
      expect(text("g1e-plan-label")).toBe("Plan v1")
      expect(countValue(MV.count)).toBe("4")
      expectNoDetail()
    }
  }, 15_000)

  it("wi_m3g_16 an empty brief plan is not shown", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValue(built(plan({ plan_version: null, source: "brief", brief: "Nothing", cells: [] })))
    await render()
    await typeInto("g1e-plan-brief-input", "Nothing")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-error")).toBe(EMPTY_BRIEF_PLAN_TEXT)
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(q("g1e-plan-grid")).not.toBeNull()
  })

  it("wi_m3g_16 a stale brief reply is dropped", async () => {
    const pending = deferred<unknown>()
    api.proposeGenieOneEvalScopePlanFromBrief.mockReturnValue(pending.promise)
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    await typeInto(MV.count, "9")
    pending.resolve(built(plan({ plan_version: null, source: "brief", cells: [{ ...PLAN_CELLS[0], target_count: 1 }] })))
    await flush()
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(countValue(MV.count)).toBe("9")
    expect(countValue(AGENT.count)).toBe("3")
    // The edit made while the reply was pending stays unsaved, and Generate saves it.
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 a brief reply that isn't a brief plan fails closed", async () => {
    const replies: Plan[] = [
      plan({ plan_version: null, source: "edited", cells: [{ ...PLAN_CELLS[0], asset_ref: "leaked.a" }] }),
      plan({ plan_version: 3, source: "brief", cells: [{ ...PLAN_CELLS[0], asset_ref: "leaked.b" }] }),
      plan({ plan_version: null, source: "brief", scope_id: "other-scope", cells: [{ ...PLAN_CELLS[0], asset_ref: "leaked.c" }] }),
    ]
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    for (const reply of replies) {
      api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValueOnce(built(reply))
      await click("g1e-plan-brief-submit")
      expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)
      expect(text("g1e-plan-label")).toBe("Plan v1")
      expect(host.textContent).not.toMatch(/leaked\./)
    }
  })
})

describe("wi_m3g_16 R-09 saveScopePlan (AC-08, AC-13)", () => {
  it("wi_m3g_16 each plan save error names its asset or cell", async () => {
    await render()
    await typeInto(MV.count, "7")

    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(scopeError(422, "asset_outside_scope", { asset: "main.demo.mv_revenue" }))
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe("main.demo.mv_revenue isn't in this scope.")
    expect(q(MV.cell)?.getAttribute("data-error")).toBe("true")
    expect((q("g1e-plan-coverage-details") as HTMLDetailsElement).open).toBe(true)
    expect(q("g1e-plan-save-error")?.closest("details")).toBeNull()
    expect(q(MV.count)?.getAttribute("aria-invalid")).toBe("true")
    expect(document.getElementById(q(MV.count)!.getAttribute("aria-describedby")!)).toBe(q("g1e-plan-save-error"))
    expect(q(AGENT.cell)?.getAttribute("data-error")).toBe("false")

    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(scopeError(422, "filtered_dimension_grouped", { cell_id: AGENT_CELL }))
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe(`Cell ${AGENT_CELL} groups by a dimension it also filters on.`)
    expect(q(AGENT.cell)?.getAttribute("data-error")).toBe("true")
    expect(q(MV.cell)?.getAttribute("data-error")).toBe("false")

    const rest: [unknown, () => void][] = [
      [apiError(422, { detail: [{ msg: SECRET_DETAIL }] }), () => expect(text("g1e-plan-save-error")).toBe(PLAN_SAVE_ERROR_TEXT)],
      [scopeError(409, "scope_not_resolved"), () => {
        expect(text("g1e-plan-save-error")).toBe(RESOLVE_FIRST_TEXT)
        expect(q("g1e-plan-save-error-resolve")).not.toBeNull()
      }],
      [apiError(502), () => expect(q("g1e-plan-save-error-upstream")).not.toBeNull()],
      [apiError(500), () => expect(text("g1e-plan-save-error")).toBe(PLAN_SAVE_ERROR_TEXT)],
      [scopeError(422, "asset_outside_scope"), () => expect(text("g1e-plan-save-error")).toBe(PLAN_SAVE_ERROR_TEXT)],
      [apiError(403), () => expect(handlers.onForbidden).toHaveBeenCalled()],
    ]
    for (const [error, check] of rest) {
      api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(error)
      await click("g1e-plan-generate")
      check()
      expectNoDetail()
    }
    api.saveGenieOneEvalScopePlan.mockResolvedValueOnce(notBuilt)
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe(SCOPES_NOT_BUILT_TEXT)
    // The edits stay, unsaved, and Generate stays usable: it saves again.
    expect(countValue(MV.count)).toBe("7")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 Save sends once", async () => {
    const pending = deferred<unknown>()
    api.saveGenieOneEvalScopePlan.mockReturnValue(pending.promise)
    await render()
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(generateButton().disabled).toBe(true)
    expect(generateButton().getAttribute("aria-busy")).toBe("true")
    expect(generateButton().textContent).toBe("Saving…")
    expect(text("g1e-plan-brief-submit")).toBe("Apply")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    pending.resolve(built(plan({ scope_version: 2, plan_version: 2, cells: [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]] })))
    await flush()
    expect(text("g1e-plan-label")).toBe("Plan v2")
  })

  it.each(["newer", "unavailable", "different scope"])("holds a lost plan save for a read, never starts, and keeps counts: %s", async (outcome) => {
    await render()
    const latest = deferred<unknown>()
    api.getGenieOneEvalScopePlan.mockReturnValueOnce(latest.promise)
    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(apiError(504))
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe("Checking save…")
    expect(generateButton().disabled).toBe(true)
    await act(async () => {
      if (outcome === "unavailable") latest.reject(new TypeError("offline"))
      else latest.resolve(built(plan(outcome === "newer" ? { plan_version: 2 } : { scope_id: "another" })))
    })
    expect(text("g1e-plan-stale-text")).toContain("confirm")
    expect(generateButton().disabled).toBe(true)
    expect(countValue(MV.count)).toBe("7")
    await click("g1e-plan-load-latest")
    expect(handlers.onLoadLatest).toHaveBeenCalledWith([expect.objectContaining({ to: 7 })])
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledOnce()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("reveals an invalid target on a later page of a collapsed large matrix", async () => {
    const cells = Array.from({ length: 60 }, (_, i) => ({
      ...PLAN_CELLS[0], cell_id: `c-${String(i).padStart(16, "0")}`, asset_ref: `main.demo.sales_${String(i).padStart(3, "0")}`, target_count: 1,
    }))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(scopeError(422, "cell_id_invalid", { cell_id: cells[59].cell_id }))
    await render({ resolution: { ...RESOLUTION, assets: cells.map((c) => ({ ...RESOLUTION.assets[0], ref: c.asset_ref })) } })
    await typeInto(slot(cells[0].asset_ref, "comparison").count, "3")
    await click("g1e-plan-generate")
    expect(q("g1e-plan-coverage-details")?.hasAttribute("open")).toBe(true)
    expect(q(slot(cells[59].asset_ref, "comparison").count)?.getAttribute("aria-invalid")).toBe("true")
    expect(qa("g1e-plan-row").length).toBeLessThanOrEqual(12)
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("leaving Plan cancels the chained launch while the saved plan's estimate is pending", async () => {
    await render()
    const pending = deferred<unknown>()
    api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(pending.promise)
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
    await act(async () => root.render(null))
    pending.resolve(built(costEstimate({ scope_version: 2, plan_version: 2, questions: 10 })))
    await flush()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 edits during a save stay unsaved", async () => {
    const pending = deferred<unknown>()
    api.saveGenieOneEvalScopePlan.mockReturnValueOnce(pending.promise)
    await render()
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    await typeInto(MV.count, "9")
    expect(text("g1e-plan-actions")).toContain("Generation won’t start automatically.")
    expect(text("g1e-plan-summary")).toContain("12 questions")
    pending.resolve(built(plan({ scope_version: 2, plan_version: 2, source: "edited", cells: [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]] })))
    await flush()
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(countValue(MV.count)).toBe("9")
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalledWith(SCOPE_ID, 2)
    expect(generateButton().disabled).toBe(false)
    // The next save expects the plan after the one stored in flight, on the same scope version: scope 2, plan 3.
    api.saveGenieOneEvalScopePlan.mockImplementationOnce(async (_id: string, request: SavePlanRequest) =>
      built(plan({ scope_version: 2, plan_version: 3, source: request.source, cells: request.cells })))
    await click("g1e-plan-generate")
    expect((api.saveGenieOneEvalScopePlan.mock.calls[1] as [string, SavePlanRequest])[1].cells[0].target_count).toBe(9)
    expect(text("g1e-plan-label")).toBe("Plan v3")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 3)
  })

  it("Undo during a save cancels the launch and keeps the restored counts unsaved against the new version", async () => {
    const brief = "More comparisons"
    const proposed = [{ ...PLAN_CELLS[0], target_count: 9 }, PLAN_CELLS[1]]
    const pending = deferred<unknown>()
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValueOnce(built(plan({
      plan_version: null, source: "brief", brief, cells: proposed,
    })))
    api.saveGenieOneEvalScopePlan.mockReturnValueOnce(pending.promise)
    await render()
    await typeInto("g1e-plan-brief-input", brief)
    await click("g1e-plan-brief-submit")
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe("Saving…")
    await click("g1e-plan-undo-button")
    expect(countValue(MV.count)).toBe("4")
    pending.resolve(built(plan({ plan_version: 2, source: "brief", brief, cells: proposed })))
    await flush()
    expect(countValue(MV.count)).toBe("4")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(text("g1e-plan-generate-label")).toBe("Saves as plan v3, checks the estimate and starts if within limits.")
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a plan save reply that isn't this plan fails closed", async () => {
    const edited = [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]]
    const replies: Plan[] = [
      plan({ plan_version: 2, scope_id: "other-scope", cells: edited }),
      plan({ plan_version: null, cells: edited }),
      plan({ plan_version: 1, cells: edited }),
      plan({ plan_version: 2, cells: PLAN_CELLS }),
    ]
    await render()
    await typeInto(MV.count, "7")
    for (const reply of replies) {
      api.saveGenieOneEvalScopePlan.mockResolvedValueOnce(built(reply))
      await click("g1e-plan-generate")
      expect(text("g1e-plan-save-error")).toBe(PLAN_SAVE_ERROR_TEXT)
      expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    }
    // Only the first load's estimate was asked for: a reply that isn't this plan saved gets none.
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
    await expectGenerateOff()
  })
})

describe("wi_m3g_16 R-10 getScopeEstimate (AC-11, AC-13)", () => {
  it("wi_m3g_16 the estimate shows its counts, calls by kind and Proposed cost before Generate", async () => {
    await render()
    expect(text("g1e-plan-estimate")).toContain("Saved plan estimate: 7 questions")
    expect(text("g1e-plan-estimate-line")).toMatch(/^7 questions · 2 repeats · generating/)
    expect(text("g1e-plan-estimate-calls")).toContain("Generating makes about 94 model calls, at most 184 if every question needs a repair")
    expect(text("g1e-plan-estimate-calls")).toContain("Each run: 28 asks of Genie · 7 questions · 2 repeats · base plus 1 persona · 0 rubric model calls.")
    expect(text("g1e-plan-estimate-calls")).not.toContain("×")
    expect(text("g1e-plan-limits")).toBe(`Limits: 28 of 2000 asks · up to ${fixtureCalls()} of 5000 model calls.`)
    expect(q("g1e-plan-limits")?.closest("details")).toBeNull()
    const estimate = q("g1e-plan-estimate")!
    expect(estimate.compareDocumentPosition(generateButton()) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(generateButton().disabled).toBe(false)
  })

  it("keeps generation, run, cap and price bases distinct even after personas change", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ rubric_items: ["Check the period", "Deduct refunds"] })))
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({
      personas: 2, asks: 42, estimated_cost: { amount: 1.2, unit: "USD", label: "Proposed" },
      model_calls: { ...costEstimate().model_calls, rubric: 84 },
    })))
    await render()
    expect(text("g1e-plan-estimate-line")).toContain("proposed model cost $1.2")
    expect(q("g1e-plan-rules-details")?.hasAttribute("open")).toBe(false)
    expect(text("g1e-plan-rules-summary")).toContain("2 rules")
    expect(text("g1e-plan-actions")).toContain("Each rule adds one AI call per answer")
    expect(text("g1e-plan-estimate-calls")).toContain("Each run: 42 asks of Genie · 7 questions · 2 repeats · base plus 2 personas · 84 rubric model calls.")
    expect(text("g1e-plan-limits")).toContain("42 of 2000 asks")
    expect(text("g1e-plan-summary")).toBe("A plan of 7 questions, with your changes.")
  })

  it("wi_m3g_16 any estimate error keeps Generate off", async () => {
    const cases: [unknown, () => void][] = [
      [apiError(404), () => expect(text("g1e-plan-estimate-none")).toBe(NO_ESTIMATE_TEXT)],
      [apiError(502), () => expect(q("g1e-plan-estimate-upstream")).not.toBeNull()],
      [apiError(500), () => expect(q("g1e-plan-estimate-error")?.textContent).toContain(ESTIMATE_ERROR_TEXT)],
      [apiError(403), () => expect(handlers.onForbidden).toHaveBeenCalled()],
      // api 1.55: the estimate reads the semantics live; an unread asset's 409 names it in words, never its ref
      [scopeError(409, "semantics_missing", { asset: "main.demo.orders" }),
        () => expect(text("g1e-plan-estimate-refused-text")).toBe(`orders: ${SEMANTICS_MISSING_TEXT}`)],
      // a 409 code the route doesn't document is the generic error
      [scopeError(409, "scope_not_resolved"), () => expect(q("g1e-plan-estimate-error")).not.toBeNull()],
    ]
    for (const [error, check] of cases) {
      api.getGenieOneEvalScopeEstimate.mockRejectedValueOnce(error)
      await render()
      check()
      expectNoDetail()
      await expectGenerateOff()
      await act(async () => root.unmount())
      root = createRoot(host)
    }
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(notBuilt)
    await render()
    expect(text("g1e-plan-estimate-not-built")).toBe(SCOPES_NOT_BUILT_TEXT)
    await expectGenerateOff()
  })

  it("wi_m3g_16 Try again on a failed estimate asks once more", async () => {
    api.getGenieOneEvalScopeEstimate.mockRejectedValueOnce(apiError(500))
    await render()
    await expectGenerateOff()
    expect(q("g1e-plan-estimate-error")?.closest("details")).toBeNull()
    expect(q("g1e-plan-estimate-error")?.querySelector(".text-danger-foreground")).not.toBeNull()
    expect(generateButton().getAttribute("aria-describedby")).toContain("g1e-plan-estimate-status")
    await click("g1e-plan-estimate-retry")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(2)
    expect(q("g1e-plan-estimate")).not.toBeNull()
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 an unpriced estimate never shows 0", async () => {
    await render()
    expect(text("g1e-plan-estimate-line")).toContain("no price yet")
    expect(text("g1e-plan-estimate-line")).toMatch(/^7 questions · /)
    // Generate follows over_cap, which is false here.
    expect(generateButton().disabled).toBe(false)
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({ estimated_cost: { amount: 12.5, unit: null, label: "Proposed" } })))
    await render()
    expect(text("g1e-plan-estimate-line")).toContain("proposed model cost 12.5 (unit unavailable)")
    expect(text("g1e-plan-estimate-line")).not.toContain("$")
  })

  it("wi_m3g_16 an estimate missing a call kind fails closed", async () => {
    const { rubric: _rubric, ...calls } = costEstimate().model_calls
    void _rubric
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built({ ...costEstimate(), model_calls: calls } as unknown as CostEstimate))
    await render()
    expect(q("g1e-plan-estimate")).toBeNull()
    // A refused estimate is the stale state, not a retryable error.
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(q("g1e-plan-estimate-retry")).toBeNull()
    await expectGenerateOff()
  })

  it("wi_m3g_16 a figure that isn't a count reads Not counted, never null or 0 (M22)", async () => {
    const bad = { ...costEstimate(), repeats: null, personas: "1" } as unknown as CostEstimate
    expect(estimateLineText(bad)).toContain(`7 questions · ${NOT_COUNTED_TEXT} · generating`)
    expect(modelCallsSentence(bad)).toContain("repeats: Not counted · personas: Not counted")
    expect(modelCallsSentence(bad)).not.toMatch(/0 repeats|0 personas|×/)
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(bad))
    await render()
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    await expectGenerateOff()
  })

  it.each([
    ["another target total", { questions: 30, asks: 120 }],
    ["asks missing the base group", { asks: 14 }],
    ["a persona count inconsistent with asks", { personas: 2 }],
    ["rubric work absent from this plan", { model_calls: { ...costEstimate().model_calls, rubric: 60 } }],
  ] as const)("wi_m3g_16 matching IDs cannot authorize %s on load", async (_case, bad) => {
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(costEstimate(bad)))
    await render()
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(text("g1e-plan-stale")).toContain("estimate")
    expect(text("g1e-plan-stale")).not.toContain("scope changed")
    expect(text("g1e-plan-stale")).not.toContain("Generation didn’t start")
    await expectGenerateOff()
  })

  it.each([
    ["old target total", { questions: 7, asks: 28 }],
    ["asks without personas", { questions: 10, asks: 20 }],
    ["zero repeats", { questions: 10, repeats: 0, asks: 0 }],
    ["an extra rubric call per ask", { questions: 10, asks: 40, model_calls: { ...costEstimate().model_calls, rubric: 40 } }],
  ] as const)("wi_m3g_16 a saved edit never launches on %s even with the new IDs", async (_case, bad) => {
    await render()
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(costEstimate({ plan_version: 2, ...bad })))
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(text("g1e-plan-stale")).toContain("Generation didn’t start")
    await expectGenerateOff()
  })

  it("wi_m3g_16 a zero-question plan can't generate", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: PLAN_CELLS.map((c) => ({ ...c, target_count: 0 })) })))
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({ questions: 0, asks: 0 })))
    await render()
    expect(text("g1e-plan-estimate-zero")).toBe(ZERO_QUESTIONS_TEXT)
    await expectGenerateOff()
  })

  it("wi_m3g_16 an estimate for another plan version keeps Generate off", async () => {
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(costEstimate({ plan_version: 2 })))
    await render()
    expect(q("g1e-plan-estimate")).toBeNull()
    await expectGenerateOff()
    await act(async () => root.unmount())
    root = createRoot(host)

    // An estimate that arrives after an edit is dropped.
    const pending = deferred<unknown>()
    api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(pending.promise)
    await render()
    await typeInto(MV.count, "7")
    pending.resolve(built(costEstimate()))
    await flush()
    expect(q("g1e-plan-estimate")).toBeNull()
    // Generate saves the unsaved edit and starts once its own estimate allows it.
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 a non-boolean over_cap keeps Generate off", async () => {
    const replies = [
      { ...costEstimate(), over_cap: "false" },
      { ...costEstimate(), over_cap: null },
      costEstimate({ scope_id: "other-scope" }),
    ] as unknown as CostEstimate[]
    for (const reply of replies) {
      api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(reply))
      await render()
      expect(q("g1e-plan-estimate")).toBeNull()
      expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
      await expectGenerateOff()
      await act(async () => root.unmount())
      root = createRoot(host)
    }
  })

  it("wi_m3g_16 an over-cap estimate disables Generate with the cap", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [PLAN_CELLS[0], { ...PLAN_CELLS[1], target_count: 621 }] })))
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(costEstimate({ questions: 625, asks: 2500, over_cap: true })))
      .mockResolvedValueOnce(built(costEstimate({ plan_version: 2, questions: 628, asks: 2512, over_cap: true })))
    await render()
    expect(q("g1e-plan-over-cap")!.querySelector("p")!.textContent).toBe(`This plan is over the scope's cost cap: 2500 asks of 2000, ${fixtureCalls()} model calls of 5000`)
    expect(q("g1e-plan-over-cap")?.closest("details")).toBeNull()
    await expectGenerateOff()
    await typeInto(MV.count, "7")
    expect(q("g1e-plan-over-cap")).toBeNull()
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(text("g1e-plan-limits")).toBe("Limits: 2000 asks · 5000 model calls.")
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-generate")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
    expect(q("g1e-plan-over-cap")?.textContent).toContain("2512 asks of 2000")
    await expectGenerateOff()
  })
})

describe("lane M24j follow-up: a plan a re-resolve changed under is checked again before it generates", () => {
  it("says the scope changed, and Generate saves it (the recheck) before it starts the saved plan", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ needs_recheck: true })))
    await render()
    expect(text("g1e-plan-recheck")).toBe("The scope changed since this plan was saved: check the plan again.")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalledWith(SCOPE_ID, 1)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledWith(SCOPE_ID, 2)
    expect(q("g1e-plan-recheck")).toBeNull()
  })

  it("a checked plan says nothing about a recheck", async () => {
    await render()
    expect(q("g1e-plan-recheck")).toBeNull()
  })

  it("generate's plan_needs_recheck says to check the plan again", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "plan_needs_recheck"))
    await render()
    await click("g1e-plan-generate")
    expect(q("g1e-plan-generate-error")?.textContent).toContain("The scope changed since this plan was saved: check the plan again.")
  })
})

describe("wi_m3g_16 R-11 startGenerate (AC-11, AC-13)", () => {
  it("wi_m3g_16 only Starting locks all plan inputs, including drafts, imports, rules and the asking group", async () => {
    const pending = deferred<unknown>()
    const cells: PlanCell[] = [...PLAN_CELLS, { ...PLAN_CELLS[0], cell_id: "also", route_type: "ambiguous", target_count: 1 }]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({
      cells, rubric_items: ["Name the quarter"], imported_sets: { target: TARGET_SET, must_never_break: null },
    })))
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "no_asking_group", { missing_grants: [] }))
      .mockReturnValueOnce(pending.promise)
    api.checkGenieOneEvalGroup.mockResolvedValueOnce({ name: "Finance", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    await render()
    await click("g1e-plan-generate")
    await typeInto("g1e-asking-group-name", "Finance")
    expect(generateButton().disabled).toBe(true)
    await click("g1e-asking-group-check")
    await typeInto("g1e-plan-rubric-input", "Another rule")
    await typeInto("g1e-plan-brief-input", "More lookups")
    await click("g1e-plan-imported-add")
    const controls = [MV.count, AGENT.count, "g1e-plan-also-ambiguous", "g1e-plan-rubric-input", "g1e-plan-rubric-add",
      "g1e-plan-brief-input", "g1e-plan-brief-submit", "g1e-plan-imported-remove-target", "g1e-plan-imported-select",
      "g1e-plan-imported-cancel", "g1e-asking-group-name", "g1e-asking-group-check"]
    const locked = () => controls.map((id) => q(id)!.matches(":disabled"))
    expect(locked()).toEqual(controls.map(() => false))
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe("Starting…")
    expect(locked()).toEqual(controls.map(() => true))
    expect(q("g1e-plan-rubric-item")!.querySelector("button")!.matches(":disabled")).toBe(true)
    await click("g1e-plan-rubric-add")
    await click("g1e-plan-imported-remove-target")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(api.startGenieOneEvalGenerate).toHaveBeenLastCalledWith(SCOPE_ID, 1, "Finance")
    pending.reject(scopeError(409, "generate_not_configured"))
    await flush()
    expect(locked()).toEqual(controls.map(() => false))
    expect(countValue("g1e-plan-rubric-input")).toBe("Another rule")
    expect(countValue("g1e-plan-brief-input")).toBe("More lookups")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it.each([
    ["save", "g1e-plan-brief-input"], ["save", "g1e-plan-rubric-input"],
    ["estimate", "g1e-plan-brief-input"], ["estimate", "g1e-plan-rubric-input"],
  ])("a draft typed during %s in %s cancels the launch, not the draft", async (phase, input) => {
    const pending = deferred<unknown>()
    await render()
    const cells = [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]]
    if (phase === "save") api.saveGenieOneEvalScopePlan.mockReturnValueOnce(pending.promise)
    else api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(pending.promise)
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe(phase === "save" ? "Saving…" : "Updating estimate…")
    expect(q(input)?.matches(":disabled")).toBe(false)
    await typeInto(input, "Keep this draft")
    expect(text("g1e-plan-actions")).toContain("Generation won’t start automatically.")
    expect(text("g1e-plan-unapplied")).toContain(input.includes("brief") ? "Choose Apply" : "Choose Add")
    pending.resolve(built(phase === "save" ? plan({ plan_version: 2, cells }) : costEstimate({ plan_version: 2, questions: 10 })))
    await flush()
    expect(countValue(input)).toBe("Keep this draft")
    expect(text("g1e-plan-estimate-line")).toContain("10 questions")
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    expect(generateButton().disabled).toBe(false)
  })

  it.each(["save", "estimate"])("choosing an import during %s stops the launch before Add without changing the submitted plan", async (phase) => {
    const pending = deferred<unknown>()
    await render()
    if (phase === "save") api.saveGenieOneEvalScopePlan.mockReturnValueOnce(pending.promise)
    else api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(pending.promise)
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    await click("g1e-plan-imported-add")
    const select = q("g1e-plan-imported-select") as HTMLSelectElement
    expect(select.disabled).toBe(false)
    select.value = TARGET_SET.ref
    await act(async () => { select.dispatchEvent(new Event("change", { bubbles: true })) })
    expect(text("g1e-plan-start-interrupted")).toContain("Generation won’t start automatically.")
    const cells = [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]]
    pending.resolve(built(phase === "save" ? plan({ plan_version: 2, cells }) : costEstimate({ plan_version: 2, questions: 10 })))
    await flush()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    expect(api.saveGenieOneEvalScopePlan.mock.calls[0][1].imported_sets).toBeNull()
    expect(select.value).toBe(TARGET_SET.ref)
    await click("g1e-plan-imported-confirm")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(q("g1e-plan-estimate")).toBeNull()
  })

  it("wi_m3g_16 Generate sends the shown saved plan's version", async () => {
    await render()
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledWith(SCOPE_ID, 1)
    expect(q("g1e-plan-generate-started")?.textContent).toContain(GENERATION_STARTED_TEXT)
    // Smoke P8: the run is linked, never its number; and the wizard is told, to open step 4.
    const link = q("g1e-plan-generate-job-run") as HTMLAnchorElement
    expect([link.tagName, link.getAttribute("href"), link.textContent]).toEqual(["A", GENERATE_STARTED_EXAMPLE.job_run_url, JOB_RUN_TEXT])
    expect(q("g1e-plan-generate-started")!.textContent).not.toContain(String(GENERATE_STARTED_EXAMPLE.job_run_id))
    expect(handlers.onGenerateStarted).toHaveBeenCalledTimes(1)
    expect(handlers.onGenerateStarted).toHaveBeenCalledWith(GENERATE_STARTED_EXAMPLE.generate_run_id)
    // The wizard owns the next read for this attempt; only the original status read ran here.
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(1)
    // After a save, the version sent is the new one.
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
  })

  it("wi_m3g_16 Generate sends once", async () => {
    const pending = deferred<unknown>()
    api.startGenieOneEvalGenerate.mockReturnValue(pending.promise)
    await render()
    await click("g1e-plan-generate")
    expect(generateButton().disabled).toBe(true)
    expect(generateButton().textContent).toBe("Starting…")
    expect(generateButton().getAttribute("aria-busy")).toBe("true")
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    pending.resolve(built(GENERATE_STARTED_EXAMPLE))
    await flush()
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
  })

  it.each([
    ["with a run id", GENERATE_STARTED_EXAMPLE],
    ["without a run id", { job_run_id: 1 }],
  ])("wi_m3g_16 after a 202 %s, Generate stays off for that plan version", async (_case, body) => {
    api.startGenieOneEvalGenerate.mockResolvedValue(built(body))
    await render()
    await click("g1e-plan-generate")
    await click("g1e-plan-generate")
    expect(generateButton().disabled).toBe(true)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
  })

  it.each(["accepted", "over cap"])("Undo restores a saved version's %s start guard, not just its counts", async (outcome) => {
    const fields = { asks: 2500, model_calls: 6000, cost_cap: COST_CAP }
    if (outcome === "over cap") api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "over_cost_cap", fields))
    const brief = "Fewer comparisons"
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValueOnce(built(plan({
      plan_version: null, source: "brief", brief, cells: [{ ...PLAN_CELLS[0], target_count: 2 }, PLAN_CELLS[1]],
    })))
    await render({ standalone: true })
    await click("g1e-plan-generate")
    expect(generateButton().disabled).toBe(true)
    await typeInto("g1e-plan-brief-input", brief)
    await click("g1e-plan-brief-submit")
    expect(countValue(MV.count)).toBe("2")
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-undo-button")
    expect(countValue(MV.count)).toBe("4")
    expect(generateButton().disabled).toBe(true)
    if (outcome === "over cap") {
      expect(text("g1e-plan-generate-error")).toBe(overCapText(2500, 6000, COST_CAP))
      expect(q("g1e-plan-estimate")).toBeNull()
    } else {
      expect(text("g1e-plan-generate-started")).toContain(GENERATION_STARTED_TEXT)
    }
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 over_cost_cap from generate shows the cap and keeps Generate off", async () => {
    const fields = { asks: 2500, model_calls: 6000, cost_cap: { asks: 2000, model_calls: 5000 } }
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "over_cost_cap", fields))
    await render()
    await click("g1e-plan-generate")
    expect(text("g1e-plan-generate-error")).toBe(overCapText(2500, 6000, fields.cost_cap))
    expect(q("g1e-plan-over-cap")).toBeNull() // don't repeat a server refusal with the older estimate
    expectNoDetail()
    expect(generateButton().disabled).toBe(true)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    // Once the plan changes, Generate saves it and starts from its own estimate, which now allows it.
    await typeInto(MV.count, "2")
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenLastCalledWith(SCOPE_ID, 2)
  })

  it("wi_m3g_16 each generate error shows its copy", async () => {
    const cases: [unknown, () => void][] = [
      [scopeError(409, "generate_not_configured"), () => expect(text("g1e-plan-generate-error")).toBe(GENERATE_NOT_CONFIGURED_TEXT)],
      [scopeError(422, "not_a_code"), () => expect(text("g1e-plan-generate-error")).toBe(GENERATE_ERROR_TEXT)],
      [apiError(404), () => expect(text("g1e-plan-generate-error")).toBe(GENERATE_ERROR_TEXT)],
      [apiError(502), () => expect(q("g1e-plan-generate-error-upstream")).not.toBeNull()],
      [apiError(500), () => expect(text("g1e-plan-generate-error")).toBe(GENERATE_ERROR_TEXT)],
      [apiError(403), () => expect(handlers.onForbidden).toHaveBeenCalled()],
    ]
    // An ambiguous 5xx is followed by a read that confirms there was no run before another explicit start.
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(apiError(404))
    await render()
    for (const [error, check] of cases) {
      api.startGenieOneEvalGenerate.mockRejectedValueOnce(error)
      await click("g1e-plan-generate")
      check()
      expectNoDetail()
      expect(q("g1e-plan-generate-started")).toBeNull()
    }
    api.startGenieOneEvalGenerate.mockResolvedValueOnce(notBuilt)
    await click("g1e-plan-generate")
    expect(text("g1e-plan-generate-not-built")).toBe(GENERATE_NOT_BUILT_TEXT)
    expect(q("g1e-plan-generate-started")).toBeNull()
  })

  it("wi_m3g_16 a 202 with no run id isn't shown as started", async () => {
    for (const reply of [{ generate_run_id: "", job_run_id: 1 }, { generate_run_id: "  ", job_run_id: 1 }, { job_run_id: 1 }, null]) {
      api.startGenieOneEvalGenerate.mockResolvedValueOnce(built(reply))
      await render()
      await click("g1e-plan-generate")
      expect(text("g1e-plan-generate-no-run-id")).toBe(GENERATE_NO_RUN_ID_TEXT)
      expect(q("g1e-plan-generate-started")).toBeNull()
      expect(handlers.onGenerateStarted).not.toHaveBeenCalled()
      await act(async () => root.unmount())
      root = createRoot(host)
    }
  })
})

// Review r1's proposed check, on the screen: at every response boundary, a reply with one identity or one
// field sent mismatched is refused whole. Its content stays hidden, the error card shows, and Save, the
// brief and Generate stay closed until the plan is read again. The values are the reviewer's probes.
describe("wi_m3g_16 every boundary refuses a mismatched reply: hidden content, closed actions (review r1)", () => {
  const MARK = "main.other.leaked_asset"
  const edited = [{ ...PLAN_CELLS[0], target_count: 7 }, PLAN_CELLS[1]]
  const savedAs = (overrides: Partial<Plan>) => plan({ scope_version: 2, plan_version: 2, source: "edited", cells: edited, ...overrides })

  /** Writes sent so far: PUT /plan, POST /plan/brief, POST /generate. */
  const writes = () => api.saveGenieOneEvalScopePlan.mock.calls.length + api.proposeGenieOneEvalScopePlanFromBrief.mock.calls.length + api.startGenieOneEvalGenerate.mock.calls.length

  /**
   * The stale state: the copy, "Load the latest" as the only action, hidden content, and every write
   * closed. Pressing each closed action, then "Load the latest", sends no write: a retry never re-sends.
   */
  async function expectRefused(leaked: string | null) {
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(text("g1e-plan-load-latest")).toBe(LOAD_LATEST_TEXT)
    expect(host.textContent).not.toContain("Try again")
    if (leaked != null) expect(host.textContent).not.toContain(leaked)
    expect(generateButton().disabled).toBe(true)
    expect((q("g1e-plan-brief-submit") as HTMLButtonElement).disabled).toBe(true)
    await expectGenerateOff()
    const before = writes()
    await click("g1e-plan-generate")
    await click("g1e-plan-brief-submit")
    await click("g1e-plan-generate")
    await click("g1e-plan-load-latest")
    expect(writes()).toBe(before)
    expect(handlers.onLoadLatest).toHaveBeenCalledTimes(1)
    // The grid never rereads itself against the versions it holds: the reload is the parent's.
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expectNoDetail()
  }

  it.each<[string, Partial<CostEstimate>]>([
    ["scope_id", { scope_id: "other-scope" }],
    ["scope_version (the reviewer's probe: 999)", { scope_version: 999 }],
    ["plan_version", { plan_version: 2 }],
  ])("wi_m3g_16 an estimate with another %s is refused, and its figures never show", async (_label, overrides) => {
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({ repeats: 2, personas: 5, asks: 84, ...overrides })))
    await render()
    expect(q("g1e-plan-estimate")).toBeNull()
    expect(host.textContent).not.toContain("84")
    await expectRefused(null)
  })

  it.each<[string, Partial<Plan>]>([
    ["scope_id", { scope_id: "other-scope" }],
    ["scope_version (the reviewer's probe: 999)", { scope_version: 999 }],
    ["plan_version", { plan_version: 1 }],
    ["source", { source: "edited" }],
    ["brief", { brief: "another brief" }],
  ])("wi_m3g_16 a brief plan with another %s is refused, and none of its cells show", async (_label, overrides) => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValue(built(plan({
      plan_version: null, source: "brief", brief: "Revenue by region",
      cells: [{ ...PLAN_CELLS[0], asset_ref: MARK, target_count: 77 }], ...overrides,
    })))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(countValue(MV.count)).toBe("4")
    await expectRefused(MARK)
  })

  it.each<[string, Partial<Plan>]>([
    ["scope_id", { scope_id: "other-scope" }],
    // follow-up: a plan save is stored on the shown version, never another.
    ["scope_version (an older one)", { scope_version: 1 }],
    ["scope_version (one a plan save never writes)", { scope_version: 3 }],
    ["plan_version", { plan_version: 3 }],
    ["needs_recheck (a just-saved plan is checked)", { needs_recheck: true }],
    ["source", { source: "default" }],
    ["brief", { brief: "another brief" }],
    ["rubric_items", { rubric_items: ["leaked rubric"] }],
    ["imported_sets (one not sent)", { imported_sets: { target: TARGET_SET, must_never_break: null } }],
    ["cell asset_ref (the reviewer's probe)", { cells: edited.map((c) => ({ ...c, asset_ref: MARK })) }],
    ["cell target_count", { cells: [{ ...edited[0], target_count: 8 }, edited[1]] }],
    ["cell set", { cells: [edited[0]] }],
  ])("wi_m3g_16 a saved plan with another %s is refused, and none of it shows", async (_label, overrides) => {
    api.saveGenieOneEvalScopePlan.mockResolvedValue(built(savedAs(overrides)))
    await render()
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe(PLAN_SAVE_ERROR_TEXT)
    expect(text("g1e-plan-label")).not.toBe("Plan v2")
    await expectRefused(MARK)
    expect(host.textContent).not.toContain("leaked rubric")
  })

  it("wi_m3g_16 the plan read with another plan_version than the scope saved is the failure state, with no grid", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ plan_version: 2, cells: [{ ...PLAN_CELLS[0], asset_ref: MARK }] })))
    await render()
    expect(text("g1e-plan-stale-text")).toBe(STALE_TEXT)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(host.textContent).not.toContain(MARK)
    expect(generateButton()).toBeNull()
  })

  it("wi_m3g_16 Load the latest hands the unsaved changes up and sends nothing; they stay listed meanwhile (P1-6)", async () => {
    api.saveGenieOneEvalScopePlan.mockResolvedValue(built(savedAs({ scope_version: 3, plan_version: 3 })))
    await render()
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    // The edit stays on screen and in the stale card's list.
    expect(countValue(MV.count)).toBe("7")
    expect(qa("g1e-plan-unsaved-list-item").map((el) => el.getAttribute("data-cell-id"))).toEqual([MV_CELL])
    await click("g1e-plan-load-latest")
    expect(handlers.onLoadLatest).toHaveBeenCalledWith([expect.objectContaining({ cellId: MV_CELL, from: 4, to: 7 })])
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
  })
})

describe("wi_m3g_16 kept changes after a reload are re-applied only by choice (P1-6)", () => {
  const kept: UnsavedEdit[] = [
    { cellId: PLAN_CELLS[0].cell_id, label: "main.demo.mv_revenue · comparison · metric_view", from: 4, to: 9 },
    { cellId: "c-ffffffffffffffff", label: "gone · lookup · metric_view", from: 1, to: 2 },
  ]

  it("wi_m3g_16 kept changes are listed, not applied and not sent", async () => {
    await render({ carriedEdits: kept })
    expect(qa("g1e-plan-carried-list-item")).toHaveLength(2)
    expect(countValue(MV.count)).toBe("4")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 Re-apply puts them on the latest plan as unsaved edits; a change for a cell not in it is listed as not re-applied", async () => {
    await render({ carriedEdits: kept })
    await click("g1e-plan-reapply")
    expect(countValue(MV.count)).toBe("9")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(qa("g1e-plan-not-applied-list-item").map((el) => el.getAttribute("data-cell-id"))).toEqual(["c-ffffffffffffffff"])
    expect(q("g1e-plan-carried")).toBeNull()
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    // Generate saves the re-applied edits, as any unsaved edit does.
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 Discard drops them, and nothing changes or is sent", async () => {
    await render({ carriedEdits: kept })
    await click("g1e-plan-discard")
    expect(q("g1e-plan-carried")).toBeNull()
    expect(countValue(MV.count)).toBe("4")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })
})

describe("wi_m3g_16 api 1.17's planner codes on the Plan grid", () => {
  const ASSET = "main.demo.mv_revenue"
  const semanticsText = `mv_revenue: ${SEMANTICS_MISSING_TEXT}`  // the asset in words, never its ref
  // The plan read names the asset in the mock's words.
  const loadSemanticsText = "Couldn't read mv_revenue's measures and dimensions."

  it("wi_m3g_16 semantics_missing on the plan read names its asset and offers Resolve, with no grid", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValue(scopeError(409, "semantics_missing", { asset: ASSET }))
    await render()
    expect(text("g1e-plan-semantics-missing-text")).toBe(loadSemanticsText)
    await click("g1e-plan-semantics-missing-resolve")
    expect(handlers.onBackToScope).toHaveBeenCalledTimes(1)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(q("g1e-plan-error")).toBeNull()
    expectNoDetail()
    expect(generateButton()).toBeNull()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 brief_invalid reads architect's copy, keeps the shown plan, and offers no Resolve", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(scopeError(422, "brief_invalid"))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-error")).toBe(BRIEF_INVALID_TEXT)
    expect(q("g1e-plan-brief-error-resolve")).toBeNull()
    expect(text("g1e-plan-label")).toBe("Plan v1")
    expectNoDetail()
  })

  it("wi_m3g_16 semantics_missing on the brief names its asset and offers Resolve", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(scopeError(409, "semantics_missing", { asset: ASSET }))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-error")).toBe(semanticsText)
    await click("g1e-plan-brief-error-resolve")
    expect(handlers.onBackToScope).toHaveBeenCalledTimes(1)
    expectNoDetail()
  })

  // api 1.55: a save reads the semantics live, and its 409 documents semantics_missing.
  it("wi_m3g_16 semantics_missing on a save names its asset and offers Resolve", async () => {
    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(scopeError(409, "semantics_missing", { asset: ASSET }))
    await render()
    await typeInto(MV.count, "6")
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe(semanticsText)
    expect(q("g1e-plan-save-error-resolve")).not.toBeNull()
    expectNoDetail()
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 brief_invalid on the plan read's 409, a route that doesn't document it, is the generic load error", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValue(scopeError(409, "brief_invalid"))
    await render()
    expect(q("g1e-plan-error")).not.toBeNull()
    expect(q("g1e-plan-semantics-missing")).toBeNull()
    expectNoDetail()
  })

  it("wi_m3g_16 a 502 on the brief (brief_call_failed) is Upstream, and Try again sends the brief once more", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(apiError(502, { detail: SECRET_DETAIL }))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(q("g1e-plan-brief-error-upstream")).not.toBeNull()
    expectNoDetail()
    await click("g1e-plan-brief-error-upstream-retry")
    expect(api.proposeGenieOneEvalScopePlanFromBrief).toHaveBeenCalledTimes(2)
    expect(api.proposeGenieOneEvalScopePlanFromBrief).toHaveBeenLastCalledWith(SCOPE_ID, "Revenue by region")
    expect(text("g1e-plan-brief-note")).toBe(PROPOSAL_SAME_TEXT)
    expect(q("g1e-plan-brief-error-upstream")).toBeNull()
  })

  it("wi_m3g_16 cell_id_invalid on a save names and highlights its cell, keeps the edits unsaved, and offers no Resolve", async () => {
    api.saveGenieOneEvalScopePlan.mockRejectedValueOnce(scopeError(422, "cell_id_invalid", { cell_id: AGENT_CELL }))
    await render()
    await typeInto(MV.count, "6")
    await click("g1e-plan-generate")
    expect(text("g1e-plan-save-error")).toBe(`Cell ${AGENT_CELL} has a stale or repeated ID, so the plan wasn't saved.`)
    expect(q(AGENT.cell)?.getAttribute("data-error")).toBe("true")
    expect(q(MV.cell)?.getAttribute("data-error")).toBe("false")
    expect(q("g1e-plan-save-error-resolve")).toBeNull()
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expectNoDetail()
    expect(generateButton().disabled).toBe(false)
  })

  it("wi_m3g_16 cell_id_invalid on the brief, a route that doesn't document it, is the generic copy", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockRejectedValueOnce(scopeError(422, "cell_id_invalid", { cell_id: AGENT_CELL }))
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-error")).toBe(BRIEF_ERROR_TEXT)
    expect(q(AGENT.cell)?.getAttribute("data-error")).toBe("false")
    expectNoDetail()
  })

  it("wi_m3g_16 generate_running says a generation is already queued or running, and Generate stays usable", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "generate_running"))
    await render()
    await click("g1e-plan-generate")
    expect(text("g1e-plan-generate-error")).toBe(GENERATE_RUNNING_TEXT)
    expect(q("g1e-plan-generate-started")).toBeNull()
    expectNoDetail()
    expect(generateButton().disabled).toBe(false)
    api.startGenieOneEvalGenerate.mockResolvedValueOnce(built(GENERATE_STARTED_EXAMPLE))
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(2)
    expect(q("g1e-plan-generate-started")).not.toBeNull()
  })

  it("wi_m3g_16 user_timezone_missing (api 1.18, a 422) says the scope needs a time zone and starts nothing", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(422, "user_timezone_missing", { field: "definition.user_timezone" }))
    await render()
    await click("g1e-plan-generate")
    expect(text("g1e-plan-generate-error")).toBe(USER_TIMEZONE_MISSING_TEXT)
    expect(q("g1e-plan-generate-started")).toBeNull()
    expectNoDetail()
  })
})

describe("wi_m3g_04 Plan grid: a cell that can't be planned says why (F-077, api 1.28)", () => {
  const NOT_PLANNED: NotPlannedCell = {
    asset_ref: "main.demo.mv_revenue", shape: "aggregation", route_type: "metric_view", measure: "net_revenue",
    group_by: ["region"], filters: [{ dimension: "region", op: "eq", values: ["EMEA"] }], time_grain: null,
    code: "filtered_dimension_grouped",
  }
  const briefReply = (notPlanned: unknown) =>
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built({ ...plan({ plan_version: null, source: "brief", brief }), not_planned: notPlanned } as Plan))
  async function planFromBrief() {
    await render()
    await typeInto("g1e-plan-brief-input", "Revenue by region, EMEA too")
    await click("g1e-plan-brief-submit")
  }

  it("wi_m3g_04 each cell the planner left out is listed with its fields and why, and never sent back", async () => {
    briefReply([NOT_PLANNED])
    await planFromBrief()
    expect(text("g1e-plan-not-planned-heading")).toBe(NOT_PLANNED_HEADING)
    expect(qa("g1e-plan-not-planned-item").map((el) => el.textContent)).toEqual([
      "main.demo.mv_revenue · Aggregation · Metric view · net_revenue · grouped by region · filtered on region eq EMEA"
        + NOT_PLANNED_REASON_TEXT.filtered_dimension_grouped,
    ])
    // Generate saves an edited plan: the save's body is what's checked.
    await typeInto(MV.count, "5")
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(Object.keys(body).sort()).toEqual(["brief", "cells", "imported_sets", "rubric_items", "source"])
    // The stored plan says nothing about cells left out, so the list goes with the unsaved plan.
    expect(q("g1e-plan-not-planned")).toBeNull()
  })

  it("wi_m3g_04 an unsaved plan with every cell planned shows no list and no unknown note", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built({ ...plan({ plan_version: null, source: "default" }), not_planned: [] }))
    await render({ savedPlanVersion: null })
    expect(q("g1e-plan-not-planned")).toBeNull()
    expect(q("g1e-plan-not-planned-unknown")).toBeNull()
  })

  it("wi_m3g_04 an unsaved plan that doesn't say which cells were left out says so, never nothing", async () => {
    for (const notPlanned of [undefined, null, "none", [{ ...NOT_PLANNED, group_by: "region" }]]) {
      briefReply(notPlanned)
      await planFromBrief()
      expect(text("g1e-plan-not-planned-unknown"), String(notPlanned)).toBe(NOT_PLANNED_UNKNOWN_TEXT)
      expect(q("g1e-plan-not-planned-item")).toBeNull()
      await act(async () => root.unmount())
      root = createRoot(host)
    }
  })

  it("wi_m3g_04 a stored plan shows neither the list nor the unknown note", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built({ ...plan(), not_planned: null }))
    await render()
    expect(q("g1e-plan-not-planned")).toBeNull()
    expect(q("g1e-plan-not-planned-unknown")).toBeNull()
  })

  it("wi_m3g_04 a proposal lists the cells it leaves out only once it's applied", async () => {
    briefReply([NOT_PLANNED])
    await render()
    expect(q("g1e-plan-not-planned")).toBeNull()
    await typeInto("g1e-plan-brief-input", "Revenue by region, EMEA too")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-not-planned-heading")).toBe(NOT_PLANNED_HEADING)
  })

  it("wi_m3g_04 a reason this screen doesn't know is shown by its code, as text", async () => {
    briefReply([{ ...NOT_PLANNED, code: "<b>new_reason</b>" }])
    await planFromBrief()
    const [item] = qa("g1e-plan-not-planned-item")
    expect(item.textContent).toContain(notPlannedReasonText("<b>new_reason</b>"))
    expect(item.querySelector("b")).toBeNull()
  })
})

describe("wi_ux2_11 Plan step: what the plan holds, at a glance (AC-WI-UX2-11.7)", () => {
  const cellFor = (i: number, over: Partial<PlanCell> = {}): PlanCell => ({
    ...PLAN_CELLS[0], cell_id: `c-${String(i).padStart(16, "0")}`, asset_ref: `main.demo.t${i}`, target_count: i + 1, ...over,
  })
  const benchmarkVersion = (summary: Partial<GenerateSummary>): BenchmarkVersionInfo => ({
    scope_id: SCOPE_ID, benchmark_version: 1, scope_version: 2, plan_version: 1, generate_run_id: null, dataset_ref: "",
    item_count: 14, created_at: "2026-11-05T09:30:00Z",
    summary: {
      schema_version: 1, status: "succeeded", planned: 20, qualified: 14, excluded_by_reason: {}, strength_split: {},
      holdout_count: 0, retired_count: 0, holdout_seed: 0, holdout_share: 0, ...summary,
    },
  })

  it("wi_ux2_11 a summary line, a Total column and a Total row say how many questions the plan holds", async () => {
    await render()
    expect(text("g1e-plan-summary")).toBe(planSummaryText("edited", false, 7))
    expect(text("g1e-plan-summary")).toBe("A plan of 7 questions, with your changes.")
    expect(qa("g1e-plan-row-total").map((el) => el.textContent)).toEqual(["4", "3"])
    expect(text("g1e-plan-total")).toBe("7")
    await typeInto(MV.count, "9")
    expect(qa("g1e-plan-row-total").map((el) => el.textContent)).toEqual(["9", "3"])
    expect(text("g1e-plan-total")).toBe("12")
  })

  it("wi_ux2_11 a default plan says it's weighted by use", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ plan_version: null, source: "default" })))
    await render({ savedPlanVersion: null })
    expect(text("g1e-plan-summary")).toBe("A default plan of 7 questions, weighted by how often each asset is used.")
  })

  it("wi_ux2_11 past eight assets the rest are one row, not itemised, until Show them", async () => {
    const cells = Array.from({ length: ITEMISED_ROWS + 2 }, (_, i) => cellFor(i))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    // Largest first: t9 (10 questions) down to t2; t0 and t1 (1 + 2) are the rest.
    expect(qa("g1e-plan-row-asset").map((el) => el.querySelector("span")?.textContent)).toEqual(
      [9, 8, 7, 6, 5, 4, 3, 2].map((i) => `t${i}`))
    expect(q("g1e-plan-other-row")?.textContent).toContain(`${OTHER_ASSETS_TEXT} (2)`)
    expect(q("g1e-plan-other-row")?.textContent).toContain(NOT_ITEMISED_TEXT)
    expect(text("g1e-plan-other-total")).toBe("3")
    expect(text("g1e-plan-total")).toBe(String(cells.reduce((s, c) => s + (c.target_count as number), 0)))
    await click("g1e-plan-show-all")
    expect(qa("g1e-plan-row-asset")).toHaveLength(ITEMISED_ROWS + 2)
    expect(q("g1e-plan-other-row")).toBeNull()
  })

  it("wi_ux2_11 a row keeps its place while its count is typed", async () => {
    await render()
    await typeInto(AGENT.count, "20")
    expect(qa("g1e-plan-row-asset").map((el) => el.querySelector("span")?.textContent)).toEqual(["mv_revenue", "Via a Genie Agent"])
  })

  it("wi_ux2_11 a Genie Agent row never shows its ID, in its label or its inputs' names", async () => {
    await render()
    expect(screenText(host)).not.toContain(AGENT_REF)
    expect(q(AGENT.count)?.getAttribute("aria-label")).toContain("Via a Genie Agent")
    expect(findings(screenText(host))).toEqual([])
  })

  it("lane Q10 a count's spoken name is its asset's name, not the asset's three-part path", async () => {
    await render()
    const name = q(MV.count)?.getAttribute("aria-label") ?? ""
    expect(name).toContain("mv_revenue")
    expect(name).not.toContain("main.demo.mv_revenue")
  })

  it("wi_ux2_11 two Genie Agents are told apart by number, never by ID", () => {
    const labels = rowLabelsOf(["a", "main.demo.t", "b"], new Set(["a", "b"]))
    expect([...labels.values()]).toEqual([
      { text: "Via a Genie Agent (1 of 2)", code: false },
      { text: "main.demo.t", code: true },
      { text: "Via a Genie Agent (2 of 2)", code: false },
    ])
  })

  it("wi_ux2_11 follow-ups planned are counted, on the Also line and not in a row", async () => {
    await render()
    expect(text("g1e-plan-also-locked-count-follow_up")).toBe("0")
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [...PLAN_CELLS, cellFor(1, { route_type: "follow_up", target_count: 2 })] })))
    await render()
    // t1 isn't in the resolution, so its follow-up is read-only: the count still reads 2.
    expect(text("g1e-plan-also-locked-count-follow_up")).toBe("2")
    expect(qa("g1e-plan-row-asset").map((el) => el.querySelector("span")?.textContent)).not.toContain("t1")
  })

  it("wi_ux2_11 before a first generation the set-aside forecast says it comes later", async () => {
    await render()
    expect(api.listGenieOneEvalScopeBenchmarks).toHaveBeenCalledWith(SCOPE_ID)
    expect(text("g1e-plan-set-aside")).toBe(NO_FORECAST_TEXT)
  })

  it.each([
    { history: null }, { history: {} }, { history: [null] }, { history: [benchmarkVersion({}), null] },
    { history: [{ ...benchmarkVersion({}), benchmark_version: 0 }] },
    { history: [{ ...benchmarkVersion({}), scope_id: "another-scope" }] },
    { history: [benchmarkVersion({ planned: NaN })] }, { history: [{ benchmark_version: 2 }] },
  ])("wi_ux2_11 malformed optional history does not break Plan or invent a forecast (%#)", async ({ history }) => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built(history))
    await render()
    expect(text("g1e-plan-set-aside")).toBe("Couldn’t estimate how many questions will be set aside.")
    expect(generateButton().disabled).toBe(false)
    await typeInto(MV.count, "8")
    expect(text("g1e-plan-summary")).toContain("11 questions")
  })

  it("a missing reason count makes the historical projection unavailable, not few or none", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([
      benchmarkVersion({ excluded_by_reason: { duplicate: NaN } }),
    ]))
    await render()
    expect(text("g1e-plan-set-aside")).toBe("Couldn’t estimate how many questions will be set aside.")
  })

  it("wi_ux2_11 after one, it forecasts how many get set aside and why, scaled to this plan", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([
      benchmarkVersion({ excluded_by_reason: { "round_trip:key_not_reproduced": 4, "route_error:Timeout": 2 } }),
    ]))
    await render()
    // 7 of the last run's 20: 6 × 7/20 ≈ 2; 4 × 7/20 ≈ 1; 2 × 7/20 ≈ 1.
    expect(text("g1e-plan-set-aside")).toBe(
      "Expect about 2 set aside after generation (couldn't be answered 1 · read more than one way, kept as ambiguity tests 1), going by the last one.")
  })

  it("wi_ux2_11 a forecast that can't be read leaves no line and blocks nothing", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockRejectedValue(apiError(500))
    await render()
    expect(q("g1e-plan-set-aside")).toBeNull()
    expect(generateButton().disabled).toBe(false)
    expectNoDetail()
  })

  it("wi_ux2_11 set-aside reasons read as words; a check this screen doesn't know is other", () => {
    expect(setAsideReasonText("phrase:one_per_cell")).toBe("a hand-off to a Genie Agent asks one question")
    expect(setAsideReasonText("route_error:SomeError")).toBe("couldn't be answered")
    // Lane M24h (3 L3-27): an undecidable check says which check couldn't finish, never a bare "couldn't be checked".
    expect(setAsideReasonText("deterministic:undecidable")).toBe("couldn't be run twice to compare")
    expect(setAsideReasonText("quality:undecidable")).toBe("the quality judge couldn't decide")
    expect(setAsideReasonText("degenerate_key:undecidable")).toBe("its answer's columns couldn't be read")
    expect(setAsideReasonText("brand_new_check:undecidable")).toBe("couldn't be checked")
    // The new degenerate_key reasons.
    expect(setAsideReasonText("degenerate_key:single_value")).toBe("asks about a column with only one value")
    expect(setAsideReasonText("degenerate_key:header_value")).toBe("asks about a column that holds only its own heading")
    expect(setAsideReasonText("brand_new:thing")).toBe("other")
  })

  it("wi_ux2_13 set-aside reasons read the spec's plain words on the Plan and the Benchmark alike, never rows", () => {
    expect(setAsideReasonText("non_empty:no_rows")).toBe("empty answer")
    expect(setAsideReasonText("degenerate_key:null_group_only")).toBe("empty answer")
    expect(setAsideReasonText("duplicate:duplicate_of")).toBe("duplicate")
    expect(setAsideReasonText("leaks_context:question_in_context")).toBe("gives away the answer")
    expect(setAsideReasonText("quality:hints_answer")).toBe("gives away the answer")
    expect(setAsideReasonText("quality:judged_ambiguous")).toBe("read more than one way")
    expect(setAsideReasonText("quality:judged_unrealistic")).toBe("not a realistic question")
    for (const [key, words] of Object.entries(SET_ASIDE_REASON_TEXT)) expect(words, key).not.toMatch(/\b(rows?|cell|key|SQL)\b/i)
  })

  it("wi_ux2_13 by the full reason code: a check that couldn't finish is never a fault in the question", () => {
    expect(setAsideReasonText("round_trip:key_not_reproduced")).toBe("read more than one way, kept as ambiguity tests")
    expect(setAsideReasonText("round_trip:undecidable")).toBe("couldn't be double-checked")
    expect(setAsideReasonText("round_trip:round_trip_sql_failed")).toBe("couldn't be double-checked")
    expect(setAsideReasonText("quality:undecidable")).toBe("the quality judge couldn't decide")  // lane M24h
    expect(setAsideReasonText("literal_values:undecidable")).toBe("its filter values couldn't be looked up")
    expect(setAsideReasonText("quality:a_new_judgement")).toBe("other")
    expect(setAsideReasonText("non_empty:a_new_reason")).toBe("other")
    expect(setAsideReasonText("route_error:MetricViewMisuse")).toBe("couldn't be answered")
    expect(setAsideReasonText("row_cap:over_row_cap")).toBe("answer too long to check")
    expect(setAsideReasonText("literal_values:literal_not_found")).toBe("asks for a value the data doesn't have")
    expect(setAsideReasonText("deterministic:results_differ")).toBe("answer changed between reads")
  })

  it("wi_ux2_11 a rubric rule is added and removed, and saved with the plan", async () => {
    await render()
    await typeInto("g1e-plan-rubric-input", "Must state the fiscal period")
    await click("g1e-plan-rubric-add")
    expect(qa("g1e-plan-rubric-item").map((el) => el.textContent)).toEqual(["Must state the fiscal period×"])
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(body.rubric_items).toEqual(["Must state the fiscal period"])
    expect(qa("g1e-plan-rubric-item")).toHaveLength(1)
    await act(async () => { (host.querySelector('[aria-label="Remove the rule: Must state the fiscal period"]') as HTMLButtonElement).click() })
    await flush()
    expect(q("g1e-plan-rubric-item")).toBeNull()
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
  })

  it("wi_ux2_11 the plan's imported sets show as loaded, one per kind, and a set under the other kind is none (api 1.43)", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ imported_sets: { target: TARGET_SET, must_never_break: TARGET_SET } })))
    await render()
    expect(qa("g1e-plan-imported-line").map((el) => el.firstChild?.textContent)).toEqual(["What we want: q4-finance.yaml (12)", "Must never break: none"])
    expect(text("g1e-plan-label")).toBe("Plan v1")
  })

  it("wi_ux2_11 adding and removing an imported set is an unsaved change, and the save sends the sets held (api 1.43)", async () => {
    await render()
    expect(qa("g1e-plan-imported-line").map((el) => el.firstChild?.textContent)).toEqual(["What we want: none", "Must never break: none"])
    await click("g1e-plan-imported-add")
    const select = q("g1e-plan-imported-select") as HTMLSelectElement
    await act(async () => { select.value = NEVER_INFO.ref; select.dispatchEvent(new Event("change", { bubbles: true })) })
    await click("g1e-plan-imported-confirm")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(body.imported_sets).toEqual({ target: null, must_never_break: NEVER_SET })
    expect(text("g1e-plan-label")).toBe("Plan v2")
    expect(qa("g1e-plan-imported-line").map((el) => el.firstChild?.textContent)).toEqual(["What we want: none", "Must never break: margin-guard.yml (5)"])
    await click("g1e-plan-imported-remove-must_never_break")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    await click("g1e-plan-generate")
    expect((api.saveGenieOneEvalScopePlan.mock.calls[1] as [string, SavePlanRequest])[1].imported_sets).toBeNull()
  })

  it("wi_ux2_11 a plan saved with imported sets keeps them when Generate saves it edited", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ imported_sets: { target: TARGET_SET, must_never_break: null } })))
    await render()
    await typeInto(MV.count, "5")
    await click("g1e-plan-generate")
    expect((api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1].imported_sets).toEqual({ target: TARGET_SET, must_never_break: null })
    expect(text("g1e-plan-label")).toBe("Plan v2")
  })

  it("wi_ux2_11 question sets that can't be listed say so, and the plan still saves; while listing, Add waits", async () => {
    const listing = deferred<QuestionSetInfo[]>()
    api.listGenieOneEvalQuestionSets.mockReturnValue(listing.promise)
    await render()
    expect((q("g1e-plan-imported-add") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-plan-imported-unread")).toBeNull()
    expect(q("g1e-plan-imported-none")).toBeNull()
    await act(async () => listing.reject(apiError(500)))
    await flush()
    expect(text("g1e-plan-imported-unread")).toBe(SETS_UNREAD_TEXT)
    expect(q("g1e-plan-imported-unread")?.closest("details")).toBeNull()
    expect(host.textContent).not.toContain(SECRET_DETAIL)
    await typeInto(MV.count, "7")
    await click("g1e-plan-generate")
    expect(text("g1e-plan-label")).toBe("Plan v2")
  })

  it("wi_ux2_11 Describe a change applies its counts as unsaved, with Undo, and Generate saves them (AC-WI-UX2-11.29)", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockResolvedValue(built(plan({
      plan_version: null, source: "brief", brief: "More comparisons",
      cells: [{ ...PLAN_CELLS[0], target_count: 6 }, PLAN_CELLS[1]],
    })))
    await render()
    expect(q("g1e-plan-brief-input")?.getAttribute("placeholder")).toBe(BRIEF_PLACEHOLDER)
    expect(BRIEF_PLACEHOLDER).toBe("For example, more quarterly comparisons and fewer lookups")
    await typeInto("g1e-plan-brief-input", "More comparisons")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-label")).toBe(UNSAVED_CHANGES_TEXT)
    expect(countValue(MV.count)).toBe("6")
    expect(text("g1e-plan-undo")).toContain("Applied \"More comparisons\": 1 count changed")
    await click("g1e-plan-undo-button")
    expect(countValue(MV.count)).toBe("4")
    expect(text("g1e-plan-label")).toBe("Plan v1")
    await click("g1e-plan-brief-submit")
    await typeInto("g1e-plan-rubric-input", "Name the quarter")
    await click("g1e-plan-rubric-add")
    expect(countValue(MV.count)).toBe("6")
    // Generate saves the applied counts with the rubric the viewer typed.
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(body).toMatchObject({ source: "edited", rubric_items: ["Name the quarter"] })
  })

  it("wi_ux2_11 a description that changes no count says so in place, and applies nothing", async () => {
    await render()
    await typeInto("g1e-plan-brief-input", "Same again")
    await click("g1e-plan-brief-submit")
    expect(text("g1e-plan-brief-note")).toBe(PROPOSAL_SAME_TEXT)
    expect(q("g1e-plan-undo")).toBeNull()
    expect(text("g1e-plan-label")).toBe("Plan v1")
  })

  it("wi_ux2_11 the estimate is one line, with how it's estimated behind a disclosure", async () => {
    await render()
    expect(text("g1e-plan-estimate-line")).toBe(estimateLineText(costEstimate({ scope_version: 2, plan_version: 1 })))
    expect(text("g1e-plan-estimate-line")).toBe("7 questions · 2 repeats · generating no time yet · each run no time yet · no price yet")
    const how = q("g1e-plan-estimate-how") as HTMLDetailsElement
    expect(how.tagName).toBe("DETAILS")
    expect(how.open).toBe(false)
    expect(how.querySelector("summary")?.textContent).toBe("How we estimated this")
    expect(how.querySelector('[data-testid="g1e-plan-estimate-calls"]')).not.toBeNull()
    expect(text("g1e-plan-estimate-time")).toBe(NO_TIME_HOW_TEXT)
  })

  /** The lead's estimate change (2026-11-15 01:10): estimated_minutes, generate and run. */
  const withMinutes = (generate: number | null, run: number | null) =>
    api.getGenieOneEvalScopeEstimate.mockImplementation(async (_id: string, planVersion: number) =>
      built({ ...costEstimate({ scope_version: planVersion + 1, plan_version: planVersion }), estimated_minutes: { generate, run } }))

  it("wi_ux2_11 the time is generation plus the run, split under How we estimated this", async () => {
    withMinutes(3.6, 17.2)
    await render()
    expect(text("g1e-plan-estimate-line")).toBe("7 questions · 2 repeats · generating about 4 min · each run about 17 min · no price yet")
    expect(text("g1e-plan-estimate-time")).toBe("about 4 min to generate · about 17 min to run")
  })

  it("wi_ux2_11 with one part unknown the line says no time yet, and the known part shows under How", async () => {
    withMinutes(null, 17)
    await render()
    expect(text("g1e-plan-estimate-line")).toBe("7 questions · 2 repeats · generating no time yet · each run about 17 min · no price yet")
    expect(text("g1e-plan-estimate-time")).toBe("about 17 min to run")
  })

  it("wi_ux2_11 the minutes are read once for every screen: a part that isn't minutes is unknown", () => {
    const est = (estimated_minutes: unknown) => ({ ...costEstimate(), estimated_minutes }) as CostEstimate
    expect(estimatedMinutesOf(costEstimate())).toEqual({ generate: null, run: null })
    expect(estimatedMinutesOf(est(null))).toEqual({ generate: null, run: null })
    expect(estimatedMinutesOf(est({ generate: -1, run: "17" }))).toEqual({ generate: null, run: null })
    expect(estimatedMinutesOf(est({ generate: 0.2, run: 17 }))).toEqual({ generate: 0.2, run: 17 })
    expect(planTimeText({ generate: 0.2, run: 17 })).toBe("about 18 min")
    expect(runTimeText({ generate: null, run: 16.6 })).toBe("About 17 min.")
    expect(runTimeText({ generate: 4, run: null })).toBeNull()
    expect(planTimeText({ generate: 4, run: null })).toBe(NO_TIME_TEXT)
  })

  it("wi_ux2_11 the Plan step passes the quality gate", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([
      benchmarkVersion({ excluded_by_reason: { "phrase:one_per_cell": 3 } }),
    ]))
    await render()
    await typeInto("g1e-plan-brief-input", "Same again")
    await click("g1e-plan-brief-submit")
    expect(findings(screenText(host))).toEqual([])
    expect(primaries(host)).toEqual(["Generate questions"])
  })
})

describe("wi_ux2_11 Plan grid: one count per asset per shape, and the Also line (AC-WI-UX2-11.28, 11.30)", () => {
  const MV_ASSET = "main.demo.mv_revenue"
  const cellOf = (over: Partial<PlanCell>): PlanCell => ({ ...PLAN_CELLS[0], ...over })
  /** mv_revenue's comparison slot: a metric view, a table and a cross-asset; the agent's aggregation. */
  const sharedSlot = (): PlanCell[] => [
    PLAN_CELLS[0],
    cellOf({ cell_id: "c-table", route_type: "table_sql", target_count: 2, weight: { ...PLAN_CELLS[0].weight, use: 0.3 } }),
    cellOf({ cell_id: "c-cross", route_type: "cross_asset", target_count: 1 }),
    PLAN_CELLS[1],
  ]

  it("a slot with several answer cells shows one input with their sum, and no route label", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: sharedSlot() })))
    await render()
    expect(qa(MV.count)).toHaveLength(1)
    expect(countValue(MV.count)).toBe("7")
    expect(q(MV.cell)!.textContent).not.toMatch(/Metric view|Table SQL|Cross-asset/)
    expect(qa("g1e-plan-row-total").map((el) => el.textContent)).toEqual(["7", "3"])
  })

  it("editing a slot total splits it across its cells, and Generate saves each cell's share", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: sharedSlot() })))
    await render()
    await typeInto(MV.count, "10")
    // 10 over 4, 2, 1 of 7: floors 5, 2, 1; the two spare questions go to the largest remainders (.86, then .71).
    expect(countValue(MV.count)).toBe("10")
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(body.cells.map((c) => c.target_count)).toEqual([6, 3, 1, 3])
    expect(body.cells.map((c) => c.cell_id)).toEqual(["c-0123456789abcdef", "c-table", "c-cross", AGENT_CELL])
  })

  it("a slot is highlighted after Apply when any one of its cells changed, and Undo clears it", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built(plan({ plan_version: null, source: "brief", brief, cells: sharedSlot().map((c) => (c.cell_id === "c-table" ? { ...c, target_count: 4 } : c)) })))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: sharedSlot() })))
    await render()
    await typeInto("g1e-plan-brief-input", "more tables")
    await click("g1e-plan-brief-submit")
    // The table's 2 became 4: the slot reads 4 + 4 + 1.
    expect(countValue(MV.count)).toBe("9")
    expect(q(MV.cell)!.dataset.changed).toBe("true")
    expect(q(AGENT.cell)!.dataset.changed).toBe("false")
    await click("g1e-plan-undo-button")
    expect(countValue(MV.count)).toBe("7")
    expect(q(MV.cell)!.dataset.changed).toBe("false")
  })

  it("a slot with one read-only cell is read-only as a whole, showing its sum", async () => {
    const cells = [PLAN_CELLS[0], cellOf({ cell_id: "c-odd", route_type: "sql_v2" as PlanCell["route_type"], target_count: 2 })]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    expect(q(MV.count)).toBeNull()
    expect(text(MV.lockedCount)).toBe("6")
  })

  it("out-of-scope, ambiguous and follow-up cells never get a row; the Also line counts each, editable", async () => {
    const cells = [
      ...PLAN_CELLS,
      cellOf({ cell_id: "c-oos", asset_ref: MV_ASSET, shape: "lookup", route_type: "out_of_scope", target_count: 2 }),
      cellOf({ cell_id: "c-amb", asset_ref: MV_ASSET, shape: "top_n", route_type: "ambiguous", target_count: 3 }),
      cellOf({ cell_id: "c-fu", asset_ref: MV_ASSET, shape: "time_filter", route_type: "follow_up", target_count: 1 }),
    ]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    // Only the answer cells make rows and slots: the Also cells sit on the line, not in a slot of their own.
    expect(qa("g1e-plan-row-asset").map((el) => el.querySelector("span")?.textContent)).toEqual(["mv_revenue", "Via a Genie Agent"])
    expect(q(slot(MV_ASSET, "lookup").cell)).toBeNull()
    expect(q(slot(MV_ASSET, "top_n").cell)).toBeNull()
    expect(countValue("g1e-plan-also-out_of_scope")).toBe("2")
    expect(countValue("g1e-plan-also-ambiguous")).toBe("3")
    expect(countValue("g1e-plan-also-follow_up")).toBe("1")
    expect(q("g1e-plan-also-persona")).toBeNull()
    // Walk W18: one total. The summary's count is the grid's Total; the Also line's are said apart.
    expect(text("g1e-plan-total")).toBe("7")
    expect(text("g1e-plan-summary")).toBe("A plan of 7 questions, with your changes. 6 more under Also, separate from the grid.")
  })

  it("walk W18: the summary never adds the Also kinds into its total", () => {
    expect(planSummaryText("default", false, 1, 0, "Quarterly sales")).toBe("1 question from Quarterly sales, based on how often the data is used.")
    expect(planSummaryText("brief", false, 3, 0, "Quarterly sales")).toBe("3 questions from Quarterly sales, based on your description.")
    expect(planSummaryText("default", false, 27, 3)).toBe("A default plan of 27 questions, weighted by how often each asset is used. 3 more under Also, separate from the grid.")
    expect(planSummaryText("default", false, 27, 1)).toBe("A default plan of 27 questions, weighted by how often each asset is used. 1 more under Also, separate from the grid.")
    expect(planSummaryText("default", false, 27)).toBe("A default plan of 27 questions, weighted by how often each asset is used.")
  })

  it("an Also count typed splits across that kind's cells, and Generate saves each", async () => {
    const cells = [
      ...PLAN_CELLS,
      cellOf({ cell_id: "c-oos-a", asset_ref: MV_ASSET, shape: "lookup", route_type: "out_of_scope", target_count: 2 }),
      cellOf({ cell_id: "c-oos-b", asset_ref: MV_ASSET, shape: "top_n", route_type: "out_of_scope", target_count: 2 }),
    ]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    await typeInto("g1e-plan-also-out_of_scope", "6")
    expect(countValue("g1e-plan-also-out_of_scope")).toBe("6")
    await click("g1e-plan-generate")
    const body = (api.saveGenieOneEvalScopePlan.mock.calls[0] as [string, SavePlanRequest])[1]
    expect(body.cells.filter((c) => c.route_type === "out_of_scope").map((c) => c.target_count)).toEqual([3, 3])
  })

  it("an Also kind with no cells reads 0 and can't be edited; persona shows only when planned", async () => {
    await render()
    expect(q("g1e-plan-also-ambiguous")).toBeNull()
    expect(text("g1e-plan-also-locked-count-ambiguous")).toBe("0")
    expect(q("g1e-plan-also-persona")).toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [...PLAN_CELLS, cellOf({ cell_id: "c-p", route_type: "persona", target_count: 2 })] })))
    await render()
    expect(countValue("g1e-plan-also-persona")).toBe("2")
  })

  it("an Also cell for an asset outside the resolution is read-only", async () => {
    const cells = [...PLAN_CELLS, cellOf({ cell_id: "c-oos-x", asset_ref: "main.other.secret_table", route_type: "out_of_scope", target_count: 5 })]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    expect(q("g1e-plan-also-out_of_scope")).toBeNull()
    expect(text("g1e-plan-also-locked-count-out_of_scope")).toBe("5")
  })
})

/** A generate run of the scope's, in the status given: what the newest-run read returns. */
const runOf = (status: GenerateRun["status"]): GenerateRun => ({
  generate_run_id: "run-1", scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, benchmark_version: null, status, phase: null,
  triggered_by: "<user>", job_run_id: null, started_at: "2026-11-20T09:00:00Z", finished_at: null, error: null, summary: null,
})
const SEE_PROGRESS = "g1e-plan-see-progress"

describe("G4 confirmation and recovery", () => {
  it("does not mistake a previously seen terminal run for a lost start, or hide the next explicit refusal", async () => {
    const old = runOf("succeeded")
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce(built(old)).mockResolvedValueOnce(built(old))
      .mockResolvedValueOnce(built({ ...old, generate_run_id: "different" }))
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(apiError(408)).mockRejectedValueOnce(scopeError(409, "generate_not_configured"))
    await render()
    await click("g1e-plan-generate")
    expect(generateButton().disabled).toBe(true)
    expect(q(SEE_PROGRESS)).toBeNull()
    expect(q("g1e-plan-check-status")).not.toBeNull()
    await click("g1e-plan-check-status")
    expect(text(SEE_PROGRESS)).toBe(SEE_PROGRESS_TEXT)
    await click(SEE_PROGRESS)
    expect(handlers.onOpenGenerate).toHaveBeenCalledWith("different")
    expect(generateButton().disabled).toBe(false)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(2)
    expect(q(SEE_PROGRESS)).toBeNull()
    expect(text("g1e-plan-generate-error")).toBe(GENERATE_NOT_CONFIGURED_TEXT)
  })

  it("a late active status cancels a pending launch even if the new estimate would allow it", async () => {
    const latest = deferred<unknown>()
    const estimate = deferred<unknown>()
    api.getGenieOneEvalLatestGenerateRun.mockReturnValueOnce(latest.promise)
    await render()
    api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(estimate.promise)
    await typeInto(MV.count, "8")
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe("Updating estimate…")
    latest.resolve(built(runOf("running")))
    await flush()
    estimate.resolve(built(costEstimate({ plan_version: 2, questions: 11 })))
    await flush()
    expect(generateButton().disabled).toBe(true)
    expect(text(SEE_PROGRESS)).toBe(SEE_PROGRESS_TEXT)
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("checks a lost start once, holds through edits and an unread status, and opens the active run without replay", async () => {
    const latest = deferred<unknown>()
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce(notBuilt).mockReturnValueOnce(latest.promise)
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(apiError(408))
    await render()
    await click("g1e-plan-generate")
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(2)
    expect(generateButton().disabled).toBe(true)
    expect(text("g1e-plan-recover")).toContain("Checking status…")
    await typeInto(MV.count, "5")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    latest.reject(apiError(502))
    await flush()
    expect(text("g1e-plan-recover")).toContain("Generation may have started.")
    expect(q("g1e-plan-recover")?.closest("details")).toBeNull()
    expect(generateButton().disabled).toBe(true)
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce(built(runOf("queued")))
    await click("g1e-plan-check-status")
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(3)
    expect(text(SEE_PROGRESS)).toBe(SEE_PROGRESS_TEXT)
    expect(generateButton().disabled).toBe(true)
    await click(SEE_PROGRESS)
    expect(handlers.onOpenGenerate).toHaveBeenCalledTimes(1)
    expect(handlers.onOpenGenerate).toHaveBeenCalledWith("run-1")
    expect(handlers.onGenerateStarted).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    expectNoDetail()
  })

  it("ignores another scope or plan, and offers a manual retry only after confirming no run", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(new TypeError("network"))
    await render()
    api.getGenieOneEvalLatestGenerateRun
      .mockResolvedValueOnce(built({ ...runOf("running"), scope_id: "other" }))
      .mockResolvedValueOnce(built({ ...runOf("succeeded"), plan_version: 99 }))
      .mockRejectedValueOnce(apiError(404))
    await click("g1e-plan-generate")
    expect(q(SEE_PROGRESS)).toBeNull()
    expect(generateButton().disabled).toBe(true)
    await click("g1e-plan-check-status")
    expect(generateButton().disabled).toBe(true)
    await click("g1e-plan-check-status")
    expect(generateButton().disabled).toBe(false)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    expect(handlers.onGenerateStarted).not.toHaveBeenCalled()
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(2)
  })

  it("does not assume that a 202 without an ID failed; looks up the current run instead", async () => {
    api.startGenieOneEvalGenerate.mockResolvedValueOnce(built({ job_run_id: 1 }))
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce(notBuilt).mockResolvedValueOnce(built(runOf("running")))
    await render()
    await click("g1e-plan-generate")
    expect(text("g1e-plan-generate-no-run-id")).toBe(GENERATE_NO_RUN_ID_TEXT)
    expect(text(SEE_PROGRESS)).toBe(SEE_PROGRESS_TEXT)
    expect(generateButton().disabled).toBe(true)
    expect(handlers.onGenerateStarted).not.toHaveBeenCalled()
  })

  it("a refused replacement never overrides the group or silently falls back; a recheck can confirm it", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "act_as_missing", { missing_grants: [] }))
    api.checkGenieOneEvalGroup.mockResolvedValueOnce({ name: "Finance", status: "cannot_act", member: false, you_can_act: "missing", app_can_act: "ok" })
      .mockResolvedValueOnce({ name: "Finance", status: "unknown_until_run", member: true, you_can_act: "ok", app_can_act: "unknown" })
    await render()
    await click("g1e-plan-generate")
    await typeInto("g1e-asking-group-name", "Finance")
    await click("g1e-asking-group-check")
    expect(text("g1e-asking-group-result")).toContain("not a member")
    expect(q("g1e-plan-asking-group")).toBeNull()
    expect(generateButton().disabled).toBe(true)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    await click("g1e-asking-group-check")
    expect(text("g1e-plan-asking-group")).toContain("Finance")
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenLastCalledWith(SCOPE_ID, 1, "Finance")
  })

  it("checking a replacement asking group keeps the current plan and visibly carries the override to the next start", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "no_asking_group", { missing_grants: [] }))
    api.checkGenieOneEvalGroup.mockResolvedValue({ name: "Finance", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    await render()
    await click("g1e-plan-generate")
    await typeInto("g1e-asking-group-name", "Finance")
    await click("g1e-asking-group-check")
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
    await typeInto(MV.count, "8")
    expect(text("g1e-plan-asking-group")).toContain("Finance")
    expect(q("g1e-plan-asking-group")?.closest("details")).toBeNull()
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenLastCalledWith(SCOPE_ID, 2, "Finance")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(2)
  })

  it("editing the checked group while an estimate is pending cancels a launch as the old group", async () => {
    api.startGenieOneEvalGenerate.mockRejectedValueOnce(scopeError(409, "no_asking_group", { missing_grants: [] }))
    api.checkGenieOneEvalGroup.mockResolvedValue({ name: "Finance", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    await render()
    await click("g1e-plan-generate")
    await typeInto("g1e-asking-group-name", "Finance")
    await click("g1e-asking-group-check")
    await typeInto(MV.count, "8")
    const latest = deferred<unknown>()
    api.getGenieOneEvalScopeEstimate.mockReturnValueOnce(latest.promise)
    await click("g1e-plan-generate")
    expect(generateButton().textContent).toBe("Updating estimate…")
    await typeInto("g1e-asking-group-name", "Sales")
    expect(q("g1e-plan-asking-group")).toBeNull()
    latest.resolve(built(costEstimate({ scope_version: 2, plan_version: 2, questions: 11 })))
    await flush()
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1) // only the initial refusal
    expect(handlers.onGenerateStarted).not.toHaveBeenCalled()
    expect(text("g1e-plan-label")).toBe("Plan v2")
    expect(text("g1e-plan-estimate")).toContain("Saved plan estimate:")
  })
})

describe("wi_ux2_11 the Plan step while a generate run is queued or running (AC-WI-UX2-11.32)", () => {
  it.each(["queued", "running"] as const)("a %s run on mount: Generate reads Generating now and is off; See progress opens step 4", async (status) => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue(built(runOf(status)))
    await render()
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledWith(SCOPE_ID)
    expect(generateButton().disabled).toBe(true)
    expect(generateButton().textContent).toBe(GENERATING_NOW_TEXT)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    expect(q(SEE_PROGRESS)?.textContent).toBe(SEE_PROGRESS_TEXT)
    await click(SEE_PROGRESS)
    expect(handlers.onOpenGenerate).toHaveBeenCalledTimes(1)
    expect(handlers.onOpenGenerate).toHaveBeenCalledWith("run-1")
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(1)
  })

  it.each(["succeeded", "partial", "failed", "cancelled"] as const)("a %s run leaves Generate open, with no See progress", async (status) => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue(built(runOf(status)))
    await render()
    expect(generateButton().disabled).toBe(false)
    expect(generateButton().textContent).toBe("Generate questions")
    expect(q(SEE_PROGRESS)).toBeNull()
  })

  it.each([
    ["the read fails", () => Promise.reject(apiError(500))],
    ["the read isn't built", () => Promise.resolve(notBuilt)],
    ["no run exists (404)", () => Promise.reject(apiError(404))],
  ])("when %s, Generate stays as it was", async (_label, read) => {
    api.getGenieOneEvalLatestGenerateRun.mockImplementation(read)
    await render()
    expect(generateButton().disabled).toBe(false)
    expect(generateButton().textContent).toBe("Generate questions")
    expect(q(SEE_PROGRESS)).toBeNull()
  })

  it("after its own start, a standalone Plan reads the newest run again, and a run now in flight holds Generate off", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce(notBuilt).mockResolvedValueOnce(built(runOf("queued")))
    await render({ standalone: true })
    expect(generateButton().disabled).toBe(false)
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledWith(SCOPE_ID, 1)
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(2)
    expect(generateButton().disabled).toBe(true)
    expect(generateButton().textContent).toBe(GENERATING_NOW_TEXT)
    expect(q(SEE_PROGRESS)).not.toBeNull()
  })
})

describe("W6 the Ground truth column says why", () => {
  it("an Inferred row shows its marker and, under it, why and what raises it; a row with no reason shows none", async () => {
    const cells = [
      { ...PLAN_CELLS[0], forecast_strength: "inferred" as const, forecast_reason: "no_owner_definition" as const },
      { ...PLAN_CELLS[1], forecast_reason: "handoff" as const },
    ]
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells })))
    await render()
    const keys = qa("g1e-plan-row-key")
    expect(keys[0].textContent).toContain("Inferred")
    expect(qa("g1e-plan-row-key-reason")[0].textContent).toBe("No owner definition of what it measures. Add one to make it Defined")
    expect(keys[1].querySelector("[data-testid='g1e-plan-row-key-reason']")?.textContent).toBe(
      "A hand-off check: it checks the hand-off to the Genie Agent, not its answer")
  })

  it("a plan saved before 1.24 shows no reason line, and the legend sets the badge apart from the levels", async () => {
    await render()
    expect(qa("g1e-plan-row-key-reason")).toHaveLength(0)
    const legend = q("g1e-plan-legend")
    expect(legend?.textContent).toContain("✓ Certified in Unity Catalog")
    expect(legend?.textContent).toContain("Certified · Defined · Inferred")
  })
})

describe("wi_m3g_29 Plan step: an asset the values read didn't read says why it has no filtered questions (api 1.72)", () => {
  const defaultPlan = (valuesUnread: unknown) =>
    api.getGenieOneEvalScopePlan.mockResolvedValue(
      built({ ...plan({ plan_version: null, source: "default" }), not_planned: [], values_unread: valuesUnread } as Plan))

  it("wi_m3g_29 one plain line names each unread asset by its display name and reason, never a raw ID", async () => {
    defaultPlan([
      { asset_ref: "main.demo.mv_revenue", reason: "timed_out" },
      { asset_ref: "main.demo.orders", reason: "read_failed" },
    ])
    await render({ savedPlanVersion: null })
    const line = text("g1e-plan-values-unread")
    expect(line).toBe(`No filtered questions for mv_revenue (${VALUES_UNREAD_REASON_TEXT.timed_out}) and orders (${VALUES_UNREAD_REASON_TEXT.read_failed}).`)
    expect(displayProblems(line!)).toEqual([])
    expect(line).not.toContain("main.demo")
  })

  it("wi_m3g_29 no line when every asset was read", async () => {
    for (const valuesUnread of [undefined, []]) {
      defaultPlan(valuesUnread)
      await render({ savedPlanVersion: null })
      expect(q("g1e-plan-values-unread"), String(valuesUnread)).toBeNull()
      await act(async () => root.unmount())
      root = createRoot(host)
    }
  })
})
