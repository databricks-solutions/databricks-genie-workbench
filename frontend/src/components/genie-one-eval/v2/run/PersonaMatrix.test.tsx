// @vitest-environment jsdom
/** The persona x domain matrix card, its words, and its place on the run's Overview. Synthetic data. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { PersonaMatrix as PersonaMatrixData, RunHeadline, RunPersona } from "@/types"
import { RUN_ID, runDetail, settleLazyTabs } from "../../fixtures"
import { PersonaMatrixCard } from "./PersonaMatrix"
import { matrixCellText, runHasPersonas } from "./persona-matrix-view"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  getGenieOneEvalRunMatrix: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

const MATRIX: PersonaMatrixData = {
  run_id: RUN_ID, status: "succeeded", ready: true, domains: ["finance", "sales"],
  rows: [
    { persona: "analyst", not_evaluable: false, cells: [
      { persona: "analyst", domain: "finance", status: "computed", value: 0.8, evaluable: 5, total: 6 },
      { persona: "analyst", domain: "sales", status: "no_evaluable", value: null, evaluable: 0, total: 3 },
    ] },
    { persona: "outsider", not_evaluable: true, cells: [
      { persona: "outsider", domain: "finance", status: "no_evaluable", value: null, evaluable: 0, total: 2 },
      { persona: "outsider", domain: "sales", status: "no_evaluable", value: null, evaluable: 0, total: 1 },
    ] },
  ],
  cross_domain: [
    { persona: "analyst", domain: null, status: "computed", value: 0.5, evaluable: 2, total: 2 },
    { persona: "outsider", domain: null, status: "no_evaluable", value: null, evaluable: 0, total: 1 },
  ],
}

const noop = () => {}
const q = (host: HTMLElement, testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const RAW_CODES = /\b(no_evaluable|computed|not_evaluable|not_run)\b/

describe("wi_m3_23 the persona matrix card (AC-WI-M3-23.5)", () => {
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

  it("wi_m3_23 shows each cell in words: value, evaluable and total, or 'No evaluable questions' with no percentage", async () => {
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "ready", data: MATRIX }} onRetry={noop} />))
    const cells = Array.from(host.querySelectorAll('[data-testid="g1e-persona-matrix-cell"]')).map((c) => c.textContent)
    expect(cells).toEqual([
      "80% (4 of 5 evaluable, 6 asked)",
      "No evaluable questions",
      "No evaluable questions",
      "No evaluable questions",
    ])
    expect(q(host, "g1e-persona-matrix-across")?.textContent).toBe("50% (1 of 2 evaluable, 2 asked)")
  })

  it("wi_m3_23 never shows a raw code: no status, measure or question-set word leaks into the card", async () => {
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "ready", data: MATRIX }} onRetry={noop} />))
    expect(host.textContent).not.toMatch(RAW_CODES)
    expect(host.textContent).toContain("Not evaluable")
    expect(host.textContent).toContain("Across domains")
  })

  it("wi_m3_23 marks a persona with no evaluable question in any cell as not evaluable", async () => {
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "ready", data: MATRIX }} onRetry={noop} />))
    const rows = host.querySelectorAll('[data-testid="g1e-persona-matrix-row"]')
    expect(rows[0].textContent).not.toContain("Not evaluable")
    expect(rows[1].textContent).toContain("Not evaluable")
  })

  it("wi_m3_23 an unfinished run shows the pending line, not a grid", async () => {
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "ready", data: { ...MATRIX, ready: false, rows: [], cross_domain: [], domains: [] } }} onRetry={noop} />))
    expect(q(host, "g1e-persona-matrix-pending")).not.toBeNull()
    expect(q(host, "g1e-persona-matrix-table")).toBeNull()
  })

  it("wi_m3_23 a failed read offers Try again", async () => {
    const retry = vi.fn()
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "error", error: new Error("boom") }} onRetry={retry} />))
    const button = Array.from(host.querySelectorAll("button")).find((b) => b.textContent === "Try again")
    expect(button).toBeDefined()
    await act(async () => button!.click())
    expect(retry).toHaveBeenCalledOnce()
  })

  it("PX2: a set with no domains still shows each persona's result, and an unknown access says why", async () => {
    const noDomains: PersonaMatrixData = {
      run_id: RUN_ID, status: "succeeded", ready: true, domains: [], cross_domain: [],
      rows: [
        { persona: "analyst", not_evaluable: true, cells: [], access_reason: null, not_evaluable_reasons: { access_unknown: 18 } },
        { persona: "exec", not_evaluable: true, cells: [], access_reason: "scope_unpinned", not_evaluable_reasons: { access_unknown: 18 } },
      ],
      overall: [
        { persona: "analyst", domain: null, status: "no_evaluable", value: null, evaluable: 0, total: 18 },
        { persona: "exec", domain: null, status: "no_evaluable", value: null, evaluable: 0, total: 18 },
      ],
    }
    await act(async () => root.render(<PersonaMatrixCard load={{ status: "ready", data: noDomains }} onRetry={noop} />))
    expect(host.querySelectorAll('[data-testid="g1e-persona-matrix-all"]')).toHaveLength(2)
    const why = Array.from(host.querySelectorAll('[data-testid="g1e-persona-matrix-why"]')).map((w) => w.textContent)
    expect(why).toEqual(["Not evaluable: 18 access unknown",
      "Access unknown: the benchmark names no scope version to read"])
  })

  it("wi_m3_23 cell words come from one function the card calls", () => {
    expect(matrixCellText(MATRIX.rows[0].cells[0])).toBe("80% (4 of 5 evaluable, 6 asked)")
    expect(matrixCellText(MATRIX.rows[0].cells[1])).toBe("No evaluable questions")
  })
})

describe("wi_m3_23 the matrix on the run's Overview (M3: hidden on a base-only run)", () => {
  let host: HTMLDivElement
  let root: Root
  const q2 = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
  beforeEach(() => {
    ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
    vi.clearAllMocks()
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.getGenieOneEvalRunMatrix.mockResolvedValue({ built: true, data: MATRIX })
    host = document.createElement("div")
    document.body.appendChild(host)
    root = createRoot(host)
  })
  afterEach(async () => {
    await act(async () => root.unmount())
    host.remove()
  })

  const HEADLINE: RunHeadline = {
    right: 6, evaluable: 7, total: 8, value: 6 / 7, reason: null, not_evaluable: 1,
    not_evaluable_by_reason: { not_graded: 1 }, partial: false, consistent: null, consistency_evaluable: 0,
  }
  const PERSONAS: RunPersona[] = [{ persona_id: "analyst", name: "Analyst", role_group: "g_analyst", status: "ok" }]

  async function renderOverview(personas: RunPersona[]) {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE, personas }))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
  }

  it("wi_m3_23 a base-only run shows no matrix card and asks for no matrix", async () => {
    await renderOverview([])
    expect(q2("g1e-summary")).not.toBeNull()
    expect(q2("g1e-persona-matrix")).toBeNull()
    expect(api.getGenieOneEvalRunMatrix).not.toHaveBeenCalled()
  })

  it("wi_m3_23 a run that asked as personas shows the matrix card and reads it", async () => {
    await renderOverview(PERSONAS)
    expect(api.getGenieOneEvalRunMatrix).toHaveBeenCalledWith(RUN_ID)
    expect(q2("g1e-persona-matrix")).not.toBeNull()
  })

  it("wi_m3_23 plant: runHasPersonas is false for a base-only run and true for one persona", () => {
    expect(runHasPersonas(undefined)).toBe(false)
    expect(runHasPersonas([])).toBe(false)
    expect(runHasPersonas(PERSONAS)).toBe(true)
  })
})
