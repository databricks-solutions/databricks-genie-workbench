// @vitest-environment jsdom
// the question panel shows the sources check in words: cited, missing and extra, and
// the answer's scoring status comes from the server. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { QuestionDetail, QuestionSources, SourceItem } from "@/types"
import { QUESTION_DETAIL_EXAMPLE, RUN_ID } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRunQuestion: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { QuestionPanel } from "./QuestionPanel"

const PAGE = "00000000-0000-4000-8000-000000000101"
const DASH = "01ef0000000000000000000000000000"

const item = (kind: SourceItem["kind"], ref: string, label: string | null): SourceItem => ({ kind, ref, label })

function withSources(sources: QuestionSources | null | undefined): QuestionDetail {
  const base = QUESTION_DETAIL_EXAMPLE
  return sources === undefined ? { ...base } : { ...base, sources }
}

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})

afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

async function render(data: QuestionDetail) {
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data })
  await act(async () => root.render(
    <QuestionPanel runId={RUN_ID} questionId={data.question_id} position={{ index: 2, total: 5 }} stopped={false} change={null}
      baselineLabel={null} evalIdentity="group" page={false} onPrev={vi.fn()} onNext={vi.fn()} onClose={vi.fn()}
      onTogglePage={vi.fn()} onOpenFix={vi.fn()} onForbidden={vi.fn()} />,
  ))
  await act(async () => {})
}

const section = () => host.querySelector('[data-testid="g1e-panel-sources"]')
const text = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)?.textContent

describe("lane N: the sources check in the question panel", () => {
  it("UI-4: the panel sums the sources check in one line; the answer inventory lists each source, so no list repeats it", async () => {
    // The mock's inventory takes over the panel's Missing, Cited and Extra lists.
    await render(withSources({
      outcome: "fail", answer_status: "not_checked", repeat: 1,
      expected: [item("page", PAGE, "Revenue"), item("dashboard", DASH, "Sales dashboard")],
      cited: [item("page", PAGE, "Revenue"), item("agent", "0123456789abcdef0123456789abcdef", "Sales agent")],
      missing: [item("dashboard", DASH, "Sales dashboard")],
      extra: [item("agent", "0123456789abcdef0123456789abcdef", "Sales agent")],
    }))
    expect(section()?.getAttribute("data-outcome")).toBe("fail")
    expect(text("g1e-panel-sources-outcome")).toBe("Sources: 1 expected source missing.")
    expect(host.querySelector('[data-testid="g1e-panel-sources-missing"]')).toBeNull()
    expect(host.querySelector('[data-testid="g1e-panel-sources-cited"]')).toBeNull()
    expect(host.querySelector('[data-testid="g1e-panel-sources-extra"]')).toBeNull()
    const shown = section()?.textContent ?? ""
    expect(shown).not.toContain("table_or_metric_view")
    expect(shown).not.toContain(DASH)
  })

  it("says the answer wasn't scored independently of the source check", async () => {
    await render(withSources({
      outcome: "pass", answer_status: "not_checked", repeat: 1, expected: [item("page", PAGE, "Revenue")],
      cited: [item("page", PAGE, "Revenue")], missing: [], extra: [],
    }))
    expect(text("g1e-panel-sources-answer-not-checked")).toContain("This run didn't score the answer.")
    expect(host.querySelector('[data-testid="g1e-panel-sources-missing"]')).toBeNull()  // No list
  })

  it("says so when there is no expected source to check", async () => {
    await render(withSources({ outcome: "not_evaluable", answer_status: "checked", repeat: null, expected: [], cited: [], missing: [], extra: [] }))
    expect(text("g1e-panel-sources-none")).toContain("No expected sources to check")
  })

  it.each(["pass", "not_evaluable"] as const)("distinguishes an agent's sources from its handoff in the inventory (%s)", async (outcome) => {
    const base = withSources({ outcome, answer_status: "checked", repeat: 1,
      expected: [item("agent", "finance", "Finance")], cited: [item("table_or_metric_view", "main.finance.sales", "Sales")],
      missing: [], extra: [] })
    await render(base)
    expect(section()?.getAttribute("data-outcome")).toBe(outcome)
    expect(section()?.textContent).toContain("A cited table can satisfy the source check without a handoff to the agent.")
    expect(text("g1e-panel-sources-cited")).toBeUndefined()
  })

  it("does not mistake unfinished attempts for missing expectations", async () => {
    const base = withSources({ outcome: "not_evaluable", answer_status: "not_checked", repeat: null,
      expected: [item("page", PAGE, "Revenue")], cited: [], missing: [], extra: [], per_repeat: [] })
    await render({ ...base, checks: [], answer_outcome: null, repeats: [
      { ...base.repeats[0], status: "incomplete", scores: [], final_answer: null },
    ] })
    expect(text("g1e-panel-sources-none")).toBe("No attempt finished, so we couldn't check the sources.")
    expect(text("g1e-panel-sources-answer-not-checked")).toContain("This run didn't score the answer.")
  })

  it("W17 (UI-4): the summary is the repeat the panel shows", async () => {
    const base = QUESTION_DETAIL_EXAMPLE
    const YIELD = "main.finance.commercial_yield"
    const first = { ...base.repeats[0], repeat: 1, status: "completed", citations: [], inventory: [],
      path: [{ seq: 2, kind: "sql_table" as const, ref: `table:${YIELD}`, label: "commercial_yield", at: null }] }
    const second = { ...base.repeats[0], repeat: 2, status: "completed", citations: [], inventory: [], path: [] }
    const expected = [item("table_or_metric_view", YIELD, null)]
    await render({
      ...base, repeats: [first, second],
      sources: {
        outcome: "fail", answer_status: "not_checked", repeat: 1, expected, cited: [], missing: expected, extra: [],
        per_repeat: [
          { repeat: 1, outcome: "fail", expected, cited: [], missing: expected, extra: [] },
          { repeat: 2, outcome: "pass", expected, cited: expected, missing: [], extra: [] },
        ],
      },
    })
    expect(section()?.getAttribute("aria-label")).toBe("Sources, repeat 1")
    expect(text("g1e-panel-sources-outcome")).toBe("Sources: 1 expected source missing.")  // repeat 1 failed
    expect(host.querySelector('[data-testid="g1e-panel-sources-missing"]')).toBeNull()
  })

  it("shows no sources section for a body from before api 1.91", async () => {
    await render(withSources(undefined))
    expect(section()).toBeNull()
  })
})
