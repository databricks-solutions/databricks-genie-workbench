// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { Plan, PlanCell, Readiness, Resolution } from "@/types"
import {
  GENERATE_STARTED_EXAMPLE,
  PLAN_CELLS,
  READINESS_EXAMPLE,
  RESOLUTION_EXAMPLE,
  SCOPE_EXAMPLE,
  SCOPE_ID,
  costEstimate,
  plan,
} from "../fixtures-m3"
import { TermScope } from "../v2/shell/Term"

const api = vi.hoisted(() => ({
  getGenieOneEvalScopePlan: vi.fn(),
  saveGenieOneEvalScopePlan: vi.fn(),
  proposeGenieOneEvalScopePlanFromBrief: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  startGenieOneEvalGenerate: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PlanGrid } from "./PlanGrid"

/**
 * The Plan step against its mock (`.harness/human/ux/mocks/plan.html`, AC-WI-UX2-11.28 to 11.33 and 11.38).
 * Each test here is one difference the mock settles; the older Plan tests stay in PlanGrid.test.tsx.
 */

const MV_CELL = PLAN_CELLS[0].cell_id
/** mv_revenue's comparison slot: one count per asset and shape. */
const MV = {
  count: `g1e-plan-count-${PLAN_CELLS[0].asset_ref}-${PLAN_CELLS[0].shape}`,
  cell: `g1e-plan-slot-${PLAN_CELLS[0].asset_ref}-${PLAN_CELLS[0].shape}`,
}
const built = <T,>(data: T) => ({ built: true as const, data })
const SECRET_DETAIL = "internal detail: stack trace at line 42"
const COST_CAP = SCOPE_EXAMPLE.definition.cost_cap
const RESOLUTION: Resolution = {
  ...RESOLUTION_EXAMPLE,
  assets: [
    ...RESOLUTION_EXAMPLE.assets,
    {
      ref: "0123456789abcdef0123456789abcdef", kind: "genie_agent", included_because: [{ via: "explicit", ref: "0123456789abcdef0123456789abcdef" }],
      certification: { status: "none", source: null }, has_comment: null, use_30d: null, status: "ok", read_as: "app_sp",
    },
  ],
}

const cell = (id: string, over: Partial<PlanCell>): PlanCell => ({ ...PLAN_CELLS[0], cell_id: id, ...over })

// Two repeats with one persona and the base. A plan without answer rules incurs no rubric calls.
function estimate(questions: number, planVersion: number, rules: number) {
  const asks = questions * 4
  return costEstimate({
    scope_version: 2, plan_version: planVersion, questions, repeats: 2, personas: 1, asks,
    model_calls: { ...costEstimate().model_calls, rubric: asks * rules },
  })
}

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.resetAllMocks()
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan()))
  // follow-up (uc 1.59): a plan save writes no scope version, so every plan is on the fixtures' version 2.
  api.getGenieOneEvalScopeEstimate.mockImplementation(async (_id: string, planVersion: number) => {
    const source = planVersion === 1 ? api.getGenieOneEvalScopePlan : api.saveGenieOneEvalScopePlan
    const { data }: { data: Plan } = await source.mock.results.at(-1)!.value
    const questions = data.cells.reduce((sum, c) => sum + c.target_count, 0)
    return built(estimate(questions, planVersion, data.rubric_items.length))
  })
  api.saveGenieOneEvalScopePlan.mockImplementation(async (_id: string, request: { cells: PlanCell[]; source: string; brief?: string | null; rubric_items?: string[] }) =>
    built(plan({ scope_version: 2, plan_version: 2, source: request.source as "edited", brief: request.brief ?? null, cells: request.cells, rubric_items: request.rubric_items ?? [] })))
  api.startGenieOneEvalGenerate.mockResolvedValue(built(GENERATE_STARTED_EXAMPLE))
  api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("no run", 404, null, {}))
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([]))
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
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
  for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() })
}

/** The Plan as the Shell mounts it: inside one TermScope, so each ⓘ renders once per screen. */
async function render(readiness: Readiness | null = READINESS_EXAMPLE, resolution: Resolution | null = RESOLUTION) {
  await act(async () => root.render(
    <TermScope>
      <PlanGrid
        scopeId={SCOPE_ID}
        scopeVersion={2}
        savedPlanVersion={1}
        lastPlanVersion={1}
        readiness={readiness}
        resolution={resolution}
        costCap={COST_CAP}
        onForbidden={vi.fn()}
        onBackToScope={vi.fn()}
        onLoadLatest={vi.fn()}
      />
    </TermScope>,
  ))
  await flush()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)] as HTMLElement[]
/**
 * Visible copy: an ⓘ's explanation (its visually hidden description, which is what the ⓘ's button is described by while closed) and the decorative glyphs aren't the line's words.
 */
const words = (el: Element | null) => {
  if (el == null) return ""
  const copy = el.cloneNode(true) as Element
  copy.querySelectorAll("[data-term-explanation], [aria-hidden='true']").forEach((n) => n.remove())
  return (copy.textContent ?? "").replace(/\s+/g, " ").trim()
}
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
const termCount = (key: string) => host.querySelectorAll(`[data-term="${key}"]`).length

describe("wi_ux2_11 Plan, mock parity: the grid (AC-WI-UX2-11.28)", () => {
  it("wi_ux2_11 the columns are Asset, Total, the five shapes and Ground truth, with no route columns", async () => {
    await render()
    const heads = [...host.querySelectorAll("thead th")].map((th) => words(th))
    expect(heads).toEqual(["Asset", "Total", "Lookup", "Aggregation", "Comparison", "Top N", "Time filter", "Ground truth"])
    expect(termCount("ground_truth")).toBe(1)
  })

  it("wi_ux2_11 each asset by its name, its kind and schema beneath, never a path; rows by use; the key per row", async () => {
    await render()
    const rows = qa("g1e-plan-row")
    const [name, kind] = [...rows[0].querySelector("[data-testid='g1e-plan-row-asset']")!.querySelectorAll("span")].map((s) => words(s))
    expect(name).toBe("mv_revenue")
    expect(kind).toBe("Metric view · demo")
    expect(words(rows[1].querySelector("[data-testid='g1e-plan-row-asset']"))).toContain("Via a Genie Agent")
    expect(words(rows[0].querySelector("[data-testid='g1e-plan-row-key']"))).toBe("Certified")
    expect(words(rows[1].querySelector("[data-testid='g1e-plan-row-key']"))).toBe("Hand-off check")
    expect(host.textContent).not.toContain("main.demo")
  })

  it("reaches the last asset directly on a narrow screen and preserves edits, labels and all five shapes", async () => {
    vi.stubGlobal("matchMedia", () => ({ matches: true, addEventListener: vi.fn(), removeEventListener: vi.fn() }))
    try {
      const others = Array.from({ length: 9 }, (_, i) => cell(`other-${i}`, { asset_ref: `a.b.others${i}`, target_count: 7 }))
      api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [...others, ...PLAN_CELLS] })))
      await render()
      await click("g1e-plan-coverage-summary")
      const choose = q("g1e-plan-asset-select") as HTMLSelectElement
      expect(choose.options).toHaveLength(11)
      expect(choose.getAttribute("aria-label")).toBe("Asset to adjust")
      expect(q("g1e-plan-asset-jump")).toBeNull()
      choose.focus()
      const select = async (i: number) => {
        choose.selectedIndex = i
        await act(async () => { choose.dispatchEvent(new Event("change", { bubbles: true })) })
        expect(document.activeElement).toBe(choose)
        expect(qa("g1e-plan-row")).toHaveLength(1)
        expect(qa("g1e-plan-column").map(words)).toEqual(["Lookup", "Aggregation", "Comparison", "Top N", "Time filter"])
      }
      await select(10)
      const last = `g1e-plan-count-${PLAN_CELLS[1].asset_ref}-aggregation`
      expect(q(last)?.getAttribute("aria-label")).toContain("Via a Genie Agent, Aggregation")
      await typeInto(last, "11")
      await select(9)
      expect(q(last)).toBeNull()
      await typeInto(MV.count, "5")
      await select(10)
      expect((q(last) as HTMLInputElement).value).toBe("11")
      expect(words(q("g1e-plan-total"))).toBe("79")
      expect(qa("g1e-plan-column-total").map(words)).toEqual(["0", "11", "68", "0", "0"])
      expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
      expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    } finally {
      vi.unstubAllGlobals()
    }
  })
})

describe("wi_ux2_11 Plan, mock parity: Describe a change (AC-WI-UX2-11.29)", () => {
  it("wi_ux2_11 the description sits above the grid with Apply; applied, the changed counts are highlighted and Undo restores the plan", async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built(plan({
        plan_version: null, source: "brief", brief,
        cells: plan().cells.map((c) => (c.cell_id === MV_CELL ? { ...c, target_count: c.target_count + 2 } : c)),
      })))
    await render()
    const brief = q("g1e-plan-brief")!
    expect(brief.compareDocumentPosition(q("g1e-plan-grid")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-plan-brief-submit")!.textContent).toBe("Apply")
    await typeInto("g1e-plan-brief-input", "more comparisons")
    await click("g1e-plan-brief-submit")
    expect(words(q("g1e-plan-undo"))).toBe('Applied "more comparisons": 1 count changed · Undo')
    expect((q(MV.count) as HTMLInputElement).value).toBe("6")
    expect(q(MV.cell)!.dataset.changed).toBe("true")
    await click("g1e-plan-undo-button")
    expect((q(MV.count) as HTMLInputElement).value).toBe("4")
    expect(q("g1e-plan-undo")).toBeNull()
    expect(q(MV.cell)!.dataset.changed).toBe("false")
  })
})

describe("wi_ux2_11 Plan, mock parity: the extras (AC-WI-UX2-11.30)", () => {
  it("wi_ux2_11 one line counts out-of-scope, ambiguous and follow-up conversations, each with its ⓘ", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({
      cells: [
        ...plan().cells,
        cell("c-oos", { route_type: "out_of_scope", target_count: 4 }),
        cell("c-amb", { route_type: "ambiguous", target_count: 3 }),
        cell("c-fu", { route_type: "follow_up", target_count: 2 }),
      ],
    })))
    await render()
    expect(words(q("g1e-plan-also"))).toBe("Also: out-of-scope · ambiguous · follow-up conversations")
    expect([(q("g1e-plan-also-out_of_scope") as HTMLInputElement).value, (q("g1e-plan-also-ambiguous") as HTMLInputElement).value,
      (q("g1e-plan-also-follow_up") as HTMLInputElement).value]).toEqual(["4", "3", "2"])
    expect(termCount("out_of_scope")).toBe(1)
    expect(termCount("ambiguous")).toBe(1)
    expect(termCount("follow_up")).toBe(1)
  })

  it("wi_ux2_11 the imported set line names What we want and Must never break with their ⓘ, and a YAML file", async () => {
    await render()
    expect(words(q("g1e-plan-imported"))).toContain("one per kind: What we want or Must never break · a YAML file")
    expect(termCount("what_we_want")).toBe(1)
    expect(termCount("must_never_break")).toBe(1)
  })

  it("wi_ux2_11 the Rubric line says it's checked on every answer by an AI judge, with its ⓘ", async () => {
    await render()
    expect(words(q("g1e-plan-rubric"))).toContain("Rubric (optional)")
    expect(words(q("g1e-plan-rubric"))).toContain("checked on every answer by an AI judge")
    expect(termCount("rubric")).toBe(1)
  })
})

describe("wi_ux2_11 Plan, mock parity: the estimate (AC-WI-UX2-11.31)", () => {
  it("wi_ux2_11 one line: questions, repeats, generating and run time, and the price or no price yet, with no phase names", async () => {
    await render()
    const line = words(q("g1e-plan-estimate-line"))
    expect(line).toBe("7 questions · 2 repeats · generating no time yet · each run no time yet · no price yet")
    expect(line).not.toMatch(/Planning|Phrasing|Corroboration|Round trip|Repair|Rubric/)
  })

  it("wi_ux2_11 How we estimated this opens the model calls as about N, at most M, in plain words", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ rubric_items: ["State the fiscal period"] })))
    await render()
    const how = words(q("g1e-plan-estimate-how"))
    expect(how).toMatch(/Generating makes about \d+ model calls, at most \d+ if every question needs a repair:/)
    expect(how).toContain("write the questions (30)")
    expect(how).toContain("double-check the answers (4)")
    expect(how).toContain("recreate the answers from the questions (30)")
    expect(how).toContain("judge question quality (30)")
    expect(how).toMatch(/repair any that fail \(up to \d+\)/)
    expect(how).toContain("Each run: 28 asks of Genie · 7 questions · 2 repeats · base plus 1 persona · 28 rubric model calls.")
    expect(how).not.toContain("×")
  })
})

describe("wi_ux2_11 Plan, mock parity: one action (AC-WI-UX2-11.32)", () => {
  it("wi_ux2_11 no Save plan button; Generate questions saves the edited plan and starts it, once, as plan v2", async () => {
    await render()
    expect(q("g1e-plan-save")).toBeNull()
    expect(q("g1e-plan-continue")).toBeNull()
    await typeInto(MV.count, "5")
    expect(words(q("g1e-plan-generate-label"))).toBe("Saves as plan v2, checks the estimate and starts if within limits.")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledWith(SCOPE_ID, 2)
    expect(api.saveGenieOneEvalScopePlan.mock.invocationCallOrder[0]).toBeLessThan(api.startGenieOneEvalGenerate.mock.invocationCallOrder[0])
  })

  it("wi_ux2_11 a save that fails starts nothing and its error still shows", async () => {
    api.saveGenieOneEvalScopePlan.mockRejectedValue(new ApiError("boom", 500, null, { detail: SECRET_DETAIL }))
    await render()
    await typeInto(MV.count, "5")
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    expect(q("g1e-plan-save-error")).not.toBeNull()
  })

  // Was vacuous: READINESS_EXAMPLE carries no scope_check, so the panel never rendered either way. AC-WI-UX2-11.32 (no
  // badge here) contradicts AC-WI-M3G-25.5 (the verdict beside Generate); the panel stays until a decides.
  it.todo("wi_ux2_11 no Scope check badge on this step (pending the human's decision: AC-WI-UX2-11.32 vs AC-WI-M3G-25.5)")
})

describe("wi_ux2_11 Plan, mock parity: the states (AC-WI-UX2-11.33)", () => {
  it("wi_ux2_11 a plan over the scope's cap shows the cap banner and Generate stays off", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ cells: [{ ...PLAN_CELLS[0], target_count: 575 }] })))
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built({ ...estimate(575, 1, 0), over_cap: true }))
    await render()
    expect(q("g1e-plan-over-cap")!.getAttribute("role")).toBe("alert")
    expect(words(q("g1e-plan-over-cap")!.querySelector("p"))).toBe("This plan is over the scope's cost cap: 2300 asks of 2000, 184 model calls of 5000")
    expect(words(q("g1e-plan-over-cap"))).toContain("Lower some counts, or raise the cap in Settings.")
    expect((q("g1e-plan-generate") as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_ux2_11 an asset whose details can't be read says so by name, with Resolve the scope again", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValue(new ApiError("refused", 409, null, { detail: SECRET_DETAIL, code: "semantics_missing", asset: "main.demo.orders" }))
    await render(READINESS_EXAMPLE, RESOLUTION)
    expect(words(q("g1e-plan-semantics-missing-text"))).toBe("Couldn't read orders's measures and dimensions.")
    expect(words(q("g1e-plan-semantics-missing-resolve"))).toBe("Resolve the scope again")
    expect(q("g1e-plan-generate")).toBeNull()
  })
})

describe("wi_ux2_11 Plan, mock parity: every ⓘ term once, from the one glossary (AC-WI-UX2-11.38)", () => {
  it("wi_ux2_11 each term the mock marks shows its ⓘ once on the screen", async () => {
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({
      cells: [
        ...plan().cells,
        cell("c-oos", { route_type: "out_of_scope", target_count: 1 }),
        cell("c-amb", { route_type: "ambiguous", target_count: 1 }),
        cell("c-fu", { route_type: "follow_up", target_count: 1 }),
      ],
    })))
    await render()
    // The Ground truth column uses the shared level explanation, not a separate ⓘ for each marker.
    for (const key of ["ground_truth", "answer_key", "certified_or_defined", "out_of_scope", "ambiguous", "follow_up", "what_we_want", "must_never_break", "rubric", "repeats"]) {
      expect(termCount(key), key).toBe(1)
    }
  })
})


/** The review's fix round: every edit path is one "plan changed" step. */
describe("wi_ux2_11 Plan: an edit while generation waits, and Undo, stay honest (AC-WI-UX2-11.29, 11.32)", () => {
  const applyBrief = async () => {
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built(plan({
        plan_version: null, source: "brief", brief,
        cells: plan().cells.map((c) => (c.cell_id === MV_CELL ? { ...c, target_count: c.target_count + 2 } : c)),
      })))
    await typeInto("g1e-plan-brief-input", "more comparisons")
    await click("g1e-plan-brief-submit")
  }

  it("wi_ux2_11 an edit while the chained start waits for its estimate cancels the start: Generate is free again, nothing started", async () => {
    await render()
    let release: (() => void) | null = null
    api.getGenieOneEvalScopeEstimate.mockImplementation((_id: string, planVersion: number) => new Promise((resolve) => {
      release = () => resolve(built(estimate(8, planVersion, 0)))
    }))
    await typeInto(MV.count, "5")
    await click("g1e-plan-generate")
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(q("g1e-plan-generate")!.textContent).toBe("Updating estimate…")
    expect(q("g1e-plan-generate")!.getAttribute("aria-busy")).toBe("true")
    expect(q("g1e-plan-estimate-loading")!.closest("details")).toBeNull()
    await typeInto(MV.count, "6")
    expect(words(q("g1e-plan-actions"))).toContain("Generation won’t start automatically.")
    await act(async () => release?.())
    await flush()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
    const button = q("g1e-plan-generate") as HTMLButtonElement
    expect([button.textContent, button.disabled]).toEqual(["Generate questions", false])
  })

  it("wi_ux2_11 a rubric edit after Apply ends Undo: Undo can't drop the rule and leave the plan reading saved", async () => {
    await render()
    await applyBrief()
    expect(q("g1e-plan-undo")).not.toBeNull()
    await typeInto("g1e-plan-rubric-input", "must state the fiscal period")
    await click("g1e-plan-rubric-add")
    expect(q("g1e-plan-undo")).toBeNull()
    await click("g1e-plan-generate")
    const sent = api.saveGenieOneEvalScopePlan.mock.calls[0][1] as { rubric_items: string[] }
    expect(sent.rubric_items).toEqual(["must state the fiscal period"])
  })

  it("wi_ux2_11 a plan saved as applied records the description as its brief", async () => {
    await render()
    await applyBrief()
    await click("g1e-plan-generate")
    const sent = api.saveGenieOneEvalScopePlan.mock.calls[0][1] as { source: string; brief: string | null }
    expect([sent.source, sent.brief]).toEqual(["brief", "more comparisons"])
  })
})

