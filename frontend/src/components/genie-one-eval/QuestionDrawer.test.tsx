// @vitest-environment jsdom
import { act, useEffect, useState } from "react"
import type { EvalQuestionsRoute } from "@/lib/navigation"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { CheckOutcomeValue, CheckScore, ObservationView, PathEvent, QuestionDetail } from "@/types"
import { AI_GATEWAY_GRANT, AI_GATEWAY_REASON, CONFIG_EXAMPLE, M2_QUESTIONS, QUESTION_DETAIL_EXAMPLE, RUN_ID, questionDetail, runDetail, settleLazyTabs } from "./fixtures"
import type { GrantLinks } from "./QuestionTable"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { QuestionDrawer } from "./QuestionDrawer"
import { RunScreen } from "./v2/run/RunScreen"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  // SqlCodeBlock's useTheme reads localStorage and matchMedia (as MvAcceptFlow.confirm.test.tsx stubs them).
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: QUESTION_DETAIL_EXAMPLE })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const texts = (testId: string) => qa(testId).map((e) => e.textContent)
const click = (el: Element | null) => act(async () => (el as HTMLElement).click())
async function key(target: Element, k: string, shiftKey = false) {
  await act(async () => { target.dispatchEvent(new KeyboardEvent("keydown", { key: k, shiftKey, bubbles: true })) })
}

async function renderDrawer(
  detail: QuestionDetail | null = QUESTION_DETAIL_EXAMPLE,
  props: { onClose?: () => void; onForbidden?: () => void } & GrantLinks = {},
) {
  if (detail) api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: detail })
  const onClose = props.onClose ?? vi.fn()
  const onForbidden = props.onForbidden ?? vi.fn()
  await act(async () => root.render(
    <QuestionDrawer runId={RUN_ID} questionId="q-net-revenue-last-q" onClose={onClose} onForbidden={onForbidden} grants={props.grants} onOpenGrant={props.onOpenGrant} />,
  ))
  return { onClose, onForbidden }
}

const repeat = (overrides: Partial<ObservationView>): ObservationView => ({ ...QUESTION_DETAIL_EXAMPLE.repeats[0], ...overrides })
const score = (overrides: Partial<CheckScore>): CheckScore => ({
  check_id: "rows_match", repeat: 1, outcome: "pass", reason: null, grader_kind: "exact", grader_ref: null, probability: null, evidence: null, trace_id: null,
  ...overrides,
})

describe("wi_m2_22 Question drawer (WI-M2-22)", () => {
  it("wi_m2_22 shows the diagnosis (layer, sublayer, label), its reason, and the path as observed with its missing source (AC-WI-M2-22.1)", async () => {
    await renderDrawer()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(RUN_ID, "q-net-revenue-last-q")
    expect(q("g1e-drawer-title")?.textContent).toBe("What was net revenue last quarter?")
    expect(q("g1e-drawer-layer")?.textContent).toBe("Context · Pages")
    expect(q("g1e-drawer-category")?.textContent).toBe("Conflicting definitions")
    expect(q("g1e-drawer-label")?.textContent).toBe("Likely")
    expect(q("g1e-drawer-provisional")?.textContent).toBe("provisional")
    expect(q("g1e-drawer-reason")?.textContent).toBe(QUESTION_DETAIL_EXAMPLE.diagnosis!.reason)
    expect(q("g1e-drawer-path-title")?.textContent).toBe("Path, as observed")
    expect(qa("g1e-drawer-event").map((e) => e.getAttribute("data-kind"))).toEqual(["step", "handoff", "sql_table", "citation", "answer"])
    expect(qa("g1e-drawer-missing").map((e) => e.textContent)).toEqual(["-missingmv_revenueexpected, not cited"])
    expect(host.textContent).not.toMatch(/reasoning|thought process/i)
  })

  it("wi_m2_22 path events show in seq order, whatever order they arrive in (AC-WI-M2-22.1)", async () => {
    const path = [...QUESTION_DETAIL_EXAMPLE.repeats[0].path].reverse()
    await renderDrawer(questionDetail({ repeats: [repeat({ path })] }))
    expect(qa("g1e-drawer-event").map((e) => e.getAttribute("data-kind"))).toEqual(["step", "handoff", "sql_table", "citation", "answer"])
  })

  it("wi_m2_22 a toggle per repeat switches the timeline, aria-pressed on the selected one (AC-WI-M2-22.1)", async () => {
    const second = repeat({ repeat: 2, path: [{ seq: 1, kind: "answer", ref: null, label: "About $4M", at: null }], missing: [], scores: [] })
    await renderDrawer(questionDetail({ repeats: [QUESTION_DETAIL_EXAMPLE.repeats[0], second] }))
    expect(texts("g1e-drawer-repeat-1").concat(texts("g1e-drawer-repeat-2"))).toEqual(["Repeat 1", "Repeat 2"])
    expect(q("g1e-drawer-repeat-1")?.getAttribute("aria-pressed")).toBe("true")
    expect(q("g1e-drawer-repeat-2")?.getAttribute("aria-pressed")).toBe("false")
    await click(q("g1e-drawer-repeat-2"))
    expect(q("g1e-drawer-repeat-2")?.getAttribute("aria-pressed")).toBe("true")
    expect(q("g1e-drawer-timeline")?.getAttribute("data-repeat")).toBe("2")
    expect(qa("g1e-drawer-event").map((e) => e.textContent)).toEqual(["1AnsweredAbout $4M"])
    expect(q("g1e-drawer-missing")).toBeNull()
  })

  it("wi_m2_22 Likely only when an exact check placed the diagnosis; AI and unsupported claims are Possible (design §6.5)", async () => {
    const base = QUESTION_DETAIL_EXAMPLE.diagnosis!
    await renderDrawer(questionDetail({ diagnosis: { ...base, confidence: "ai" } }))
    expect(q("g1e-drawer-label")?.textContent).toBe("Possible")
    await renderDrawer(questionDetail({ diagnosis: { ...base, category: "unsupported_claim", category_label: "Unsupported claim", confidence: "exact" } }))
    expect(q("g1e-drawer-label")?.textContent).toBe("Possible")
  })

  it("wi_m2_22 an errored repeat shows Repeat errored and every one of its checks not evaluable (AC-WI-M2-22.2)", async () => {
    const errored = repeat({
      repeat: 2, status: "error", error: { code: "timeout", message: "Timed out", retryable: true }, path: [], missing: [], final_answer: null, deep_link: null,
      scores: [score({ repeat: 2, outcome: "pass" }), score({ repeat: 2, check_id: "citation_match", outcome: "fail" })],
    })
    await renderDrawer(questionDetail({ repeats: [QUESTION_DETAIL_EXAMPLE.repeats[0], errored] }))
    await click(q("g1e-drawer-repeat-2"))
    expect(q("g1e-drawer-timeline-errored")?.textContent).toContain("Repeat errored")
    const checks = qa("g1e-drawer-repeat-check")
    expect(checks.map((c) => c.getAttribute("data-check-id"))).toEqual(["rows_match", "citation_match"])
    expect(checks.map((c) => c.querySelector("[data-testid='g1e-outcome']")?.textContent)).toEqual(["not evaluable", "not evaluable"])
    expect(texts("g1e-drawer-repeat-check-reason")).toEqual(["The repeat errored before the check could run", "The repeat errored before the check could run"])
  })

  it("wi_m2_22 an errored repeat with no scores lists the question's checks, not evaluable (AC-WI-M2-22.2)", async () => {
    const errored = repeat({ status: "failed", path: [], missing: [], scores: [] })
    await renderDrawer(questionDetail({ repeats: [errored] }))
    expect(qa("g1e-drawer-repeat-check").map((c) => c.querySelector("[data-testid='g1e-outcome']")?.textContent))
      .toEqual(["not evaluable", "not evaluable", "not evaluable"])
  })

  it("wi_m2_22 focus starts on Close and Tab wraps inside the drawer both ways (AC-WI-M2-22.2)", async () => {
    await renderDrawer()
    const drawer = q("g1e-drawer")!
    const focusable = [...drawer.querySelectorAll<HTMLElement>("a[href], button:not([disabled])")]
    const first = focusable[0]
    const last = focusable[focusable.length - 1]
    expect(document.activeElement).toBe(q("g1e-drawer-close"))
    expect(first).toBe(q("g1e-drawer-close"))
    await act(async () => last.focus())
    await key(last, "Tab")
    expect(document.activeElement).toBe(first)
    await key(first, "Tab", true)
    expect(document.activeElement).toBe(last)
    expect(drawer.getAttribute("role")).toBe("dialog")
    expect(drawer.getAttribute("aria-modal")).toBe("true")
  })

  it("wi_m2_22 Escape and the close button both close it (AC-WI-M2-22.2)", async () => {
    const { onClose } = await renderDrawer()
    await key(q("g1e-drawer-close")!, "Escape")
    expect(onClose).toHaveBeenCalledTimes(1)
    await click(q("g1e-drawer-close"))
    expect(onClose).toHaveBeenCalledTimes(2)
  })

  it("wi_m2_22 the deep link opens in a new tab with noopener noreferrer (ux-spec copy rules)", async () => {
    await renderDrawer()
    const link = q("g1e-drawer-deep-link") as HTMLAnchorElement
    expect(link.textContent).toBe("Open in Genie One (new tab)")
    expect(link.getAttribute("href")).toBe(QUESTION_DETAIL_EXAMPLE.repeats[0].deep_link)
    expect(link.getAttribute("target")).toBe("_blank")
    expect(link.getAttribute("rel")).toBe("noopener noreferrer")
  })

  it("wi_m2_22 while the question loads, a skeleton with timeline placeholders shows (ux-spec Question drawer, Loading)", async () => {
    api.getGenieOneEvalRunQuestion.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<QuestionDrawer runId={RUN_ID} questionId="q-07" onClose={vi.fn()} onForbidden={vi.fn()} />))
    expect(q("g1e-drawer")?.getAttribute("data-state")).toBe("loading")
    expect(q("g1e-drawer-loading")?.getAttribute("aria-busy")).toBe("true")
    expect(qa("g1e-drawer-loading-event")).toHaveLength(5)
  })

  it("wi_m2_22 a failed fetch shows the error card, and Try again fetches again (ux-spec Question drawer, Failed)", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Internal error", 500))
    await act(async () => root.render(<QuestionDrawer runId={RUN_ID} questionId="q-07" onClose={vi.fn()} onForbidden={vi.fn()} />))
    expect(q("g1e-drawer-error")?.textContent).toContain("Couldn't load this question.")
    expect(q("g1e-drawer-error")?.textContent).toContain("Internal error")
    await click(q("g1e-drawer-retry"))
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(2)
    expect(q("g1e-drawer-error")).toBeNull()
    expect(q("g1e-drawer-path-title")).not.toBeNull()
  })

  it("wi_m2_22 a 502 shows the shared Upstream state with a retry (openapi 1.1)", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Genie One didn't answer", 502))
    await act(async () => root.render(<QuestionDrawer runId={RUN_ID} questionId="q-07" onClose={vi.fn()} onForbidden={vi.fn()} />))
    expect(q("g1e-drawer-upstream-detail")?.textContent).toBe("Genie One didn't answer")
    expect(q("g1e-drawer-error")).toBeNull()
    await click(q("g1e-drawer-upstream-retry"))
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(2)
  })

  it("wi_m2_22 a 501 says question details aren't in this version yet", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValueOnce({ built: false, detail: "Not built yet" })
    await act(async () => root.render(<QuestionDrawer runId={RUN_ID} questionId="q-07" onClose={vi.fn()} onForbidden={vi.fn()} />))
    expect(q("g1e-drawer-not-built")?.textContent).toBe("Question details aren't in this version yet.")
  })

  it("wi_m2_22 a 403 shows the no-access page (ux-spec shared states)", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Forbidden", 403))
    const onForbidden = vi.fn()
    await act(async () => root.render(<QuestionDrawer runId={RUN_ID} questionId="q-07" onClose={vi.fn()} onForbidden={onForbidden} />))
    expect(onForbidden).toHaveBeenCalledTimes(1)
  })

  it("wi_m2_22 a question with no diagnosis says why: passed, not evaluable, or a miss no rule places (A-05)", async () => {
    await renderDrawer(questionDetail({ outcome: "pass", diagnosis: null }))
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe("This question passed, so it has no diagnosis.")
    expect(q("g1e-drawer-diagnosis")).toBeNull()
    await renderDrawer(questionDetail({ outcome: "not_evaluable", not_evaluable_reason: "no_reference_sql", diagnosis: null }))
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe("The question has no reference query")
    await renderDrawer(questionDetail({ outcome: "not_evaluable", not_evaluable_reason: null, diagnosis: null }))
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe("This question isn't evaluable, so it has no diagnosis.")
    await renderDrawer(questionDetail({ outcome: "fail", diagnosis: null }))
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe("No rule places this miss, so it has no diagnosis.")
  })
})

describe("wi_m3_08 Genie One's tool calls on the drawer's path (AC-WI-M3-08.6, F-110)", () => {
  // api 1.17 PathEvent: a tool_call's ref is <service>:<tool>, its label observed, its at null when untimed.
  const TOOL_PATH: PathEvent[] = [
    { seq: 1, kind: "step", ref: null, label: "Searching", at: "2026-10-30T10:01:05Z" },
    { seq: 2, kind: "tool_call", ref: "crm.sales:lookup_account", label: "observed", at: "2026-10-30T10:01:10Z" },
    { seq: 3, kind: "citation", ref: "page:p1", label: "Revenue Page", at: "2026-10-30T10:01:20Z" },
    { seq: 4, kind: "answer", ref: null, label: "Answered", at: "2026-10-30T10:01:30Z" },
    { seq: 5, kind: "tool_call", ref: "crm.sales:list_owners", label: "observed", at: null },
  ]
  const withPath = (path: PathEvent[]) => questionDetail({ repeats: [repeat({ path, missing: [] })] })
  const events = () => qa("g1e-drawer-event")
  const toolRows = () => events().filter((e) => e.getAttribute("data-kind") === "tool_call")
  const within = (row: Element, testId: string) => row.querySelector(`[data-testid="${testId}"]`)
  const time = (at: string) => new Date(at).toLocaleTimeString()

  it("wi_m3_08 tool_call events keep the path's order, none dropped, under the unchanged title", async () => {
    await renderDrawer(withPath([TOOL_PATH[3], TOOL_PATH[1], TOOL_PATH[4], TOOL_PATH[0], TOOL_PATH[2]]))
    expect(q("g1e-drawer-path-title")?.textContent).toBe("Path, as observed")
    expect(events().map((e) => e.getAttribute("data-kind"))).toEqual(["step", "tool_call", "citation", "answer", "tool_call"])
    expect(events().map((e) => e.firstElementChild?.textContent)).toEqual(["1", "2", "3", "4", "5"])
    expect(host.textContent).not.toMatch(/reasoning|thought process/i)
  })

  it("wi_m3_08 each reads Tool call, then the service and tool from its ref, then a muted observed", async () => {
    await renderDrawer(withPath(TOOL_PATH))
    const [timed, untimed] = toolRows()
    expect(toolRows().map((row) => row.children[1]?.textContent)).toEqual(["Tool call", "Tool call"])
    expect(within(timed, "g1e-drawer-tool-service")?.textContent).toBe("crm.sales")
    expect(within(timed, "g1e-drawer-tool-name")?.textContent).toBe("lookup_account")
    expect(within(untimed, "g1e-drawer-tool-name")?.textContent).toBe("list_owners")
    expect(within(timed, "g1e-drawer-tool-call")?.textContent).toBe("crm.sales: lookup_account observed")
    const observed = within(timed, "g1e-drawer-tool-observed")
    expect(observed?.textContent).toBe("observed")
    expect(observed?.className).toContain("text-muted")
    expect(timed.textContent).toBe(`2Tool callcrm.sales: lookup_account observed${time("2026-10-30T10:01:10Z")}`)
  })

  it("wi_m3_08 the ref splits at its first colon only", async () => {
    await renderDrawer(withPath([{ seq: 1, kind: "tool_call", ref: "system.ai.slack:ns:read_thread", label: "observed", at: null }]))
    expect(toolRows()).toHaveLength(1)
    const [row] = toolRows()
    expect(within(row, "g1e-drawer-tool-service")?.textContent).toBe("system.ai.slack")
    expect(within(row, "g1e-drawer-tool-name")?.textContent).toBe("ns:read_thread")
  })

  it("wi_m3_08 an untimed tool call shows no time; a timed one shows its time", async () => {
    await renderDrawer(withPath(TOOL_PATH))
    expect(toolRows()).toHaveLength(2)
    const [timed, untimed] = toolRows()
    expect(timed.lastElementChild?.textContent).toBe(time("2026-10-30T10:01:10Z"))
    expect(untimed.lastElementChild?.getAttribute("data-testid")).toBe("g1e-drawer-tool-call")
    expect(untimed.textContent).toBe("5Tool callcrm.sales: list_owners observed")
  })

  it.each<[string, string | null, string]>([
    ["no colon", "lookup_account", "lookup_account observed"],
    ["an empty service", ":lookup_account", ":lookup_account observed"],
    ["an empty tool", "crm.sales:", "crm.sales: observed"],
    ["null", null, " observed"],
  ])("wi_m3_08 a malformed ref (%s) doesn't crash: it shows whole, never parsed", async (_label, ref, expected) => {
    await renderDrawer(withPath([TOOL_PATH[0], { seq: 2, kind: "tool_call", ref, label: "observed", at: null }, TOOL_PATH[3]]))
    expect(events().map((e) => e.getAttribute("data-kind"))).toEqual(["step", "tool_call", "answer"])
    const [row] = toolRows()
    expect(row.children[1]?.textContent).toBe("Tool call")
    expect(within(row, "g1e-drawer-tool-call")?.textContent).toBe(expected)
    expect(within(row, "g1e-drawer-tool-service")).toBeNull()
    expect(within(row, "g1e-drawer-tool-name")).toBeNull()
    expect(within(row, "g1e-drawer-tool-ref")?.textContent ?? null).toBe(ref)
  })

  it("wi_m3_08 markup in a ref is shown as text, never rendered as HTML", async () => {
    const ref = `<img src=x onerror="alert(1)">:<b>tool</b>`
    await renderDrawer(withPath([{ seq: 1, kind: "tool_call", ref, label: "<i>observed</i>", at: null }]))
    expect(toolRows()).toHaveLength(1)
    const [row] = toolRows()
    expect(row.querySelector("img, b, i")).toBeNull()
    expect(within(row, "g1e-drawer-tool-service")?.textContent).toBe(`<img src=x onerror="alert(1)">`)
    expect(within(row, "g1e-drawer-tool-name")?.textContent).toBe("<b>tool</b>")
  })

  it("wi_m3_08 a path with no tool_call is unchanged: the same rows, kinds, labels and times, and no tool-call text", async () => {
    await renderDrawer()
    const path = QUESTION_DETAIL_EXAMPLE.repeats[0].path
    const LABELS: Record<string, string> = { step: "Step", handoff: "Handed off", sql_table: "Read", citation: "Cited", answer: "Answered" }
    expect(q("g1e-drawer-path-title")?.textContent).toBe("Path, as observed")
    expect(texts("g1e-drawer-event")).toEqual(path.map((e) => `${e.seq}${LABELS[e.kind]}${e.label}${time(e.at!)}`))
    expect(events().map((e) => e.children.length)).toEqual(path.map(() => 4))
    expect(q("g1e-drawer-tool-call")).toBeNull()
    expect(host.textContent).not.toContain("Tool call")
    expect(host.textContent).not.toContain("observed ")
  })
})

describe("wi_m1_15 the shown-complete not-evaluable codes in the drawer (design §6.4)", () => {
  const SHOWN_COMPLETE: [string, string, string][] = [
    ["rows_match", "handoff_unread", "The answer cites a Genie Agent, but no completed hand-off has been read, so the agent's rows are unknown"],
    ["rows_match", "handoff_result_incomplete", "The Genie Agent's query is known, but its result isn't shown to be complete"],
    ["consistency", "repeat_not_completed", "A repeat didn't finish, so there's no full answer to compare"],
    ["consistency", "no_answer_evidence", "A repeat has no headline value, so agreement can't be shown"],
    ["freshness", "page_time_unknown", "A cited or expected Page has no recorded change, so its update time is unknown"],
    ["rows_match", "result_set_incomplete", "Genie One's query results aren't shown to be complete, so the rows can't be checked"],
  ]

  for (const [checkId, reason, text] of SHOWN_COMPLETE) {
    it(`wi_m1_15 ${checkId} reason ${reason} reads its plain words in the drawer's rows, never the code`, async () => {
      await renderDrawer(questionDetail({
        checks: [{ check_id: checkId, outcome: "not_evaluable", reason }],
        repeats: [repeat({ scores: [score({ check_id: checkId, outcome: "not_evaluable", reason })] })],
      }))
      expect(texts("g1e-drawer-check-reason")).toEqual([text])
      expect(texts("g1e-drawer-repeat-check-reason")).toEqual([text])
      expect(host.textContent).not.toContain(reason)
    })
  }
})

describe("wi_m2_22 the facts check and Correctness in the drawer (AC-WI-M2-22.6)", () => {
  const FACTS: Record<string, string> = {
    expected_value_missing: "The answer doesn't state a value the expected facts name.",
    values_found: "Every expected value appears in the answer. That alone doesn't show the facts are right, so the Correctness judge decides.",
    no_expected_values: "The expected facts name no number or quoted text to look for, so the answer isn't checked against them.",
    no_expected_facts: "The question has no expected facts to check against.",
  }

  for (const [reason, text] of Object.entries(FACTS)) {
    it(`wi_m2_22 facts reason ${reason} reads its ux-spec text in the drawer's rows, never the code`, async () => {
      const outcome = reason === "expected_value_missing" ? "fail" : "not_evaluable"
      await renderDrawer(questionDetail({
        checks: [{ check_id: "facts_match", outcome, reason }],
        repeats: [repeat({ scores: [score({ check_id: "facts_match", outcome, reason })] })],
      }))
      expect(texts("g1e-drawer-check-reason")).toEqual([text])
      expect(texts("g1e-drawer-repeat-check-reason")).toEqual([text])
      expect(host.textContent).not.toContain(reason)
    })
  }

  it("wi_m2_22 expected_value_missing lists the missing values from the score's evidence (A-06)", async () => {
    await renderDrawer(questionDetail({
      repeats: [repeat({ scores: [score({ check_id: "facts_match", outcome: "fail", reason: "expected_value_missing", evidence: { missing_values: ["3.9M", "Q3"], facts: ["Net revenue was 3.9M in Q3"] } })] })],
    }))
    expect(q("g1e-drawer-missing-values")?.textContent).toBe("Missing values: 3.9M, Q3")
  })

  it("wi_m2_22 evidence without a list of strings lists no missing values (A-06)", async () => {
    await renderDrawer(questionDetail({
      repeats: [repeat({ scores: [score({ check_id: "facts_match", outcome: "fail", reason: "expected_value_missing", evidence: { missing_values: "3.9M" } })] })],
    }))
    expect(q("g1e-drawer-missing-values")).toBeNull()
  })

  // What the engine writes for `correctness` (scorers/facts.py `correctness`, scorers/ai.py
  // `ai_score`): JUDGE-1, the verdict as the outcome (and in the evidence), or not evaluable with a reason
  // when the facts check skips the grader, no endpoint is set, or the grader errors.
  const CORRECTNESS = {
    graded: { outcome: "pass", reason: null, facts: "values_found", evidence: { verdict: "pass", rationale: "States $3.9M.", prompt: "correctness@1", prompt_hash: "ab12" } },
    no_expected_facts: { outcome: "not_evaluable", reason: "no_expected_facts", facts: "no_expected_facts", evidence: null },
    expected_value_missing: { outcome: "not_evaluable", reason: "expected_value_missing", facts: "expected_value_missing", evidence: null },
    no_llm_endpoint: { outcome: "not_evaluable", reason: "no_llm_endpoint", facts: "values_found", evidence: {} },
    grader_error: { outcome: "not_evaluable", reason: "grader_error", facts: "no_expected_values", evidence: { error: "endpoint returned 503", prompt: "correctness@1" } },
  } as const

  function correctnessDetail(state: keyof typeof CORRECTNESS): QuestionDetail {
    const c = CORRECTNESS[state]
    const factsOutcome = c.facts === "expected_value_missing" ? "fail" : "not_evaluable"
    return questionDetail({
      checks: [
        { check_id: "facts_match", outcome: factsOutcome, reason: c.facts },
        { check_id: "correctness", outcome: c.outcome, reason: c.reason },
      ],
      repeats: [repeat({ scores: [
        score({ check_id: "facts_match", outcome: factsOutcome, reason: c.facts }),
        score({ check_id: "correctness", outcome: c.outcome, reason: c.reason, grader_kind: "ai", grader_ref: "correctness@1", evidence: c.evidence ? { ...c.evidence } : null }),
      ] })],
    })
  }
  const correctnessRow = (testId: string) => qa(testId).find((c) => c.getAttribute("data-check-id") === "correctness")!

  it("judge1 a graded Correctness check reads its verdict, as stored", async () => {
    await renderDrawer(correctnessDetail("graded"))
    for (const testId of ["g1e-drawer-check", "g1e-drawer-repeat-check"]) {
      expect(correctnessRow(testId).querySelector("[data-testid='g1e-outcome']")?.textContent).toBe("pass")
    }
  })

  const SKIPPED: [keyof typeof CORRECTNESS, string][] = [
    ["no_expected_facts", "The question has no expected facts to check against."],
    ["expected_value_missing", "The answer doesn't state a value the expected facts name."],
    ["no_llm_endpoint", "No AI grader is set up for this run, so this check didn't run"],
    ["grader_error", "The AI grader didn't give a usable answer, so this check didn't run"],
  ]
  for (const [state, text] of SKIPPED) {
    it(`wi_m2_22 a Correctness check not run (${state}) reads not evaluable with its reason, never uncalibrated (review slice-004 r1)`, async () => {
      await renderDrawer(correctnessDetail(state))
      for (const testId of ["g1e-drawer-check", "g1e-drawer-repeat-check"]) {
        const row = correctnessRow(testId)
        expect(row.querySelector("[data-testid='g1e-outcome']")?.textContent).toBe("not evaluable")
        expect(row.querySelector(`[data-testid='${testId}-reason']`)?.textContent).toBe(text)
        expect(row.textContent).not.toContain("uncalibrated")
      }
    })
  }

  it("wi_m2_22 an errored repeat keeps a stored not-evaluable reason, and turns anything else into repeat_error", async () => {
    const errored = repeat({
      status: "error", error: { code: "timeout", message: "Timed out", retryable: true }, path: [], missing: [],
      scores: [score({ check_id: "correctness", outcome: "not_evaluable", reason: "repeat_error" }), score({ check_id: "facts_match", outcome: "not_evaluable", reason: "no_expected_facts" }), score({ outcome: "pass" })],
    })
    await renderDrawer(questionDetail({ repeats: [errored] }))
    expect(texts("g1e-drawer-repeat-check-reason")).toEqual([
      "The repeat errored before the check could run",
      "The question has no expected facts to check against.",
      "The repeat errored before the check could run",
    ])
    expect(qa("g1e-drawer-repeat-check").map((c) => c.querySelector("[data-testid='g1e-outcome']")?.textContent))
      .toEqual(["not evaluable", "not evaluable", "not evaluable"])
  })

  it("wi_m2_22 the contract example's Correctness check shows when it ran", async () => {
    await renderDrawer()
    expect(qa("g1e-drawer-check").map((c) => c.textContent)).toEqual(["Answerpass", "Sourcesfail", "Correctnesspass"])
  })
})

describe("wi_m2_22 every stored outcome is kept in combined and completed-repeat rows (review slice-004 r2 P2)", () => {
  // One score per outcome, as the engine writes it on a completed repeat: scorers/exact.py
  // (pass), scorers/sources.py (fail), scorers/facts.py (not evaluable, values_found) and
  // scorers/ai.py (JUDGE-1: the verdict as the outcome, and in the evidence).
  const STORED: { outcome: CheckOutcomeValue; label: string; score: Partial<CheckScore> }[] = [
    { outcome: "pass", label: "pass", score: { check_id: "rows_match", grader_ref: "exact@1", evidence: { match: "exact", item_id: "stmt-1", columns: { revenue: "revenue" } } } },
    { outcome: "fail", label: "fail", score: { check_id: "sources_match", reason: "expected_source_not_cited", grader_ref: "sources@1", evidence: { cited: [["table_or_metric_view", "main.fin.orders"]], expected: [["table_or_metric_view", "main.fin.mv_revenue"]] } } },
    { outcome: "not_evaluable", label: "not evaluable", score: { check_id: "facts_match", reason: "values_found", grader_ref: "facts@1", evidence: { facts: ["Net revenue was 3.9M in Q3"] } } },
    { outcome: "fail", label: "fail", score: { check_id: "correctness", grader_kind: "ai", grader_ref: "correctness@1", evidence: { verdict: "fail", rationale: "States $4.1M.", prompt: "correctness@1", prompt_hash: "ab12" } } },
  ]
  const stored = (s: (typeof STORED)[number]) => score({ outcome: s.outcome, reason: null, ...s.score })
  const outcomes = (testId: string) => Object.fromEntries(qa(testId).map((c) => [c.getAttribute("data-check-id"), c.querySelector("[data-testid='g1e-outcome']")?.textContent]))

  for (const s of STORED) {
    it(`wi_m2_22 a stored ${s.outcome} on ${s.score.check_id} reads ${s.label} in both row types`, async () => {
      const row = stored(s)
      await renderDrawer(questionDetail({
        checks: [{ check_id: row.check_id, outcome: row.outcome, reason: row.reason }],
        repeats: [repeat({ status: "completed", scores: [row] })],
      }))
      expect(outcomes("g1e-drawer-check")).toEqual({ [row.check_id]: s.label })
      expect(outcomes("g1e-drawer-repeat-check")).toEqual({ [row.check_id]: s.label })
    })
  }

  it("wi_m2_22 every stored outcome on one completed repeat stays as stored, none overriding another", async () => {
    const rows = STORED.map(stored)
    await renderDrawer(questionDetail({
      outcome: "fail",
      checks: rows.map((r) => ({ check_id: r.check_id, outcome: r.outcome, reason: r.reason })),
      repeats: [repeat({ status: "completed", scores: rows })],
    }))
    const expected = Object.fromEntries(STORED.map((s) => [s.score.check_id, s.label]))
    expect(outcomes("g1e-drawer-check")).toEqual(expected)
    expect(outcomes("g1e-drawer-repeat-check")).toEqual(expected)
  })
})

describe("wi_m2_22 missing-grant reasons in the drawer (ux-spec copy rules)", () => {
  const GRANTS = [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT]
  const TEXT = "Not evaluable: no access to system.ai_gateway.usage"
  const noAccess = (): QuestionDetail => questionDetail({
    outcome: "not_evaluable",
    not_evaluable_reason: AI_GATEWAY_REASON,
    diagnosis: null,
    checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: AI_GATEWAY_REASON }],
    repeats: [repeat({ status: "completed", scores: [score({ outcome: "not_evaluable", reason: AI_GATEWAY_REASON })] })],
  })

  it("wi_m2_22 a no_access:<grant id> reads Not evaluable: no access to <object>, the object as code, in every reason line", async () => {
    await renderDrawer(noAccess(), { grants: GRANTS, onOpenGrant: vi.fn() })
    expect(texts("g1e-drawer-check-reason")).toEqual([TEXT])
    expect(texts("g1e-drawer-repeat-check-reason")).toEqual([TEXT])
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe(TEXT)
    expect(qa("g1e-reason-grant").map((b) => b.querySelector("code")?.textContent)).toEqual(Array(3).fill("system.ai_gateway.usage"))
    expect(host.textContent).not.toContain(AI_GATEWAY_REASON)
  })

  it("wi_m2_22 the reason links to its grant's setup-checklist row", async () => {
    const onOpenGrant = vi.fn()
    await renderDrawer(noAccess(), { grants: GRANTS, onOpenGrant })
    const links = qa("g1e-reason-grant")
    expect(links.map((b) => b.tagName)).toEqual(["BUTTON", "BUTTON", "BUTTON"])
    for (const [i, link] of links.entries()) {
      await click(link)
      expect(onOpenGrant).toHaveBeenCalledTimes(i + 1)
      expect(onOpenGrant).toHaveBeenLastCalledWith(AI_GATEWAY_GRANT.id)
    }
  })

  it("wi_m2_22 an ID with no grant row shows as stored, with no link", async () => {
    await renderDrawer(noAccess(), { grants: [CONFIG_EXAMPLE.grants[0]], onOpenGrant: vi.fn() })
    expect(texts("g1e-drawer-check-reason")).toEqual([AI_GATEWAY_REASON])
    expect(texts("g1e-drawer-repeat-check-reason")).toEqual([AI_GATEWAY_REASON])
    expect(q("g1e-drawer-no-diagnosis")?.textContent).toBe(AI_GATEWAY_REASON)
    expect(q("g1e-reason-grant")).toBeNull()
    await renderDrawer(noAccess())
    expect(texts("g1e-drawer-check-reason")).toEqual([AI_GATEWAY_REASON])
    expect(q("g1e-reason-grant")).toBeNull()
  })
})

describe("wi_m2_22 the drawer from Run detail (AC-WI-M2-22.1, .2)", () => {
  // NIGHT-1: a row now opens its question's full view; the panel opens from a link (?q= without the page), so these
  // keep the panel's open, close and focus contract by routing RunScreen to it.
  let openPanel: (id: string) => void = () => {}
  function Routed({ register }: { register: (open: (id: string) => void) => void }) {
    const [route, setRoute] = useState<EvalQuestionsRoute>({})
    useEffect(() => { register((id) => setRoute({ question: id })) }, [register])
    return <RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={vi.fn()} questionsRoute={route} onQuestionsRouteChange={setRoute} />
  }
  const register = (open: (id: string) => void) => { openPanel = open }
  async function renderRun() {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, { status: "succeeded" }))
    await act(async () => root.render(<Routed register={register} />))
    await settleLazyTabs()
  }
  // Run detail opens the v2 panel in place of this drawer. The panel focuses its heading on open.
  const openButton = (id: string) => host.querySelector(`[data-question-id='${id}'] [data-testid='g1e-q-open']`) as HTMLButtonElement
  const nextFrame = () => act(async () => { await new Promise((r) => requestAnimationFrame(() => r(null))) })
  const open = async (id: string) => { await act(async () => openPanel(id)); await settleLazyTabs() }

  it("wi_m2_22 a question's panel opens; Escape closes it and focus returns to that row's button", async () => {
    await renderRun()
    await open("q-19")
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(RUN_ID, "q-19")
    expect(document.activeElement?.id).toBe("g1e-panel-title")
    await key(q("g1e-panel")!, "Escape")
    expect(q("g1e-panel")).toBeNull()
    await nextFrame()
    expect(document.activeElement).toBe(openButton("q-19"))
  })

  it("wi_m2_22 a failed panel leaves the table usable: close it and another question opens", async () => {
    await renderRun()
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Internal error", 500))
    await open("q-07")
    expect(q("g1e-panel-error")).not.toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(M2_QUESTIONS.length)
    await click(q("g1e-panel-close"))
    expect(q("g1e-panel")).toBeNull()
    await open("q-19")
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenLastCalledWith(RUN_ID, "q-19")
    expect(q("g1e-panel-route")).not.toBeNull()
  })
})

describe("wi_m2_32 expired links and earlier conversations in the drawer (AC-WI-M2-32.3, 32.4)", () => {
  const EXPIRED = "Genie One link expired: a later run cleared this identity's history."
  const CONVERSATION = {
    kind: "conversation" as const,
    ref: "00000000000000000000000000000017",
    label: "00000000000000000000000000000017",
    url: "https://workspace.example.com/one/chat/threads/00000000000000000000000000000017",
  }

  const UNKNOWN = "This link may have expired: the run records can't show whether a later run cleared this identity's history."
  const LINK = QUESTION_DETAIL_EXAMPLE.repeats[0].deep_link

  it("wi_m2_32 deep_links expired shows the expired text in place of Open in Genie One; answer, citations and checks stay", async () => {
    await renderDrawer(questionDetail({ deep_links: "expired", deep_links_expired: true }))
    expect(q("g1e-drawer-deep-link")).toBeNull()
    expect(q("g1e-drawer-deep-link-expired")?.textContent).toBe(EXPIRED)
    expect(host.textContent).not.toContain("Open in Genie One")
    expect(host.textContent).not.toContain(UNKNOWN)
    expect(q("g1e-drawer-answer")?.textContent).toBe("Net revenue last quarter was **$3.9M**.")
    expect(q("g1e-drawer-citations")?.textContent).toBe("Revenue")
    expect(qa("g1e-drawer-repeat-check")).toHaveLength(2)
  })

  it("wi_m2_32 deep_links live shows the link and neither note", async () => {
    await renderDrawer(questionDetail({ deep_links: "live", deep_links_expired: false }))
    expect((q("g1e-drawer-deep-link") as HTMLAnchorElement | null)?.href).toBe(LINK)
    expect(q("g1e-drawer-deep-link-expired")).toBeNull()
    expect(q("g1e-drawer-deep-link-unknown")).toBeNull()
  })

  for (const [label, detail] of [
    ["unknown", questionDetail({ deep_links: "unknown", deep_links_expired: false })],
    ["absent, with the deprecated deep_links_expired false (review r1: false isn't live)", questionDetail({ deep_links_expired: false })],
    ["absent", QUESTION_DETAIL_EXAMPLE],
  ] as const) {
    it(`wi_m2_32 deep_links ${label} keeps the link and adds the may-have-expired text`, async () => {
      await renderDrawer(detail)
      expect((q("g1e-drawer-deep-link") as HTMLAnchorElement | null)?.href).toBe(LINK)
      expect(q("g1e-drawer-deep-link-unknown")?.textContent).toBe(UNKNOWN)
      expect(q("g1e-drawer-deep-link-expired")).toBeNull()
    })
  }

  // Parity P1 2: Citations lists the citations that name a source. An earlier conversation is its own flag, not a source.
  it("wi_m2_32 a conversation citation is not listed as a source; the sources keep their label", async () => {
    await renderDrawer(questionDetail({ repeats: [repeat({ citations: [...QUESTION_DETAIL_EXAMPLE.repeats[0].citations, CONVERSATION] })] }))
    const items = [...(q("g1e-drawer-citations")?.querySelectorAll("li") ?? [])]
    expect(items.map((li) => [li.getAttribute("data-kind"), li.textContent])).toEqual([["page", "Revenue"]])
    expect(items[0].querySelector("a")?.href).toBe(QUESTION_DETAIL_EXAMPLE.repeats[0].citations[0].url)
  })

  it("EL-1 (lane Q22): a table cited off the workspace's host is no link, and a web source names its host, external", async () => {
    const off = { kind: "table_or_metric_view" as const, ref: "main.a.b", label: "orders", url: "https://lookalike.example.test/explore/data/main/a/b" }
    const web = { kind: "web" as const, ref: "https://docs.example.org/x", label: "The guide", url: "https://docs.example.org/x" }
    await renderDrawer(questionDetail({ repeats: [repeat({ citations: [off, web] })] }))
    const [table, page] = [...(q("g1e-drawer-citations")?.querySelectorAll("li") ?? [])]
    expect(table.querySelector("a")).toBeNull()
    expect(page.querySelector("a")?.getAttribute("href")).toBe(web.url)
    expect(page.querySelector('[data-testid="g1e-citation-external"]')?.textContent).toContain("docs.example.org")
  })

  it("wi_m2_32 Genie One's own steps are not listed as citations: a query result alone shows no Citations section", async () => {
    const steps = [{ kind: "query_result" as const, ref: "918374", label: "Query Result", url: "https://workspace.example.com/q" }]
    await renderDrawer(questionDetail({ repeats: [repeat({ citations: steps })] }))
    expect(q("g1e-drawer-citations")).toBeNull()
    expect(host.textContent).not.toContain("Query Result")
  })

  it("wi_m2_32 a failing earlier_conversation check reads Earlier conversation, fail, and the ux-spec text", async () => {
    await renderDrawer(questionDetail({
      repeats: [repeat({ scores: [score({ check_id: "earlier_conversation", outcome: "fail", reason: "earlier_conversation_cited" })] })],
    }))
    const row = q("g1e-drawer-repeat-check")
    expect(row?.getAttribute("data-check-id")).toBe("earlier_conversation")
    expect(row?.querySelector(".font-medium")?.textContent).toBe("Earlier conversation")
    expect(row?.querySelector("[data-testid='g1e-outcome']")?.textContent).toBe("fail")
    expect(texts("g1e-drawer-repeat-check-reason")).toEqual([
      "This answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it.",
    ])
    expect(host.textContent).not.toContain("earlier_conversation_cited")
  })
})
