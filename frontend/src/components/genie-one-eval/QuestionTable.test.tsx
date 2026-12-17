// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { DeepLinksState, QuestionResult } from "@/types"
import { AI_GATEWAY_GRANT, AI_GATEWAY_REASON, CONFIG_EXAMPLE, M2_QUESTIONS, RUN_DETAIL_EXAMPLE, m2Question } from "./fixtures"
import { QuestionTable, type QuestionFilter } from "./QuestionTable"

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

async function render(questions: QuestionResult[], filter: QuestionFilter | null = null, onClearFilter = vi.fn()) {
  await act(async () => root.render(<QuestionTable questions={questions} filter={filter} onClearFilter={onClearFilter} />))
  return onClearFilter
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const rowIds = () => [...host.querySelectorAll("[data-testid='g1e-questions-row']")].map((r) => r.getAttribute("data-question-id"))
const headers = () => [...host.querySelectorAll("thead th")].map((th) => th.textContent)
const click = (testId: string) => act(async () => (q(testId) as HTMLButtonElement).click())
async function type(value: string) {
  const input = q("g1e-questions-search") as HTMLInputElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value)
    input.dispatchEvent(new Event("input", { bubbles: true }))
  })
}

describe("wi_m2_14 Questions tab (WI-M2-14, AC-04, AC-05)", () => {
  it("wi_m2_14 an M2 run shows the Answer, Facts, Sources and Consistency columns", async () => {
    await render(M2_QUESTIONS)
    expect(headers()).toEqual(["Expand", "Question", "Outcome", "Answer", "Facts", "Sources", "Consistency", "Citations", "Genie One"])
  })

  it("wi_m2_14 an M1 run keeps only the columns its checks have", async () => {
    await render(RUN_DETAIL_EXAMPLE.questions)
    expect(headers()).toEqual(["Expand", "Question", "Outcome", "Answer", "Sources", "Citations", "Genie One"])
  })

  it("wi_m2_14 every outcome cell says exactly pass, fail, not evaluable or uncalibrated, as text (AC-WI-M2-14.4)", async () => {
    await render(M2_QUESTIONS)
    const labels = [...host.querySelectorAll("[data-testid='g1e-outcome']")].map((b) => b.textContent)
    expect(new Set(labels)).toEqual(new Set(["pass", "fail", "not evaluable"]))
    const q23 = host.querySelector("[data-question-id='q-23']")!
    expect([...q23.querySelectorAll("[data-testid='g1e-outcome']")].map((b) => b.textContent))
      .toEqual(["not evaluable", "not evaluable", "not evaluable", "pass", "pass"])
    expect(host.textContent).not.toMatch(/not_evaluable|n\/e|uncal\b/)
  })

  it("judge1 an outcome an older reply sends as uncalibrated reads not evaluable, never the word (api 1.195)", async () => {
    await render([m2Question("q-x", "not_evaluable", { consistency: "uncalibrated" })])
    expect([...host.querySelectorAll("[data-testid='g1e-outcome']")].map((b) => b.textContent)).toEqual(["not evaluable", "not evaluable"])
    expect(host.textContent).not.toContain("uncalibrated")
  })

  it("wi_m2_22 the facts check's four reasons read the ux-spec text in the table, never the code (AC-WI-M2-22.6)", async () => {
    const facts = (id: string, outcome: "fail" | "not_evaluable", reason: string): QuestionResult => ({
      ...m2Question(id, outcome, {}),
      checks: [{ check_id: "facts_match", outcome, reason }],
    })
    await render([
      facts("q-a", "fail", "expected_value_missing"),
      facts("q-b", "not_evaluable", "values_found"),
      facts("q-c", "not_evaluable", "no_expected_values"),
      facts("q-d", "not_evaluable", "no_expected_facts"),
    ])
    expect([...host.querySelectorAll("[data-testid='g1e-questions-reason-facts_match']")].map((p) => p.textContent)).toEqual([
      "The answer doesn't state a value the expected facts name.",
      "Every expected value appears in the answer. That alone doesn't show the facts are right, so the Correctness judge decides.",
      "The expected facts name no number or quoted text to look for, so the answer isn't checked against them.",
      "The question has no expected facts to check against.",
    ])
    expect(host.textContent).not.toMatch(/expected_value_missing|values_found|no_expected_values|no_expected_facts/)
  })

  it("wi_m2_22 a row's question opens the drawer through onOpen, passing its button (AC-WI-M2-22.1)", async () => {
    const onOpen = vi.fn()
    await act(async () => root.render(<QuestionTable questions={M2_QUESTIONS} onOpen={onOpen} />))
    const button = host.querySelector("[data-question-id='q-19'] [data-testid='g1e-questions-open']") as HTMLButtonElement
    expect(button.textContent).toBe("Top 5 regions by bookings?")
    await act(async () => button.click())
    expect(onOpen).toHaveBeenCalledWith("q-19", button)
  })

  it("wi_m2_22 without onOpen the question is plain text (an M1 run keeps its inline repeats)", async () => {
    await render(M2_QUESTIONS)
    expect(q("g1e-questions-open")).toBeNull()
    expect(q("g1e-questions-expand")).not.toBeNull()
  })

  it("wi_m2_14 Misses only keeps the failed questions (AC-05)", async () => {
    await render(M2_QUESTIONS)
    expect(rowIds()).toHaveLength(5)
    await click("g1e-questions-filter-misses")
    expect(rowIds()).toEqual(["q-07", "q-19", "q-net-revenue-last-q"])
    expect(q("g1e-questions-filter-misses")?.getAttribute("aria-pressed")).toBe("true")
    await click("g1e-questions-filter-all")
    expect(rowIds()).toHaveLength(5)
  })

  it("wi_m2_14 search matches question text or ID, ignoring case (AC-05)", async () => {
    await render(M2_QUESTIONS)
    await type("CHURN")
    expect(rowIds()).toEqual(["q-23", "q-churn-last-month"])
    await type("q-19")
    expect(rowIds()).toEqual(["q-19"])
  })

  it("wi_m2_14 a tile or layer filter shows exactly its questions, named, and filters combine (AC-WI-M2-14.3)", async () => {
    await render(M2_QUESTIONS, { label: "Answer accuracy", questionIds: ["q-07", "q-19"] })
    expect(rowIds()).toEqual(["q-07", "q-19"])
    expect(q("g1e-questions-filter-chip")?.textContent).toBe("Answer accuracy: 2 questions")
    await type("bookings")
    expect(rowIds()).toEqual(["q-19"])
  })

  it("wi_m2_14 nothing matching says so with Clear filters, which resets every filter (ux-spec Questions, Empty)", async () => {
    const onClearFilter = await render(M2_QUESTIONS, { label: "Agent", questionIds: ["q-23"] })
    await click("g1e-questions-filter-misses")
    expect(q("g1e-questions-no-match")?.textContent).toContain("No questions match this filter.")
    expect(q("g1e-questions")).toBeNull()
    await click("g1e-questions-no-match-clear")
    expect(onClearFilter).toHaveBeenCalledTimes(1)
    expect(q("g1e-questions-filter-misses")?.getAttribute("aria-pressed")).toBe("false")
    expect((q("g1e-questions-search") as HTMLInputElement).value).toBe("")
  })

  it("wi_m2_14 with no filter on there is no Clear filters button", async () => {
    await render(M2_QUESTIONS)
    expect(q("g1e-questions-clear")).toBeNull()
    await type("x")
    expect(q("g1e-questions-clear")).not.toBeNull()
  })
})

describe("wi_m2_22 missing-grant reasons in the Questions table (ux-spec copy rules)", () => {
  const GRANTS = [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT]
  const question = (): QuestionResult => ({
    ...m2Question("q-07", "not_evaluable", { rows_match: "pass" }),
    checks: [
      { check_id: "rows_match", outcome: "pass", reason: null },
      { check_id: "citation_match", outcome: "not_evaluable", reason: AI_GATEWAY_REASON },
    ],
  })
  const cell = () => q("g1e-questions-reason-citation_match")

  it("wi_m2_22 a no_access:<grant id> reads Not evaluable: no access to <object> and links to its grant's row", async () => {
    const onOpenGrant = vi.fn()
    await act(async () => root.render(<QuestionTable questions={[question()]} grants={GRANTS} onOpenGrant={onOpenGrant} />))
    expect(cell()?.textContent).toBe("Not evaluable: no access to system.ai_gateway.usage")
    expect(cell()?.querySelector("code")?.textContent).toBe("system.ai_gateway.usage")
    const link = cell()?.querySelector("[data-testid='g1e-reason-grant']") as HTMLButtonElement
    expect(link.tagName).toBe("BUTTON")
    await act(async () => link.click())
    expect(onOpenGrant).toHaveBeenCalledExactlyOnceWith(AI_GATEWAY_GRANT.id)
  })

  it("wi_m2_22 an ID with no grant row, or no grant rows at all, shows as stored with no link", async () => {
    await act(async () => root.render(<QuestionTable questions={[question()]} grants={[CONFIG_EXAMPLE.grants[0]]} onOpenGrant={vi.fn()} />))
    expect(cell()?.textContent).toBe(AI_GATEWAY_REASON)
    expect(q("g1e-reason-grant")).toBeNull()
    await render([question()])
    expect(cell()?.textContent).toBe(AI_GATEWAY_REASON)
    expect(q("g1e-reason-grant")).toBeNull()
  })
})

describe("wi_m2_32 expired links and earlier conversations in the Questions table (AC-WI-M2-32.3, 32.4)", () => {
  const EXPIRED = "Genie One link expired: a later run cleared this identity's history."
  const LINK = "https://workspace.example.com/one/chat/threads/00000000000000000000000000000041"
  const linked = (): QuestionResult => ({
    ...m2Question("q-07", "pass", { rows_match: "pass" }),
    repeats: [
      { repeat: 1, status: "completed", error_code: null, deep_link: LINK, citations: [
        { kind: "page", ref: "p-1", label: "Revenue", url: "https://workspace.example.com/one/discover/pages/p-1" },
        { kind: "conversation", ref: "00000000000000000000000000000017", label: "00000000000000000000000000000017", url: "https://workspace.example.com/one/chat/threads/00000000000000000000000000000017" },
      ] },
      { repeat: 2, status: "completed", error_code: null, deep_link: `${LINK}?r=2`, citations: [] },
    ],
  })
  const UNKNOWN = "This link may have expired: the run records can't show whether a later run cleared this identity's history."
  async function renderLinked(deepLinks?: DeepLinksState) {
    await act(async () => root.render(<QuestionTable questions={[linked()]} deepLinks={deepLinks} />))
    await click("g1e-questions-expand")
  }
  const all = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]

  it("wi_m2_32 deep_links expired replaces every Open in Genie One, row and repeats, with the expired text", async () => {
    await renderLinked("expired")
    expect(q("g1e-questions-deep-link")).toBeNull()
    expect(all("g1e-questions-repeat-link")).toHaveLength(0)
    expect(q("g1e-questions-deep-link-expired")?.textContent).toBe(EXPIRED)
    expect(all("g1e-questions-repeat-link-expired").map((e) => e.textContent)).toEqual([EXPIRED, EXPIRED])
    expect(host.textContent).not.toContain("Open in Genie One")
    expect(host.textContent).not.toContain(UNKNOWN)
    expect(q("g1e-questions-citations")).not.toBeNull()
  })

  it("wi_m2_32 deep_links live shows the links and neither note", async () => {
    await renderLinked("live")
    expect((q("g1e-questions-deep-link") as HTMLAnchorElement).href).toBe(LINK)
    expect(all("g1e-questions-repeat-link")).toHaveLength(2)
    expect(host.textContent).not.toContain(EXPIRED)
    expect(host.textContent).not.toContain(UNKNOWN)
  })

  for (const state of ["unknown", undefined] as const) {
    it(`wi_m2_32 deep_links ${state ?? "absent"} keeps every link and adds the may-have-expired text after each`, async () => {
      await renderLinked(state)
      expect((q("g1e-questions-deep-link") as HTMLAnchorElement).href).toBe(LINK)
      expect(q("g1e-questions-deep-link-unknown")?.textContent).toBe(UNKNOWN)
      expect(all("g1e-questions-repeat-link")).toHaveLength(2)
      expect(all("g1e-questions-repeat-link-unknown").map((e) => e.textContent)).toEqual([UNKNOWN, UNKNOWN])
      expect(host.textContent).not.toContain(EXPIRED)
    })
  }

  // Parity P1 2: Cited lists the citations that name a source. An earlier conversation is its own flag, not a source.
  it("wi_m2_32 a conversation citation is not listed as a source; the sources keep their label", async () => {
    await renderLinked()
    const items = [...(q("g1e-questions-citations")?.querySelectorAll("li") ?? [])]
    expect(items.map((li) => [li.getAttribute("data-kind"), li.textContent])).toEqual([["page", "Revenue"]])
  })

  it("wi_m2_32 Genie One's own step (a query result) is not listed; with no source the column reads None", async () => {
    // a knowledge snippet is a source, so it is no longer one of Genie One's steps here.
    const steps: QuestionResult = {
      ...m2Question("q-07", "pass", { rows_match: "pass" }),
      repeats: [{ repeat: 1, status: "completed", error_code: null, deep_link: null, citations: [
        { kind: "query_result", ref: "918374", label: "Query Result", url: "https://workspace.example.com/q" },
      ] }],
    }
    await act(async () => root.render(<QuestionTable questions={[steps]} />))
    await click("g1e-questions-expand")
    expect(q("g1e-questions-citations")).toBeNull()
    expect(host.textContent).not.toContain("Query Result")
  })
})
