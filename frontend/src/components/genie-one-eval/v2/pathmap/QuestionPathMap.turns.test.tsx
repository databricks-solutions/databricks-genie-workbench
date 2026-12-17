// @vitest-environment jsdom
/**
 * CV1 item C: a conversation's question path shows each turn's own observed path. A turn selector names
 * each turn; the route steps follow the selected turn. A single question has no selector. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { RunMap } from "@/types"
import { FCT_INVOICES, PAGE_REVENUE, Q7, RUN_MAP } from "./fixtures-pathmap"
import { TURN_SELECTOR_LABEL, turnTabLabel } from "./pathmap-copy"
import { QuestionPathMapView } from "./QuestionPathMap"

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

const $ = (testId: string) => host.querySelector<HTMLElement>(`[data-testid="${testId}"]`)
const steps = () => Array.from(host.querySelectorAll<HTMLElement>('[data-testid="g1e-question-route-steps"] li')).map((li) => li.textContent)
const tab = (label: string) => Array.from(host.querySelectorAll<HTMLElement>('[role="tab"]')).find((t) => t.textContent === label)!

/** The conversation's map: Q7's path is turn 1's page, turn 2's table. */
function conversationMap(): RunMap {
  return {
    ...RUN_MAP,
    questions: RUN_MAP.questions.map((q) => (q.question_id === Q7
      ? { ...q, turns: [{ turn: 1, path_ids: [PAGE_REVENUE] }, { turn: 2, path_ids: [FCT_INVOICES] }] }
      : q)),
  }
}

describe("CV1 item C: a conversation's path is each turn's own", () => {
  it("names each turn in a selector, turn 1 selected first", async () => {
    await act(async () => root.render(<QuestionPathMapView map={conversationMap()} questionId={Q7} initialView="route" />))
    expect(host.querySelector(`[aria-label="${TURN_SELECTOR_LABEL}"]`)).not.toBeNull()
    expect(tab(turnTabLabel(1)).getAttribute("aria-selected")).toBe("true")
    expect(tab(turnTabLabel(2)).getAttribute("aria-selected")).toBe("false")
    expect(steps().length).toBeGreaterThan(0)
  })

  it("selecting turn 2 shows turn 2's own steps, not turn 1's", async () => {
    await act(async () => root.render(<QuestionPathMapView map={conversationMap()} questionId={Q7} initialView="route" />))
    const turnOne = steps()
    await act(async () => tab(turnTabLabel(2)).click())
    expect(tab(turnTabLabel(2)).getAttribute("aria-selected")).toBe("true")
    expect(steps()).not.toEqual(turnOne)
    expect(steps().length).toBeGreaterThan(0)
  })

  it("a single question has no turn selector", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} initialView="route" />))
    expect(host.querySelector(`[aria-label="${TURN_SELECTOR_LABEL}"]`)).toBeNull()
    expect($("g1e-question-route-steps")).not.toBeNull()
  })
})
