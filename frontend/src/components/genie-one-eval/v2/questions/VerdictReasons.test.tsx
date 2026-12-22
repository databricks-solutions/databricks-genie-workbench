// @vitest-environment jsdom
// api 1.232: why a Wrong answer is wrong, under the verdict. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { QuestionDetail } from "@/types"
import { VerdictReasons } from "./QuestionWorkspace"

const wrong = {
  answer_outcome: "fail",
  verdict_reasons: [
    { check_id: "route_match", reason: "route_differs",
      text: "The route differs: the answer came from main.flights.flight_operations, not through Flight Operations." },
    { check_id: "correctness", reason: null,
      text: "The AI reviewer found that the answer doesn't say the same as the expected answer and facts." },
  ],
} as unknown as QuestionDetail

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.append(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})
const show = (detail: QuestionDetail) => act(() => root.render(<VerdictReasons detail={detail} />))
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${id}']`)]

describe("VerdictReasons (api 1.232)", () => {
  it("names each missed requirement under the verdict", () => {
    show(wrong)
    const items = all("g1e-ws-verdict-reason")
    expect(items.map((i) => i.dataset.check)).toEqual(["route_match", "correctness"])
    expect(items[0].textContent).toContain("not through Flight Operations")
  })

  it("never shows a judge's prose: only the server's own lines", () => {
    show({ ...wrong, judge_note: "It leads with scheduled flights." } as unknown as QuestionDetail)
    expect(host.textContent).not.toContain("leads with scheduled")
    expect(host.textContent).not.toContain("AI reviewer note")
  })

  it("shows nothing for a right answer, or a wrong one with no reasons", () => {
    show({ ...wrong, answer_outcome: "pass" } as QuestionDetail)
    expect(host.innerHTML).toBe("")
    show({ ...wrong, verdict_reasons: [] } as unknown as QuestionDetail)
    expect(host.innerHTML).toBe("")
  })
})
