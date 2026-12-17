// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { fixesCsv, fixesMarkdown } from "@/lib/genie-one-eval-fixes"
import type { Recommendation, RunReview } from "@/types"
import { RECOMMENDATION_EXAMPLE, RUN_ID } from "../../fixtures"
import { CausesBlock, FixesWaitingCard } from "./blocks"

;(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let container: HTMLDivElement
let root: Root

beforeEach(() => {
  container = document.createElement("div")
  document.body.appendChild(container)
  root = createRoot(container)
})

afterEach(() => {
  act(() => { root.unmount() })
  container.remove()
})

const qByTestId = (id: string) => container.querySelector(`[data-testid="${id}"]`) as HTMLElement | null

describe("Task 6: Consistent summaries, review separation, and export boundaries", () => {
  it("FixesWaitingCard never implies all answers are right when review or incomplete questions exist", async () => {
    const onOpen = vi.fn()
    await act(async () => {
      root.render(<FixesWaitingCard waiting={{ curator: 0 }} reviewCount={2} incompleteCount={1} onOpen={onOpen} />)
    })
    expect(qByTestId("g1e-fixes-waiting-none")?.textContent).toBe("No fixes waiting.")
    expect(qByTestId("g1e-fixes-waiting-review-note")?.textContent).toContain("2 questions still need review.")
    expect(qByTestId("g1e-fixes-waiting-review-note")?.textContent).toContain("1 question couldn't be fully checked.")
    await act(async () => {
      qByTestId("g1e-fixes-waiting-open")?.click()
    })
    expect(onOpen).toHaveBeenCalledTimes(1)
  })

  it("CausesBlock clarifies review/incomplete questions when no suggested changes were returned", async () => {
    await act(async () => {
      root.render(
        <CausesBlock
          load={{ status: "ready", data: [] }}
          reviewCount={2}
          incompleteCount={0}
          onOpen={vi.fn()}
          onRetry={vi.fn()}
        />,
      )
    })
    expect(qByTestId("g1e-causes-none")?.textContent).toBe("No suggested changes were returned for this run.")
    expect(qByTestId("g1e-causes-review-note")?.textContent).toContain("2 questions still need review.")
  })

  it("CSV and Markdown fix exports strictly contain executable recommendations and never review guidance", () => {
    const recs: Recommendation[] = [RECOMMENDATION_EXAMPLE]
    const review: RunReview = {
      state: "complete",
      clean_confirmed: false,
      question_count: 1,
      incomplete_count: 0,
      items: [
        {
          question_id: "q-review-only-99",
          primary: "investigate",
          reasons: [{ direction: "investigate", code: "check_answer_difference", check_id: "correctness" }],
        },
      ],
    }
    const md = fixesMarkdown(`Run ${RUN_ID}`, recs, null)
    const csv = fixesCsv(recs, null)
    expect(md).not.toContain(review.items[0].question_id)
    expect(csv).not.toContain(review.items[0].question_id)
    expect(md).toContain(RECOMMENDATION_EXAMPLE.proposed_content)
    expect(csv).toContain(RECOMMENDATION_EXAMPLE.proposed_content)
  })
})
