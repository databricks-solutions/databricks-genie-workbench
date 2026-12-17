// @vitest-environment jsdom
/**
 * A source question reads as the question's own text with its run's date; a short title keeps the full target visible.
 * Synthetic fixtures only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Recommendation, SourceQuestion } from "@/types"
import { FIXTURE_V2, recommendationIdOf } from "../fixtures-v2"
import { FixCard, type FixCardProps } from "./FixCard"
import { shortAssetName, sourceQuestionsOf } from "./fix-links"

let host: HTMLDivElement
let root: Root

const fixture = (n: number): Recommendation =>
  FIXTURE_V2.recommendations.find((r) => r.recommendation_id === recommendationIdOf(n))!

function mount(rec: Recommendation) {
  const props: FixCardProps = {
    rec, index: 1, me: null, retest: null, known: {}, marking: false, markError: null,
    onMarkApplied: vi.fn(), onRetest: vi.fn(), onOpenQuestions: vi.fn(), onOpenRetest: vi.fn(), onForbidden: vi.fn(),
  }
  act(() => root.render(<FixCard {...props} />))
}

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${id}']`)]

beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  vi.unstubAllGlobals()
  host.remove()
})

describe("FX-7 a source question reads as its own text", () => {
  const sources = (rec: Recommendation): SourceQuestion[] => (rec.expected_effect.question_ids as string[]).map((id, i) => ({
    question_id: id, text: `Which region sold the most in Q${i + 3}?`, run_id: rec.run_id, run_started_at: "2026-12-06T14:02:00Z",
  }))

  it("the link shows the question's text, its full text on hover, and the run's date", () => {
    const rec = fixture(1)
    const withText = { ...rec, source_questions: sources(rec) }
    mount(withText)
    act(() => host.querySelector("summary")!.click())
    const first = all("g1e-fix-question-link")[0]!
    expect(first.textContent).toBe("Which region sold the most in Q3?")
    expect(first.getAttribute("title")).toBe("Which region sold the most in Q3?")
    expect(first.className).not.toContain("truncate")
    expect(all("g1e-fix-question-run-date")[0]?.textContent).toMatch(/\d/)
  })

  it("without texts from the API, the link reads the short ID, as before", () => {
    mount(fixture(1))
    act(() => host.querySelector("summary")!.click())
    expect(all("g1e-fix-question-link")[0]?.textContent).toMatch(/^Question /)
    expect(all("g1e-fix-question-run-date")).toHaveLength(0)
  })

  it("the card reads the questions the API sent, and none it wasn't sent", () => {
    const rec = fixture(1)
    expect(sourceQuestionsOf(rec)).toEqual([])
    expect(sourceQuestionsOf({ ...rec, source_questions: sources(rec) })).toHaveLength((rec.expected_effect.question_ids as string[]).length)
  })
})

describe("FX-7 a long reference reads as its short name", () => {
  it("a table's short name is in the title, the full name on hover", () => {
    mount({ ...fixture(1), target_ref: "table:main.finance.orders", action: "extend_comment" })
    const title = q("g1e-fix-title")!
    expect(title.textContent).toBe("1. Extend the comment on orders")
    expect(title.getAttribute("title")).toBe("Extend the comment on main.finance.orders")
    expect(host.textContent).toContain("main.finance.orders")
    expect(q("g1e-fix-content")).toBeNull()
  })

  it("a name that isn't a three-part reference reads as it is", () => {
    expect(shortAssetName("Fleet Ops agent")).toBe("Fleet Ops agent")
    expect(shortAssetName("main.finance.orders")).toBe("orders")
    expect(shortAssetName("main.finance.orders.amount")).toBe("amount")
  })
})
