// @vitest-environment jsdom
/**
 * Each card is a decision, with the state and limits before the proposed change.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Recommendation } from "@/types"
import { FIXTURE_V2, recommendationIdOf } from "../fixtures-v2"
import { FixCard, type FixCardProps } from "./FixCard"
import { questionHref, shortId } from "./fix-links"

let host: HTMLDivElement
let root: Root

const fixture = (n: number): Recommendation =>
  FIXTURE_V2.recommendations.find((r) => r.recommendation_id === recommendationIdOf(n))!

function mount(rec: Recommendation, over: Partial<FixCardProps> = {}) {
  const props: FixCardProps = {
    rec, index: 1, me: null, retest: null, known: {}, marking: false, markError: null,
    onMarkApplied: vi.fn(), onRetest: vi.fn(), onOpenQuestions: vi.fn(), onOpenRetest: vi.fn(), onForbidden: vi.fn(), ...over,
  }
  act(() => root.render(<FixCard {...props} />))
  return props
}

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)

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

describe("HW-2 the fix card reads as one decision, top to bottom", () => {
  it("keeps the state, limits and affected questions before the proposal and the record action", () => {
    mount(fixture(2))
    const order = [...host.querySelectorAll("[data-testid]")].map((c) => c.getAttribute("data-testid"))
    expect(order).toEqual(expect.arrayContaining(["g1e-fix-status", "g1e-fix-questions", "g1e-fix-change", "g1e-fix-mark-applied"]))
    expect(order.indexOf("g1e-fix-status")).toBeLessThan(order.indexOf("g1e-fix-change"))
    expect(order.indexOf("g1e-fix-questions")).toBeLessThan(order.indexOf("g1e-fix-change"))
    expect(order.indexOf("g1e-fix-change")).toBeLessThan(order.indexOf("g1e-fix-mark-applied"))
    expect(host.textContent).toContain("supported by the run's rule; not verified")
  })

  it("the proposed change is collapsed by default", () => {
    mount(fixture(1))
    const change = q("g1e-fix-change") as HTMLDetailsElement
    expect(change.tagName).toBe("DETAILS")
    expect(change.hasAttribute("open")).toBe(false)
  })

  it("an applied fix prioritizes its retest and says what it tests", () => {
    mount(fixture(1))
    expect(q("g1e-fix-retest")!.compareDocumentPosition(q("g1e-fix-change")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(host.textContent).toContain("answers improved")
    expect(host.textContent).not.toContain("base answer accuracy")
    expect(q("g1e-fix-mark-applied")).toBeNull()
  })

  it("shows the preview once, even while reviewing the full evidence", () => {
    const detail = "The description is older than the source."
    const props = mount({ ...fixture(2), evidence: { items: [
      { kind: "stale_context", ref: null, detail },
      { kind: "stale_context", ref: null, detail: "The owner changed." },
    ] } })
    const occurrences = () => host.textContent!.split(detail).length - 1
    expect(occurrences()).toBe(1)
    act(() => host.querySelector("summary")!.click())
    expect(occurrences()).toBe(1)
    expect(host.textContent).toContain("The owner changed.")
    expect(host.textContent).not.toContain("base answer accuracy")
    act(() => host.querySelector("summary")!.click())
    expect(occurrences()).toBe(1)
    expect(props.onMarkApplied).not.toHaveBeenCalled()
    expect(props.onRetest).not.toHaveBeenCalled()
  })

  it("each question it fixes is a link to that question's panel in its run (q=<id>, the run's Questions tab)", () => {
    const rec = fixture(1)
    mount(rec)
    act(() => host.querySelector("summary")!.click())
    const links = [...host.querySelectorAll<HTMLAnchorElement>("[data-testid='g1e-fix-question-link']")]
    const ids = rec.expected_effect.question_ids as string[]
    expect(links.length).toBe(ids.length)
    const url = new URL(links[0]!.href)
    expect(url.searchParams.get("run")).toBe(rec.run_id)
    expect(url.searchParams.get("tab")).toBe("questions")
    expect(url.searchParams.get("q")).toBe(ids[0])
    expect(links[0]!.textContent).toBe(`Question ${shortId(ids[0]!)}`)
    // W78 (F-120 10.3, Lighthouse target-size, WCAG 2.2 2.5.8): each link is at least 24 CSS px tall.
    expect(links.every((a) => a.classList.contains("min-h-6"))).toBe(true)
  })

  it("the owner not found is named on the card, with what to do", () => {
    mount({ ...fixture(1), owner_ref: "platform_admin:no_owner_visible" })
    expect(q("g1e-fixes-no-owner")?.textContent).toMatch(/^No owner found\. Ask a workspace admin to assign one\./)
    expect(q("g1e-fix-owner")).toBeNull()
  })

  it("an owner that is known is named as the owner", () => {
    mount({ ...fixture(1), owner_ref: "alice@example.com", owner_role: "source_owner" })
    expect(q("g1e-fix-owner")?.textContent).toMatch(/^Owner: /)
    expect(q("g1e-fixes-no-owner")).toBeNull()
  })

  it("a short ID reads short; a long one keeps its whole value in the title", () => {
    expect(shortId("0123456789abcdef")).toBe("01234567")
    expect(shortId("abc")).toBe("abc")
    expect(questionHref("run-1", "q-1")).toContain("q=q-1")
  })
})
