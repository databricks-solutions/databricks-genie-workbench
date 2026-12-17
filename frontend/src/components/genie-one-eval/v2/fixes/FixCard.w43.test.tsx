// @vitest-environment jsdom
/**
 * W43 (dev walk): a comment lever's evidence rendered as raw JSON under Why. It now reads as the proposed change's before
 * and after, inside the collapsed section, with the fill-in placeholder highlighted; other structured evidence is a labelled
 * line. Synthetic fixtures only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Recommendation } from "@/types"
import { COMMENT_FILL } from "@/lib/genie-one-eval-evidence"
import { FIXTURE_V2, recommendationIdOf } from "../fixtures-v2"
import { FixCard, type FixCardProps } from "./FixCard"

let host: HTMLDivElement
let root: Root

const base = (n: number): Recommendation =>
  FIXTURE_V2.recommendations.find((r) => r.recommendation_id === recommendationIdOf(n))!

const commentFix = (): Recommendation => ({
  ...base(1),
  lever: "comment",
  proposed_content: `COMMENT ON TABLE synthetic.schema.asset IS 'Old text\n\n${COMMENT_FILL}';`,
  evidence: {
    items: [
      { kind: "comment_diff", ref: "table:synthetic.schema.asset", detail: JSON.stringify({ current: "Old text", proposed: `Old text\n\n${COMMENT_FILL}` }) },
      { kind: "stale_context", ref: null, detail: "The description is older than the source." },
      { kind: "structured_detail", ref: null, detail: JSON.stringify({ asset_count: 2, mode: "chat" }) },
    ],
  },
} as Recommendation)

function mount(rec: Recommendation) {
  const props: FixCardProps = {
    rec, index: 1, me: null, retest: null, known: {}, marking: false, markError: null,
    onMarkApplied: vi.fn(), onRetest: vi.fn(), onOpenQuestions: vi.fn(), onOpenRetest: vi.fn(), onForbidden: vi.fn(),
  }
  act(() => root.render(<FixCard {...props} />))
  expect(q("g1e-fix-comment-change")).toBeNull()
  act(() => host.querySelector("summary")!.click())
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

describe("W43 a comment lever's evidence is the proposed change, not JSON in Why", () => {
  it("the Why list has the text and the labelled line, and no raw JSON", () => {
    mount(commentFix())
    const why = q("g1e-fix-evidence")!
    const lines = [...why.querySelectorAll("li")].map((li) => li.textContent)
    expect(lines).toEqual([
      "The description is older than the source.",
      "Structured detail: asset count 2; mode chat",
    ])
    expect(q("g1e-fix-why")!.textContent).not.toContain("comment_diff")
    expect(q("g1e-fix-why")!.textContent).not.toContain("{")
  })

  it("the before and after load on review, not under Why", () => {
    mount(commentFix())
    const change = q("g1e-fix-change") as HTMLDetailsElement
    const block = q("g1e-fix-comment-change")!
    expect(change.contains(block)).toBe(true)
    expect(q("g1e-fix-why")!.contains(block)).toBe(false)
    expect(change.hasAttribute("open")).toBe(true)
    expect(q("g1e-fix-comment-current")!.textContent).toBe("Old text")
  })

  it("the proposed comment highlights the placeholder as the fill-in field", () => {
    mount(commentFix())
    const proposed = q("g1e-fix-comment-proposed")!
    expect(proposed.textContent).toBe(`Old text\n\n${COMMENT_FILL}`)
    const fill = q("g1e-fix-comment-fill")!
    expect(fill.tagName).toBe("MARK")
    expect(fill.textContent).toBe(COMMENT_FILL)
  })

  it("a table with no comment yet says so, and the placeholder is still the field", () => {
    mount({
      ...commentFix(),
      evidence: { items: [{ kind: "comment_diff", ref: null, detail: JSON.stringify({ current: null, proposed: COMMENT_FILL }) }] },
    } as Recommendation)
    expect(q("g1e-fix-comment-current")!.textContent).toBe("No comment yet.")
    expect(q("g1e-fix-comment-fill")!.textContent).toBe(COMMENT_FILL)
  })

  it("no JSON text appears anywhere on the card", () => {
    mount(commentFix())
    expect(host.textContent).not.toContain('"proposed"')
    expect(host.textContent).not.toContain('"current"')
  })
})
