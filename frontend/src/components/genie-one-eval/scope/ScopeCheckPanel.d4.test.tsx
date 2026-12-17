// @vitest-environment jsdom
/**
 * The Scope check's decisions D4, a 2026-12-01 decisions and the approved mock
 * ("The Scope check mock approved";
 * Harness/human/ux/mocks/scope-check.html). Scope 1.32. One test per decision or AC.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Readiness, Resolution, ScopeCheck } from "@/types"
import { RESOLUTION_EXAMPLE } from "../fixtures-m3"
import { ReadinessSummary } from "./ReadinessSummary"
import { ScopeCheckPanel } from "./ScopeCheckPanel"
import { clickEl, q, qa, render, setUp, tearDown, text } from "./test-dom"

/** The words a person reads: an ⓘ (its glyph and its hidden explanation) left out. */
const plain = (el: HTMLElement | null): string => {
  if (el == null) return ""
  const copy = el.cloneNode(true) as HTMLElement
  copy.querySelectorAll('[data-term-explanation], [data-testid="g1e-term-icon"]').forEach((n) => n.remove())
  return copy.textContent ?? ""
}

const THRESHOLDS = { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" } as const
const GRANT = "GRANT BROWSE ON CATALOG `main` TO `<app-sp-application-id>`;"
const FORECAST = {
  questions: 24, held_out: 4, certified: 0.1, defined: 0.07, inferred: 0.83, strong: 0.17,
  inferred_questions: 20, not_built: 6,
}
const TABLE = (ref: string, questions: number, after: number | null = 0.71) => ({
  action: "add_measure_definition" as const, owner_role: "metric_view_author" as const, asset_ref: ref, grant: null,
  questions, raises_to: "defined" as const, strong_share_after: after,
})
const WIDEN = { action: "widen_scope" as const, owner_role: "question_set_author" as const, asset_ref: null, grant: null, questions: null, raises_to: null, strong_share_after: null }

const check = (overrides: Partial<ScopeCheck> = {}): ScopeCheck => ({
  verdict: "thin", refusal: null, forecast: FORECAST, thresholds: THRESHOLDS,
  reasons: [
    { code: "few_questions", number: 24, actions: [WIDEN] },
    { code: "low_strong_share", number: 0.17, actions: [TABLE("main.demo.example_table_01", 2), TABLE("main.demo.example_table_02", 1)] },
  ],
  ...overrides,
})

beforeEach(() => setUp())
afterEach(async () => {
  await tearDown()
})

describe("Scope check decisions D4 (F-156)", () => {
  it("decision 1 (AC-WI-UX2-25.4): the define-measures line shows the Certified or Defined share after the action", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const lines = qa("g1e-scope-check-group-line").map((el) => el.textContent ?? "")
    expect(lines.find((l) => l.startsWith("Define measures"))).toContain("Certified or Defined ground truth 17% → 71%")
  })

  it("decision 1: an action with no computed after-share shows no arrow and no placeholder", async () => {
    const plain = check({ reasons: [{ code: "low_strong_share", number: 0.17, actions: [TABLE("main.demo.example_table_01", 2, null)] }] })
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={plain} />)
    const line = qa("g1e-scope-check-group-line")[0]?.textContent ?? ""
    expect(line).not.toContain("→")
    expect(line).not.toContain("N%")
  })

  it("decision 2 (AC-WI-UX2-25.5): adding assets shows the gap from the thresholds, never what it would reach", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const widen = qa("g1e-scope-check-group-line").map((el) => el.textContent ?? "").find((l) => l.includes("Add assets"))
    expect(widen).toContain("1 question and 1 held-out short")
    expect(q("g1e-scope-check")?.textContent ?? "").not.toMatch(/reaches|dry run|would reach/i)
  })

  it("decision 3 (AC-WI-UX2-25.6): the Inferred sentence gives the exact count, never Most", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    expect(plain(q("g1e-scope-check-sentence"))).toContain("Ground truth for 20 of 24 questions would be Inferred")
    expect(q("g1e-scope-check")?.textContent ?? "").not.toMatch(/\bMost\b/)
  })

  it("decision 3: with no Inferred count the sentence is left out rather than guessed", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ forecast: { ...FORECAST, inferred_questions: null } })} />)
    expect(q("g1e-scope-check")?.textContent ?? "").not.toContain("would be Inferred")
  })

  // NIGHT-1 item 4 "Not asked yet … can't ask these kinds yet" went stale once F-082
  // and SK2 built those kinds, so the line is gone (supersedes AC-WI-UX2-25.7's figure and's kinds).
  it("NIGHT-1 the figures carry no Not asked yet line, whatever the forecast's not-built count", async () => {
    for (const notBuilt of [0, 1, 6]) {
      await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ forecast: { ...FORECAST, not_built: notBuilt } })} />)
      expect(q("g1e-scope-check-not-asked")).toBeNull()
      const all = q("g1e-scope-check")?.textContent ?? ""
      expect(all).not.toContain("Not asked yet")
      expect(all).not.toMatch(/can't ask (these kinds|this kind)/)
      expect(all).not.toMatch(/\bcells?\b/)
      expect(all).not.toMatch(/not built/)
    }
  })

  it("decision 5 (AC-WI-UX2-25.8): Can't plan's next step comes from the recorded refusal and its count", async () => {
    const tooLarge: Resolution = { ...RESOLUTION_EXAMPLE, assets: [], excluded: [], error: { code: "scope_too_large", count: 1240, cap: 500 } }
    await render(<ScopeCheckPanel resolution={tooLarge} check={check({ verdict: "not_plannable", refusal: "scope_too_large", reasons: [] })} />)
    expect(text("g1e-scope-check-refusal")).toContain("1,240 assets")
    expect(text("g1e-scope-check-next-step")).toBe("Narrow the picks on Choose so the scope resolves to 500 or fewer assets, then Re-check.")
  })

  it("decision 5: each recorded refusal has its own next step, never one fixed sentence", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict: "not_plannable", refusal: "scope_empty", reasons: [] })} />)
    const empty = text("g1e-scope-check-next-step")
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict: "not_plannable", refusal: "semantics_missing", reasons: [] })} />)
    const semantics = text("g1e-scope-check-next-step")
    expect(empty).toBeTruthy()
    expect(semantics).toBeTruthy()
    expect(empty).not.toBe(semantics)
  })

  it("decision 6 (AC-WI-UX2-25.9): Re-check runs the full resolve, and shows progress while it runs", async () => {
    const onRecheck = vi.fn()
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} onRecheck={onRecheck} rechecking={false} />)
    expect(q("g1e-scope-check-recheck")).not.toBeNull()
    expect(q("g1e-scope-check-progress")).toBeNull()
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} onRecheck={onRecheck} rechecking />)
    expect(text("g1e-scope-check-progress")).toContain("Re-checking the scope")
    expect((q("g1e-scope-check-recheck") as HTMLButtonElement).disabled).toBe(true)
  })

  it("decision 7 (AC-WI-UX2-25.10): Thin warns; Generate stays open is not shown on any verdict", async () => {
    for (const verdict of ["thin", "adequate", "not_plannable"] as const) {
      await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict, refusal: verdict === "not_plannable" ? "scope_empty" : null })} />)
      const body = q("g1e-scope-check")?.textContent ?? ""
      expect(body).not.toContain("Thin warns")
      expect(body).not.toContain("Generate stays open")
    }
  })

  it("AC-WI-UX2-25.11: at most two actions show, ranked by the share they add, and the rest fold under one line", async () => {
    const three = check({
      reasons: [
        { code: "few_questions", number: 24, actions: [WIDEN] },
        { code: "low_strong_share", number: 0.17, actions: [TABLE("main.demo.example_table_01", 2, 0.4)] },
        { code: "assets_unread", number: 1, actions: [{ action: "request_access", owner_role: "source_owner", asset_ref: "main.demo.hidden", grant: GRANT, questions: null, raises_to: null, strong_share_after: null }] },
      ],
    })
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={three} />)
    expect(qa("g1e-scope-check-group")).toHaveLength(2)
    expect(qa("g1e-scope-check-group")[0].dataset.action).toBe("add_measure_definition")  // biggest share added first
    expect(text("g1e-scope-check-more")).toContain("1 more action")
  })

  it("AC-WI-UX2-25.11: each table list folds under its action, closed by default", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    // A group that names assets folds its list; the widen group names none, so it has no list to fold.
    const withAssets = qa("g1e-scope-check-group").filter((g) => g.dataset.action !== "widen_scope")
    const details = withAssets.map((g) => g.querySelector("details"))
    expect(details.length).toBeGreaterThan(0)
    expect(details.every((d) => d !== null)).toBe(true)
    expect(details.every((d) => !d!.hasAttribute("open"))).toBe(true)
  })

  it("AC-WI-UX2-25.11: every asset is closed by default, and every row reads its access", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    expect(q("g1e-scope-assets-detail")?.hasAttribute("open")).toBe(false)
    expect(q("g1e-scope-assets-detail-head")?.textContent).toContain("The app can read it")
    const access = qa("g1e-scope-resolved-asset-access").map((el) => el.textContent?.trim() ?? "")
    expect(access).toHaveLength(RESOLUTION_EXAMPLE.assets.length)
    expect(access.every((a) => a === "Yes" || a === "No read access")).toBe(true)
  })

  it("AC-WI-UX2-25.11: owner roles read in plain words, the table's owner for a measure definition", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const body = q("g1e-scope-check")?.textContent ?? ""
    expect(body).toContain("Who: the table's owner")
    expect(body).not.toContain("metric view author")
    expect(body).not.toContain("source owner")
  })

  it("the Ready state reads its sentence and says there is nothing to fix", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict: "adequate", reasons: [], forecast: { ...FORECAST, inferred_questions: 0, not_built: 0, questions: 31, held_out: 6, strong: 0.72 } })} />)
    expect(text("g1e-scope-check-sentence")).toBe("The forecast meets the targets for questions, held-out questions and Certified or Defined ground truth.")
    expect(q("g1e-scope-check")?.textContent ?? "").toContain("No coverage gaps flagged.")
    expect(plain(q("g1e-scope-check-figures"))).toContain("Questions 31, recommended 25")
  })

  it("the figures read against the recommended minimums, the strong share exact", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const figures = plain(q("g1e-scope-check-figures"))
    expect(figures).toContain("Questions 24, recommended 25")
    expect(figures).toContain("Held out 4, recommended 5")
    expect(figures).toContain("Certified or Defined ground truth 17%, recommended 60%")
  })
})

// The approved mock's structure (AC-WI-UX2-25.12 to 25.20; a 2026-12-02 report: the built check read as plain text).
describe("Scope check parity with the approved mock (F-156, AC-WI-UX2-25.12 to 25.20)", () => {
  const TABLE_ROWS = (n: number) => Array.from({ length: n }, (_, i) =>
    TABLE(`main.demo.example_table_${String(i + 1).padStart(2, "0")}`, i === 0 ? 2 : 1))

  it("AC-WI-UX2-25.12: the check is its own card, the shared v2 card with the large radius", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const card = q("g1e-scope-check")
    expect(card?.className).toContain("rounded-lg")
    expect(card?.className).toContain("border")
  })

  it("AC-WI-UX2-25.13: each figure's value is set bold, the label plain", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    // Each figure's value is a strong child of its item (an ⓘ's explanation carries its own strong, left out here).
    const bold = [...(q("g1e-scope-check-figures")?.querySelectorAll("li > strong") ?? [])].map((el) => el.textContent)
    expect(bold).toEqual(["24", "4", "17%"])  // NIGHT-1 item 4: no Not asked yet figure
  })

  it("AC-WI-UX2-25.14: the actions' heading is the mock's label, in the shared label style", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const heading = [...(q("g1e-scope-check")?.querySelectorAll("h4, h5") ?? [])].find((el) => el.textContent === "What would help most")
    expect(heading).toBeTruthy()
    expect(heading?.className).toContain("uppercase")
  })

  it("AC-WI-UX2-25.15: each action is a numbered card with its bold title", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const groups = qa("g1e-scope-check-group")
    expect(groups).toHaveLength(2)
    expect(groups.map((g) => g.querySelector('[data-testid="g1e-scope-check-group-number"]')?.textContent)).toEqual(["1", "2"])
    expect(groups.every((g) => g.className.includes("rounded-lg"))).toBe(true)
    expect(qa("g1e-scope-check-group-title").map((el) => el.tagName)).toEqual(["STRONG", "STRONG"])
    expect(qa("g1e-scope-check-group-title")[0].textContent).toBe("Define measures on 2 tables.")
  })

  it("AC-WI-UX2-25.16: the opened table has the mock's columns and the total line", async () => {
    // The names come from the resolution (the display rule); example_table_03 is Certified in Unity Catalog, as in the mock.
    const resolution = { ...RESOLUTION_EXAMPLE, assets: Array.from({ length: 16 }, (_, i) => ({
      ...RESOLUTION_EXAMPLE.assets[0], ref: `main.demo.example_table_${String(i + 1).padStart(2, "0")}`, kind: "table",
      certification: { status: i === 2 ? "certified" : "none", source: null },
    })) } as Resolution
    await render(<ScopeCheckPanel resolution={resolution} check={check({ reasons: [
      { code: "low_strong_share", number: 0.17, actions: TABLE_ROWS(16) },
    ] })} />)
    const heads = qa("g1e-scope-check-table-head").map((el) => el.textContent)
    expect(heads).toEqual(["Table", "Certified in Unity Catalog", "Questions"])
    const first = qa("g1e-scope-check-action")[0]
    expect(first.textContent).toContain("example_table_01")
    expect(first.textContent).toContain("· demo")
    expect(qa("g1e-scope-check-action")[2].textContent).toContain("✓ Certified in Unity Catalog")
    expect(first.textContent).toContain("—")
    // 2 questions on the first table and 1 on each of the other 15
    expect(text("g1e-scope-check-table-total")).toBe("Total 17 questions across 16 tables. The way to do it is stated once, above, not per row.")
  })

  it("AC-WI-UX2-25.16 (walk W21): Show the 3 tables opens the list on a click, its label turning to Hide; a second click folds it", async () => {
    const resolution = { ...RESOLUTION_EXAMPLE, assets: Array.from({ length: 3 }, (_, i) => ({
      ...RESOLUTION_EXAMPLE.assets[0], ref: `main.demo.example_table_${String(i + 1).padStart(2, "0")}`, kind: "table",
      certification: { status: "none", source: null },
    })) } as Resolution
    await render(<ScopeCheckPanel resolution={resolution} check={check({ reasons: [
      { code: "low_strong_share", number: 0.17, actions: TABLE_ROWS(3) },
    ] })} />)
    const details = q("g1e-scope-check-group")?.querySelector("details") as HTMLDetailsElement
    const summary = details.querySelector("summary") as HTMLElement
    expect(summary.textContent).toBe("Show the 3 tables")
    expect(details.open).toBe(false)
    // The details' toggle event is queued as a task after the click (HTML), so the label turns once it has run.
    const toggle = async () => {
      await clickEl(summary)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    }
    await toggle()
    expect(details.open).toBe(true)
    expect(summary.textContent).toBe("Hide the 3 tables")
    expect(qa("g1e-scope-check-action").map((row) => row.textContent)).toEqual([
      expect.stringContaining("example_table_01"), expect.stringContaining("example_table_02"), expect.stringContaining("example_table_03"),
    ])
    expect(text("g1e-scope-check-table-total")).toBe("Total 4 questions across 3 tables. The way to do it is stated once, above, not per row.")
    await toggle()
    expect(details.open).toBe(false)
    expect(summary.textContent).toBe("Show the 3 tables")
  })

  it("AC-WI-UX2-25.17: the key-level words carry their glossary ⓘ, labelled from the glossary", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} />)
    const labels = qa("g1e-term-icon", q("g1e-scope-check") ?? document.body).map((el) => el.getAttribute("aria-label"))
    expect(labels).toEqual(expect.arrayContaining(["What is Inferred?", "What is Certified or Defined?", "What is Defined?"]))
    const explained = q("g1e-scope-check")?.querySelector("[data-term-explanation]")?.textContent ?? ""
    expect(explained).toContain("The calculation or source needs confirmation. Shown apart from the headline")
  })

  it("AC-WI-UX2-25.18: Back to Choose sits under adding assets when the Plan step gives a way back", async () => {
    const back = vi.fn()
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} onBackToChoose={back} />)
    const widen = qa("g1e-scope-check-group").find((g) => g.dataset.action === "widen_scope")
    const link = widen?.querySelector('[data-testid="g1e-scope-check-back"]') as HTMLElement | null
    expect(link?.textContent).toBe("Back to Choose")
    link?.click()
    expect(back).toHaveBeenCalled()
  })

  it("AC-WI-UX2-25.19: the Thin and Ready checks carry Re-check, and no Generate control (the Plan page's one Generate is the grid's)", async () => {
    const recheck = vi.fn()
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} onRecheck={recheck} />)
    const thinButtons = [...(q("g1e-scope-check")?.querySelectorAll("button") ?? [])].map((b) => b.textContent)
    expect(thinButtons).toEqual(expect.arrayContaining(["Re-check"]))
    expect(thinButtons.some((t) => /^Generate/.test(t ?? ""))).toBe(false)
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict: "adequate", reasons: [], forecast: { ...FORECAST, questions: 31, held_out: 6, strong: 0.72, inferred_questions: 0, not_built: 0 } })} onRecheck={recheck} />)
    const readyButtons = [...(q("g1e-scope-check")?.querySelectorAll("button:not([data-testid='g1e-term-icon'])") ?? [])].map((b) => b.textContent)
    expect(readyButtons).toEqual(["Re-check"])
  })

  it("AC-WI-UX2-25.19: the Choose page's check (ReadinessSummary) carries Re-check, which runs the full resolve", async () => {
    const recheck = vi.fn()
    const readiness = { scope_check: check() } as unknown as Readiness
    await render(<ReadinessSummary resolution={RESOLUTION_EXAMPLE} readiness={readiness} onRecheck={recheck} />)
    expect(q("g1e-scope-check-recheck")?.textContent).toBe("Re-check")
  })

  it("AC-WI-UX2-25.20: Can't plan is a red notice box with its next step inside it", async () => {
    const tooLarge: Resolution = { ...RESOLUTION_EXAMPLE, assets: [], excluded: [], error: { code: "scope_too_large", count: 1240, cap: 500 } }
    await render(<ScopeCheckPanel resolution={tooLarge} check={check({ verdict: "not_plannable", refusal: "scope_too_large", reasons: [] })} onRecheck={vi.fn()} onBackToChoose={vi.fn()} />)
    const notice = q("g1e-scope-check-notice")
    expect(notice?.className).toContain("border-danger")
    expect(notice?.contains(q("g1e-scope-check-refusal"))).toBe(true)
    expect(notice?.contains(q("g1e-scope-check-next-step"))).toBe(true)
    // Decision 7: the sentence says what is missing, not "Generate stays closed." (the greyed-out Generate says it).
    const sentence = [...(q("g1e-scope-check")?.querySelectorAll("p") ?? [])].map((p) => p.textContent ?? "")
    expect(sentence).toContain("No forecast: the questions can't be counted, so no figures are shown.")
    expect(q("g1e-scope-check")?.textContent).not.toContain("Generate stays closed")
    // Generate stays closed on the page by the grid's own disabled button, not a second one in the check.
    const buttons = [...(q("g1e-scope-check")?.querySelectorAll("button") ?? [])].map((b) => b.textContent ?? "")
    expect(buttons.some((t) => /^Generate/.test(t))).toBe(false)
  })
})
