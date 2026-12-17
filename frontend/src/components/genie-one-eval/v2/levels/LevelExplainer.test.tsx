// @vitest-environment jsdom
/**
 * AC-WI-UX2-22.1 to 22.5: "What is this based on?", one explainer from the one glossary, in three separate
 * groups (the levels, the labels that aren't levels, what can happen to a question), and one level marker.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { glossaryEntry } from "@/lib/genie-one-eval-glossary"
import { OLD_WORDS, screenText } from "../quality-rules"
import { click, q, qa, render, setUp, tearDown } from "../../scope/test-dom"
import { LevelExplainerLink, EXPLAINER_TITLE, READY_LINE } from "./LevelExplainer"
import { LevelMarker } from "./LevelMarker"

beforeEach(() => setUp())
afterEach(async () => tearDown())

const explanation = (key: string) => glossaryEntry(key)!.explanation
const groupOf = (name: string) => qa("g1e-level-group").find((g) => g.dataset.group === name)!

async function open() {
  await render(<LevelExplainerLink />)
  await click("g1e-level-explainer-open")
}

describe("wi_ux2_22 one link opens one explainer from the one glossary (AC-WI-UX2-22.1)", () => {
  it("wi_ux2_22 the link asks what this is based on and opens a dialog with that title", async () => {
    await render(<LevelExplainerLink />)
    expect(q("g1e-level-explainer-open")!.textContent).toBe(EXPLAINER_TITLE)
    expect(EXPLAINER_TITLE).toBe("What is this based on?")
    expect(q("g1e-level-explainer")).toBeNull()
    await click("g1e-level-explainer-open")
    const dialog = q("g1e-level-explainer")!
    expect(dialog.getAttribute("role")).toBe("dialog")
    expect(dialog.getAttribute("aria-labelledby")).not.toBeNull()
    expect(dialog.querySelector("h2")!.textContent).toBe(EXPLAINER_TITLE)
  })

  it("wi_ux2_22 Escape closes the explainer", async () => {
    await open()
    expect(q("g1e-level-explainer")).not.toBeNull()
    await act(async () => { q("g1e-level-explainer")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(q("g1e-level-explainer")).toBeNull()
  })

  it("starts in the scrollable guidance with secondary labels collapsed, keeps Close outside, and returns focus", async () => {
    await render(<LevelExplainerLink />)
    const trigger = q("g1e-level-explainer-open")!
    trigger.focus()
    await click("g1e-level-explainer-open")
    const body = document.activeElement!
    expect(body.classList.contains("overflow-y-auto")).toBe(true)
    expect(body.contains(groupOf("levels"))).toBe(true)
    expect(body.contains(q("g1e-level-explainer-close"))).toBe(false)
    expect(groupOf("levels").closest("details")).toBeNull()
    const extra = groupOf("not-levels").closest("details")!
    expect(extra.open).toBe(false)
    expect(extra.contains(groupOf("happens"))).toBe(true)
    await act(async () => { extra.querySelector("summary")!.click() })
    expect(extra.open).toBe(true)
    await click("g1e-level-explainer-close")
    expect(document.activeElement).toBe(trigger)
  })
})

describe("wi_ux2_22 the levels are a ladder, strongest first (AC-WI-UX2-22.2)", () => {
  it("wi_ux2_22 Certified, Defined, Inferred in that order, each with its marker and the glossary's explanation", async () => {
    await open()
    const levels = qa("g1e-level-ladder-row", groupOf("levels"))
    expect(levels.map((el) => el.dataset.level)).toEqual(["certified", "defined", "inferred"])
    for (const row of levels) {
      const key = row.dataset.level!
      expect(row.querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe(key)
      expect(row.textContent).toContain(explanation(key))
    }
    expect(levels[0].textContent).toContain("✓ Certified")
    expect(levels[1].textContent).toContain("◆ Defined")
    expect(levels[2].textContent).toContain("◇ Inferred")
  })

  it("gives a business check for each level and keeps eligibility separate from the basis of an answer", async () => {
    await open()
    const levels = qa("g1e-level-ladder-row", groupOf("levels"))
    expect(levels[0].textContent).toContain("right metric")
    expect(levels[1].textContent).toContain("filters and dates")
    expect(levels[2].textContent).toContain("subtract refunds")
    expect(levels[2].textContent).toContain("Approval doesn’t change the level")
    const advice = groupOf("levels").textContent
    expect(advice).toContain("Ready needs no approval")
    expect(advice).toContain("leave it waiting")
    expect(advice).toContain("doesn't guarantee")
  })

  it("wi_ux2_22 the group's last line says the headline counts Certified or Defined, and Inferred is shown apart", async () => {
    await open()
    const headline = q("g1e-level-headline", groupOf("levels"))!
    expect(headline.textContent).toBe(explanation("certified_or_defined"))
    expect(headline.textContent).toContain("Certified or Defined")
    expect(headline.textContent).toContain("weren't held out")
    expect(groupOf("levels").textContent).toContain("The calculation or source needs confirmation")
    expect(explanation("inferred")).toContain("Shown apart from the headline")
    expect(screenText(document.body)).not.toMatch(/answer[ -]keys?|two AI models|vouches|asked on every run/i)
  })
})

describe("wi_ux2_22 not levels is its own group (AC-WI-UX2-22.3)", () => {
  it("wi_ux2_22 Hand-off check and Not scored are explained there, with the glossary's words and no level marker", async () => {
    await open()
    const group = groupOf("not-levels")
    expect(group.querySelector("h3")!.textContent).toBe("Not levels")
    expect(group.textContent).toContain(explanation("handoff_check"))
    expect(group.textContent).toContain(explanation("not_scored"))
    expect(group.querySelector('[data-testid="g1e-level-marker"]')).toBeNull()
    expect(group.textContent).not.toMatch(/[✓◆◇↪○]/)
  })
})

describe("wi_ux2_22 what can happen to a question is never a level (AC-WI-UX2-22.4)", () => {
  it("wi_ux2_22 ready, set aside, rejected, retired and held out, one line each, with no level marker", async () => {
    await open()
    const group = groupOf("happens")
    expect(group.querySelector("h3")!.textContent).toBe("What can happen to a question")
    const lines = qa("g1e-level-happens-line", group)
    expect(lines.map((el) => el.dataset.state)).toEqual(["ready", "set_aside", "rejected", "retired", "held_out"])
    expect(lines[0].textContent).toBe(READY_LINE)
    expect(READY_LINE).toBe("Ready: the question can run without further approval. It may still be skipped or left out of the score.")
    for (const [line, key] of [[lines[1], "set_aside"], [lines[2], "rejected"], [lines[3], "retired"], [lines[4], "held_out"]] as const) {
      expect(line.textContent).toContain(explanation(key))
    }
    expect(group.querySelector('[data-testid="g1e-level-marker"]')).toBeNull()
  })

  it("wi_ux2_22 the three groups are separate and in order: levels, not levels, what can happen", async () => {
    await open()
    const groups = qa("g1e-level-group")
    expect(groups.map((g) => g.dataset.group)).toEqual(["levels", "not-levels", "happens"])
  })
})

describe("wi_ux2_22 each level has one marker: shape and colour, and the word (AC-WI-UX2-22.5)", () => {
  it("wi_ux2_22 the marker shows the Benchmark's shape and word, with its tone, from one component", async () => {
    await render(<><LevelMarker word="certified" /><LevelMarker word="defined" /><LevelMarker word="inferred" /></>)
    const markers = qa("g1e-level-marker")
    expect(markers.map((m) => m.textContent)).toEqual(["✓ Certified", "◆ Defined", "◇ Inferred"])
    expect(markers.map((m) => m.dataset.tone)).toEqual(["right", "accent", "warning"])
  })

  it("wi_ux2_22 no explainer or marker text uses an old level word", async () => {
    await open()
    expect(OLD_WORDS.test(screenText(document.body))).toBe(false)
  })
})
