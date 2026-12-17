// @vitest-environment jsdom
import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { act, StrictMode, useEffect, useRef, useState } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { auditTerms } from "../consistency"
import { GLOSSARY, termTokens } from "@/lib/genie-one-eval-glossary"
import { STATUS_DISPLAY, answeredAsText, runLabel, setupIndicatorOf } from "@/lib/genie-one-eval-v2"
import type { V2Status } from "@/lib/genie-one-eval-v2"
import type { GenieOneEvalConfig, GrantStatus } from "@/types"
import { AnsweredAs } from "./AnsweredAs"
import { Breadcrumb } from "./Breadcrumb"
import { SetupIndicator } from "./SetupIndicator"
import { Shell } from "./Shell"
import { StatusBadge } from "./StatusBadge"
import { TermScope, TermText } from "./Term"

const SPEC = join(dirname(fileURLToPath(import.meta.url)), "../../../../../..", "docs/docs/platform/genie-one-eval/guide/reference.md")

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

async function render(node: ReactNode) {
  await act(async () => root.render(node))
}
const q = (sel: string) => host.querySelector(sel) as HTMLElement | null
const qa = (sel: string) => [...host.querySelectorAll(sel)] as HTMLElement[]
const icons = () => qa('[data-testid="g1e-term-icon"]')
/** An element's text without its ⓘ and their explanations. */
function prose(el: HTMLElement): string {
  const copy = el.cloneNode(true) as HTMLElement
  copy.querySelectorAll("[data-term]").forEach((n) => n.remove())
  return copy.textContent ?? ""
}

/** The spec's table after "Terms people may not know carry an info icon": [term, explanation] rows. */
function specGlossary(): [string, string][] {
  const md = readFileSync(SPEC, "utf8")
  const start = md.indexOf("Terms people may not know carry an info icon")
  expect(start).toBeGreaterThan(-1)
  const lines = md.slice(start).split("\n")
  const header = lines.findIndex((l) => l.startsWith("| Term | Explanation |"))
  const rows: [string, string][] = []
  for (const line of lines.slice(header + 2)) {
    if (!line.startsWith("|")) break
    const cells = line.slice(1, -1).split(" | ").map((c) => c.trim())
    rows.push([cells[0], cells.slice(1).join(" | ")])
  }
  return rows
}

describe("wi_ux2_01 the glossary is the spec's table, word for word", () => {
  it("wi_ux2_01 every row, in order, with its explanation verbatim", () => {
    const spec = specGlossary()
    expect(spec).toHaveLength(64) // JUDGE-1: Uncalibrated and Agreement out; W6: + "Certified in Unity Catalog" (decision 2), after Certified; HG1 took CD2g's "Checked by an uncalibrated judge" out; lane Q27e: + six terms at the end; lane Q26i: + the five scope status words; + A real question
    expect(GLOSSARY.map((e) => [e.term, e.explanation])).toEqual(spec)
  })

  it("wi_ux2_01 every term's pattern finds each of its names in screen text", () => {
    for (const e of GLOSSARY) {
      for (const name of e.names) {
        expect(termTokens(name).map((t) => t.key), `${e.key}: ${name}`).toEqual([e.key])
      }
    }
  })

  it("wi_ux2_11 the wizard's terms are in the one glossary (the approved mocks, 2026-11-20)", () => {
    const keys = ["out_of_scope", "ambiguous", "follow_up", "what_we_want", "rubric", "set_aside", "couldnt_check", "answer_inventory"]
    expect(keys.filter((k) => !GLOSSARY.some((e) => e.key === k))).toEqual([])
    expect(termTokens("3 couldn't be checked").map((t) => t.key)).toEqual(["couldnt_check"])
    expect(termTokens("2 follow-ups planned").map((t) => t.key)).toEqual(["follow_up"])
    expect(termTokens("What a right answer uses").map((t) => t.key)).toEqual(["answer_inventory"])
    // The Plan grid's five shape columns explain themselves (a).
    // What can happen to a question, apart from its level (a 2026-11-21).
    expect(termTokens("Rejected").map((t) => t.key)).toEqual(["rejected"])
    expect(termTokens("2 retired").map((t) => t.key)).toEqual(["retired"])
    for (const [name, key] of [["Lookup", "shape_lookup"], ["Aggregation", "shape_aggregation"], ["Comparison", "shape_comparison"], ["Top N", "shape_top_n"], ["Time filter", "shape_time_filter"]]) {
      expect(termTokens(name).map((t) => t.key), name).toEqual([key])
    }
  })

  it("wi_ux2_01 the longest term wins at a tie: Certified or Defined, not Certified", () => {
    expect(termTokens("26 of 37 Certified or Defined questions right").map((t) => t.key)).toEqual(["certified_or_defined"])
    expect(termTokens("Held-out rotation").map((t) => t.key)).toEqual(["held_rotation"])
  })
})

describe("wi_ux2_01 the info icon (AC-WI-UX2-01.3)", () => {
  const descOf = (icon: HTMLElement) => document.getElementById(icon.getAttribute("aria-describedby") ?? "")
  /** The open explanation: the one popover, rendered outside the screen's containers. */
  const tipOf = () => document.querySelector<HTMLElement>('[role="tooltip"]')
  const explanation = (key: string) => GLOSSARY.find((e) => e.key === key)!.explanation

  it("wi_ux2_01 a button labelled What is {term}?, at least 24 × 24 px, described by its explanation", async () => {
    await render(<TermScope><p><TermText>Baseline: 28 Oct</TermText></p></TermScope>)
    const [icon] = icons()
    expect(icon.tagName).toBe("BUTTON")
    expect(icon.getAttribute("aria-label")).toBe("What is Baseline?")
    expect(icon.className).toMatch(/\bh-6\b/)
    expect(icon.className).toMatch(/\bw-6\b/)
    // Closed, the explanation is still the button's description.
    expect(descOf(icon)?.textContent).toBe(`Baseline. ${explanation("baseline")}`)
    expect(tipOf()).toBeNull()
    await act(async () => icon.click())
    expect(tipOf()?.textContent).toBe(`Baseline. ${explanation("baseline")}`)
    expect(tipOf()!.getAttribute("role")).toBe("tooltip")
    expect(icon.getAttribute("aria-describedby")).toBe(tipOf()!.id)
  })

  it("wi_ux2_01 a term with two names is labelled with the one used", async () => {
    await render(<TermScope><p><TermText>Improved 5</TermText></p></TermScope>)
    expect(icons()[0].getAttribute("aria-label")).toBe("What is Improved?")
  })

  it("wi_ux2_01 it opens on hover, on keyboard focus and on click, and Esc closes it", async () => {
    await render(<TermScope><p><TermText>Held out</TermText></p></TermScope>)
    const icon = icons()[0]
    const wrap = icon.parentElement!
    expect(tipOf()).toBeNull()

    await act(async () => { wrap.dispatchEvent(new MouseEvent("mouseover", { bubbles: true, relatedTarget: document.body })) })
    expect(tipOf()).not.toBeNull()
    expect(icon.getAttribute("aria-expanded")).toBe("true")
    await act(async () => { wrap.dispatchEvent(new MouseEvent("mouseout", { bubbles: true, relatedTarget: document.body })) })
    expect(tipOf()).toBeNull()

    await act(async () => icon.focus())
    expect(tipOf()).not.toBeNull()
    await act(async () => { document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(tipOf()).toBeNull()

    await act(async () => icon.click())
    expect(tipOf()).not.toBeNull()
    await act(async () => { document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(tipOf()).toBeNull()
  })

  it("wi_ux2_01 a second click closes it, even with the icon focused", async () => {
    await render(<TermScope><p><TermText>Held out</TermText></p></TermScope>)
    const icon = icons()[0]
    await act(async () => { icon.focus(); icon.click() })
    expect(tipOf()).not.toBeNull()
    await act(async () => icon.click())
    expect(tipOf()).toBeNull()
    expect(icon.getAttribute("aria-expanded")).toBe("false")
  })

  it("wi_ux2_01 one explanation at a time: pinning one closes another, and a click elsewhere closes it", async () => {
    await render(<TermScope><p><TermText>Baseline</TermText></p><p data-testid="other"><TermText>Held out</TermText></p></TermScope>)
    const [a, b] = icons()
    await act(async () => a.click())
    expect(tipOf()?.textContent).toBe(`Baseline. ${explanation("baseline")}`)
    await act(async () => b.click())
    expect(document.querySelectorAll('[role="tooltip"]')).toHaveLength(1)
    expect(tipOf()?.textContent).toBe(`Held out. ${explanation("held_out")}`)
    await act(async () => q('[data-testid="other"]')!.click())
    expect(tipOf()).toBeNull()
  })

  it("wi_ux2_01 Esc closes the explanation only, not the panel around it", async () => {
    const outer = vi.fn()
    await render(<div onKeyDown={(e) => { if (e.key === "Escape") outer() }}><TermScope><p><TermText>Baseline</TermText></p></TermScope></div>)
    const icon = icons()[0]
    await act(async () => icon.click())
    await act(async () => { icon.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(tipOf()).toBeNull()
    expect(outer).not.toHaveBeenCalled()
    await act(async () => { icon.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(outer).toHaveBeenCalledTimes(1)
  })
})

describe("wi_ux2_01 an ⓘ on a term's first use only, at most 20 a screen (AC-WI-UX2-01.4)", () => {
  it("wi_ux2_01 a term used three times gets one ⓘ, after its first use", async () => {
    await render(
      <TermScope>
        <p data-testid="a"><TermText>The baseline is 28 Oct.</TermText></p>
        <p data-testid="b"><TermText>Change the baseline.</TermText></p>
        <p><TermText>Baseline runs</TermText></p>
      </TermScope>,
    )
    expect(icons()).toHaveLength(1)
    expect(q('[data-testid="a"]')!.contains(icons()[0])).toBe(true)
    expect(auditTerms("t", host, GLOSSARY).problems).toEqual([])
  })

  it("wi_ux2_01 when the first use leaves, the next use takes the ⓘ", async () => {
    const view = (first: boolean) => (
      <TermScope>
        {first && <p data-testid="a"><TermText>Baseline one</TermText></p>}
        <p data-testid="b"><TermText>Baseline two</TermText></p>
      </TermScope>
    )
    await render(view(true))
    await render(view(false))
    expect(icons()).toHaveLength(1)
    expect(q('[data-testid="b"]')!.contains(icons()[0])).toBe(true)
  })

  it("wi_ux2_01 a use in a hidden panel isn't on the screen: the shown panel's use takes the ⓘ, and moves with the tab", async () => {
    const view = (shown: "a" | "b") => (
      <TermScope>
        <div hidden={shown !== "a"} data-testid="a"><p><TermText>Baseline one</TermText></p></div>
        <div hidden={shown !== "b"} data-testid="b"><p><TermText>Baseline two</TermText></p></div>
      </TermScope>
    )
    await render(view("b"))
    expect(icons()).toHaveLength(1)
    expect(q('[data-testid="b"]')!.contains(icons()[0])).toBe(true)
    await render(view("a"))
    expect(icons()).toHaveLength(1)
    expect(q('[data-testid="a"]')!.contains(icons()[0])).toBe(true)
  })

  it("wi_ux2_01 a reorder inside a child, with no render of the scope, moves the ⓘ to the new first use", async () => {
    function Sorted() {
      const [reversed, setReversed] = useState(false)
      const keys = reversed ? ["b", "a"] : ["a", "b"]
      return (
        <>
          <button type="button" data-testid="sort" onClick={() => setReversed(true)}>Sort</button>
          {keys.map((k) => <p key={k} data-testid={k}><TermText>{`Baseline ${k}`}</TermText></p>)}
        </>
      )
    }
    await render(<TermScope><Sorted /></TermScope>)
    expect(q('[data-testid="a"]')!.contains(icons()[0])).toBe(true)
    await act(async () => q('[data-testid="sort"]')!.click())
    expect(icons()).toHaveLength(1)
    expect(q('[data-testid="b"]')!.contains(icons()[0])).toBe(true)
  })

  it("wi_ux2_01 a screen naming all 38 terms shows 20 ⓘ, each on a first use", async () => {
    await render(<TermScope>{GLOSSARY.map((e) => <p key={e.key}><TermText>{e.names[0]}</TermText></p>)}</TermScope>)
    const audit = auditTerms("every term", host, GLOSSARY)
    expect(audit.icons).toBe(20)
    expect(audit.problems).toEqual([])
    expect(audit.terms).toEqual(GLOSSARY.slice(0, 20).map((e) => e.key))
  })

  it("wi_ux2_01 each screen is its own scope: a term gets an ⓘ on each", async () => {
    await render(<>
      <TermScope><p><TermText>Baseline</TermText></p></TermScope>
      <TermScope><p><TermText>Baseline</TermText></p></TermScope>
    </>)
    expect(icons()).toHaveLength(2)
  })
})

describe("wi_ux2_01 every status as an icon, a word and a colour (AC-WI-UX2-01.5)", () => {
  const ALL: V2Status[] = [
    // JUDGE-1: no Uncalibrated status
    "right", "wrong", "not_evaluable", "regressed", "improved", "running", "failed",
    "unchanged", "not_run", "not_comparable", "baseline",
  ]
  const WORDS = ["Right", "Wrong", "Not evaluable", "Regressed", "Improved", "Running", "Failed", "Unchanged", "Not run", "Not comparable", "Baseline"]
  const ICONS = ["✓", "✕", "?", "✕", "✓", "◐", "✕", "–", "○", "≠", "★"]
  const TONES = ["success", "danger", "secondary", "danger", "success", "info", "danger", "secondary", "secondary", "secondary", "accent"]

  it("wi_ux2_01 the statuses, from one component", async () => {
    await render(<TermScope>{ALL.map((s) => <StatusBadge key={s} status={s} />)}</TermScope>)
    const chips = qa('[data-testid="g1e-status"]')
    expect(chips.map((c) => c.dataset.status)).toEqual(ALL)
    chips.forEach((chip, i) => {
      const icon = chip.querySelector('[aria-hidden="true"]')
      expect(icon?.textContent, ALL[i]).toBe(ICONS[i])
      expect(chip.textContent?.replace(icon?.textContent ?? "", "").trim(), ALL[i]).toBe(WORDS[i])
      const plain = ["muted", "secondary", "accent"].includes(TONES[i])
      const tone = plain ? new RegExp(`\\btext-${TONES[i]}\\b`) : new RegExp(`\\btext-${TONES[i]}-foreground\\b`)
      expect(chip.className, ALL[i]).toMatch(tone)
    })
    expect(Object.keys(STATUS_DISPLAY)).toEqual(ALL)
  })

  it("wi_ux2_01 the words that are glossary terms carry their ⓘ after the chip, never inside it", async () => {
    await render(<TermScope>{ALL.map((s) => <StatusBadge key={s} status={s} />)}</TermScope>)
    expect(icons().map((i) => i.getAttribute("aria-label"))).toEqual(["What is Not evaluable?", "What is Regressed?", "What is Baseline?"])
    for (const chip of qa('[data-testid="g1e-status"]')) expect(chip.querySelector('[data-testid="g1e-term-icon"]')).toBeNull()
  })
})

describe("wi_ux2_01 who Genie One answered as (AC-WI-UX2-01.6)", () => {
  it("wi_ux2_01 a group run names its asking group", async () => {
    await render(<TermScope><AnsweredAs evalIdentity="group" askingGroupName=" g1e-finance-eval " /></TermScope>)
    const line = q('[data-testid="g1e-answered-as"]')!
    expect(line.dataset.identity).toBe("group")
    // Walk 3: no unexplained "no role"; a persona's role, when one asked, is its own line below.
    expect(prose(line)).toBe("Asked as the asking group (g1e-finance-eval)")
    expect(line.querySelector('[role="img"]')).toBeNull()
  })

  it("wi_ux2_01 a group run with no name says the asking group, never an ID", async () => {
    await render(<TermScope><AnsweredAs evalIdentity="group" askingGroupName="00000000-0000-4000-8000-000000000001" /></TermScope>)
    expect(prose(q('[data-testid="g1e-answered-as"]')!)).toBe("Asked as the asking group")
  })

  // Lane M24 (a), kept for history: a run of "app" asked as the app's own service principal, before
  // asking groups, so it says that, with ⚠, and never "quick start".
  it("wi_ux2_01 an app run reads as asked as the app, before asking groups, with ⚠", async () => {
    await render(<TermScope><AnsweredAs evalIdentity="app" /></TermScope>)
    const line = q('[data-testid="g1e-answered-as"]')!
    expect(line.dataset.identity).toBe("app")
    expect(prose(line)).toBe("Asked as the app, before asking groups ⚠")
    expect(line.querySelector('[role="img"]')?.getAttribute("aria-label")).toBe("warning")
    expect(prose(line)).not.toMatch(/quick start/i)
  })

  it("wi_ux2_01 an evaluation principal run reads as asked as the evaluation principal, with no name", async () => {
    await render(<TermScope><AnsweredAs evalIdentity="eval_sp" askingGroupName=" g1e-finance-eval " /></TermScope>)
    const line = q('[data-testid="g1e-answered-as"]')!
    expect(line.dataset.identity).toBe("eval_sp")
    expect(prose(line)).toBe("Asked as the evaluation principal")
  })

  it("L3-4 one helper names the identity the same way everywhere: the kind's words, with a group's name, never an ID", () => {
    expect(answeredAsText("group", " g1e-finance-eval ")).toBe("Asked as the asking group (g1e-finance-eval)")
    expect(answeredAsText("group", null)).toBe("Asked as the asking group")
    expect(answeredAsText("group", "00000000-0000-4000-8000-000000000001")).toBe("Asked as the asking group")
    expect(answeredAsText("eval_sp", " g1e-finance-eval ")).toBe("Asked as the evaluation principal")
    expect(answeredAsText("app", "anything")).toBe("Asked as the app, before asking groups")
    expect(answeredAsText("somebody_new", "x")).toBeNull()
  })

  it("wi_ux2_01 any other value is not recorded, never guessed", async () => {
    for (const v of ["", null, "somebody_new"]) {
      await render(<AnsweredAs evalIdentity={v} />)
      expect(q('[data-testid="g1e-answered-as"]')!.textContent).toBe("Answered as: not recorded")
    }
  })
})

const grant = (over: Partial<GrantStatus>): GrantStatus => ({
  id: "app_sp.catalog.use_catalog", identity: "app_sp", object: "demo_catalog", privilege: "USE CATALOG", status: "ok", required: true,
  grant_sql: "", needed_for: [], ...over,
})
const cfg = (grants: GrantStatus[], over: Partial<GenieOneEvalConfig> = {}): GenieOneEvalConfig => ({
  enabled: true, configured: true, catalog: "demo_catalog", schema: "genie_one_eval", job_id: 1, can_start: true, group_configured: true, grants, ...over,
})

describe("wi_ux2_01 the header's setup indicator (AC-WI-UX2-01.7)", () => {
  const cases: [string, GenieOneEvalConfig | null, string, string][] = [
    ["every check ok", cfg([grant({}), grant({ required: false })]), "Setup: ✓", "ready"],
    ["a required check only a run can make", cfg([
      grant({ status: "unknown", identity: "asking_group" }), grant({ status: "not_yet_observed", identity: "asking_group" }), grant({ status: "unknown", source: "run" }),
    ]), "Setup: ✓", "ready"],
    ["a required check of the app's own identity that couldn't run", cfg([grant({ status: "unknown" }), grant({ required: false, status: "missing" })]), "Setup: ?", "unknown"],
    ["a required status a newer backend sends", cfg([grant({ status: "partly" as GrantStatus["status"] })]), "Setup: ?", "unknown"],
    ["a backend that says no run can start, with no grant missing", cfg([grant({})], { can_start: false }), "Setup: 1 required", "required"],
    ["no run can start and no grants listed", cfg([], { can_start: false }), "Setup: 1 required", "required"],
    ["an optional grant missing and one unknown: both to look at under Improves results (AC-WI-UX2-10.11)", cfg([grant({}), grant({ required: false, status: "missing" }), grant({ required: false, status: "unknown" })]), "Setup: 2 optional", "optional"],
    ["a required grant missing", cfg([grant({ status: "missing" }), grant({ required: false, status: "missing" })]), "Setup: 1 required", "required"],
    ["the app not configured", cfg([grant({})], { configured: false, can_start: false }), "Setup: 1 required", "required"],
    ["not configured, from a backend that still says a run can start", cfg([grant({})], { configured: false }), "Setup: 1 required", "required"],
    ["not configured and a required grant missing: both count", cfg([grant({ status: "missing" })], { configured: false, can_start: false }), "Setup: 2 required", "required"],
    ["a status a newer backend sends", cfg([grant({ status: "partly" as GrantStatus["status"], required: false })]), "Setup: 1 optional", "optional"],
    ["an optional check with no asset to check against: not counted (AC-WI-UX2-10.11)", cfg([grant({}), grant({ id: "app_sp.scope_catalog.browse", required: false, status: "unknown" })]), "Setup: ✓", "ready"],
    ["an optional missing check and an optional check with no asset: one counted (AC-WI-UX2-10.11)", cfg([grant({ required: false, status: "missing" }), grant({ id: "app_sp.effective_permissions.read_metadata", required: false, status: "unknown" })]), "Setup: 1 optional", "optional"],
    ["no config: the checks didn't run", null, "Setup: ?", "unknown"],
  ]
  for (const [what, config, text, kind] of cases) {
    it(`wi_ux2_01 ${what}: ${text}`, async () => {
      await render(<SetupIndicator config={config} onOpen={() => {}} />)
      const b = q('[data-testid="g1e-setup-indicator"]')!
      expect(b.textContent).toBe(text)
      expect(b.getAttribute("aria-label"), "the visible text is in the name").toContain(text)
      expect(b.dataset.kind).toBe(kind)
      expect(setupIndicatorOf(config).kind).toBe(kind)
    })
  }

  it("wi_ux2_01 required is amber, optional grey, and a missing config is never ✓", async () => {
    await render(<SetupIndicator config={cfg([grant({ status: "missing" })])} onOpen={() => {}} />)
    expect(q('[data-testid="g1e-setup-indicator"]')!.className).toMatch(/\btext-warning-foreground\b/)
    await render(<SetupIndicator config={cfg([grant({ required: false, status: "missing" })])} onOpen={() => {}} />)
    expect(q('[data-testid="g1e-setup-indicator"]')!.className).toMatch(/\btext-secondary\b/)  // grey at 4.5:1 on its pill (axe)
    expect(q('[data-testid="g1e-setup-indicator"]')!.className).not.toMatch(/warning/)
    await render(<SetupIndicator config={undefined} onOpen={() => {}} />)
    expect(q('[data-testid="g1e-setup-indicator"]')!.textContent).not.toContain("✓")
    expect(q('[data-testid="g1e-setup-indicator"]')!.getAttribute("aria-label")).toBe("Setup: ? (couldn't check), open setup and access")
  })

  it("wi_ux2_01 it opens Setup", async () => {
    const onOpen = vi.fn()
    await render(<SetupIndicator config={cfg([grant({})])} onOpen={onOpen} />)
    expect(q('[data-testid="g1e-setup-indicator"]')!.getAttribute("aria-label")).toBe("Setup: ✓, open setup and access")
    await act(async () => q('[data-testid="g1e-setup-indicator"]')!.click())
    expect(onOpen).toHaveBeenCalledTimes(1)
  })
})

describe("wi_ux2_01 the breadcrumb (AC-WI-UX2-01.2)", () => {
  it("wi_ux2_01 Genie One Eval › scope › run › tab, the last one current", async () => {
    await render(<Breadcrumb crumbs={[{ label: "Genie One Eval", href: "/?view=genie-one-eval" }, { label: "Finance + Sales" }, { label: "Run of 6 Nov, 14:02" }, { label: "Questions" }]} />)
    const nav = q('[data-testid="g1e-breadcrumb"]')!
    expect(nav.tagName).toBe("NAV")
    expect(nav.getAttribute("aria-label")).toBe("Breadcrumb")
    expect(nav.textContent).toBe("Genie One Eval›Finance + Sales›Run of 6 Nov, 14:02›Questions")
    expect(qa('[data-testid="g1e-breadcrumb"] [aria-current="page"]').map((e) => e.textContent)).toEqual(["Questions"])
    for (const sep of qa('[data-testid="g1e-breadcrumb"] li[aria-hidden="true"]')) expect(sep.textContent).toBe("›")
    expect(q('[data-testid="g1e-breadcrumb"] a')!.getAttribute("href")).toBe("/?view=genie-one-eval")
  })

  it("wi_ux2_01 a plain click navigates in the app; a modified click is left to the browser", async () => {
    const onSelect = vi.fn()
    await render(<Breadcrumb crumbs={[{ label: "Genie One Eval", href: "/?view=genie-one-eval", onSelect }, { label: "Setup and access" }]} />)
    const a = q('[data-testid="g1e-breadcrumb"] a')!
    const plain = new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 })
    await act(async () => { a.dispatchEvent(plain) })
    expect(onSelect).toHaveBeenCalledTimes(1)
    expect(plain.defaultPrevented).toBe(true)
    // After React's handler: keeps jsdom from following the link.
    let leftToBrowser = false
    host.addEventListener("click", (e) => { leftToBrowser = !e.defaultPrevented; e.preventDefault() })
    await act(async () => { a.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, button: 0, metaKey: true })) })
    expect(onSelect).toHaveBeenCalledTimes(1)
    expect(leftToBrowser).toBe(true)
  })

  it("wi_ux2_01 a run is named by its start, in local time", () => {
    expect(runLabel("2026-11-06T14:02:00")).toBe("Run of 6 Nov, 14:02")
    expect(runLabel("not a time")).toBe("Run")
  })
})

function ClaimsFocus() {
  const input = useRef<HTMLInputElement>(null)
  useEffect(() => input.current?.focus(), [])
  return <><h1>Claimed</h1><input ref={input} data-testid="claimed" /></>
}

describe("wi_ux2_01 focus moves to the new view's heading (AC-WI-UX2-01.2)", () => {
  const shell = (key: string, body: ReactNode) => <Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={key}>{body}</Shell>

  it("wi_ux2_01 not on the first view; on every route change after it", async () => {
    await render(shell("a", <h1>A</h1>))
    expect(document.activeElement).toBe(document.body)
    await render(shell("b", <h1>B</h1>))
    expect(document.activeElement?.textContent).toBe("B")
    expect(document.activeElement?.getAttribute("tabindex")).toBe("-1")
    await render(shell("b", <h1>B again</h1>))
    expect(document.activeElement?.textContent).toBe("B again")
  })

  it("wi_ux2_01 a heading that renders after its data loads still gets focus", async () => {
    await render(shell("a", <h1>A</h1>))
    await render(shell("b", <p>Loading</p>))
    expect(document.activeElement).toBe(document.body)
    await render(shell("b", <h1>Loaded</h1>))
    await act(async () => { await Promise.resolve() })
    expect(document.activeElement?.textContent).toBe("Loaded")
  })

  it("wi_ux2_01 a view that puts focus somewhere on purpose keeps it", async () => {
    await render(shell("a", <h1>A</h1>))
    await render(shell("b", <ClaimsFocus />))
    expect(document.activeElement).toBe(q('[data-testid="claimed"]'))
  })

  it("wi_ux2_01 not on the first view under StrictMode's double effects either", async () => {
    await render(<StrictMode>{shell("a", <h1>A</h1>)}</StrictMode>)
    expect(document.activeElement).toBe(document.body)
    await render(<StrictMode>{shell("b", <h1>B</h1>)}</StrictMode>)
    expect(document.activeElement?.textContent).toBe("B")
  })

  it("wi_ux2_01 a tab the user moved to keeps focus when the route follows it", async () => {
    const body = <><h1>Run</h1><div role="tablist"><button type="button" role="tab" data-testid="t1">1</button><button type="button" role="tab" data-testid="t2">2</button></div></>
    await render(shell("a", body))
    q('[data-testid="t2"]')!.focus()
    await render(shell("b", body))
    expect(document.activeElement).toBe(q('[data-testid="t2"]'))
  })

  it("wi_ux2_01 a heading that renders late doesn't take focus the user has moved meanwhile, even outside the view", async () => {
    const outside = document.createElement("button")
    document.body.appendChild(outside)
    try {
      await render(shell("a", <h1>A</h1>))
      await render(shell("b", <p>Loading</p>))
      outside.focus()
      await render(shell("b", <h1>Loaded</h1>))
      await act(async () => { await Promise.resolve() })
      expect(document.activeElement).toBe(outside)
    } finally {
      outside.remove()
    }
  })

  it("wi_ux2_01 a scope or run view says who answered; other views don't", async () => {
    await render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey="a"><h1>A</h1></Shell>)
    expect(q('[data-testid="g1e-answered-as"]')).toBeNull()
    await render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey="b" evalIdentity="app"><h1>B</h1></Shell>)
    expect(q('[data-testid="g1e-answered-as"]')!.dataset.identity).toBe("app")
    await render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey="c" evalIdentity={null}><h1>C</h1></Shell>)
    expect(q('[data-testid="g1e-answered-as"]')!.textContent).toBe("Answered as: not recorded")
  })
})
