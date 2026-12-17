// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { EvalRunStatus } from "@/types"
import { Card, CardGrid, Columns, CountChip, DataTable, PageHead, RunStatusPill, StatusPill } from "./visual"
import { RADIUS, TYPE, tabClass } from "./visual-tokens"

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
const q = (testId: string) => host.querySelector<HTMLElement>(`[data-testid="${testId}"]`)

describe("wi_ux2_10 the shared status pill (AC-WI-UX2-10.6, Visual rules: Status)", () => {
  it("wi_ux2_10 a pill is an icon, a word and a tone, fully rounded at 12 and weight 550, padded 2 by 8", async () => {
    await act(async () => root.render(<StatusPill tone="wrong" icon="✕" word="Wrong" data-testid="pill" />))
    const pill = q("pill")!
    expect(pill.textContent).toBe("✕ Wrong")
    expect(pill.getAttribute("data-tone")).toBe("wrong")
    expect(pill.querySelector("[aria-hidden]")?.textContent).toBe("✕")
    for (const cls of ["rounded-full", "text-[12px]", "font-[550]", "px-2", "py-0.5", "whitespace-nowrap"]) expect(pill.classList).toContain(cls)
  })

  it("wi_ux2_10 the neutral tone carries a border, and every tone is tinted", async () => {
    await act(async () => root.render(
      <>
        {(["right", "wrong", "warning", "info", "neutral", "accent"] as const).map((tone) => (
          <StatusPill key={tone} tone={tone} icon="•" word={tone} data-testid={`pill-${tone}`} />
        ))}
      </>,
    ))
    for (const tone of ["right", "wrong", "warning", "info", "neutral", "accent"]) expect(q(`pill-${tone}`)!.className).toMatch(/\bbg-/)
    expect(q("pill-neutral")!.classList).toContain("border")
    expect(q("pill-right")!.classList).not.toContain("border-default")
  })

  it.each<[EvalRunStatus, string, string]>([
    ["succeeded", "✓ Finished", "right"],
    ["partial", "⚠ Partial", "warning"],
    ["failed", "✕ Failed", "wrong"],
    ["cancelled", "– Cancelled", "neutral"],
    ["running", "◐ Running", "info"],
    ["queued", "◐ Waiting to start", "info"],
  ])("wi_ux2_10 a run's %s status is a pill: %s, %s", async (status, text, tone) => {
    await act(async () => root.render(<RunStatusPill status={status} data-testid="pill" />))
    expect(q("pill")!.textContent).toBe(text)
    expect(q("pill")!.getAttribute("data-tone")).toBe(tone)
    expect(q("pill")!.getAttribute("data-status")).toBe(status)
  })

  it("wi_ux2_10 a run pill can carry its own words (Finished in 17 min) and the baseline is the accent star", async () => {
    await act(async () => root.render(
      <>
        <RunStatusPill status="succeeded" word="Finished in 17 min" data-testid="took" />
        <RunStatusPill status="succeeded" baseline data-testid="base" />
      </>,
    ))
    expect(q("took")!.textContent).toBe("✓ Finished in 17 min")
    expect(q("base")!.textContent).toBe("★ Baseline")
    expect(q("base")!.getAttribute("data-tone")).toBe("accent")
  })
})

describe("wi_ux2_10 the shared page head (AC-WI-UX2-10.6, Visual rules: Page head, Type)", () => {
  it("wi_ux2_10 the title is the display font's H1 at 22, the subtitle 13 muted, the actions on the same row", async () => {
    await act(async () => root.render(
      <PageHead title="Questions" status={<StatusPill tone="right" icon="✓" word="Finished" />} subtitle="v3 · 60 questions" actions={<button type="button">Export</button>} titleTestId="t" subtitleTestId="s" />,
    ))
    const h1 = host.querySelector("h1")!
    expect(h1.getAttribute("data-testid")).toBe("t")
    for (const cls of ["font-display", "text-[22px]", "font-bold"]) expect(h1.classList).toContain(cls)
    expect(h1.textContent).toBe("Questions ✓ Finished")
    const sub = q("s")!
    for (const cls of ["text-[13px]", "text-muted"]) expect(sub.classList).toContain(cls)
    const row = h1.closest("[data-testid='g1e-page-head-row']")!
    expect(row.querySelector("button")?.textContent).toBe("Export")
  })

  it("wi_ux2_10 no subtitle and no actions render nothing for them", async () => {
    await act(async () => root.render(<PageHead title="Runs" titleTestId="t" subtitleTestId="s" />))
    expect(q("s")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-page-head-actions']")).toBeNull()
  })
})

describe("wi_ux2_10 the shared type scale and parts (AC-WI-UX2-10.6, Visual rules: Type, Numbers, Cards, Filters, Tabs, Tables)", () => {
  const classes = (el: Element | null) => [...(el?.classList ?? [])]

  it("wi_ux2_10 the type scale is the rules' steps: body 14, small and code 12.5, label 12, H2 17, H3 15, H4 13, figures 40 and 26", () => {
    expect(TYPE.body).toMatch(/\btext-\[14px\]/)
    expect(TYPE.small).toBe("text-[12.5px]")
    expect(TYPE.code).toBe("font-mono text-[12.5px]")
    expect(TYPE.label).toMatch(/text-\[12px\].*uppercase.*tracking-\[0\.04em\].*text-muted/)
    expect([TYPE.h2, TYPE.h3, TYPE.h4].map((h) => h.match(/text-\[(\d+)px\]/)?.[1])).toEqual(["17", "15", "13"])
    for (const h of [TYPE.h2, TYPE.h3, TYPE.h4]) expect(h).toMatch(/\bfont-display\b.*\bfont-bold\b/)
    expect(TYPE.figure).toMatch(/font-display text-\[40px\].*leading-none tracking-\[-0\.02em\] tabular-nums/)
    expect(TYPE.figure2).toMatch(/text-\[26px\].*tabular-nums/)
    expect(TYPE.table).toBe("text-[13px]")
    expect(RADIUS).toEqual({ control: "rounded-md", card: "rounded-lg", round: "rounded-full" })
  })

  it("wi_ux2_10 a card has the large radius (12) and 16 padding, not the app card's own radius", async () => {
    await act(async () => root.render(<Card data-testid="card" />))
    expect(classes(q("card"))).toEqual(expect.arrayContaining(["rounded-lg", "p-4", "border"]))
    expect(classes(q("card"))).not.toContain("rounded-xl")
  })

  it("wi_ux2_10 a card grid fills columns at least 340 wide, 16 apart; two columns become one below 860", async () => {
    await act(async () => root.render(<><CardGrid list data-testid="grid" /><Columns data-testid="cols" /></>))
    expect(q("grid")!.tagName).toBe("UL")
    expect(q("grid")!.className).toMatch(/gap-4 .*minmax\(min\(340px,100%\),1fr\)/)
    expect(classes(q("cols"))).toEqual(expect.arrayContaining(["gap-4", "min-[860px]:grid-cols-2"]))
  })

  it("wi_ux2_10 a count chip is 28 high, round, 12.5 with a tabular count; the chosen one accent-tinted with an accent border", async () => {
    await act(async () => root.render(<><CountChip selected label="Wrong" count={13} data-testid="on" /><CountChip selected={false} label="Right" count={33} data-testid="off" /></>))
    const on = q("on")!
    expect(on.getAttribute("aria-pressed")).toBe("true")
    expect(classes(on)).toEqual(expect.arrayContaining(["h-7", "rounded-full", "text-[12.5px]", "border-accent", "bg-accent/10"]))
    expect(on.querySelector(".tabular-nums")?.textContent).toBe("13")
    expect(on.textContent).toBe("Wrong 13")
    expect(q("off")!.getAttribute("aria-pressed")).toBe("false")
    expect(classes(q("off"))).not.toContain("border-accent")
  })

  it("wi_ux2_10 a tab is padded 10 by 12 and muted; the current one weight 600 with a 2 px accent bar", () => {
    expect(tabClass(true).split(" ")).toEqual(expect.arrayContaining(["px-3", "py-2.5", "border-b-2", "border-accent", "font-semibold", "text-primary"]))
    expect(tabClass(false).split(" ")).toEqual(expect.arrayContaining(["px-3", "py-2.5", "border-transparent", "text-muted"]))
    expect(tabClass(false)).not.toMatch(/font-semibold|border-accent/)
  })

  it("wi_ux2_10 a table is 13 text in a bordered frame with the large radius, its header 12 muted on the sunken background", async () => {
    await act(async () => root.render(<DataTable data-testid="table"><thead><tr><th>Run</th></tr></thead><tbody><tr><td>1</td></tr></tbody></DataTable>))
    const table = q("table")!
    expect(classes(table)).toEqual(expect.arrayContaining(["text-[13px]", "[&_thead]:bg-sunken", "[&_th]:text-[12px]", "[&_th]:text-muted"]))
    expect(classes(table)).not.toContain("text-sm")
    const frame = table.closest("[data-testid='g1e-table-frame']")!
    expect(classes(frame)).toEqual(expect.arrayContaining(["border", "rounded-lg"]))
  })
})
