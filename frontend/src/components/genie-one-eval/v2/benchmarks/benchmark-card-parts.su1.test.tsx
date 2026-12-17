// @vitest-environment jsdom
/**
 * SU-1 (a): a benchmark home card's long names don't overflow. The origin pill ("Generated from
 * <scope>") truncates with an ellipsis and carries the full text as its title; the card's title wraps at word boundaries
 * and breaks inside a word only when one word is longer than the line. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"

import { BenchmarkTitle, OriginPill } from "./benchmark-card-parts"

const LONG = "Synthetic Regional Airline Loyalty Programme Benchmark For The Q4 Partner Scope Review Cycle"
const GENERATED = { origin: "generated" as const, source: "generated" as const, name: LONG, kind: null }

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

const q = (testId: string) => host.querySelector<HTMLElement>(`[data-testid='${testId}']`)

describe("SU-1 (a): the origin pill truncates, and its title is the full text", () => {
  it("the pill's word is truncated with an ellipsis, and the pill carries the full origin as its title", async () => {
    await act(async () => root.render(<OriginPill benchmark={GENERATED} />))
    const pill = q("g1e-benchmarks-origin-pill")!
    expect(pill.getAttribute("title")).toBe(`Generated from ${LONG}`)
    expect(pill.className).toContain("max-w-full")
    expect(pill.className).toContain("min-w-0")
    const word = pill.querySelector<HTMLElement>("[data-testid='g1e-benchmarks-origin-word']")!
    expect(word.className).toContain("truncate")
    expect(word.textContent).toBe(`Generated from ${LONG}`)
  })

  it("a short origin needs no truncation and keeps the same title", async () => {
    await act(async () => root.render(<OriginPill benchmark={{ ...GENERATED, name: "Scope A" }} />))
    expect(q("g1e-benchmarks-origin-pill")!.getAttribute("title")).toBe("Generated from Scope A")
  })
})

describe("SU-1 (a): the card title wraps at word boundaries", () => {
  it("the title button breaks only a word longer than the line, never mid-word for every line", async () => {
    await act(async () => root.render(<BenchmarkTitle name={LONG} onOpen={() => {}} />))
    const button = q("g1e-benchmarks-open")!
    expect(button.className).toContain("break-words")
    expect(button.className).not.toContain("wrap-anywhere")
    expect(button.className).not.toContain("break-all")
    expect(button.textContent).toBe(LONG)
  })
})
