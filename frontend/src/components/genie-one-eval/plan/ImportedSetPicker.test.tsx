// @vitest-environment jsdom
/**
 * AC-WI-UX2-11.7's "Imported question set (optional)" on fixtures (daily item 24): one set per kind, as the
 * Benchmark's line reads. PlanGrid's tests cover it on the plan (api 1.43). Hand-written data.
 */
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ImportedSets, QuestionSetInfo } from "@/types"
import { findings, screenText } from "../v2/quality-rules"
import { ImportedSetPicker, NO_SET_TO_ADD_TEXT, SETS_UNREAD_TEXT } from "./ImportedSetPicker"
import { NO_IMPORTED_SETS, addableSetsOf, importedSetLineText, importedSetOf } from "./plan-view"

const SHA_A = "ab".repeat(32)
const SHA_B = "cd".repeat(32)
const info = (over: Partial<QuestionSetInfo>): QuestionSetInfo => ({
  ref: "/Volumes/main/demo/sets/q4-finance.yaml", name: "q4-finance", scope: "finance", kind: "target",
  question_count: 12, version: SHA_A, error: null, ...over,
})
const TARGET = info({})
const NEVER = info({ ref: "/Volumes/main/demo/sets/margin-guard.yml", name: "margin-guard", kind: "must_never_break", question_count: 5, version: SHA_B })
const BROKEN = info({ ref: "/Volumes/main/demo/sets/broken.yaml", name: "broken", error: "questions[2]: no question" })
const NO_KIND = info({ ref: "/Volumes/main/demo/sets/loose.yaml", name: "loose", kind: null })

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

const changes = vi.fn()
function Harness({ sets, start = NO_IMPORTED_SETS }: { sets: readonly QuestionSetInfo[] | null; start?: ImportedSets }) {
  const [value, setValue] = useState(start)
  return <ImportedSetPicker sets={sets} value={value} onChange={(next) => { changes(next); setValue(next) }} />
}
async function show(sets: readonly QuestionSetInfo[] | null, start?: ImportedSets) {
  changes.mockClear()
  await act(async () => root.render(<Harness sets={sets} start={start} />))
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const lines = () => [...host.querySelectorAll('[data-testid="g1e-plan-imported-line"]')].map((el) => el.firstChild?.textContent)
const click = async (id: string) => { await act(async () => q(id)!.click()) }
async function pick(ref: string) {
  const select = q("g1e-plan-imported-select") as HTMLSelectElement
  await act(async () => {
    select.value = ref
    select.dispatchEvent(new Event("change", { bubbles: true }))
  })
}

describe("wi_ux2_11 Plan step: an imported question set (AC-WI-UX2-11.7, on fixtures)", () => {
  it("wi_ux2_11 with none, each kind reads none and + Add offers the sets that can be imported", async () => {
    await show([TARGET, NEVER, BROKEN, NO_KIND])
    expect(lines()).toEqual(["What we want: none", "Must never break: none"])
    await click("g1e-plan-imported-add")
    const options = [...(q("g1e-plan-imported-select") as HTMLSelectElement).options].map((o) => o.textContent)
    expect(options).toEqual(["Choose a question set", "What we want: q4-finance.yaml (12)", "Must never break: margin-guard.yml (5)"])
  })

  it("wi_ux2_11 adding a set puts it under its kind, as the Benchmark's line reads, and offers only the other kind", async () => {
    await show([TARGET, NEVER])
    await click("g1e-plan-imported-add")
    await pick(TARGET.ref)
    await click("g1e-plan-imported-confirm")
    expect(changes).toHaveBeenLastCalledWith({
      target: { kind: "target", file: "q4-finance.yaml", ref: TARGET.ref, version: SHA_A, question_count: 12 },
      must_never_break: null,
    })
    expect(lines()).toEqual(["What we want: q4-finance.yaml (12)", "Must never break: none"])
    await click("g1e-plan-imported-add")
    const options = [...(q("g1e-plan-imported-select") as HTMLSelectElement).options].map((o) => o.value)
    expect(options).toEqual(["", NEVER.ref])
  })

  it("wi_ux2_11 with one of each, + Add is gone; Remove takes one off", async () => {
    const both: ImportedSets = { target: importedSetOf(TARGET), must_never_break: importedSetOf(NEVER) }
    await show([TARGET, NEVER], both)
    expect(q("g1e-plan-imported-add")).toBeNull()
    await click("g1e-plan-imported-remove-must_never_break")
    expect(changes).toHaveBeenLastCalledWith({ target: both.target, must_never_break: null })
    expect(lines()).toEqual(["What we want: q4-finance.yaml (12)", "Must never break: none"])
  })

  it("wi_ux2_11 with nothing importable, it says why and + Add is off", async () => {
    await show([BROKEN, NO_KIND])
    expect((q("g1e-plan-imported-add") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-plan-imported-none")?.textContent).toBe(NO_SET_TO_ADD_TEXT)
    expect(q("g1e-plan-imported-none")?.closest("details")?.open).toBe(false)
  })

  it("wi_ux2_11 a list that can't be read says so, and offers no + Add", async () => {
    await show(null)
    expect(q("g1e-plan-imported-unread")?.textContent).toBe(SETS_UNREAD_TEXT)
    expect(q("g1e-plan-imported-add")).toBeNull()
  })

  it("wi_ux2_11 a set without a readable file, count or version is never offered", () => {
    expect(importedSetOf(info({ ref: "dataset_finance" }))).toBeNull()
    expect(importedSetOf(info({ question_count: null }))).toBeNull()
    expect(importedSetOf(info({ question_count: 0 }))).toBeNull()
    expect(importedSetOf(info({ version: null }))).toBeNull()
    expect(importedSetOf(info({ version: "not-a-sha" }))).toBeNull()
    expect(addableSetsOf([TARGET, NEVER], { target: importedSetOf(TARGET), must_never_break: null }).map((s) => s.ref)).toEqual([NEVER.ref])
    expect(importedSetLineText("must_never_break", null)).toBe("Must never break: none")
  })

  it("wi_ux2_11 the imported set passes the quality gate", async () => {
    await show([TARGET, NEVER])
    await click("g1e-plan-imported-add")
    expect(findings(screenText(host))).toEqual([])
  })
})
