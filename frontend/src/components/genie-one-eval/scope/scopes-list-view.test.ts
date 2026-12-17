// a scope row's rules, as plain functions.
import { describe, expect, it } from "vitest"
import type { ScopeSummary } from "@/types"
import { GLOSSARY, termTokens } from "@/lib/genie-one-eval-glossary"
import {
  STATUS_DISPLAY,
  holdsChips,
  resultParts,
  scopeStatus,
  statusDetail,
} from "./scopes-list-view"

const base: ScopeSummary = {
  scope_id: "retail-sales", version: 3, created_by: "ana@example.com", created_at: "2026-12-01T09:00:00Z",
  resolved: true, plan_version: 1, benchmark_version: 3, name: "Retail sales",
  domains: [{ tag_key: "sales", name: "Sales" }], contains: { catalogs: [], schemas: ["demo_retail.sales"] },
  asset_counts: { scope_version: 3, table: 14, view: 3, metric_view: 2, genie_agent: 1, dashboard: 1 },
  benchmark_items: 32, scope_check: { verdict: "adequate", refusal: null, questions: 32, held_out: 6 },
  latest_run: { run_id: "r-1", status: "succeeded", started_at: "2026-12-02T10:00:00Z", finished_at: "2026-12-02T10:40:00Z",
    triggered_by: "ana@example.com", headline: { value: 0.85, evaluable: 20, total: 23 },
    certified: { value: 0.875, evaluable: 16, total: 16 }, defined: { value: 0.75, evaluable: 4, total: 4 },
    change_pts: 3, fixes_waiting: 2 },
  active: null,
}
const row = (over: Partial<ScopeSummary>): ScopeSummary => ({ ...base, ...over })

describe("lane B24 the Scopes list's rules", () => {
  it("a row's status uses the glossary's words, running work first", () => {
    expect(scopeStatus(base)).toBe("ready")
    expect(scopeStatus(row({ scope_check: { verdict: "thin", refusal: null, questions: 18, held_out: 3 } }))).toBe("thin")
    expect(scopeStatus(row({ scope_check: { verdict: "not_plannable", refusal: "semantics_missing", questions: null, held_out: null } }))).toBe("cant_plan")
    expect(scopeStatus(row({ resolved: false, scope_check: null, asset_counts: null }))).toBe("not_resolved")
    expect(scopeStatus(row({ active: { kind: "run", run_id: "r-2", started_at: "2026-12-02T11:00:00Z" } }))).toBe("running")
    expect(scopeStatus(row({ active: { kind: "generate", run_id: "g-1", started_at: "2026-12-02T11:00:00Z" } }))).toBe("generating")
  })

  it("what a scope holds and its result read as the mock draws them", () => {
    expect(holdsChips(base).map((c) => c.label)).toEqual(["14 tables", "3 views", "2 metric views", "1 Genie Agent", "1 dashboard"])
    expect(holdsChips(base).filter((c) => c.found).map((c) => c.label)).toEqual(["1 Genie Agent", "1 dashboard"])
    const parts = resultParts(base)!
    expect([parts.percent, parts.ofText, parts.levelsText, parts.changeText]).toEqual(
      ["85%", "17 of 20", "Certified 14 of 16 · Defined 3 of 4", "▲ 3 pts vs baseline"])
    expect(resultParts(row({ latest_run: { ...base.latest_run!, change_pts: -8 } }))!.changeText).toBe("▼ 8 pts vs baseline")
    expect(resultParts(row({ latest_run: { ...base.latest_run!, change_pts: 0 } }))!.changeText).toBe("● no change vs baseline")
    expect(resultParts(row({ latest_run: null }))).toBeNull()
  })

  it("the status line under each pill", () => {
    expect(statusDetail(base)).toBe("2 fixes waiting")
    expect(statusDetail(row({ scope_check: { verdict: "thin", refusal: null, questions: 18, held_out: 3 } }))).toBe("18 questions, 3 held out")
    expect(statusDetail(row({ scope_check: { verdict: "not_plannable", refusal: "scope_empty", questions: null, held_out: null } })))
      .toBe("The scope resolved to no assets.")  // the recorded refusal's own words
  })

  it("counts from an older resolution say which version, and a row from an older backend says it wasn't read", () => {
    const stale = row({ version: 4, asset_counts: { ...base.asset_counts!, scope_version: 3 } })
    expect(holdsChips(stale).at(-1)).toEqual({ label: "as of version 3", found: false, note: true })
    const old: ScopeSummary = { scope_id: "old", version: 1, created_by: "x", created_at: "2026-11-01T09:00:00Z", resolved: true,
      plan_version: null, benchmark_version: null }
    expect(holdsChips(old)).toEqual([])
    // Lane Q26i (a row with no scope check never reads Ready.
    expect(scopeStatus(old)).toBe("not_checked")
  })
})

describe("lane Q26i (pre-walk review 2 A17): the status words are the glossary's, and a scope with no check isn't Ready", () => {
  it("a resolved scope with no scope check (resolved before it existed) reads Not checked, and says what to do", () => {
    const unchecked = row({ scope_check: null, latest_run: null })
    expect(scopeStatus(unchecked)).toBe("not_checked")
    expect(STATUS_DISPLAY.not_checked.word).toBe("Not checked")
    expect(statusDetail(unchecked)).toBe("Resolved before the scope check existed. Resolve it again to check it.")
  })

  it("every status word but Running and Generating is a glossary term", () => {
    for (const status of ["ready", "thin", "cant_plan", "not_resolved", "not_checked"] as const) {
      const word = STATUS_DISPLAY[status].word
      expect(termTokens(word).map((t) => t.key), word).toEqual([`scope_${status}`])
      expect(GLOSSARY.find((e) => e.key === `scope_${status}`)?.term, status).toBe(word)
    }
  })

  it("the words' patterns stay on the words: a sentence that only says ready or thin finds no term", () => {
    expect(termTokens("Ready to paste").map((t) => t.key)).not.toContain("scope_ready")
    expect(termTokens("a thin line").map((t) => t.key)).not.toContain("scope_thin")
    expect(termTokens("Not checked yet: your first run checks it").map((t) => t.key)).not.toContain("scope_not_checked")
  })
})
