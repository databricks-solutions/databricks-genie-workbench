// @vitest-environment jsdom
/**
 * built-shot source (not a unit test): renders the Scope check's four states from the d4 test fixtures
 * (Thin, Thin with its table list opened, Ready, Can't plan) and writes each state's DOM into X3_SHOT_DIR for
 * Harness/human/ux/frames/capture_frames.py (--scope-check-built). Skipped unless X3_SHOT_DIR is set, so a plain
 * vitest run never touches it. Run only through test-support/vitest.shots.config.ts.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { act, type ReactElement } from "react"
import { createRoot } from "react-dom/client"
import { describe, expect, it } from "vitest"
import type { Resolution, ScopeCheck } from "@/types"
import { RESOLUTION_EXAMPLE } from "@/components/genie-one-eval/fixtures-m3"
import { ScopeCheckPanel } from "@/components/genie-one-eval/scope/ScopeCheckPanel"

const THRESHOLDS = { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" } as const
const FORECAST = {
  questions: 24, held_out: 4, certified: 0.1, defined: 0.07, inferred: 0.83, strong: 0.17,
  inferred_questions: 20, not_built: 6,
}
const TABLE = (ref: string, questions: number, after: number | null = 0.71) => ({
  action: "add_measure_definition" as const, owner_role: "metric_view_author" as const, asset_ref: ref, grant: null,
  questions, raises_to: "defined" as const, strong_share_after: after,
})
const WIDEN = { action: "widen_scope" as const, owner_role: "question_set_author" as const, asset_ref: null, grant: null, questions: null, raises_to: null, strong_share_after: null }

/** The d4 test's THIN fixture (ScopeCheckPanel.d4.test.tsx), unchanged. */
const check = (overrides: Partial<ScopeCheck> = {}): ScopeCheck => ({
  verdict: "thin", refusal: null, forecast: FORECAST, thresholds: THRESHOLDS,
  reasons: [
    { code: "few_questions", number: 24, actions: [WIDEN] },
    { code: "low_strong_share", number: 0.17, actions: [TABLE("main.demo.example_table_01", 2), TABLE("main.demo.example_table_02", 1)] },
  ],
  ...overrides,
} as ScopeCheck)

describe.skipIf(!process.env.X3_SHOT_DIR)("Scope check built shots (DOM source)", () => {
  it("writes each state's DOM", async () => {
    const dir = process.env.X3_SHOT_DIR!
    mkdirSync(dir, { recursive: true })
    ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
    const tooLarge: Resolution = { ...RESOLUTION_EXAMPLE, assets: [], excluded: [], error: { code: "scope_too_large", count: 1240, cap: 500 } }
    const cases: { name: string; node: () => ReactElement }[] = [
      { name: "thin", node: () => <ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check()} onRecheck={() => {}} /> },
      {
        name: "ready",
        node: () => <ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({ verdict: "adequate", reasons: [], forecast: { ...FORECAST, questions: 31, held_out: 6, strong: 0.72, inferred_questions: 0, not_built: 0 } })} onRecheck={() => {}} />,
      },
      {
        name: "cant-plan",
        node: () => <ScopeCheckPanel resolution={tooLarge} check={check({ verdict: "not_plannable", refusal: "scope_too_large", reasons: [] })} onRecheck={() => {}} onBackToChoose={() => {}} />,
      },
    ]
    const states: Record<string, string> = {}
    for (const c of cases) {
      const host = document.createElement("div")
      document.body.appendChild(host)
      const root = createRoot(host)
      await act(async () => root.render(c.node()))
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
      states[c.name] = host.innerHTML
      await act(async () => root.unmount())
      host.remove()
    }
    // Thin with its table list opened (1b) is the same DOM; the capture opens the list.
    states["thin-open"] = states.thin
    for (const [name, html] of Object.entries(states)) writeFileSync(join(dir, `${name}.html`), html)
    expect(Object.keys(states)).toHaveLength(4)
  })
})
