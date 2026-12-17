// @vitest-environment jsdom
/**
 * Lane M's built-shot source (not a unit test): renders the legible path map from the Path map fixture (the run map
 * focused on Question 7, the whole run, and Question 7's own map with its Route flow) and writes each state's DOM
 * into M_SHOT_DIR, for a browser to capture beside the approved mock (human/ux/mocks/path-map-legible.html). Skipped
 * unless M_SHOT_DIR is set, so a plain vitest run never touches it. Run only through test-support/vitest.shots.config.ts.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { act, type ReactElement } from "react"
import { createRoot } from "react-dom/client"
import { describe, expect, it, vi } from "vitest"
import { FIXTURE_V2 as F } from "@/components/genie-one-eval/v2/fixtures-v2"
import { HELD_OUT, Q7, RUN_MAP, pathMapDetail, q7Detail } from "@/components/genie-one-eval/v2/pathmap/fixtures-pathmap"
import { QuestionPathMapView } from "@/components/genie-one-eval/v2/pathmap/QuestionPathMap"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PathMapTab } from "@/components/genie-one-eval/v2/pathmap/PathMapTab"

const noop = () => {}

describe.skipIf(!process.env.M_SHOT_DIR)("Path map built shots (DOM source)", () => {
  it("writes each state's DOM", async () => {
    const dir = process.env.M_SHOT_DIR!
    mkdirSync(dir, { recursive: true })
    ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail() })
    const tab = () => (
      <PathMapTab runId={F.current.run_id} detail={pathMapDetail()} stopped={false} heldOut={HELD_OUT} questionId={Q7}
        onQuestionChange={noop} onOpenQuestion={noop} onOpenFix={noop} onOpenQuestions={noop} onForbidden={noop} />
    )
    const cases: { name: string; node: () => ReactElement; after?: (host: HTMLElement) => Promise<void> }[] = [
      { name: "run-map-focused", node: tab },
      {
        name: "run-map-whole-run", node: tab,
        after: async (host) => { await act(async () => host.querySelectorAll<HTMLButtonElement>("[data-testid='g1e-pathmap-focus'] button")[1].click()) },
      },
      { name: "question-map", node: () => <QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} /> },
      { name: "question-route-flow", node: () => <QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} initialView="route" /> },
    ]
    for (const c of cases) {
      const host = document.createElement("div")
      document.body.appendChild(host)
      const root = createRoot(host)
      await act(async () => root.render(c.node()))
      for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
      if (c.after) await c.after(host)
      // With M_SHOT_CSS (the app's built stylesheet), each state is a whole page a browser can open as it is.
      const css = process.env.M_SHOT_CSS
      const page = css
        ? `<!doctype html><html lang="en"><head><meta charset="utf-8"><link rel="stylesheet" href="${css}"></head>`
          + `<body class="bg-[var(--bg-primary)] text-primary"><main style="padding:24px;max-width:1340px">${host.innerHTML}</main></body></html>`
        : host.innerHTML
      writeFileSync(join(dir, `${c.name}.html`), page)
      await act(async () => root.unmount())
      host.remove()
    }
    expect(cases).toHaveLength(4)
  })
})
