// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  AI_GATEWAY_GRANT,
  CONFIG_EXAMPLE,
  QUESTION_SETS_EXAMPLE,
  RUN_ID,
  config,
  runDetail,
  runSummary,
  settleLazyTabs,
} from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { runLabel } from "@/lib/genie-one-eval-v2"
import type { EvalTab } from "@/lib/navigation"
import type { GenieOneEvalConfig } from "@/types"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listBenchmarks: vi.fn(),  // BH-1 phase 1: Home's and the run crumb's one reader
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneEval } from "./GenieOneEval"

// Every grant ok: the checklist reads Ready.
const READY = config({ grants: [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT] })

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary()])
  api.listGenieOneEvalQuestionSets.mockResolvedValue(QUESTION_SETS_EXAMPLE)
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listBenchmarks.mockResolvedValue([{ benchmark_id: "set_0123456789ab", name: "finance-revenue", owner: "", source: "imported",
    origin: "imported", question_set_ref: runDetail().run.question_set_ref, kind: "target", scope_id: null, latest_version: 1,
    created_at: "1970-01-01T00:00:00Z" }])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

function access(cfg: GenieOneEvalConfig | null = READY): GenieOneEvalAccess {
  return { state: "ready", config: cfg, error: null, checking: false, recheck: vi.fn(async () => {}) }
}

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null
const crumbs = () => [...host.querySelectorAll('[data-testid="g1e-breadcrumb"] li:not([aria-hidden])')].map((li) => li.textContent)
const current = () => host.querySelector('[data-testid="g1e-breadcrumb"] [aria-current="page"]')?.textContent

interface RouteProps { runId?: string; evalTab?: EvalTab; setup?: boolean }

async function render(props: RouteProps, onBackToRuns = vi.fn()) {
  await act(async () => root.render(
    <GenieOneEval access={access()} onOpenRun={() => {}} onBackToRuns={onBackToRuns} onEvalTabChange={() => {}} {...props} />,
  ))
  await settleLazyTabs()
  return onBackToRuns
}

describe("wi_ux2_01 every Genie One Eval view sits in the shell", () => {
  it("wi_ux2_01 Home: no breadcrumb (walk W13: its heading already names the page), and nothing says who answered", async () => {
    await render({})
    expect(q("g1e-breadcrumb")).toBeNull()
    expect(q("g1e-shell")!.querySelector("h1")?.textContent).toBe("Genie One Eval")
    expect(q("g1e-answered-as")).toBeNull()
  })

  it("wi_ux2_01 Home sits in the shell, and a v1 view whose replacement hasn't landed is still reachable inside it (AC-WI-UX2-01.8)", async () => {
    await render({})
    expect(q("g1e-shell")!.contains(q("g1e-benchmarks"))).toBe(true)  // Home lists benchmarks
    expect(q("g1e-shell")!.querySelector("h1")?.textContent).toBe("Genie One Eval")
    await render({ setup: true })
    expect(q("g1e-shell")!.contains(q("g1e-setup"))).toBe(true)
  })

  it("wi_ux2_01 Setup and access opens the checklist, and its crumb leads back Home", async () => {
    const onBack = await render({ setup: true })
    expect(crumbs()).toEqual(["Genie One Eval", "Setup and access"])
    expect(q("g1e-setup")?.dataset.state).toBe("ready")
    expect(q("g1e-setup-group-needed")).not.toBeNull()
    const home = host.querySelector('[data-testid="g1e-breadcrumb"] a') as HTMLAnchorElement
    expect(home.getAttribute("href")).toBe("/?view=genie-one-eval")
    await act(async () => home.click())
    expect(onBack).toHaveBeenCalledTimes(1)
  })

  it("wi_ux2_01 Home shows no checklist: setup is the header indicator only", async () => {
    await render({})
    expect(q("g1e-benchmarks")).not.toBeNull()  // Home lists benchmarks
    expect(q("g1e-setup")).toBeNull()
  })

  it("wi_ux2_01 Setup and access reached from Home opens the checklist, and the user can open and close each group", async () => {
    await render({})
    await render({ setup: true })
    const toggle = () => q("g1e-setup-group-needed-toggle")
    expect(toggle()?.getAttribute("aria-expanded")).toBe("false")
    await act(async () => toggle()!.click())
    expect(toggle()?.getAttribute("aria-expanded")).toBe("true")
    await act(async () => toggle()!.click())
    expect(toggle()?.getAttribute("aria-expanded")).toBe("false")
  })

  it("wi_ux2_01 (BH-1) a run: Genie One Eval › its benchmark › Run of {start}, once it loads", async () => {
    let resolve!: (v: unknown) => void
    api.getGenieOneEvalRun.mockReturnValue(new Promise((r) => { resolve = r }))
    await render({ runId: RUN_ID, evalTab: "questions" })
    expect(crumbs()).toEqual(["Genie One Eval", "Run"])
    expect(q("g1e-answered-as")).toBeNull()
    await act(async () => resolve(runDetail({ asks_failed: 0 }, { status: "succeeded" })))
    await settleLazyTabs()
    const run = runDetail().run
    // Its benchmark's current name, as the one reader lists it, not the name stored on the run (batch C review P2).
    expect(crumbs()).toEqual(["Genie One Eval", "finance-revenue", runLabel(run.started_at)])
    expect(current()).toBe(runLabel(run.started_at))
  })

  it("NIGHT-1 a question's full view: the crumb gains Questions, which steps back to the run's list", async () => {
    // The human'sone small expand button in, and no way back. The crumb names the list it came from.
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
    const onQuestionsRouteChange = vi.fn()
    await render({ runId: RUN_ID, evalTab: "questions", questionsRoute: { question: "q-1", questionPage: true, filters: ["is:wrong"] },
      onQuestionsRouteChange })
    await settleLazyTabs()
    const run = runDetail().run
    expect(crumbs()).toEqual(["Genie One Eval", "finance-revenue", runLabel(run.started_at), "Questions", "Question"])
    const questions = [...host.querySelectorAll<HTMLAnchorElement>('[data-testid="g1e-breadcrumb"] a')].find((a) => a.textContent === "Questions")!
    await act(async () => questions.click())
    expect(onQuestionsRouteChange).toHaveBeenCalledWith({ filters: ["is:wrong"], sort: undefined })
  })

  it("wi_ux2_01 a run whose benchmark is no longer listed names it by the name stored on the run", async () => {
    api.listBenchmarks.mockResolvedValue([])
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
    await render({ runId: RUN_ID, evalTab: "questions" })
    const run = runDetail().run
    expect(crumbs()).toEqual(["Genie One Eval", run.question_set_name, runLabel(run.started_at)])
  })

  it("wi_ux2_01 a run says who answered: an app run, before asking groups, is labelled with ⚠", async () => {
    await render({ runId: RUN_ID })
    await settleLazyTabs()
    expect(runDetail().run.eval_identity).toBe("app")
    const line = q("g1e-answered-as")!
    expect(line.dataset.identity).toBe("app")
    expect(line.querySelector('[role="img"]')?.getAttribute("aria-label")).toBe("warning")
  })

  it("wi_ux2_01 a group run says so, by its asking group", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded", eval_identity: "group", eval_principal_name: "g1e-finance-eval" }))
    await render({ runId: RUN_ID })
    await settleLazyTabs()
    expect(q("g1e-answered-as")!.dataset.identity).toBe("group")
    expect(q("g1e-answered-as")!.textContent).toBe("Asked as the asking group (g1e-finance-eval)")
  })

  it("wi_ux2_01 opening a run from Home moves focus to the run's heading", async () => {
    function Routed() {
      const [runId, setRunId] = useState<string | undefined>()
      return (
        <>
          <button type="button" data-testid="open" onClick={() => setRunId(RUN_ID)} />
          <GenieOneEval access={access()} runId={runId} onOpenRun={setRunId} onBackToRuns={() => setRunId(undefined)} />
        </>
      )
    }
    await act(async () => root.render(<Routed />))
    const open = q("open")!
    open.focus()
    await act(async () => open.click())
    await settleLazyTabs()
    expect(document.activeElement?.tagName).toBe("H1")
    expect(document.activeElement?.textContent).toBe(`${runLabel(runDetail().run.started_at)} ✓ Finished in 10 min`)
  })

  it("wi_ux2_01 an arrow key in the run's tabs keeps focus on the tab it moved to, not the heading", async () => {
    function Tabbed() {
      const [evalTab, setEvalTab] = useState<EvalTab>("overview")
      return <GenieOneEval access={access()} runId={RUN_ID} evalTab={evalTab} onEvalTabChange={setEvalTab} onOpenRun={() => {}} onBackToRuns={() => {}} />
    }
    await act(async () => root.render(<Tabbed />))
    await settleLazyTabs()
    const first = q("g1e-detail-tab-overview")!
    first.focus()
    await act(async () => { first.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true })) })
    await settleLazyTabs()
    expect(document.activeElement).toBe(q("g1e-detail-tab-questions"))
    expect(q("g1e-detail-tab-questions")!.getAttribute("aria-selected")).toBe("true")
  })

  it("wi_ux2_01 pressing Setup again on Setup reopens a closed group that needs attention and moves focus to it", async () => {
    const optionalMissing = config({ grants: [CONFIG_EXAMPLE.grants[0], { ...AI_GATEWAY_GRANT, status: "missing" }] })
    await act(async () => root.render(
      <GenieOneEval access={access(optionalMissing)} onOpenRun={() => {}} onBackToRuns={() => {}} setup />,
    ))
    const toggle = () => q("g1e-setup-group-improves-toggle")
    expect(toggle()?.getAttribute("aria-expanded")).toBe("true")
    await act(async () => toggle()!.click())
    expect(toggle()?.getAttribute("aria-expanded")).toBe("false")
    await act(async () => root.render(
      <GenieOneEval access={access(optionalMissing)} onOpenRun={() => {}} onBackToRuns={() => {}} setup setupRequest={1} />,
    ))
    expect(toggle()?.getAttribute("aria-expanded")).toBe("true")
    expect(document.activeElement).toBe(q("g1e-setup"))
  })
})
