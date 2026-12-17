// qa's F-064 fixture checks ("qa fixtures" step): the page renders the
// human's two M1 GET /config captures, scrubbed (tests/contract/g1e/fixtures/config_*.json),
// as Ready with 1 check pending and Start enabled; one required grant missing is Setup needed.
// The checklist is read on Setup and access (`?setup=1`), which opens it expanded; Start is the
// launch panel's, opened by a question set's Run benchmark.
// Runs against a frontend checkout: see tests/frontend/vitest.config.ts.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { GenieOneEval } from "@/pages/GenieOneEval"
import { QUESTION_SETS_EXAMPLE, runDetail, runSummary, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalConfig, GrantStatus } from "@/types"
import terminal from "../../contract/g1e/fixtures/config_terminal.json"
import installer from "../../contract/g1e/fixtures/config_installer.json"
import oneMissing from "../../contract/g1e/fixtures/config_one_missing.json"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

const GENIE_ONE = "eval_identity.genie_one_mcp.access"
// The verdict and its pending line (Setup reads "Ready to run", as the prototype does).
const READY = "Ready to run"
const PENDING = "1 check runs with the first run"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary()])
  api.listGenieOneEvalQuestionSets.mockResolvedValue(QUESTION_SETS_EXAMPLE)
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

/** A committed fixture without its `_source` note. */
function cfg(doc: object): GenieOneEvalConfig {
  const { _source, ...rest } = doc as { _source?: string }
  void _source
  return rest as unknown as GenieOneEvalConfig
}

/** The same capture as api 1.6 returns it before any run: the Genie One row from runs, the rest from /config. */
function asApi16(c: GenieOneEvalConfig): GenieOneEvalConfig {
  return {
    ...c,
    grants: c.grants.map((g): GrantStatus => ({
      ...g, source: g.id === GENIE_ONE ? "run" : "config", recorded_run_id: null, recorded_at: null,
    })),
  }
}

const accessOf = (c: GenieOneEvalConfig) =>
  ({ state: "ready" as const, config: c, error: null, checking: false, recheck: vi.fn(async () => {}) })

/** Setup and access, the checklist's screen. */
async function renderSetup(c: GenieOneEvalConfig) {
  await act(async () => root.render(<GenieOneEval access={accessOf(c)} onOpenRun={vi.fn()} onBackToRuns={() => {}} setup />))
  await settleLazyTabs()  // The screens past Home load lazily
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)

/** The run's question set, its Run benchmark pressed: the launch panel's Start. */
async function start(c: GenieOneEvalConfig): Promise<HTMLButtonElement> {
  await act(async () => root.render(
    <GenieOneEval access={accessOf(c)} onOpenRun={vi.fn()} onBackToRuns={() => {}} questionSet={runSummary().question_set_ref} onOpenSet={() => {}} />,
  ))
  await settleLazyTabs()  // The screens past Home load lazily
  await act(async () => (q("g1e-set-run") as HTMLButtonElement).click())
  const button = q("g1e-runs-start") as HTMLButtonElement | null
  expect(button).not.toBeNull()
  return button!
}

const CAPTURES: [string, GenieOneEvalConfig][] = [
  ["terminal", cfg(terminal)],
  ["installer", cfg(installer)],
  ["terminal (api 1.6)", asApi16(cfg(terminal))],
  ["installer (api 1.6)", asApi16(cfg(installer))],
]

describe("wi_m1_24 qa fixtures: the human's M1 /config captures (F-064)", () => {
  it.each(CAPTURES)("wi_m1_24 the %s capture is every grant ok but the Genie One row unknown", (_, c) => {
    expect(c.can_start).toBe(true)
    expect(c.grants).toHaveLength(8)
    expect(c.grants.filter((g) => g.status !== "ok").map((g) => [g.id, g.status])).toEqual([[GENIE_ONE, "unknown"]])
  })

  it.each(CAPTURES)("wi_m1_24 the %s capture renders Ready with 1 check pending on Setup, its groups closed, Start enabled", async (_, c) => {
    await renderSetup(c)
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-summary")?.textContent).toBe(READY)
    expect(q("g1e-setup-pending")?.textContent).toBe(PENDING)
    expect(host.textContent).not.toContain("Setup needed")
    // A check only the first run settles (api 1.6, source run) doesn't open Needed to run;
    // before 1.6 the row reads as a probe the app couldn't answer, so it opens, as the header shows "Setup: ?".
    const byRun = c.grants.find((g) => g.id === GENIE_ONE)!.source === "run"
    expect(q("g1e-setup-group-needed")?.getAttribute("data-open")).toBe(byRun ? "false" : "true")
    if (byRun) await act(async () => (q("g1e-setup-group-needed-toggle") as HTMLButtonElement).click())
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.getAttribute("data-status")).toBe("unknown")
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.textContent).toMatch(/first run checks it/)  // either capture's words: "Not checked yet: …" or an undecided probe's "Can't verify yet; …"
    expect((await start(c)).disabled).toBe(false)
  })

  it.each([
    ["terminal, one required grant missing", cfg(oneMissing)],
    ["terminal, one required grant missing (api 1.6)", asApi16(cfg(oneMissing))],
  ])("wi_m1_24 the %s capture is Setup needed, Needed to run open, its SQL under Request access, and Start disabled", async (_, c) => {
    await renderSetup(c)
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("needed")
    expect(host.textContent).toContain("Setup needed")
    expect(host.textContent).not.toContain(READY)
    expect(q("g1e-setup-group-needed")?.getAttribute("data-open")).toBe("true")
    expect(q("g1e-setup-grant-app_sp.job.can_manage")?.getAttribute("data-status")).toBe("missing")
    const job = c.grants.find((g) => g.id === "app_sp.job.can_manage")!
    // A pre-1.10 capture has no caller_is_admin: read-only, so the SQL is Request access's, never Show SQL.
    expect(q("g1e-setup-show-sql-app_sp.job.can_manage")).toBeNull()
    await act(async () => (q("g1e-setup-request-access") as HTMLButtonElement).click())
    expect(q("g1e-setup-request-sql")?.textContent).toContain(job.grant_sql)
    expect((await start(c)).disabled).toBe(true)
  })
})
