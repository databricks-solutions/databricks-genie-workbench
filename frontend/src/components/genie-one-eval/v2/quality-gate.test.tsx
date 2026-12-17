// @vitest-environment jsdom
/**
 * AC-WI-UX2-10.1, 10.2, 10.6: the quality gate's offline legs, over every
 * screen and state rendered from the fixture, and slice 1's New scope steps
 * and Benchmark (UX-v2-11, 13). The rules are `quality-rules.ts`'s, with
 * ADR-058's words. The deployed legs (10.3 axe and
 * Lighthouse, 10.4 speed, 10.5 the fidelity sheets) run on dev.
 *
 * A screen the build doesn't meet yet is a "not yet" test with its reason that
 * pins exactly what it shows today, so a fix or a new violation turns it red.
 * Not `it.fails`: that passes on any failure, a broken render included.
 */
import { readFileSync, readdirSync } from "node:fs"
import { dirname, join, relative } from "node:path"
import { fileURLToPath } from "node:url"
import { act, type ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { EvalQuestionsRoute, ScopeTab } from "@/lib/navigation"
import { QUESTION_DETAIL_EXAMPLE, runProgress, settleLazyTabs } from "../fixtures"
import type { BenchmarkItem, BenchmarkVersionInfo, GenieOneEvalConfig, KeyStrength, LevelScorecard, RunSummary, ScopeAccess } from "@/types"
import { SCOPE_ASSET_OPTIONS, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE, patternList } from "../fixtures-m3"
import { SetupChecklist } from "../SetupChecklist"
import { PERSONA_SUGGESTIONS, SETUP_SHARED, SETUP_WORKSPACE_LOCAL, persona, registry, suggestionsEmpty } from "../personas/fixtures-personas"
import { SUGGESTIONS_REASON_TEXT } from "../personas/personas-copy"
import { FIXTURE_V2 as F } from "./fixtures-v2"
import { RUN_MAP } from "./pathmap/fixtures-pathmap"
import { OLD_WORDS, findings, primaries, screenText } from "./quality-rules"
import { a11yFindings } from "./a11y-rules"
import { displayProblems } from "@/lib/genie-one-eval-display"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  listGenieOneEvalRunVerdicts: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
  getCurrentUser: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalBenchmarkItems: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  getGenieOneEvalRunMap: vi.fn(),
  // The screens only the a11y loop opens (the Benchmarks list; a scope's Settings).
  listBenchmarks: vi.fn(),
  listGenieOneEvalOwnerEntries: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PersonasSection } from "../personas/PersonasSection"
import { BenchmarkScreen } from "./benchmark/BenchmarkScreen"
import { Home } from "./home/Home"
import { ACCESS_ERROR_TEXT } from "./new-scope/AccessStep"
import { NewScopeWizard } from "./new-scope/NewScopeWizard"
import { WIZARD_STEPS, type WizardStep } from "./new-scope/wizard-steps"
import { RunScreen } from "./run/RunScreen"
import { ScopeResults } from "./scope-page/ScopeResults"
import { ScopeSettings } from "./scope-page/ScopeSettings"
import { BenchmarkSettings } from "./benchmark-home/BenchmarkSettings"
import { BenchmarksScreen } from "./benchmarks/BenchmarksScreen"
import { SetPage } from "./set/SetPage"
import { Shell } from "./shell/Shell"

const here = dirname(fileURLToPath(import.meta.url))

// The prototype lists a digest but labels its matching runs "v3". Use the same version on both sides.
const sets = F.questionSets.map((s) => s.ref === F.raw.setRef ? { ...s, version: F.current.question_set_version } : s)
const { gtRight, gtEval, scoredKeys } = F.counts
const gtTotal = scoredKeys.certified + scoredKeys.defined
const scopeRuns: RunSummary[] = F.runs.map((run) => {
  const version = run.question_set_version === F.current.question_set_version ? 2 : 1
  const unchecked = gtTotal - gtEval
  return {
    ...run, scope_id: SCOPE_ID, scope_version: version + 1, benchmark_version: version,
    headline: run.headline && {
      ...run.headline, levels: ["certified", "defined"],
      ...(run.run_id === F.current.run_id && { total: gtTotal, not_evaluable: unchecked, not_evaluable_by_reason: { reference_no_access: unchecked } }),
    },
  }
})
// A generated run needs the level response too; otherwise the gate scans an unsupported state instead of a result.
function byLevel(held: boolean) {
  return (["certified", "defined", "inferred"] as const).map((level) => {
    const rows = F.facts.filter((f) => f.held_out === held && f.key_strength === level)
    const outcomes = rows.map((f) => held ? f.held_result : f.outcome)
    const evaluable = outcomes.filter((o) => o === "right" || o === "wrong").length
    const value = evaluable ? outcomes.filter((o) => o === "right").length / evaluable : null
    return { level, value, evaluable, total: rows.length, interval: null }
  })
}
const scopeScorecard: LevelScorecard = {
  run_id: F.current.run_id, status: "succeeded", ready: true, scope_id: SCOPE_ID, scope_version: 3, benchmark_version: 2,
  headline: { levels: ["certified", "defined"], value: gtRight / gtEval, evaluable: gtEval, total: gtTotal, interval: null, indicative: false },
  by_level: byLevel(false), held_out: { too_few: true, by_level: byLevel(true) }, contaminated: { count: 0, asset_refs: [] },
  route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [],
  review: { auto_qualified: F.counts.total, reviewed: 0 },
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.listGenieOneEvalQuestionSets.mockResolvedValue(sets)
  api.listGenieOneEvalRuns.mockImplementation(async (_limit, _offset, scopeId) => scopeId === SCOPE_ID ? scopeRuns : F.runs)
  api.getGenieOneEvalRun.mockImplementation(async (id: string) => F.detailOf(id))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.getGenieOneEvalRunQuestion.mockImplementation(async (runId: string, qid: string) => ({ built: true, data: { ...QUESTION_DETAIL_EXAMPLE, run_id: runId, question_id: qid } }))
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: F.current.run_id, verdicts: [] })
  api.getGenieOneEvalRunReport.mockImplementation(async (id: string) =>
    ({ built: true, data: { run_id: id, status: "succeeded", report: "# Finance + Sales\n\nAnswer accuracy **70%**.\n", report_ref: null } }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunChanges.mockResolvedValue(F.changes)
  api.getCurrentUser.mockResolvedValue({ email: "me@example.com" })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: SCOPE_ACCESS })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1), benchmark(2)] })
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: BENCHMARK_ITEMS })
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: false })
  api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id) =>
    id === scopeScorecard.run_id ? { built: true, data: scopeScorecard } : { built: false })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona(), persona({ persona_id: "exec", name: "Executive", setup: SETUP_SHARED }),
    persona({ persona_id: "local", name: "Local", setup: SETUP_WORKSPACE_LOCAL })) })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
  api.listBenchmarks.mockResolvedValue([])
  api.listGenieOneEvalOwnerEntries.mockResolvedValue({ built: true, data: { entries: [], domains_readable: true } })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const ACCESS: GenieOneEvalAccess = { state: "ready", config: F.config, error: null, checking: false, recheck: vi.fn(async () => {}) }
const noop = () => {}
/** The Access step's usual answer: one asset readable, one missing SELECT, a person owner (synthetic). */
const SCOPE_ACCESS: ScopeAccess = {
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets: [
    { kind: "metric_view", ref: "main.demo.mv_revenue", owner: "dana.okafor@corp.example", owner_kind: "user",
      status: "readable", missing: [], grant_sql: [], app_read: null },
    { kind: "table", ref: "main.demo.orders", owner: "dana.okafor@corp.example", owner_kind: "user", status: "missing",
      missing: ["SELECT"], grant_sql: ["GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `eval-identity`;"], app_read: null },
  ],
}

async function render(node: ReactNode, route: string) {
  await act(async () => root.render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={route}>{node}</Shell>))
  for (let i = 0; i < 3; i++) {
    await settleLazyTabs()
    for (let j = 0; j < 4; j++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  }
}
const setPage = (tab: ScopeTab, runs = F.runs) => (
  <SetPage access={ACCESS} data={{ loading: false, error: null, setsLoading: false, setsError: null, runsLoading: false, runsError: null,
    sets, runs, groups: groupSets(sets, runs), reload: noop, reloadRuns: noop, refresh: noop }}
    setRef={F.raw.setRef} tab={tab} onTabChange={noop} onOpenRun={noop} onForbidden={noop} onOpenSetup={noop} />
)
const runScreen = (tab: "overview" | "questions" | "pathmap" | "recommendations" | "report", questions?: EvalQuestionsRoute) => (
  <RunScreen runId={F.current.run_id} tab={tab} onBack={noop} onForbidden={noop} onRunAgain={noop} questionsRoute={questions}
    onQuestionsRouteChange={questions ? noop : undefined} />
)
/** The run screen of the current run, ended or going as `run` says, with its progress. */
function runAs(run: Partial<RunSummary>, error: string | null = null) {
  return () => {
    const d = F.detailOf(F.current.run_id)
    api.getGenieOneEvalRun.mockResolvedValue({ ...d, error, run: { ...d.run, finished_at: null, headline: null, ...run } })
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: run.status, phase: run.phase ?? null }))
  }
}
const home = () => <Home access={ACCESS} onOpenSet={noop} onRunSet={noop} onOpenRun={noop} onOpenSetup={noop} onForbidden={noop} />
const setup = (config: GenieOneEvalConfig | null, over: { loading?: boolean; error?: string | null } = {}) => (
  <SetupChecklist config={config} loading={over.loading ?? false} error={over.error ?? null} onRecheck={noop} />
)
/** Setup and access as the page draws it, the checklist and the Personas section under it. */
const setupWithPersonas = (config: GenieOneEvalConfig) => () => (
  <>{setup(config)}<PersonasSection admin={config.caller_is_admin} onForbidden={noop} /></>
)
const suggestionsReason = (reason: "domains_unreadable" | "no_domains") => () =>
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: suggestionsEmpty(reason) })

const benchmark = (n: number): BenchmarkVersionInfo => ({
  scope_id: SCOPE_ID, benchmark_version: n, scope_version: n + 1, plan_version: n, generate_run_id: null,
  dataset_ref: `main.demo.benchmark_finance__b${n}`,
  item_count: 3, created_at: `2026-11-0${n}T10:00:00Z`, summary: null,
})
/** One item at each kind of level the Benchmark shows: Certified, Inferred, a hand-off check and Not scored. */
const BENCHMARK_ITEMS: BenchmarkItem[] = (["governed", "corroborated", "routing", "draft"] as KeyStrength[]).map((strength, i) => ({
  item_id: `item${i + 1}`, scope_id: SCOPE_ID, scope_version: 3, benchmark_version: 2,
  question: `What was net revenue in quarter ${i + 1}?`, restatement: `Net revenue, quarter ${i + 1}`,
  item_kind: strength === "draft" ? "out_of_scope" : "keyed", expect: "answer", turns: [], personas: {},
  golden_route: strength === "routing" || strength === "draft" ? null
    : ({ asset_refs: [{ kind: "metric_view", ref: "main.finance.mv_revenue" }] } as BenchmarkItem["golden_route"]),
  key_strength: strength, provenance: { schema_version: 1, origin: "generated", source: null },
  pattern_id: `revenue.net${i}:aggregation`, qualification: { state: "qualified", reasons: [] } as unknown as BenchmarkItem["qualification"],
  holdout: false, review: "auto_qualified", retired_reason: null,
}))
const wizard = (step: WizardStep) => () => (
  <NewScopeWizard access={ACCESS} step={step} scopeId={SCOPE_ID} onForbidden={noop} onOpenStep={noop} onOpenScope={noop} onCreated={noop}
    onCancel={noop} onOpenSetup={noop} onOpenRun={noop} renderPlan={() => <div data-testid="g1e-gate-plan">The plan grid</div>} />
)
const benchmarkScreen = () => (
  <BenchmarkScreen access={ACCESS} scopeId={SCOPE_ID} onForbidden={noop} onOpenRun={noop} onOpenSetup={noop} onOpenPlan={noop} onStartReview={noop}
    onBackToBenchmarks={noop} onOpenFix={noop} />
)
/** A scope's Overview and Runs over the fixture's runs, as the scope's (benchmark v2). */
const scopeResults = (tab: "overview" | "runs") => () => {
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1), { ...benchmark(2), item_count: F.counts.total }] })
  return <ScopeResults access={ACCESS} scopeId={SCOPE_ID} scopeName={SCOPE_EXAMPLE.definition.name} tab={tab} onOpenRun={noop} onForbidden={noop} onOpenSetup={noop} />
}

interface Screen {
  name: string
  arrange?: () => void
  node: () => ReactNode
  /** Proof the state rendered: text it shows, or `#testid` of an element in it. */
  shows: string
}

/** Every screen and state the fixture renders offline. */
const SCREENS: Screen[] = [
  { name: "home", node: home, shows: "#g1e-home-card" },
  { name: "home, loading", arrange: () => api.listGenieOneEvalQuestionSets.mockReturnValue(new Promise(() => {})), node: home, shows: "Your question sets" },
  { name: "home, failed", arrange: () => api.listGenieOneEvalQuestionSets.mockRejectedValue(new ApiError("The warehouse didn't answer.", 500)), node: home, shows: "Couldn't load your question sets." },
  { name: "scope overview", node: () => setPage("overview"), shows: "Latest\nrun of 6 Nov, 14:02" },
  { name: "scope runs", node: () => setPage("runs"), shows: "Answer accuracy over time" },
  { name: "scope fixes", node: () => setPage("fixes"), shows: "Counts are cumulative" },
  { name: "run summary", node: () => runScreen("overview"), shows: "Changes from the baseline" },
  { name: "run questions", node: () => runScreen("questions"), shows: "Search questions" },
  { name: "run question panel", node: () => runScreen("questions", { question: F.questions[0].question_id }), shows: "#g1e-panel-title" },
  // The Path map on the frame-shaped run map.
  { name: "run path map", node: () => runScreen("pathmap"), shows: "#g1e-ladder" },
  { name: "run fixes", node: () => runScreen("recommendations"), shows: "Counts are cumulative" },
  { name: "run report", node: () => runScreen("report"), shows: "#g1e-report-text" },
  { name: "run in progress", arrange: runAs({ status: "running", phase: "ask" }), node: () => runScreen("overview"), shows: "#g1e-progress" },
  { name: "run, stopped", arrange: runAs({ status: "failed", phase: "ask" }, "ask: TimeoutError"), node: () => runScreen("overview"), shows: "#g1e-detail-failed" },
  { name: "run, cancelled", arrange: runAs({ status: "cancelled", phase: "ask" }, "cancel: caller (after 6 asks)"), node: () => runScreen("overview"), shows: "#g1e-detail-cancelled" },
  { name: "setup and access", node: () => setup(F.config), shows: "#g1e-setup-group-needed" },
  { name: "setup and access, read-only", node: () => setup({ ...F.config, caller_is_admin: false }), shows: "#g1e-setup-can-run" },
  { name: "setup and access, loading", node: () => setup(null, { loading: true }), shows: "#g1e-setup" },
  { name: "setup and access, failed", node: () => setup(null, { error: "The warehouse didn't answer." }), shows: "Couldn't check setup." },
  { name: "setup and access, personas", node: setupWithPersonas({ ...F.config, caller_is_admin: true }), shows: "#g1e-personas-sql-finance-data_grant" },
  { name: "setup and access, personas, read-only", node: setupWithPersonas({ ...F.config, caller_is_admin: false }), shows: "#g1e-personas-non-admin" },
  { name: "setup and access, personas, domains unreadable", arrange: suggestionsReason("domains_unreadable"), node: setupWithPersonas(F.config), shows: SUGGESTIONS_REASON_TEXT.domains_unreadable },
  { name: "setup and access, personas, no domains", arrange: suggestionsReason("no_domains"), node: setupWithPersonas(F.config), shows: SUGGESTIONS_REASON_TEXT.no_domains },
  { name: "run, failed to load", arrange: () => api.getGenieOneEvalRun.mockRejectedValue(new ApiError("The warehouse didn't answer.", 500)), node: () => runScreen("overview"), shows: "Couldn't load this run." },
  ...WIZARD_STEPS.map(({ step, title }): Screen => ({ name: `new scope, ${step}`, node: wizard(step), shows: title })),
  { name: "benchmark", node: benchmarkScreen, shows: "What was net revenue in quarter 1?" },
  { name: "a scope's overview", node: scopeResults("overview"), shows: "Latest\nrun of 6 Nov, 14:02" },
  { name: "a scope's runs", node: scopeResults("runs"), shows: "Answer accuracy over time" },
  { name: "a scope's overview, no run", arrange: () => api.listGenieOneEvalRuns.mockResolvedValue([]), node: scopeResults("overview"), shows: "#g1e-scope-no-results" },
]

async function open(s: Screen): Promise<string> {
  s.arrange?.()
  await render(s.node(), s.name)
  const text = screenText(document.body)
  if (s.shows.startsWith("#")) expect(document.querySelector(`[data-testid="${s.shows.slice(1)}"]`), s.name).not.toBeNull()
  else expect(text, s.name).toContain(s.shows)
  return text
}

// ── AC-WI-UX2-10.1: no raw code, ID, JSON, Markdown source, HTML or placeholder ──

/** Screens that show raw text today: why, and exactly what the scan finds, so a change either way is seen. */
const RAW_TEXT: Readonly<Record<string, { why: string; found: string[] }>> = {}

describe("wi_ux2_10 the rendered text (AC-WI-UX2-10.1)", () => {
  it("wi_ux2_10 the scan catches each kind it looks for, and leaves code by design and asset names alone", () => {
    const el = document.createElement("div")
    el.innerHTML = [
      "<p>Run 00000000-0000-4000-8000-000000000009</p>", '<p>{"outcome": "fail"}</p>', "<p># Finance</p>", "<p>&lt;b&gt;bold&lt;/b&gt;</p>",
      "<p>Applied {date} by you</p>", "<p>Reason: rows_differ</p>", "<p>Key: Corroborated</p>", "<p>Governed tags: 3</p>",
      '<p>Extend the comment on finance.fct_invoices_v1</p><pre data-code>SELECT {"a": 1} -- rows_differ</pre><code>main.finance.not_evaluable</code>',
    ].join("")
    expect(findings(screenText(el)).map((f) => f.split(":")[0]))
      .toEqual(["an ID", "JSON", "Markdown source", "HTML", "a placeholder", "raw code", "an old answer-key word"])
  })

  it("wi_ux2_10 new scope, access: the leg checks the screen the access answer draws, not the failed read", async () => {
    await render(wizard("access")(), "new scope, access")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledWith(SCOPE_ID)
    expect(host.textContent).toContain("orders")
    expect(host.textContent).not.toContain(ACCESS_ERROR_TEXT)
  })

  for (const s of SCREENS) {
    const known = RAW_TEXT[s.name]
    it(known ? `wi_ux2_10 ${s.name}: not yet (${known.why})` : `wi_ux2_10 ${s.name}: no raw code, ID, JSON, Markdown source, HTML or placeholder`, async () => {
      expect(findings(await open(s))).toEqual(known?.found ?? [])
    })
  }
})

// ── AC-WI-UX2-10.2: exactly one primary action ──

/** Screens without exactly one primary today: why, and the primaries they show (none, each). */
const NOT_ONE_PRIMARY: Readonly<Record<string, string>> = {
  "home": "the spec's primary is Open a scope",
  "home, loading": "nothing while loading",
  "home, failed": "Try again isn't filled",
  "run questions": "the spec's primary is Open the worst cause",
  "run question panel": "the spec's primary is Open the fix",
  "run path map": "frame 09-pathmap fills no action: the view switch and the replay are the screen",
  "run report": "the spec's primary is Open the worst cause",
  "run in progress": "its only action, Cancel run, is destructive and never filled",
  "run, cancelled": "the spec's Cancelled state offers no action",
  "run, failed to load": "Try again isn't filled",
  "new scope, plan": "the Plan grid the page mounts holds Generate, its primary",
}

describe("wi_ux2_10 one primary action (AC-WI-UX2-10.2)", () => {
  it("wi_ux2_10 the primary is the shared Button's filled default, and only that", async () => {
    await render(setPage("overview", []), "scope overview")
    expect(primaries()).toEqual(["Run benchmark"])
    await render(setPage("overview"), "scope overview")
    expect(primaries()).toEqual(["View answers from this run"])
    expect(host.querySelector("[data-testid='g1e-set-run']")?.textContent).toBe("Run benchmark")
  })

  it("wi_ux2_10 the generated scope overview scans the current level result, not a failed or unsupported read", async () => {
    await render(scopeResults("overview")(), "a scope's overview")
    expect(host.querySelector("[data-testid='g1e-level-headline-count']")?.textContent).toBe(`${gtRight} of ${gtEval} Certified or Defined right`)
  })

  for (const s of SCREENS) {
    const why = NOT_ONE_PRIMARY[s.name]
    it(why ? `wi_ux2_10 ${s.name}: not yet, no primary (${why})` : `wi_ux2_10 ${s.name}: exactly one primary action`, async () => {
      await open(s)
      if (why) expect(primaries()).toEqual([])
      else expect(primaries()).toHaveLength(1)
    })
  }
})

// ── AC-WI-UX2-10.6: type size, font family and radius only through the shared v2 components ──

/** The shared modules the Visual rules live in; every other v2 file is a screen to check. */
const SHARED = ["shell/visual.tsx", "shell/visual-tokens.ts"]

/** A screen's own type size, font family or radius. Colour and weight aren't: `text-primary` and `font-[550]` pass. */
const OWN_RULES: readonly { what: string; pattern: RegExp }[] = [
  { what: "type size", pattern: /(?<![\w-])text-(?:xs|sm|base|lg|[2-9]?xl|\[[\d.]+(?:px|rem|em)\])(?![\w-])/g },
  { what: "font family", pattern: /(?<![\w-])font-(?:sans|serif|mono|display|body|\[(?!\d)[^\]]+\])(?![\w-])/g },
  { what: "radius", pattern: /(?<![\w-])rounded(?:-(?:none|sm|md|lg|[2-3]?xl|full|\[[^\]]+\]))?(?:-(?:t|b|l|r|tl|tr|bl|br|s|e)(?:-\w+)?)?(?![\w-])/g },
  { what: "inline style", pattern: /\b(?:fontSize|fontFamily|borderRadius)\s*[:=]/g },
]

function ownStyles(source: string): string[] {
  return source.split("\n").flatMap((line, i) =>
    OWN_RULES.flatMap(({ what, pattern }) => [...line.matchAll(pattern)].map((m) => `${i + 1}: ${what} ${m[0]}`)))
}

/** v2/ and the scope lead's screens beside it, which take the same shared components. */
const SCANNED_BESIDE = ["../scope", "../plan", "../review", "../personas", "../chat"]

function screenSources(): string[] {
  const walk = (dir: string): string[] => readdirSync(dir, { withFileTypes: true }).flatMap((e) =>
    e.isDirectory() ? walk(join(dir, e.name)) : /\.tsx?$/.test(e.name) && !/\.test\.tsx?$/.test(e.name) ? [join(dir, e.name)] : [])
  return [here, ...SCANNED_BESIDE.map((d) => join(here, d))].flatMap(walk)
    .map((f) => relative(here, f)).filter((f) => !SHARED.includes(f)).sort()
}

describe("wi_ux2_10 the Visual rules through shared components (AC-WI-UX2-10.6)", () => {
  it("wi_ux2_10 the check flags a screen's own size, family and radius, never its colour or weight", () => {
    const planted = [
      `<p className="text-sm">`, `<p className="mt-1 text-[13px] text-muted">`, `<code className="font-mono">`,
      `<div className="rounded-md border">`, `<div className="rounded border">`, `<div className="rounded-t-lg">`,
      `<text fontSize={12}>`, `style={{ borderRadius: 4 }}`,
    ]
    expect(planted.map((line) => ownStyles(line).length)).toEqual(planted.map(() => 1))
    expect(ownStyles(`<p className="text-primary text-muted-foreground font-medium font-[550] rounded-full-ish">`)).toEqual([])
  })

  it("wi_ux2_10 the scan reaches v2/ and every folder beside it that it names", () => {
    const sources = screenSources()
    expect(sources.some((f) => !f.startsWith("../"))).toBe(true)
    // chat-lead-j item 2: the Chat face takes the same shared components, so the gate covers it too.
    expect(SCANNED_BESIDE).toContain("../chat")
    for (const dir of SCANNED_BESIDE) expect(sources.some((f) => f.startsWith(`${dir}/`))).toBe(true)
  })

  it("wi_ux2_10 every v2 screen takes its type size, font family and radius from the shared components", () => {
    const own = screenSources().flatMap((f) => ownStyles(readFileSync(join(here, f), "utf8")).map((hit) => `${f}:${hit}`))
    expect(own).toEqual([])
  })

  it("wi_ux2_10 a v2 card is the shared one, with the large radius, not the app's own", () => {
    const direct = screenSources().filter((f) => readFileSync(join(here, f), "utf8").includes(`from "@/components/ui/card"`))
    expect(direct).toEqual([])
  })
})

// ── AC-WI-UX2-20.4, a lane: the result screens' source says no old level word ──

/**
 * The result screens and the copy they read from `lib/`. The fixture's prototype text moves with the prototype
 * The scope lead's screens and the glossary are its lane. A cause step named Routing isn't a level.
 */
const RESULT_DIRS = ["home", "run", "set", "results", "questions", "fixes", "shell"]
const RESULT_LIB = ["genie-one-eval-v2.ts", "genie-one-eval-report.ts", "genie-one-eval-questions.ts", "genie-one-eval-fixes.ts", "genie-one-eval-progress.ts"]

function oldWords(source: string): string[] {
  return source.split("\n").flatMap((line, i) => /^\s*(\/\/|\*|\/\*)/.test(line) || !OLD_WORDS.test(line) ? [] : [`${i + 1}: ${line.trim().slice(0, 100)}`])
}

describe("wi_ux2_20 the result screens use ADR-058's words (AC-WI-UX2-20.4)", () => {
  it("wi_ux2_20 the check flags each old level word and leaves Governed tags and comments alone", () => {
    const planted = [`"governed or trusted right"`, `label: "Trusted"`, `"2 corroborated"`, `<span>Routing key</span>`, `"Draft"`]
    expect(planted.map((line) => oldWords(line).length)).toEqual(planted.map(() => 1))
    // Routing alone is the miss path's third step and the routing layer, not the retired level.
    expect(oldWords(`  3: "Routing",\n<span>Routing · Asked the wrong agent</span>`)).toEqual([])
    expect(oldWords(`"Governed tags: 3"\n// governed and trusted read Certified\n * Draft keys aren't scored`)).toEqual([])
  })

  it("wi_ux2_20 no result screen or the copy it reads says governed, trusted, corroborated, Routing or Draft", () => {
    const lib = join(here, "../../../lib")
    const files = [
      ...screenSources().filter((f) => RESULT_DIRS.includes(f.split("/")[0]) || f === "Markdown.tsx").map((f) => join(here, f)),
      ...RESULT_LIB.map((f) => join(lib, f)),
    ]
    expect(files.length).toBeGreaterThan(RESULT_LIB.length)
    expect(files.flatMap((f) => oldWords(readFileSync(f, "utf8")).map((hit) => `${relative(here, f)}:${hit}`))).toEqual([])
  })
})

// ── The display guard: every state, light and dark, reads no display problem ──

/**
 * A line of text a state is meant to show, allowed for that state only, matched whole: a line that is exactly `line`
 * is left out of the check, and no other line is. Code is read too (`readAloud`), so an admin's Show SQL block or a
 * copyable GRANT statement (ADR-052 requires the exact statement) is allowed by its whole line here, never by a
 * rule. Each entry names why the text is shown; a new one needs its reason in `why`. Lane GR3 (a
 * 2026-12-12 walk: "Show SQL should be expanded already by default"): the Access step's owner SQL is open in the render.
 */
const DISPLAY_ALLOW: readonly { screen: string; line: string; why: string }[] = [
  { screen: "new scope, access", line: "GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `eval-identity`;",
    why: "ADR-052: the exact GRANT, open by default on the Access step (lane GR3)" },
]

/** The lines of `text` that no allow-list entry for `screen` covers. */
function unallowedLines(text: string, screen: string, allow: typeof DISPLAY_ALLOW = DISPLAY_ALLOW): string {
  return text.split("\n").filter((line) => !allow.some((a) => a.screen === screen && a.line === line)).join("\n")
}

/**
 * States that show a display problem today, as "name, theme" keys: the defect, and exactly what the guard finds, so a
 * fix or a new problem turns the test red. The rule is never weakened to pass one of these. These are the seam defects
 * of the parity gap (`.harness/reports/ux-v2-parity-gap.md`), found on the fixture's build; all twelve were fixed
 * the same day, so the list is empty. A new entry is a defect with its verbatim text, never a pass.
 */
const DISPLAY_KNOWN_OPEN: Readonly<Record<string, { defect: string; found: string[] }>> = {
}

const DISPLAY_THEMES = ["light", "dark"] as const

/**
 * What a person reads, one text node per line, code included: the allow-list names the code that is meant to show.
 * `textContent` isn't this: its adjacent nodes run together ("usage" and "Not" become one word, `usageNot`), and a
 * path or number is then read where there is none.
 */
function readAloud(el: HTMLElement): string {
  const parts: string[] = []
  const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT)
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    const t = n.textContent?.trim()
    if (t) parts.push(t)
  }
  return parts.join("\n")
}

describe("the display guard (strategy §8, M21): every state, light and dark, reads no display problem", () => {
  afterEach(() => document.documentElement.classList.remove("dark"))

  it("m21 the allow-list leaves out only its exact line, never a line that merely contains it", () => {
    const allow = [{ screen: "s", line: "GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `eval-identity`;", why: "ADR-052: the exact GRANT" }]
    const text = "GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `eval-identity`;\nmain.demo.orders"
    expect(unallowedLines(text, "s", allow)).toBe("main.demo.orders")
    expect(unallowedLines(text, "other", allow)).toBe(text)
    expect(displayProblems(unallowedLines(text, "s", allow))).toEqual(["a three-part path: main.demo.orders"])
  })

  for (const theme of DISPLAY_THEMES) {
    for (const s of SCREENS) {
      const key = `${s.name}, ${theme}`
      const known = DISPLAY_KNOWN_OPEN[key]
      it(known ? `m21 ${key}: known open (${known.defect})` : `m21 ${key}: reads no display problem`, async () => {
        document.documentElement.classList.toggle("dark", theme === "dark")
        await open(s)
        const found = displayProblems(unallowedLines(readAloud(document.body), s.name))
        expect(found).toEqual(known?.found ?? [])
      })
    }
  }
})

// ── Lane Q27f: the accessibility rules (a11y-rules.ts) on every state ──

/**
 * States that break an a11y rule today: why, and exactly what the rules find, so a fix or a new finding turns the test
 * red. The path map's nodes are lane Q26's (their roving tabindex), so findings inside the map's canvas are left out.
 */
const A11Y_KNOWN: Readonly<Record<string, { why: string; found: string[] }>> = {}

/** Screens the a11y loop opens beside SCREENS (the other legs' expectations predate them): the scope page's later tabs,
 *  the Benchmarks list and the question workspace as a page. */
const A11Y_EXTRA: Screen[] = [
  { name: "a scope's fixes", node: () => <ScopeResults access={ACCESS} scopeId={SCOPE_ID} scopeName="Finance revenue" tab="fixes" onOpenRun={noop} onForbidden={noop} onOpenSetup={noop} />, shows: "#g1e-scope-results" },
  { name: "a scope's map", node: () => <ScopeResults access={ACCESS} scopeId={SCOPE_ID} scopeName="Finance revenue" tab="map" onOpenRun={noop} onForbidden={noop} onOpenSetup={noop} />, shows: "#g1e-scope-results" },
  // BH-1 phase 1: a scope's Settings shows its generation's cost limit; its runs' settings are its benchmark's.
  { name: "a scope's settings", node: () => <ScopeSettings access={{ ...ACCESS, config: { ...F.config, caller_is_admin: true } }} scopeId={SCOPE_ID} onEditScope={noop} onForbidden={noop} />, shows: "#g1e-scope-settings-generation" },
  { name: "a benchmark's settings", node: () => <BenchmarkSettings access={{ ...ACCESS, config: { ...F.config, caller_is_admin: true } }} scopeId={SCOPE_ID} onForbidden={noop} />, shows: "#g1e-scope-settings-runs" },
  { name: "benchmarks", node: () => <BenchmarksScreen onForbidden={noop} onOpenBenchmark={noop} onOpenChat={noop} onNewScope={noop} />, shows: "#g1e-benchmarks" },
  { name: "run question page", node: () => runScreen("questions", { question: F.questions[0].question_id, questionPage: true }), shows: "#g1e-workspace" },
]

describe("Q27f the accessibility rules: every control named and keyboard-operable, headings in order, failures announced", () => {
  it("Q27f the rules catch each thing they look for", async () => {
    const el = document.createElement("div")
    document.body.appendChild(el)
    el.innerHTML = [
      "<button></button>", "<button aria-label='Close'><svg></svg></button>", "<input id='a' />", "<label for='b'>Name</label><input id='b' />",
      "<h2>One</h2><h4>Skipped</h4>", "<span tabindex='2'>x</span>", "<p>Couldn't load the runs.</p>", "<p role='alert'>Couldn't save.</p>",
      "<span data-tone='right'></span>", "<span data-tone='right'>Right</span>",
    ].join("")
    expect(a11yFindings(el)).toEqual([
      "no name: button", "no name: input", "heading skips h2 to h4: \"Skipped\"", "positive tabindex: span",
      "failure not announced: \"Couldn't load the runs.\"", "colour only: span",
    ])
    el.remove()
  })

  it("Q27f a click handler on something the keyboard never reaches is found; on a button, a link or a tabindex it isn't", async () => {
    await act(async () => root.render(
      <div>
        <div onClick={noop} data-testid="by-mouse">Open the run</div>
        <button type="button" onClick={noop}>Open</button>
        <span role="button" tabIndex={0} onClick={noop} onKeyDown={noop}>Expand</span>
        <div aria-hidden="true" onClick={noop} data-testid="backdrop" />
      </div>,
    ))
    expect(a11yFindings(host)).toEqual(["click by mouse only: div[by-mouse] \"Open the run\""])
  })

  for (const s of [...SCREENS, ...A11Y_EXTRA]) {
    const known = A11Y_KNOWN[s.name]
    it(known ? `Q27f ${s.name}: not yet (${known.why})` : `Q27f ${s.name}: passes the accessibility rules`, async () => {
      await open(s)
      document.querySelectorAll("[data-testid='g1e-estate-map'] [data-node-id]").forEach((n) => n.setAttribute("data-a11y-skip", ""))
      const found = a11yFindings(document.body).filter((f) => !f.includes("[data-a11y-skip]"))
      expect(found).toEqual(known?.found ?? [])
    })
  }
})
