/**
 * The scope page tabs' render harness (see vitest.config.ts beside it). Each case renders a scope's
 * page on one tab, through pages/GenieOneEval.tsx as the app mounts it, with synthetic data, and writes its markup in
 * both themes to .out/<nn>-<case>-<theme>.html for screenshots. Not a behaviour test: ScopeTabs.test.tsx,
 * ScopeFixesMap.test.tsx, ScopeSettings.test.tsx and OwnersSection.test.tsx hold those.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import path from "node:path"
import { act } from "react"
import { createRoot } from "react-dom/client"
import { it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import type { ScopeStep } from "@/lib/navigation"
import type { OwnerEntry, Recommendation, RunSummary, Scope } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "@/components/genie-one-eval/fixtures-m3"
import { FIXTURE_V2 as F } from "@/components/genie-one-eval/v2/fixtures-v2"
import { RUN_MAP } from "@/components/genie-one-eval/v2/pathmap/fixtures-pathmap"
import { PERSONA_SUGGESTIONS, persona, registry } from "@/components/genie-one-eval/personas/fixtures-personas"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(), listGenieOneEvalQuestionSets: vi.fn(), listGenieOneEvalScopes: vi.fn(), getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(), getGenieOneEvalScopeEstimate: vi.fn(), listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(), getGenieOneEvalRunMap: vi.fn(), getCurrentUser: vi.fn(), listGenieOneEvalOwnerEntries: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(), listGenieOneEvalScopePersonas: vi.fn(), listGenieOneEvalPersonaSuggestions: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneEval } from "@/pages/GenieOneEval"

const OUT = path.resolve(__dirname, ".out")
const CSS = path.relative(OUT, path.resolve(__dirname, "../mockups/.dist-css/mockups.css"))
const ACCESS: GenieOneEvalAccess = {
  state: "ready", error: null, checking: false, recheck: async () => {},
  config: { ...F.config, caller_is_admin: true, owner_sources: [
    { source: "owners_list", state: "ok", reason: null }, { source: "domain_owners", state: "out", reason: "domains_scope_missing" },
    { source: "owner_setting", state: "ok", reason: null }, { source: "creator", state: "ok", reason: null },
  ] },
}
const noop = () => {}

function page(title: string, markup: string, theme: "light" | "dark"): string {
  return `<!doctype html><html lang="en" class="${theme === "dark" ? "dark" : ""}"><head><meta charset="utf-8" />
<title>${title}</title><link rel="stylesheet" href="${CSS}" /></head>
<body class="bg-pattern"><div style="max-width: 76rem; margin: 0 auto; padding: 1.5rem;">${markup}</div></body></html>`
}

let n = 0
async function shoot(name: string, step: ScopeStep, opts: { access?: GenieOneEvalAccess; click?: string } = {}) {
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  await act(async () => root.render(
    <GenieOneEval access={opts.access ?? ACCESS} onOpenRun={noop} onBackToRuns={noop} onOpenSetup={noop} scopeId={SCOPE_ID} scopeStep={step}
      onOpenScope={noop} onOpenScopeStep={noop} />,
  ))
  for (let round = 0; round < 4; round++) {
    await act(async () => {
      await import("@/components/genie-one-eval/v2/scope-page/ScopeResults")
      await import("@/components/genie-one-eval/v2/scope-page/ScopeSettings")
      await import("@/components/genie-one-eval/v2/pathmap/EstateMapView")
    })
    for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    if (round === 2 && opts.click) await act(async () => { host.querySelector<HTMLElement>(`[data-testid="${opts.click}"]`)?.click() })
  }
  for (const input of host.querySelectorAll("input")) input.toggleAttribute("checked", input.checked)
  mkdirSync(OUT, { recursive: true })
  n += 1
  for (const theme of ["light", "dark"] as const) {
    writeFileSync(path.join(OUT, `${String(n).padStart(2, "0")}-${name}-${theme}.html`), page(name, host.innerHTML, theme))
  }
  await act(async () => root.unmount())
  host.remove()
}

// The scope's two finished runs, the newest first; the older one proposed one of the same fixes, and one of its own.
const NEWEST: RunSummary = { ...F.current, scope_id: SCOPE_ID, retest_of: null }
const OLDER: RunSummary = { ...NEWEST, run_id: "00000000-0000-4000-8000-0000000000a1", started_at: "2026-11-04T09:10:00Z", finished_at: "2026-11-04T09:40:00Z" }
const SCOPE_RUNS = [NEWEST, OLDER]
const newestRecs = F.recommendationsOf(NEWEST.run_id)
const olderRecs = (): Recommendation[] => {
  const all = newestRecs.groups.flatMap((g) => g.levers.flatMap((l) => l.recommendations))
  return [
    { ...all[0], recommendation_id: "a".repeat(64), run_id: OLDER.run_id },
    { ...all[1], recommendation_id: "b".repeat(64), run_id: OLDER.run_id, target_ref: `${all[1].target_ref}_v0`, fix_state: "verified" as const },
  ]
}
const SCOPE: Scope = {
  ...SCOPE_EXAMPLE,
  definition: {
    ...SCOPE_EXAMPLE.definition,
    domains: [{ domain_id: "d-fin", tag_key: "finance", name: "Finance" }, { domain_id: "d-sales", tag_key: "sales", name: "Sales" }],
    excludes: [{ kind: "table", ref: "main.demo.fct_invoices_v1" }],
    owners: ["finance-curators"], rubric_items: ["must state the fiscal period"],
  },
}
const ENTRY: OwnerEntry = {
  entry_id: "e1", domain_id: "d-fin", tag_key: "finance", principal_kind: "group", principal: "finance-data-owners",
  added_by: "admin@example.com", added_at: "2026-12-01T09:00:00Z", expires_at: null, ended_by: null, ended_at: null, state: "live",
}

it("writes the scope page's Fixes, Map and Settings tabs and their states", async () => {
  api.listGenieOneEvalRuns.mockResolvedValue(SCOPE_RUNS)
  api.listGenieOneEvalQuestionSets.mockResolvedValue(F.questionSets)
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ scope_id: SCOPE_ID, benchmark_version: 2, scope_version: 2,
    plan_version: 1, generate_run_id: null, dataset_ref: "main.demo.benchmark_finance_revenue__b2", item_count: 60, created_at: "2026-11-03T10:00:00Z", summary: null }] })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 2 } })
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: id === OLDER.run_id
    ? { run_id: id, status: "succeeded", ready: true, groups: [{ owner_role: "curator", owner_ref: "finance-curators", levers: [{ lever: "page", recommendations: olderRecs() }] }] }
    : newestRecs }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunMap.mockImplementation(async (id: string) => ({ built: true, data: { ...RUN_MAP, run_id: id, scope: "estate" } }))
  api.getCurrentUser.mockResolvedValue({ email: "dana.okafor@corp.example", is_admin: true, groups: [], auth_source: "obo" })
  api.listGenieOneEvalOwnerEntries.mockResolvedValue({ built: true, data: { entries: [ENTRY], domains_readable: true } })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [
    { kind: "domain", ref: "finance", name: "Finance", domain_id: "d-fin" }, { kind: "domain", ref: "sales", name: "Sales", domain_id: "d-sales" },
  ] })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: null, assets: [] } })

  // 1. Fixes: both finished runs' fixes, each card naming its run.
  await shoot("fixes", "fixes")
  // 2. Map: the scope's estate map, from its newest run with one.
  await shoot("map", "map")
  // 3. Settings: the definition with Edit scope, the owners in scope mode, the personas fixed to this scope.
  await shoot("settings", "settings")
  // An admin editing the cost limit; and the run settings as someone who isn't an admin reads them.
  await shoot("settings-cost-edit", "settings", { click: "g1e-scope-settings-cost-edit" })
  await shoot("settings-not-admin", "settings", { access: { ...ACCESS, config: { ...ACCESS.config!, caller_is_admin: false } } })
  // 4. Map, no run has built one yet.
  api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Not found", 404))
  await shoot("map-none", "map")
  // 5. Map, a viewer who neither owns the scope nor administers.
  api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Only an owner", 403))
  await shoot("map-not-owner", "map")
  // 6. Fixes with no finished run yet.
  api.listGenieOneEvalRuns.mockResolvedValue([{ ...NEWEST, status: "running", finished_at: null }])
  await shoot("fixes-no-run", "fixes")
})
